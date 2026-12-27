import assert from 'node:assert/strict';
import { test } from 'node:test';
import { LocalTable } from 'iceberg-typescript/table';
import { TableBinding } from '../dist/tables.js';
import { fixture } from './fixture.mjs';

const signal = new AbortController().signal;

test(
  'a fresh burst and a watch share a check started after the Iceberg commit',
  { timeout: 5000 },
  async (t) => {
    const { engine, iceberg } = await fixture(t);
    const db = engine({ concurrency: 16, metadataTtlMs: 60000 });
    const sql = 'SELECT id FROM people ORDER BY id';
    const opened = Promise.withResolvers();
    const release = Promise.withResolvers();
    const open = LocalTable.open.bind(LocalTable);
    let checks = 0;
    t.mock.method(LocalTable, 'open', async (...args) => {
      const table = await open(...args);
      if (++checks === 1) {
        opened.resolve();
        await release.promise;
      }
      return table;
    });
    const first = db.query(sql);
    await opened.promise;
    const latest = await iceberg.append([{ id: 3, city: 'Tallinn' }]);
    const watch = db.watch(sql);
    t.after(() => watch.return());
    const fresh = Promise.all([
      watch.next().then(({ value }) => value),
      ...Array.from({ length: 10 }, () => db.query(sql, { fresh: true })),
    ]);
    await new Promise(setImmediate);
    release.resolve();
    assert.deepEqual((await first).rows, [[1], [2]]);
    for (const result of await fresh) {
      assert.deepEqual(result.rows, [[1], [2], [3]]);
      assert.equal(result.snapshots.people.snapshotId, latest.currentSnapshot()['snapshot-id']);
    }
    assert.deepEqual((await db.query(sql)).rows, [[1], [2], [3]]);
    assert.equal(checks, 2);
    assert.equal(db.stats().running, 0);
  },
);

test('a failed metadata check only affects its own readers', async () => {
  const gate = Promise.withResolvers();
  let checks = 0;
  const table = new TableBinding(true, async () => {
    if (++checks === 1) return gate.promise;
    return { identity: 'new' };
  });
  const first = table.resolve(signal);
  await Promise.resolve();
  const ordinary = table.resolve(signal);
  const next = table.resolve(signal, true);
  const controller = new AbortController();
  const canceled = table.resolve(controller.signal, true);
  controller.abort();
  await assert.rejects(canceled, { name: 'AbortError' });
  gate.reject(new Error('old read failed'));
  await Promise.all([first, ordinary].map((read) => assert.rejects(read, /old read failed/)));
  assert.equal((await next).identity, 'new');
  assert.equal(checks, 2);
});

test('an abandoned refresh skips I/O and metadata age includes the read itself', async (t) => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const gate = Promise.withResolvers();
  let checks = 0;
  const table = new TableBinding(true, async () => {
    checks++;
    return gate.promise;
  });
  const first = table.resolve(signal);
  await Promise.resolve();
  const controller = new AbortController();
  const refresh = table.resolve(controller.signal, true);
  controller.abort();
  await assert.rejects(refresh, { name: 'AbortError' });
  now = 50;
  gate.resolve({ identity: 'old' });
  const initial = await first;
  assert.equal(checks, 1);
  assert.equal(table.cached(50), undefined);
  assert.equal(table.cached(51), initial);
});
