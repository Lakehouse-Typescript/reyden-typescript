import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SqlSession } from 'iceberg-sql';
import { LocalTable } from 'iceberg-typescript/table';
import { TableBinding } from '../dist/tables.js';
import { dashboard, fixture } from './fixture.mjs';

const signal = new AbortController().signal;

test('repeated live joins refresh both tables together and plan once', async (t) => {
  const { engine, delta } = await fixture(t);
  const db = engine().registerDelta('unused', './missing');
  const sql = dashboard.replace(' GROUP BY', ' WHERE p.id >= $1 GROUP BY');
  const first = await db.query(sql, { parameters: [1] });
  assert.equal(first.rows.length, 2);
  await delta.append([{ user_id: 2, cost: 3n, note: null }]);

  const query = t.mock.method(SqlSession.prototype, 'query');
  const resolve = TableBinding.prototype.resolve;
  let active = 0;
  let peak = 0;
  t.mock.method(TableBinding.prototype, 'resolve', async function (...args) {
    peak = Math.max(peak, ++active);
    try {
      return await resolve.apply(this, args);
    } finally {
      active--;
    }
  });
  const next = await db.query(sql, { parameters: [2] });
  assert.deepEqual(next.rows, [['Paris', 22n]]);
  assert.equal(next.snapshots.events.version, first.snapshots.events.version + 1n);
  assert.equal(peak, 2);
  assert.equal(query.mock.callCount(), 1);
});

test('metadata prefetch respects grants, fresh reads and clearCache', async (t) => {
  const { engine, delta } = await fixture(t);
  const db = engine({ metadataTtlMs: 60_000 });
  const original = await db.query(dashboard);
  const open = t.mock.method(LocalTable, 'open');
  await assert.rejects(db.query(dashboard, { allowedTables: 'people' }), TypeError);
  await assert.rejects(db.query(dashboard, { fresh: true, allowedTables: ['events'] }), {
    sqlCode: 'ACCESS_DENIED',
  });
  assert.equal(open.mock.callCount(), 0);
  await delta.append([{ user_id: 1, cost: 17n, note: null }]);
  assert.deepEqual((await db.query(dashboard)).rows, original.rows);
  const query = t.mock.method(SqlSession.prototype, 'query');
  const fresh = await db.query(dashboard, { fresh: true, allowedTables: ['EVENTS', 'people'] });
  assert.deepEqual(fresh.rows, [
    ['Oslo', 28n],
    ['Paris', 19n],
  ]);
  assert.equal(query.mock.callCount(), 1);
  assert.equal(open.mock.callCount(), 1);
  db.clearCache();
  query.mock.resetCalls();
  assert.deepEqual((await db.query(dashboard, { fresh: true })).rows, fresh.rows);
  assert.ok(query.mock.callCount() > 1);
});

test('canceling one prefetched join leaves a concurrent reader on the same refresh', async (t) => {
  const { engine } = await fixture(t);
  const db = engine({ concurrency: 2 });
  const expected = await db.query(dashboard);
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const open = LocalTable.open.bind(LocalTable);
  const checks = t.mock.method(LocalTable, 'open', async (...args) => {
    started.resolve();
    await release.promise;
    return open(...args);
  });
  const controller = new AbortController();
  const first = db.query(dashboard, { signal: controller.signal });
  await started.promise;
  const second = db.query(dashboard);
  try {
    controller.abort();
    await assert.rejects(first, { name: 'AbortError' });
    assert.equal(db.stats().running, 1);
  } finally {
    release.resolve();
  }
  assert.deepEqual((await second).rows, expected.rows);
  assert.equal(checks.mock.callCount(), 1);
  assert.equal(db.stats().running, 0);
});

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
