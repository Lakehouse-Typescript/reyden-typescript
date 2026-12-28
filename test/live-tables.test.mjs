import assert from 'node:assert/strict';
import { test } from 'node:test';
import { once } from 'node:events';
import { rename } from 'node:fs/promises';
import { createServer } from 'node:http';
import { openTable } from 'delta-typescript';
import { stringifyIcebergJson } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';
import { Reyden } from 'reyden-typescript';
import { fixture, dashboard, forkEvents } from './fixture.mjs';

test('a fresh query notices a replacement Delta directory at the same log version', async (t) => {
  const { events, backup, original, restored } = await forkEvents(t);
  assert.equal(original.metadata.id, restored.metadata.id);
  assert.equal(original.version, restored.version);
  const db = new Reyden({ metadataTtlMs: 60000 }).registerDelta('events', events);
  const sql = 'SELECT SUM(cost) FROM events';
  assert.deepEqual((await db.query(sql)).rows, [[31n]]);
  await rename(events, events + '-old');
  await rename(backup, events);
  assert.deepEqual((await db.query(sql)).rows, [[31n]]);
  assert.deepEqual((await db.query(sql, { fresh: true })).rows, [[530n]]);
  const hits = db.stats().cache.hits;
  await (await openTable(events)).checkpoint();
  assert.deepEqual((await db.query(sql, { fresh: true })).rows, [[530n]]);
  assert.equal(db.stats().cache.hits, hits + 1);
});

test('a watch starts a new baseline on a same-version fork, then follows the next append', async (t) => {
  const { original, restored } = await forkEvents(t);
  let table = original;
  const db = new Reyden().registerDelta('events', async () => table);
  const sql = 'SELECT SUM(cost) FROM events';
  const watch = db.watch(sql, { incremental: true, intervalMs: 1, signal: AbortSignal.timeout(10000) });
  t.after(() => watch.return());
  const initial = (await watch.next()).value;
  assert.deepEqual(initial.rows, [[31n]]);
  table = restored;
  const replacement = (await watch.next()).value;
  assert.deepEqual(replacement.snapshots, initial.snapshots);
  assert.deepEqual(replacement.rows, [[530n]]);
  table = await table.append([{ user_id: 2, cost: 7n, note: null }]);
  assert.deepEqual((await watch.next()).value.rows, [[537n]]);
});

test('a REST catalog follows commits while a historical table keeps its snapshot', async (t) => {
  let { iceberg } = await fixture(t);
  const initial = iceberg.currentSnapshot()['snapshot-id'];
  const requests = [];
  const server = createServer((req, res) => {
    const path = new URL(req.url, 'http://localhost').pathname;
    res.setHeader('content-type', 'application/json');
    if (path === '/v1/config') return res.end('{"defaults":{},"overrides":{}}');
    if (path === '/v1/namespaces/demo/tables/people') {
      requests.push(new URL(req.url, 'http://localhost').searchParams.get('snapshots'));
      return res.end(
        stringifyIcebergJson({ 'metadata-location': iceberg.metadataLocation, metadata: iceberg.metadata }),
      );
    }
    res.writeHead(404);
    res.end();
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(
    () =>
      new Promise((resolve) => {
        server.close(resolve);
        server.closeAllConnections();
      }),
  );
  const catalog = await RestCatalog.connect('http://127.0.0.1:' + server.address().port, {
    allowLocalFileIO: true,
  });
  const loads = t.mock.method(catalog, 'loadTable');
  const id = { namespace: ['demo'], name: 'people' };
  const db = new Reyden({ metadataTtlMs: 60_000 })
    .registerIcebergCatalog('live', catalog, id)
    .registerIcebergCatalog('old', catalog, id, { snapshotId: initial });
  id.namespace[0] = 'other';
  const sql = 'SELECT id FROM live ORDER BY id';
  assert.deepEqual((await db.query(sql)).rows, [[1], [2]]);
  assert.equal(loads.mock.callCount(), 1);
  // The REST reader also fetches credentials before the first data scan.
  assert.ok(requests.length >= 1);
  const coldRequests = requests.length;
  await db.query(sql, { fresh: true });
  assert.equal(loads.mock.callCount(), 2);
  assert.equal(requests.length, coldRequests + 1);
  assert.ok(db.stats().cache.hits > 0);
  iceberg = await iceberg.append([{ id: 3, city: 'Oslo' }]);
  assert.deepEqual((await db.query(sql)).rows, [[1], [2]]);
  const fresh = await db.query(sql, { fresh: true });
  assert.deepEqual(fresh.rows, [[1], [2], [3]]);
  assert.equal(fresh.snapshots.live.snapshotId, iceberg.currentSnapshot()['snapshot-id']);
  assert.deepEqual((await db.query('SELECT id FROM old ORDER BY id')).rows, [[1], [2]]);
  const historical = db.watch('SELECT id FROM old ORDER BY id');
  assert.equal((await historical.next()).value.snapshots.old.snapshotId, initial);
  assert.equal((await historical.next()).done, true);
});

test('live loaders follow independent Iceberg and Delta commits, retaining fixed handle behavior', async (t) => {
  let { iceberg, delta } = await fixture(t);
  const db = new Reyden()
    .registerIceberg('people', async () => iceberg)
    .registerDelta('events', async () => delta)
    .registerIceberg('before', iceberg)
    .registerDelta('events_before', async () => delta, { version: delta.version });
  const watch = db.watch(dashboard, { intervalMs: 1, signal: AbortSignal.timeout(20000) });
  t.after(() => watch.return());
  assert.deepEqual((await watch.next()).value.rows, [
    ['Paris', 19n],
    ['Oslo', 11n],
  ]);
  delta = await delta.append([{ user_id: 3, cost: 45n, note: null }]);
  const second = await watch.next();
  assert.equal(second.value.snapshots.events.version, delta.version);
  iceberg = await iceberg.append([{ id: 3, city: 'Berlin' }]);
  const next = await watch.next();
  assert.equal(next.value.snapshots.people.snapshotId, iceberg.currentSnapshot()['snapshot-id']);
  assert.deepEqual(next.value.rows, [
    ['Berlin', 45n],
    ['Paris', 19n],
    ['Oslo', 11n],
  ]);
  assert.deepEqual((await db.query('SELECT id FROM before ORDER BY id', { fresh: true })).rows, [[1], [2]]);
  assert.deepEqual(
    (await db.query('SELECT user_id FROM events_before ORDER BY user_id', { fresh: true })).rows,
    [[1], [2]],
  );
});

test('shared remote refresh cancels only after the last waiter and discards late handles', async (t) => {
  const { iceberg } = await fixture(t);
  const newer = await iceberg.append([{ id: 3, city: 'Berlin' }]);
  const gate = Promise.withResolvers(),
    started = Promise.withResolvers();
  let attempts = 0;
  const db = new Reyden({ metadataTtlMs: 60_000 }).registerIceberg('people', async (signal) => {
    if (++attempts === 1) {
      started.resolve(signal);
      return gate.promise;
    }
    return newer;
  });
  const query = 'SELECT id FROM people ORDER BY id';
  const a = new AbortController(),
    b = new AbortController();
  const one = db.query(query, { signal: a.signal });
  const signal = await started.promise;
  const two = db.query(query, { signal: b.signal });
  await new Promise(setImmediate);
  a.abort();
  await assert.rejects(one, { name: 'AbortError' });
  assert.equal(signal.aborted, false);
  b.abort();
  await assert.rejects(two, { name: 'AbortError' });
  assert.equal(signal.aborted, true);
  assert.deepEqual((await db.query(query)).rows, [[1], [2], [3]]);
  gate.resolve(iceberg);
  await new Promise(setImmediate);
  assert.deepEqual((await db.query(query)).rows, [[1], [2], [3]]);
  assert.equal(attempts, 2);
  assert.equal(db.stats().running, 0);
});

test('a failed refresh can be retried and disallowed inputs are never loaded', async (t) => {
  const { iceberg } = await fixture(t);
  let calls = 0;
  const db = new Reyden().registerIceberg('people', async () => {
    if (++calls === 1) throw new Error('catalog unavailable');
    return iceberg;
  });
  const sql = 'SELECT id FROM people ORDER BY id';
  await assert.rejects(db.query(sql, { allowedTables: [] }));
  assert.equal(calls, 0);
  await assert.rejects(db.query(sql), /catalog unavailable/);
  assert.deepEqual((await db.query(sql)).rows, [[1], [2]]);
  assert.equal(calls, 2);
});

for (const mode of ['query', 'watch']) {
  test(
    `a failed ${mode} refresh releases stalled siblings before a fresh retry`,
    { timeout: 10000 },
    async (t) => {
      const { iceberg, delta } = await fixture(t);
      const stalled = Promise.withResolvers();
      const started = Promise.withResolvers();
      const failure = new Error('catalog offline');
      let checks = 0;
      let loads = 0;
      const db = new Reyden({ concurrency: 1 })
        .registerIceberg('people', async () => {
          if (++checks === 2) {
            await started.promise;
            throw failure;
          }
          return iceberg;
        })
        .registerDelta('events', async (signal) => {
          if (++loads !== 2) return delta;
          started.resolve(signal);
          return stalled.promise;
        });
      const watch = db.watch(dashboard, { intervalMs: 1 });
      t.after(() => {
        stalled.resolve(delta);
        return watch.return();
      });
      const run = () => (mode === 'query' ? db.query(dashboard) : watch.next().then(({ value }) => value));
      const first = await run();
      await assert.rejects(run(), (error) => error === failure);
      assert.equal((await started.promise).aborted, true);
      assert.equal(db.stats().running, 0);
      assert.deepEqual((await db.query(dashboard, { fresh: true })).rows, first.rows);
      assert.equal(loads, 3);
    },
  );
}

test('a failed join keeps a shared refresh alive for an independent reader', async (t) => {
  const { iceberg, delta } = await fixture(t);
  const failing = Promise.withResolvers();
  const started = Promise.withResolvers();
  const shared = Promise.withResolvers();
  let checks = 0;
  let loads = 0;
  const db = new Reyden()
    .registerIceberg('people', async () => (++checks === 1 ? iceberg : failing.promise))
    .registerDelta('events', async (signal) => {
      if (++loads === 1) return delta;
      started.resolve(signal);
      return shared.promise;
    });
  await db.query(dashboard);
  const join = db.query(dashboard);
  const signal = await started.promise;
  const reader = db.query('SELECT SUM(cost) FROM events');
  await new Promise(setImmediate);
  failing.reject(new Error('catalog offline'));
  await assert.rejects(join, /catalog offline/);
  assert.equal(signal.aborted, false);
  shared.resolve(delta);
  assert.deepEqual((await reader).rows, [[30n]]);
  assert.equal(loads, 2);
  assert.equal(db.stats().running, 0);
});

test('external snapshots keep SQL filtering and cache entries track the version', async () => {
  let version = 1n,
    scans = 0;
  const loader = async () => {
    const at = version;
    return {
      identity: 'orders-v1-schema',
      snapshot: { format: 'delta', version: at },
      source: {
        columns: [{ name: 'n', type: 'bigint' }],
        supportsPredicatePushdown: true,
        exactColumnPredicates: true,
        snapshotForStatement() {
          assert.fail('provider controls the scan only');
        },
        async *scan({ where }) {
          scans++;
          assert.ok(where);
          yield { rowCount: 2, vectors: [{ get: (i) => (i === 0 ? 0n : at) }] };
        },
      },
    };
  };
  const db = new Reyden().registerSnapshot('orders', loader);
  const sql = 'SELECT n FROM orders WHERE n > 0';
  assert.deepEqual((await db.query(sql)).rows, [[1n]]);
  assert.deepEqual((await db.query(sql, { fresh: true })).rows, [[1n]]);
  assert.equal(scans, 1);
  version++;
  const next = await db.query(sql);
  assert.deepEqual(next.rows, [[2n]]);
  assert.equal(next.snapshots.orders.version, version);
  assert.equal(scans, 2);
  const bad = new Reyden().registerSnapshot('orders', async () => ({ ...(await loader()), identity: '' }));
  await assert.rejects(bad.query(sql), /identity/);
});
