import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Reyden } from 'reyden-typescript';

const sql = `SELECT s.region, SUM(o.cents) AS revenue, COUNT(*) AS orders
  FROM orders o JOIN stores s ON o.store_id = s.id
  WHERE o.store_id >= $1 AND o.store_id < $2
  GROUP BY s.region ORDER BY s.region`;
const burst = 32;
const rounds = 6;
const concurrency = 8;
const cacheBytes = 2 * 1024 * 1024;
const cacheEntryBytes = Number(process.argv[2] ?? 512 * 1024);
const root = await mkdtemp(join(tmpdir(), 'reyden-bench-'));
const stores = join(root, 'stores');
const orders = join(root, 'orders');
const warehouse = (options) =>
  new Reyden({ concurrency, cacheBytes, cacheEntryBytes, ...options })
    .registerIceberg('stores', stores)
    .registerDelta('orders', orders);

const store = (id) => ({ id, region: id % 8 });
const order = (store_id, i) => ({ store_id, cents: BigInt(100 + ((i * 13) % 7919)) });
const snapshot = (table) => table.currentSnapshot()['snapshot-id'];

// Check every row against the particular pair of commits the statement read.
// The two logs advance independently, including mid-burst.
const storeCounts = new Map();
const ordersByVersion = new Map();
function verify(result, [lo, hi]) {
  const count = storeCounts.get(result.snapshots.stores.snapshotId);
  const rows = ordersByVersion.get(result.snapshots.orders.version);
  assert.ok(count && rows, 'unrecognized snapshot');
  const groups = Array.from({ length: 8 }, (_, i) => [i, 0n, 0n]);
  for (const { store_id, cents } of rows) {
    if (store_id >= count || store_id < lo || store_id >= hi) continue;
    const group = groups[store_id % 8];
    group[1] += cents;
    group[2]++;
  }
  assert.deepEqual(
    result.rows,
    groups.filter(([, , n]) => n > 0n),
  );
}

function latency(samples) {
  samples.sort((a, b) => a - b);
  return Object.fromEntries(
    [50, 90, 95, 99].map((p) => [
      'p' + p,
      Number(samples[Math.ceil((samples.length * p) / 100) - 1].toFixed(2)),
    ]),
  );
}

async function run() {
  const dim = await LocalTable.create(
    stores,
    defineSchema([required('id', 'int'), required('region', 'int')]),
  );
  const fact = await createTable(orders, s.struct({ store_id: s.integer(), cents: s.long() }));
  let count = 64;
  let rows = Array.from({ length: 16384 }, (_, i) => order(i % count, i));
  let ice = await dim.append(Array.from({ length: count }, (_, i) => store(i)));
  let delta = await fact.append(rows);
  const record = () => {
    storeCounts.set(snapshot(ice), count);
    ordersByVersion.set(delta.version, rows);
  };
  record();

  const db = warehouse({ metadataTtlMs: 100 });
  const all = [0, count + rounds];
  const watch = db.watch(sql, { parameters: all, intervalMs: 5, signal: AbortSignal.timeout(120000) });
  const checkLatest = (result) => {
    assert.equal(result.snapshots.stores.snapshotId, snapshot(ice));
    assert.equal(result.snapshots.orders.version, delta.version);
    verify(result, all);
  };
  const times = [];
  const queues = [];
  const refreshes = [];
  let watchUpdates = 0;
  try {
    checkLatest((await watch.next()).value);
    for (let r = 0; r < rounds; r++) {
      const ranges = [[0, 4], [24, 32], [56, all[1]], all];
      const reads = Array.from({ length: burst }, (_, i) => {
        const parameters = ranges[i % ranges.length];
        return db.query(sql, { parameters, fresh: i % 5 === 0 });
      });
      const cancel = new AbortController();
      const withdrawn = db.query(sql, { parameters: all, signal: cancel.signal });
      assert.equal(db.stats().queued, burst - concurrency + 1);
      cancel.abort();
      assert.equal(db.stats().queued, burst - concurrency);

      const batch = Array.from({ length: 256 }, (_, i) => order(i % 2 ? count : r, rows.length + i));
      // Poll while both writers run. Either table can become visible first.
      const commit = async () => {
        [ice, delta] = await Promise.all([ice.append([store(count)]), delta.append(batch)]);
        count++;
        rows = rows.concat(batch);
        record();
        const started = performance.now();
        const latest = await db.query(sql, { parameters: all, fresh: true });
        refreshes.push(performance.now() - started);
        checkLatest(latest);
      };
      const [results, firstUpdate] = await Promise.all([
        Promise.all(reads),
        watch.next(),
        commit(),
        assert.rejects(withdrawn, { name: 'AbortError' }),
      ]);
      let update = firstUpdate.value;
      verify(update, all);
      watchUpdates++;
      if (
        update.snapshots.stores.snapshotId !== snapshot(ice) ||
        update.snapshots.orders.version !== delta.version
      ) {
        update = (await watch.next()).value;
        watchUpdates++;
      }
      checkLatest(update);
      results.forEach((result, i) => {
        verify(result, ranges[i % ranges.length]);
        times.push(result.elapsedMs);
        queues.push(result.queueMs);
      });
      const { running, queued, cache } = db.stats();
      assert.equal(running + queued + cache.pendingBytes, 0);
      assert.ok(cache.peakBytes <= cacheBytes);
    }
  } finally {
    await watch.return();
  }

  const constrained = warehouse({ limits: { maxWorkingMemoryBytes: 128 } });
  await assert.rejects(constrained.query(sql, { parameters: all }), { limitName: 'maxWorkingMemoryBytes' });
  assert.equal(constrained.stats().running, 0);
  assert.deepEqual((await constrained.query('select 1')).rows, [[1]]);
  console.log(
    JSON.stringify(
      {
        orders: rows.length,
        stores: count,
        burst,
        concurrency,
        queries: times.length,
        commits: rounds * 2,
        canceled: rounds,
        elapsedMs: latency(times),
        queueMs: latency(queues),
        postCommitQueryMs: latency(refreshes),
        watchUpdates,
        cacheBytes,
        cacheEntryBytes,
        ...db.stats(),
      },
      null,
      2,
    ),
  );
}

try {
  await run();
} finally {
  await rm(root, { recursive: true, force: true });
}
