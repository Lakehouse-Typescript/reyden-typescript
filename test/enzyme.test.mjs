import { test } from 'node:test';
import assert from 'node:assert/strict';
import { memorySource } from 'iceberg-sql';
import { Reyden } from 'reyden-typescript';

test('watch a materialized view and invalidate the cache on a new version', async (t) => {
  let version = 1n;
  const warehouse = new Reyden().registerSnapshot('sales', async (signal) => {
    signal.throwIfAborted();
    return {
      identity: 'sales',
      snapshot: { format: 'enzyme', version },
      source: memorySource([{ name: 'amount', type: 'bigint' }], [[version * 100n]]),
    };
  });
  const feed = warehouse.watch('SELECT amount FROM sales', { intervalMs: 1, signal: AbortSignal.timeout(5000) });
  t.after(() => feed.return());
  assert.deepEqual((await feed.next()).value.rows, [[100n]]);
  version = 2n;
  const result = (await feed.next()).value;
  assert.deepEqual(result.snapshots.sales, { format: 'enzyme', version });
  assert.deepEqual(result.rows, [[200n]]);
  version = -1n;
  await assert.rejects(warehouse.query('SELECT * FROM sales', { fresh: true }), /version/);
});
