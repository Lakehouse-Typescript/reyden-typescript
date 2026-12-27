import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { Reyden } from 'reyden-typescript';

const rows = Number(process.argv[2] ?? 32768);
const iterations = 15;
const sql = 'SELECT store_id, sum(cents), count(*) FROM orders GROUP BY store_id ORDER BY store_id';
const root = await mkdtemp(join(tmpdir(), 'reyden-scans-'));
try {
  const table = await createTable(root, s.struct({ store_id: s.integer(), cents: s.long() }));
  const totals = Array.from({ length: 64 }, (_, id) => [id, 0n, 0n]);
  const orders = Array.from({ length: rows }, (_, i) => {
    const store_id = i % totals.length;
    const cents = BigInt(1 + ((i * 13) % 7919));
    totals[store_id][1] += cents;
    totals[store_id][2]++;
    return { store_id, cents };
  });
  const db = new Reyden().registerDelta('orders', await table.append(orders));
  const expected = totals.filter(([, , count]) => count);
  const first = await db.query(sql);
  assert.deepEqual(first.rows, expected);
  const times = [];
  for (let i = 0; i < iterations; i++) {
    const result = await db.query(sql);
    assert.deepEqual(result.rows, expected);
    times.push(result.elapsedMs);
  }
  times.sort((a, b) => a - b);
  console.log(
    JSON.stringify({
      rows,
      iterations,
      firstMs: first.elapsedMs,
      medianMs: times[Math.floor(iterations / 2)],
      totalMs: times.reduce((sum, ms) => sum + ms, 0),
      cache: db.stats().cache,
    }),
  );
} finally {
  await rm(root, { recursive: true, force: true });
}
