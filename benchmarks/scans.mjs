import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { Reyden } from 'reyden-typescript';

const args = process.argv.slice(2);
const labels = args.includes('--labels');
const rows = Number(args.find((arg) => arg !== '--labels') ?? 32768);
const iterations = 15;
const keys = labels ? 'region, active' : 'store_id';
const sql = `SELECT ${keys}, sum(cents), count(*) FROM orders GROUP BY ${keys} ORDER BY ${keys}`;
const region = (id) => 'region-' + String(Math.floor(id / 2)).padStart(2, '0');
const root = await mkdtemp(join(tmpdir(), 'reyden-scans-'));
try {
  const fields = labels ? { region: s.string(), active: s.boolean() } : { store_id: s.integer() };
  const table = await createTable(root, s.struct({ ...fields, cents: s.long() }));
  const totals = Array.from({ length: 64 }, (_, id) => [id, 0n, 0n]);
  const orders = Array.from({ length: rows }, (_, i) => {
    const store_id = i % totals.length;
    const cents = BigInt(1 + ((i * 13) % 7919));
    totals[store_id][1] += cents;
    totals[store_id][2]++;
    if (labels) return { region: region(store_id), active: store_id % 2 === 1, cents };
    return { store_id, cents };
  });
  const db = new Reyden().registerDelta('orders', await table.append(orders));
  const expected = totals
    .filter(([, , count]) => count)
    .map(([id, cents, count]) => (labels ? [region(id), id % 2 === 1, cents, count] : [id, cents, count]));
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
      keys,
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
