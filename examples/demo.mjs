// Run `npm run demo` from the repository root.

import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { createTable, s } from 'delta-typescript';
import { Reyden } from 'reyden-typescript';

const root = await mkdtemp(join(tmpdir(), 'reyden-demo-'));
try {
  const stores = join(root, 'stores');
  const orders = join(root, 'orders');
  const locations = await LocalTable.create(
    stores,
    defineSchema([required('id', 'int'), required('city', 'string')]),
  );
  await locations.append([
    { id: 1, city: 'Berlin' },
    { id: 2, city: 'Oslo' },
  ]);
  const sales = await createTable(orders, s.struct({ store_id: s.integer(), cents: s.long() }));
  const first = await sales.append([
    { store_id: 1, cents: 2500n },
    { store_id: 2, cents: 1800n },
  ]);

  const warehouse = new Reyden({ metadataTtlMs: 1000 })
    .registerIceberg('stores', stores)
    .registerDelta('orders', orders);
  const sql = `SELECT s.city, SUM(o.cents) AS revenue
    FROM orders o JOIN stores s ON o.store_id = s.id
    WHERE o.cents >= $1 GROUP BY s.city ORDER BY revenue DESC`;
  const dashboard = () => warehouse.query(sql, { parameters: [1000n] });
  const updates = warehouse.watch(sql, { parameters: [1000n], intervalMs: 100 });
  console.log('First read', (await updates.next()).value.rows);
  const burst = await Promise.all(Array.from({ length: 32 }, () => dashboard()));
  const times = burst.map((result) => result.elapsedMs).sort((a, b) => a - b);
  console.log('32 concurrent reads', { p50Ms: times[15], p95Ms: times[30], ...warehouse.stats() });
  await first.append([{ store_id: 2, cents: 1500n }]);
  const latest = (await updates.next()).value;
  await updates.return();
  console.log('After a Delta commit', latest.rows, latest.snapshots);
} finally {
  await rm(root, { recursive: true, force: true });
}
