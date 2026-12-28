# Reyden TypeScript — Live SQL dashboards for Iceberg and Delta Lake

Join Apache Iceberg and Delta Lake tables in one Node.js process. Run read-only SQL, watch for committed changes and serve concurrent dashboard queries over HTTP. Each result records the table versions it read.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/reyden-typescript/blob/main/FEATURES.md) · [SQL and HTTP guide](GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="try-a-live-dashboard"></a>

## Quick start

Run the [dashboard demo](examples/demo.mjs) from the checkout.

```sh
npm ci
npm run demo
```

The demo joins Iceberg stores with Delta orders. Berlin leads with 2,500 cents. A new Delta commit moves Oslo from 1,800 to 3,300 cents and into first place.

Look at `cache.hits` after 32 concurrent reads to see how often queries shared a scan. The demo removes its temporary tables on exit.

## Query your tables

After building, replace the paths with your Iceberg and Delta table directories.

```ts
import { Reyden } from 'reyden-typescript';

const db = new Reyden({ concurrency: 8, metadataTtlMs: 500 })
  .registerIceberg('stores', '/lake/stores')
  .registerDelta('orders', '/lake/orders');

const sql = `
  SELECT s.city, SUM(o.cents) AS revenue
  FROM orders o JOIN stores s ON o.store_id = s.id
  WHERE o.cents >= $1
  GROUP BY s.city ORDER BY revenue DESC`;

const result = await db.query(sql, { parameters: [1000n] });
console.log(result.columns, result.rows, result.snapshots);
console.log(result.elapsedMs, result.queueMs, db.stats());
```

Rows follow column order. Use `db.watch()` to follow new commits or `db.explainAnalyze()` to inspect an execution plan.

[CLI](GUIDE.md#cli) · [Serve a local application](GUIDE.md#serve-a-local-application) · [Benchmarks](GUIDE.md#benchmark-a-live-dashboard)
