# Reyden TypeScript - Build live SQL dashboards for Iceberg and Delta Lake

Join Apache Iceberg and Delta Lake tables in a live SQL dashboard. Reyden runs in a single Node.js process and reports which table versions each query read. Use read-only SQL from TypeScript or over HTTP.

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/reyden-typescript/blob/main/FEATURES.md) · [SQL and HTTP guide](GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="try-a-live-dashboard"></a>

## Quick start

Run the [dashboard demo](examples/demo.mjs) from the repository root. It joins store locations in Iceberg with orders in Delta Lake.

```sh
npm ci
npm run demo
```

Berlin starts in the lead. A new order worth 1,500 cents puts Oslo ahead.

| City | First read | After the Delta commit |
| --- | ---: | ---: |
| Berlin | 2,500 cents | 2,500 cents |
| Oslo | 1,800 cents | 3,300 cents |

After 32 concurrent reads, `cache.hits` shows how often queries reused cached data. The demo removes its temporary tables on exit.

## Query your tables

Replace the paths below with your table directories. The query joins `orders.store_id` to `stores.id` and totals orders worth at least 1,000 cents by city.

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

Each row follows the order of `result.columns`. Check `result.snapshots` for the versions behind the report. Use `db.watch()` to follow new commits or `db.explainAnalyze()` to inspect the query plan.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `reyden`.

Use `explain` with the same `--iceberg` and `--delta` table names as your query to see how the join runs. The [sales dashboard](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/lakehouse-engines.md) follows the results through a rename and compaction.

[CLI](GUIDE.md#cli) · [Serve a local application](GUIDE.md#serve-a-local-application) · [Benchmarks](GUIDE.md#benchmark-a-live-dashboard)

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `reyden`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `reyden` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/reyden" --version
```
