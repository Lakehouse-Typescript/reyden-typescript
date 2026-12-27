# reyden-typescript

Run read-only SQL against Apache Iceberg and Delta Lake in one Node.js process.
Join the two formats, watch committed changes, or serve dashboard queries over HTTP.
The tables stay in their original locations.

This independent TypeScript implementation takes inspiration from
[Lakehouse Real-Time](https://docs.databricks.com/aws/en/compute/sql-warehouse/real-time).
It uses `iceberg-sql` for planning and execution, `iceberg-typescript` for Iceberg
snapshots, and `delta-typescript` for Delta log versions. Reyden handles query
admission, snapshot selection, scan caching, live results, and statement delivery.

## Try a live dashboard

Use Node.js 22.15 or later. From the project directory, run

```sh
npm ci
npm run demo
```

The [demo](examples/demo.mjs) creates temporary Iceberg stores and Delta
orders, ranks cities by revenue, and sends 32 concurrent reads. It reports
latency and cache use for your machine. After a new order, Oslo moves from
1,800 to 3,300 cents and takes the lead. The demo cleans up its tables on exit.

## Query your tables

Run `npm pack` in this directory and install the resulting tarball in your
application with `npm install /path/to/reyden-typescript-0.1.0.tgz`.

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

Each row is an array in column order. Long integers and counts use `bigint`.
Use `db.explain(sql, options)` to inspect the plan and `db.explainAnalyze(sql, options)`
to execute and profile it. For incremental consumption, iterate over
`db.stream(sql, options)`. A `break` closes the stream and releases its slot.

### Follow commits

```ts
for await (const update of db.watch(sql, { parameters: [1000n], intervalMs: 500 })) {
  console.log(update.snapshots, update.rows);
}
```

The first result arrives immediately. Each subsequent poll checks only the
referenced live tables, then runs the query if their metadata changed. Several
commits between polls lead to one update with the latest observed snapshots.
Polling pauses while you consume a result. A query over fixed versions yields
once. Each poll and its query share one warehouse slot and one `timeoutMs`
deadline. Pass an `AbortSignal` as `signal` to cancel a pending read or poll.

When using an iterator directly, `await updates.return()` closes a watch or
stream even while `next()` waits. Check `done` before reading `value`.

### Choose freshness

- Register a path or file URL to follow the latest commits. By default each
  statement checks metadata. Concurrent readers share an in-flight check.
- Set `metadataTtlMs` to reuse metadata briefly. Pass `fresh: true` to
  `query` for an immediate check. Live queries check on their own interval.
- To reproduce a result, register the recorded snapshot IDs under new names.
  Each table supplies its own snapshot. Retain the referenced files and metadata
  for the lifetime of historical reads.
- Pass an open Iceberg table or Delta table handle to read its fixed view,
  including a handle that your application opened with a catalog or cloud storage.

```ts
db.registerIceberg('stores_then', '/lake/stores', { snapshotId: 1234567890123456789n })
  .registerDelta('orders_then', '/lake/orders', { version: 7n });
```

### Tune a warehouse

| Option | Default | Effect |
| --- | ---: | --- |
| `concurrency` | 8 | Active statements and streams |
| `maxQueued` | 256 | FIFO waiting slots, then `WarehouseBusyError` |
| `timeoutMs` | 60,000 | Cooperative deadline including queue time, adjustable per call |
| `metadataTtlMs` | 0 | Milliseconds to reuse a live table view |
| `cacheBytes` | 16 MiB | Estimated retained scan bytes, 0 for direct reads |
| `limits` | Restricted SQL defaults | Includes 10,000 result rows, 1,000,000 scanned rows, and 64 MiB working memory per query |

The cache stores complete projected scans of primitive boolean, integer,
floating-point and string columns up to 512 KiB per entry. Keys include the
table generation, projection, and pushed filters. New commits get a fresh
generation. Concurrent queries can share a matching scan as soon as it
completes. If the first scan fails or stops early, waiting queries can share one
replacement scan before reading independently. The original query still reports
its own error. Each reader keeps its own deadline. Streams use completed entries
and read independently on a miss, so other readers can finish while a consumer
pauses. Larger scans, runtime filters, and complex types stream through the
format adapters. SQL expressions run on every query.

`db.clearCache()` releases cached scans and lets pending readers continue
independently. `db.stats()` reports queue depth, cache hits, misses and evictions.
A reader that reuses a completed scan counts as a hit.

## CLI

The installed commands are `reyden`, `reyden-ts`, and `reyden-typescript`.
From a source checkout, run `npm run build` and use `node dist/cli.js`.

```sh
reyden query --iceberg stores=/lake/stores --delta orders=/lake/orders \
  --sql 'SELECT city, SUM(cents) FROM orders JOIN stores ON store_id = id GROUP BY city'

reyden explain --delta orders=/lake/orders --version orders=7 \
  --sql 'SELECT cents FROM orders WHERE store_id = $1' --params '[42]'

reyden watch --delta orders=/lake/orders --interval-ms 500 \
  --sql 'SELECT count(*) FROM orders'
```

The CLI prints JSON, one result per line. Exact integers use decimal strings
for JavaScript bigints. Use a string and an explicit SQL cast to pass large
integers in `--params`. Table names in `--version` match case-insensitively.

Add `--analyze` to `explain` to run the query and report timing and row counts.
Use `--timeout-ms`, `--cache-bytes`, and `--metadata-ttl-ms` for the corresponding
warehouse settings. The `serve` command also accepts `--concurrency` and
`--max-queued`. Numeric flags take whole numbers in base 10.

## Serve a local application

The server implements the inline JSON subset of
[Statement Execution v2](https://docs.databricks.com/api/statement-execution/v2/statement-execution).
The CLI binds to loopback. Use this unauthenticated endpoint in a trusted local
environment. For application integration, import `createReydenServer` from
`reyden-typescript/http` and call `createReydenServer(db).listen(8080, '127.0.0.1')`.

```sh
reyden serve --iceberg stores=/lake/stores --delta orders=/lake/orders --port 8080
```

In another terminal, run

```sh
base=http://127.0.0.1:8080/api/2.0/sql/warehouses/local/statements
curl -s "$base" -H 'Content-Type: application/json' -d '{
  "statement": "SELECT SUM(cents) AS revenue FROM orders WHERE store_id = :id",
  "parameters": [{"name": "id", "type": "INT", "value": "42"}],
  "format": "JSON_ARRAY",
  "wait_timeout": "10s"
}'
```

| Request relative to the statement URL | Purpose |
| --- | --- |
| `POST` | Submit SQL, with `wait_timeout` set to `0s` for asynchronous use |
| `GET /{statement_id}` | Poll status and read the manifest and first chunk |
| `GET /{statement_id}/result/chunks/{index}` | Read another chunk using its zero-based index |
| `POST /{statement_id}/cancel` | Request cancellation |

Each successful result includes `result.data_array` with string or null cells.
Follow `next_chunk_internal_link` for later chunks. Set `row_limit` to trim
the returned rows after execution and inspect `manifest.truncated`. Use SQL
`LIMIT` to reduce work during execution. SQL errors return `FAILED` with
`status.error`. Read `GET /metrics` at the server root for warehouse statistics.

The local API accepts `INLINE` and `JSON_ARRAY`. Named values use strings or
nulls and support STRING, BOOLEAN, INT, INTEGER, BIGINT, DOUBLE, DATE, TIMESTAMP,
and DECIMAL(p,s). Decimal precision ranges from 1 to 38 and scale from 0 to
the precision. Decimal columns include `type_precision` and `type_scale` in
the result schema. Time values use `HH:mm:ss` with fractional seconds when
present. Binary values use base64.

The request budget is 1 MiB and inline chunks total up to
16 MiB per statement. By default, the server keeps up to 128 statements for
five minutes with a 64 MiB result budget. Configure `warehouseId`, `chunkRows`,
`maxStatements`, and `retentionMs` in the server options.

## Development

Run `npm test` for the build, TypeScript consumer checks, table integration
tests, HTTP tests and CLI checks. Run `npm run format:check` to verify formatting.

[Apache License 2.0](LICENSE)
