# Reyden TypeScript — SQL and HTTP guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Query results and timing](#query-results-and-timing) · [CLI](#cli) · [Serve a local application](#serve-a-local-application) · [Handle errors](#handle-errors) · [Development](#development)

This independent TypeScript implementation takes inspiration from
[Lakehouse Real-Time](https://docs.databricks.com/aws/en/compute/sql-warehouse/real-time).
It uses `iceberg-sql` for planning and execution, `iceberg-typescript` for Iceberg
snapshots, and `delta-typescript` for Delta log versions. Reyden handles query
admission, snapshot selection, scan caching, live results, and statement delivery.

## Query results and timing

Use the `db` and `sql` from the [table query](README.md#query-your-tables) for the examples below.

Run `npm pack` in this directory and install the resulting tarball in your
application with `npm install /path/to/reyden-typescript-0.1.0.tgz`.

Each row is an array in column order. Long integers and counts use `bigint`.
Use `db.explain(sql, options)` to inspect the plan and `db.explainAnalyze(sql, options)`
to execute and profile it. For incremental consumption, iterate over
`db.stream(sql, options)`. A `break` closes the stream and releases its slot.

Reyden copies SQL parameters when you call a query, planning, stream or
watch method. You can reuse a parameter array for the next request. A watch
keeps its original filters across table updates and retries. Start a new
watch to follow a different set of parameters.

`elapsedMs` includes the wait for a concurrency slot. Subtract `queueMs`
to estimate the time spent after admission. For repeat measurements, keep
the SQL and parameters fixed and compare `snapshots` to check that both
runs read the same table versions.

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

### Recover from a temporary outage

By default a watch reports the first error to the caller. Set `retry` to keep
the same iterator open through selected failures. For example, a catalog
loader can identify a temporary outage with its own error class.

```ts
class CatalogUnavailable extends Error {}

const updates = db.watch(sql, {
  parameters: [1000n],
  intervalMs: 500,
  retry: {
    maxRetries: 3,
    delayMs: 1000,
    shouldRetry: (error) => error instanceof CatalogUnavailable,
  },
});
for await (const result of updates) console.log(result.snapshots, result.rows);
```

Each retry gets a fresh timeout and reads the latest live inputs. Reyden
compares them with the last result delivered to the caller, so a failed scan
can retry the same version. A successful check resets the budget, including
when the inputs stay unchanged. The synchronous `shouldRetry(error, retry)`
callback receives a one-based retry number. The first read follows the same
policy. The final error reaches the caller when the budget runs out.

The delay defaults to `intervalMs` and leaves the warehouse slot available
to other queries. Both `return()` and an abort signal interrupt the wait.

### Refresh totals after a Delta append

Use `incremental: true` to carry forward the previous totals and read newly
appended Parquet files on the next watch update.

```ts
const totals = db.watch(
  'SELECT store_id, SUM(cents) AS sales, COUNT(*) AS orders FROM orders GROUP BY store_id ORDER BY store_id',
  { incremental: true, intervalMs: 500 },
);
for await (const { rows, snapshots } of totals) console.log(snapshots, rows);
```

The first read runs the full query. One live Delta table can supply up to
eight integer sums and counts, including `COUNT(column)`. Use simple column
names, with an optional leading group key and optional ordering by that key.
The watch retains a private copy of up to 10,000 result rows. Scan limits
cover the entire logical input, including rows represented by earlier totals.

Reyden compares the table metadata, protocol, schema and complete ordered list
of prior file actions before reading an appended suffix. Deletes, rewrites,
schema changes, `db.clearCache()` and other query shapes use the full query
path. The default watch behavior continues to run the original SQL on every
change.

### Choose freshness

For live Delta tables, Reyden checks the active files as well as the table
ID and version. After restoring a backup, a fresh read picks up a different
file set even if both histories reached the same version. Watches publish
the new rows and shared dashboards start using them. Earlier statement IDs
keep their original pages. Keep each data file immutable at its recorded path.
For a custom loader with its own versioning scheme, use
[`registerSnapshot`](#serve-an-indexed-view) and include that revision in the identity.

- Register a path or file URL to follow the latest commits. By default each
  statement checks metadata. Concurrent readers share an in-flight check.
- Set `metadataTtlMs` to reuse metadata briefly. The clock starts when
  the metadata read begins, so the time spent reading counts toward the TTL.
- After a write completes, use `await db.query(sql, { fresh: true })`.
  Each live table gets a check that starts after the request. If a check is
  already running, fresh readers share the next one. Each watch poll uses
  the same rule. The tables in a join advance independently.
- To reproduce a result, register the recorded snapshot IDs under new names.
  Each table supplies its own snapshot. Retain the referenced files and metadata
  for the lifetime of historical reads.
- Pass an open Iceberg table or Delta table handle to read its fixed view,
  including a handle that your application opened with a catalog or cloud storage.

```ts
db.registerIceberg('stores_then', '/lake/stores', { snapshotId: 1234567890123456789n })
  .registerDelta('orders_then', '/lake/orders', { version: 7n });
```

For repeated SQL, Reyden can check live tables in parallel before planning.
It remembers a digest of the SQL and the table names from a successful plan.
Each request still applies its own grants, parameters and freshness settings.
Registering a table or calling `db.clearCache()` clears these hints.

### Follow a live catalog

Register a REST catalog and identifier to follow new commits in queries and watches.
The warehouse checks just the tables a statement uses. Passing a loader lets your
application choose the catalog, storage and credentials for each refresh.

```ts
db.registerIcebergCatalog('stores', catalog, { namespace: ['retail'], name: 'stores' });
db.registerDelta('orders', async (signal) => {
  signal.throwIfAborted();
  return orders.latest();
});
```

Readers can share a refresh. A loader receives a shared abort signal when the last
reader leaves. Pass that signal to remote I/O. Supply a snapshot ID or Delta version
to keep the first resolved view for historical reads.

### Read Iceberg and Delta tables from Hive

Pass a trusted Hive Metastore client or an embedded metastore server to
`registerHive`. The warehouse resolves each table lazily. This example joins
an Iceberg dimension with a Delta fact table.

```ts
import { MetastoreClient } from 'hive-metastore/client';
import { Reyden } from 'reyden-typescript';

const hive = new MetastoreClient({ host: '127.0.0.1', port: 9083 });
try {
  const db = new Reyden({ metadataTtlMs: 1000 })
    .registerHive('stores', hive, { database: 'sales', table: 'stores' })
    .registerHive('orders', hive, { database: 'sales', table: 'orders' });
  const result = await db.query(
    'SELECT city, SUM(cents) FROM orders JOIN stores ON store_id = stores.id GROUP BY city',
  );
  console.log(result.rows, result.snapshots);
} finally {
  hive.close();
}
```

Reyden requests just the name, storage location and parameters through
`get_table_objects_by_name_req`. Concurrent lookups with the same client and
database share a request. A repeated join can refresh both tables together.
Use `{ fresh: true }` to recheck publication immediately.

Set `table_type` or `spark.sql.sources.provider` to `iceberg` or `delta`.
Iceberg reads the exact file in `metadata_location` and reuses that immutable
local metadata until the pointer changes. Delta follows the log at
`sd.location`. Use absolute paths or Hadoop's literal `file:/` locations for
local tables. For object stores, pass `openIceberg(metadataLocation, signal)`
or `openDelta(location, signal)` alongside `database` and `table`. Return a
handle for the given location. The callbacks run on each refresh so the host
can renew storage credentials.

### Serve an indexed view

An application can supply a read-only view from an Optima session with learned indexes.

```ts
db.registerSnapshot('orders', signal => optima.snapshotProvider('orders', signal));
```

A trusted loader returns a snapshot, a scan provider and an identity that covers the table,
schema and visible data. Keep the view immutable for the duration of each scan. Reyden keys
the cache by identity and version and checks predicates after the provider selects files.

### Serve an Enzyme materialized view

Install the local `enzyme-typescript` archive alongside Reyden. Enzyme maintains
the SQL result and Reyden uses each published version for cache invalidation.

```ts
import { Enzyme } from 'enzyme-typescript';
import { Reyden } from 'reyden-typescript';

const engine = new Enzyme({ checkpoint: './views.sqlite' }).registerDelta('orders', './orders');
try {
  const sales = engine.view('sales', 'SELECT city, SUM(cents) AS total FROM orders GROUP BY city');
  const db = new Reyden().registerSnapshot('sales', signal => sales.snapshotProvider(signal));
  const result = await db.query('SELECT * FROM sales ORDER BY total DESC');
  console.log(result.rows, result.snapshots.sales);
} finally {
  engine.close();
}
```

Each snapshot carries `format: 'enzyme'` and the committed bigint version.
Use `db.watch()` to follow new versions. Keep the engine open for the lifetime of
the watch. The same view can also feed Lakeflow through its own consumer cursor.

### Read a catalog snapshot

For a catalog-managed Iceberg table, use the committed metadata location
returned by your catalog. This selects one fixed table view. With a local
file path or file URL, the CLI can join it directly to a Delta table.

```sh
reyden query --iceberg-metadata stores="$STORES_METADATA" --delta orders=/lake/orders \
  --sql 'SELECT city, SUM(cents) FROM orders JOIN stores ON store_id = id GROUP BY city'
```

Use `--version stores=1234567890123456789` to select an earlier snapshot
listed in that file. An open table also selects a fixed view in your application.

```ts
import { IcebergTable } from 'iceberg-typescript/table';

const stores = await IcebergTable.fromMetadata(metadataLocation);
db.registerIceberg('stores_at_commit', stores);
```

### Tune a warehouse

| Option | Default | Effect |
| --- | ---: | --- |
| `concurrency` | 8 | Active statements and streams |
| `maxQueued` | 256 | FIFO waiting slots, then `WarehouseBusyError` |
| `timeoutMs` | 60,000 | Cooperative deadline including queue time, adjustable per call |
| `metadataTtlMs` | 0 | Milliseconds to reuse a live table view |
| `cacheBytes` | 16 MiB | Estimated total for completed scans and copies in progress, 0 for direct reads |
| `cacheEntryBytes` | 512 KiB | Maximum estimated size of one cached scan, within `cacheBytes` |
| `limits` | Restricted SQL defaults | Includes 10,000 result rows, 1,000,000 scanned rows, and 64 MiB working memory per query |

The cache stores complete projected scans of primitive boolean, integer,
floating-point and string columns up to the entry limit. Keys include the
table generation, projection, and pushed filters. New commits get a fresh
generation. After an exact miss, Reyden checks up to eight completed scans
of the same generation with the same pushed filter. If one contains all
requested columns with matching names and types, Reyden reuses its vectors
in the requested order. For example, a cached scan of `store_id, cents`
can serve `SELECT SUM(cents) FROM orders` using the same vectors.
Every column in a cache hit comes from a single scan.

Concurrent queries can share a matching scan as soon as it
completes. If the first scan fails or stops early, waiting queries can share one
replacement scan before reading independently. The original query still reports
its own error. Each reader keeps its own deadline. Streams use completed entries
and read independently on a miss, so other readers can finish while a consumer
pauses. Larger scans, runtime filters, and complex types stream through the
format adapters. By default SQL expressions run on every query.

`db.clearCache()` releases cached scans and lets pending readers continue
independently. `db.stats()` reports queue depth, cache hits, misses and evictions.
A reader that reuses a completed scan counts as a hit.

For batches of at least 32 rows, the cache uses typed arrays. Each integer
column uses the smallest signed width that fits the batch, 1, 2 or 4 bytes
per row. Bigints can also use 8 bytes and always replay as JavaScript
`bigint` values. Doubles use 8 bytes per row. Numeric columns add a bitmap
only when the batch contains nulls in that column. Booleans use two bits
per row, including a code for null. Each string column uses one byte per
row for up to 255 distinct non-null labels in a batch, two bytes through
65,535 labels, and four bytes beyond that. Adjacent batches can share
strings that have the same dictionary code and value in the same column.
The estimate includes batch and vector overhead. The cache stores a scan only
when every value fits exactly and each dictionary fits the budget. Other
scans continue directly from the source.

Use `db.stats().cache` to size the cache. `bytes` covers completed entries,
`pendingBytes` covers copies in progress, and `peakBytes` records the largest
combined estimate since startup. SQL working memory, active readers and HTTP
responses have separate lifetimes. Raising `cacheEntryBytes` can help repeated
wide scans. Check evictions as well as latency when tuning it.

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
Use `--timeout-ms`, `--cache-bytes`, `--cache-entry-bytes` and `--metadata-ttl-ms`
for the corresponding warehouse settings. The `serve` command also accepts `--concurrency` and
`--max-queued`. Numeric flags take whole numbers in base 10.

## Serve a local application

The server implements the inline JSON subset of
[Statement Execution v2](https://docs.databricks.com/api/statement-execution/v2/statement-execution).
The CLI binds to loopback. The default endpoint serves a trusted local
application. Enable bearer authentication for shared access. For application integration, import `createReydenServer` from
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
Follow `next_chunk_internal_link` for later chunks. Set `row_limit` or
`byte_limit` to trim results after execution. Both take positive integers.
Reyden counts the UTF-8 bytes of each compact JSON row array and returns
whole rows up to the first limit reached. Check `manifest.truncated` to see
whether the response contains a prefix. Use SQL `LIMIT` to reduce execution
work. SQL errors return `FAILED` with `status.error`.

After a write, include `Cache-Control: no-cache` on the statement POST to
request a fresh metadata check for every live table. Polling and chunk reads
keep the snapshots captured by the original statement.

A client disconnect during the initial wait cancels the statement. Once
the server sends the statement ID, the query can continue asynchronously.
Use the cancel endpoint to stop it. Read `GET /metrics` at the server root
for warehouse statistics.

To reduce polling traffic, send `Prefer: wait=30` on the status GET. Reyden
waits up to 30 seconds for completion, then returns the current state. This
optional [HTTP preference](https://www.rfc-editor.org/rfc/rfc7240.html#section-4.3)
accepts whole seconds and caps the wait at 50 seconds. Closing a status request
leaves the statement available to other readers. A plain GET returns immediately.

The local API accepts `INLINE` and `JSON_ARRAY`. Named values use strings or
nulls and support STRING, BOOLEAN, INT, INTEGER, BIGINT, DOUBLE, DATE, TIMESTAMP,
and DECIMAL(p,s). Decimal precision ranges from 1 to 38 and scale from 0 to
the precision. Decimal columns include `type_precision` and `type_scale` in
the result schema. Time values use `HH:mm:ss` with fractional seconds when
present. Binary values use base64.

### Share a warehouse

For one service identity, set `REYDEN_TOKEN` through your secret manager
and pass its environment variable name to the CLI.

```sh
reyden serve --delta orders=/lake/orders --token-env REYDEN_TOKEN
```

The CLI reads the token at startup. Clients send it in the
`Authorization: Bearer <token>` header with each request. Use a trusted
HTTPS proxy for traffic beyond loopback. In an application, the equivalent
server option is `authenticate: bearerToken(token)` from `reyden-typescript/http`.

For multiple users, connect your identity provider to `authenticate`.
Return a stable subject and the table names this user may query. Return
`null` for an invalid token. This example assumes your application supplies
`verifyAccessToken` and checks issuer, audience, signature and expiry.

```ts
import { createReydenServer } from 'reyden-typescript/http';

const server = createReydenServer(db, {
  async authenticate(token, signal) {
    const user = await verifyAccessToken(token, { signal });
    if (!user) return null;
    return {
      subject: user.id,
      tables: ['orders', 'stores'],
      monitor: user.canMonitor,
    };
  },
  maxActivePerUser: 4,
});
server.listen(8080, '127.0.0.1');
```

Reyden registers the granted tables with the SQL planner. Names match
case-insensitively. Use `tables: '*'` for all registrations or `tables: []`
for queries over constants. These grants apply to entire tables. Embedded
callers can scope each read using `allowedTables`.

Polling, paging and cancellation require the original subject and the same
table grants. Renewed tokens with equivalent grants keep access. Metrics
require `monitor: true`. The single-service helper grants both query and
monitoring access. Authentication runs before SQL admission, with a default
`authTimeoutMs` of 5,000. The callback receives a signal for timeouts and
client disconnects.

### Reuse a dashboard result

For a deterministic dashboard shared by users with the same table grants,
list the exact SQL template in `sharedDashboards`. Choose queries whose
answers depend only on the selected table snapshots and parameter values.
Keep time-dependent and user-specific expressions on the default execution path.

```ts
const sales = 'SELECT store_id, SUM(cents) FROM orders WHERE cents >= :min GROUP BY store_id';
const server = createReydenServer(db, {
  authenticate,
  sharedDashboards: [sales],
});
```

Every submission goes through admission, planning and snapshot selection.
A retained success can serve another request with the same template,
typed parameter bindings, limits, table grants and snapshot identities.
When matching requests arrive together, one executes the query while
the others wait within their own deadlines. If it fails or is canceled,
the waiting requests share one more attempt, then run independently.
Only successful results are shared.
The new statement gets its own ID, page links, lifetime and byte charge.
Changes to either side of a join select a new result when observed.
`Cache-Control: no-cache` requests a fresh calculation. `db.clearCache()`
starts a new generation while earlier statements remain available for paging.

### Size statement storage

Each request can carry up to 1 MiB. Reyden encodes rows as the SQL engine
produces them, within the query deadline. A client limit trims the returned
rows while the full query stays subject to SQL limits. Server byte limits
include the encoded chunks and manifest. Exceeding a server budget reports
`RESOURCE_EXHAUSTED`.

| Server option | Default | Purpose |
| --- | ---: | --- |
| `warehouseId` | `local` | Warehouse in the statement URL |
| `chunkRows` | 1,000 | Rows per result chunk |
| `maxStatements` | 128 | Active and retained statements |
| `maxActivePerUser` | `maxStatements` | Queued and executing statements per subject |
| `retentionMs` | 300,000 | Lifetime after completion |
| `maxInlineBytes` | 16 MiB | Encoded result per statement |
| `maxResultBytes` | 64 MiB | Encoded results in progress and retained for polling |

The server evicts completed statements in completion order to make room.
Before evicting pages, the server checks the space available after reclaiming
all retained results. If active queries still leave too little room for a
reservation, the server declines it and keeps the pages intact.
`GET /metrics` includes a `statements` object with active, waiting request and retained counts,
retained `bytes`, `pendingBytes`, combined `peakBytes`, and eviction, expiry
and rejection counts. The `reused` counter records dashboard result hits.
The JavaScript heap, SQL working memory, scan cache
and network buffers have separate accounting.

## Handle errors

Import `WarehouseBusyError` from
`reyden-typescript/errors`. Catch `WarehouseBusyError` for a full queue and use `getSqlErrorCode` for query failures.

Import `isSqlError` from `reyden-typescript` or `reyden-typescript/errors`.
`isSqlError(error, 'TABLE_NOT_FOUND')` narrows `error.sqlCode` to
`'TABLE_NOT_FOUND'`. Pass several values to match any of them, or just `error`
to match the class.

## Development

Run `npm test` for the build, TypeScript consumer checks, table integration
tests, HTTP tests and CLI checks. Run `npm run format:check` to verify formatting.

### Check interoperability

The optional [interoperability check](benchmarks/interop.py) creates
temporary tables with PyIceberg and delta-rs. It compares CLI rows and
snapshot IDs against the selected versions and DuckDB results over Arrow.
The 18 comparisons cover three snapshots of each table through appends
and deletes, including partitioned Delta data, outer joins, nulls, Unicode
strings and integers above JavaScript’s safe integer range.

Run locally from a source checkout with a Python virtual environment active.
The check uses Python 3.12, PyIceberg 0.12, delta-rs 1.7, PyArrow 27 and
DuckDB 2.0 in the verified setup.

```sh
python -m pip install 'pyiceberg[sql-sqlite,pyarrow]' deltalake duckdb
npm run build
python benchmarks/interop.py
```

### Benchmark repeated scans

After `npm run build`, run `node benchmarks/scans.mjs` to group 32,768 Delta
orders by store. The benchmark checks the totals on the first query and
15 repeats against the same snapshot. It reports the first query separately
from the repeats, along with scan hits and estimated bytes. Pass a row count
to change the projection size, for example `node benchmarks/scans.mjs 4096`.
Run `node benchmarks/scans.mjs --labels` to group the same orders by a
string region and a boolean flag. Both workloads produce 64 groups at the
default row count.

Run `node benchmarks/scans.mjs 131072` to exercise compact integer storage.
The 64 store IDs fit in one byte each and the amounts fit in two. Check
for one miss and 15 hits within the default 512 KiB entry limit.

Run `node benchmarks/scans.mjs 131072 --subsets` to alternate between total sales,
order counts by store, and the original grouped query. This workload uses a
512 KiB total cache. One complete scan fits and can serve all 15 repeats.
Use `node benchmarks/scans.mjs 131072 --subsets --labels` for region and flag.
The 32 region names repeat in the same order in each batch. Check that
the grouped query and both narrower projections share one cache entry.

### Benchmark a live dashboard

Run the [local benchmark](benchmarks/dashboards.mjs) from a source checkout.
Compare the default per-entry limit with 1.5 MiB under the same 2 MiB cache budget.

```sh
npm run bench:dashboards
npm run bench:dashboards -- 1572864
```

Six bursts of 32 queries join Iceberg stores with Delta orders while both
tables receive appends. The benchmark checks each result against the recorded
pair of snapshots, follows commits with a watch, and verifies cancellation,
cache usage and recovery after a SQL memory limit. It reports query latency
including queue time, queue time alone, and the latency of a fresh query
submitted after each pair of writes. Compare repeated runs on the same
machine. The benchmark removes its temporary tables on exit.

### Exercise shared HTTP access

Run `npm run bench:http` to simulate 128 authenticated clients over loopback.
Across eight rounds, each client submits a parameterized join over 65,536
orders, reads both result chunks and checks the totals against a separate
calculation. Every eighth client requests asynchronous execution. The report
includes throughput, per-round duration, latency for the cold burst and
the seven warm bursts, queue state and peak encoded bytes. Run
`npm run bench:http -- --share` to enable dashboard reuse for the benchmark
query. Compare with `npm run bench:http -- --poll` for a client that checks
unfinished statements every 10 ms.
For a bounded heap run, build first and run
`node --max-old-space-size=256 benchmarks/http.mjs`.

Run `npm run bench:http -- --share --burst` to have all 128 clients request
the same store range, changing the range each round. The benchmark checks
that eight executions serve 1,024 requests and verifies every page.

Run `npm run bench:statements` to measure admission, dashboard reuse and
eviction in isolation. It fills 128, 1,024 and 8,192 statement slots and
reports the median time for 1,024 cache hits across seven rounds at each
capacity. These timings exclude SQL execution and HTTP traffic.

### Measure cache reuse

The cache suite counts physical scans when several readers request the same
projection. It checks a 128K-row dashboard, late integer widening and
cancellation of a waiting reader.

```sh
npm run build
node --test test/cache.test.mjs
```

[Apache License 2.0](LICENSE)
