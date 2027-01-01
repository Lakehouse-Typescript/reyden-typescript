# Reyden features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

## Join Iceberg and Delta Lake

- Run a parameterized query across both formats in the [dashboard demo](examples/demo.mjs).
- Use the snapshot IDs and Delta versions in the result to [reproduce a report](GUIDE.md#choose-freshness) with the same inputs.

## Follow new commits

- [Watch a query](GUIDE.md#follow-commits) for an immediate result and updated rows when the referenced tables change.
- For sums and counts over a single Delta table, [refresh totals incrementally](GUIDE.md#refresh-totals-after-a-delta-append) as new files arrive.

## Serve dashboard queries

- [Submit SQL over HTTP](GUIDE.md#serve-a-local-application), poll a statement by ID and read the result in chunks.
- Compare [queue time and elapsed time](GUIDE.md#query-results-and-timing), then inspect cache reuse across concurrent reads with `db.stats()`.
