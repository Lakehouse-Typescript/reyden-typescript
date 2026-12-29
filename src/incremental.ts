import { isDeepStrictEqual } from 'node:util';
import { DeltaTable } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import {
  SqlLimitError,
  SqlSession,
  type QueryExecutionOptions,
  type QueryResult,
  type SqlLimits,
  type TableProviderWithCapabilities,
} from 'iceberg-sql';
import type { TableBinding } from './tables.js';

type View = Awaited<ReturnType<TableBinding['resolve']>>;
type Source = TableProviderWithCapabilities;
type Field = { kind: 'key' | 'sum' | 'count'; name: string };
type Baseline = {
  table: DeltaTable;
  location: string | undefined;
  value: QueryResult;
  epoch: number;
  scanned: number;
};

// Recognize a narrow grammar. The first read always plans and executes the original SQL.
export function aggregateWatch(sql: string, limits: SqlLimits) {
  if (sql.length > 4096 || limits.maxSqlLength !== undefined || limits.maxSqlTokens !== undefined) return;
  const text = sql.trim().toLowerCase().replace(/\s+/g, ' ');
  const query =
    /^select ([\w ,*()]+) from ([a-z_]\w*)(?: group by ([a-z_]\w*)(?: order by ([a-z_]\w*)(?: (asc|desc))?)?)? ?;?$/.exec(
      text,
    );
  if (!query) return;
  const [, projection, name, key, order, direction] = query;
  const items = projection!.split(',').map((item) => item.trim());
  const fields: Field[] = [];
  if (key) {
    if (items.shift() !== key || (order && order !== key)) return;
    fields.push({ kind: 'key', name: key });
  }
  if (!items.length || items.length > 8) return;
  for (const item of items) {
    const term = /^(sum|count)\s*\(\s*(\*|[a-z_]\w*)\s*\)(?:\s+as\s+([a-z_]\w*))?$/.exec(item);
    if (!term || (key && term[3] === key) || (term[1] === 'sum' && term[2] === '*')) return;
    fields.push({ kind: term[1] === 'sum' ? 'sum' : 'count', name: term[2]! });
  }
  if (fields.some(({ name }) => /^(null|true|false|current_date|current_timestamp)$/.test(name))) return;
  const select = fields.map(({ kind }, i) => (kind === 'key' ? 'v0' : `sum(v${i})`));
  const group = key ? ' group by v0' : '';
  const sort = order ? ' order by v0 ' + (direction ?? 'asc') : '';
  return new AggregateWatch(name!, fields, `select ${select.join(',')} from changes${group}${sort}`, limits);
}

function additions(previous: DeltaTable, next: DeltaTable, signal: AbortSignal) {
  if (
    next.version <= previous.version ||
    !isDeepStrictEqual(previous.metadata, next.metadata) ||
    !isDeepStrictEqual(previous.protocol, next.protocol) ||
    !isDeepStrictEqual(previous.schema, next.schema)
  )
    return;
  const before = previous.files();
  const after = next.files();
  if (after.length <= before.length) return;
  // Preserve the original encounter order, including intermediate integer overflow checks.
  const paths = new Set<string>();
  for (const [i, file] of after.entries()) {
    signal.throwIfAborted();
    if (file.deletionVector || paths.has(file.path)) return;
    paths.add(file.path);
    if (i < before.length ? !isDeepStrictEqual(file, before[i]) : !file.dataChange) return;
  }
  return deltaSource(next.selectFiles(after.slice(before.length).map((file) => file.path)));
}

export class AggregateWatch {
  #baseline: Baseline | undefined;
  #scanned = 0;
  constructor(
    readonly name: string,
    private readonly fields: Field[],
    private readonly sql: string,
    private readonly limits: SqlLimits,
  ) {}

  // Count the logical input, including cache hits, so an append cannot bypass the scan budget.
  track(source: Source): Source {
    const watch = this;
    this.#scanned = 0;
    return {
      ...source,
      async *scan(request) {
        for await (const batch of source.scan(request)) {
          watch.#scanned += batch.rowCount;
          yield batch;
        }
      },
    };
  }

  save(view: View, value: QueryResult, epoch: number) {
    const table = view.delta;
    this.#baseline = undefined;
    if (
      !(table instanceof DeltaTable) ||
      typeof table.selectFiles !== 'function' ||
      value.rows.length > 10000 ||
      value.columns.length !== this.fields.length
    )
      return;
    for (const { kind, name } of this.fields) {
      if (name === '*') continue;
      const column = view.source.columns.find((c) => c.name.toLowerCase() === name);
      if (
        !column ||
        (kind === 'key' && !['string', 'boolean', 'bigint', 'integer'].includes(column.type)) ||
        (kind === 'sum' && column.type !== 'integer' && column.type !== 'bigint')
      )
        return;
    }
    // Public result arrays can be mutated by consumers between calls to next().
    this.#baseline = {
      table,
      location: view.deltaLocation,
      epoch,
      scanned: this.#scanned,
      value: {
        columns: value.columns.map((column) => ({ ...column })),
        rows: value.rows.map((row) => [...row]),
      },
    };
  }

  async refresh(view: View, epoch: number, options: QueryExecutionOptions, signal: AbortSignal) {
    const previous = this.#baseline;
    const next = view.delta;
    if (
      !previous ||
      previous.scanned === 0 ||
      previous.epoch !== epoch ||
      previous.location !== view.deltaLocation ||
      !(next instanceof DeltaTable) ||
      typeof next.selectFiles !== 'function'
    )
      return;
    const added = additions(previous.table, next, signal);
    if (!added) return;
    const inputs = added.columns.filter((c) =>
      this.fields.some((f) => f.name !== '*' && f.name === c.name.toLowerCase()),
    );
    const slots = this.fields.map((field) => inputs.findIndex((c) => field.name === c.name.toLowerCase()));
    const columns = this.fields.map(({ kind }, i) => ({
      name: 'v' + i,
      type: kind === 'key' ? inputs[slots[i]!]!.type : ('bigint' as const),
    }));
    const fields = this.fields;
    const maxRows = this.limits.maxScannedRows ?? 1_000_000;
    let scanned = previous.scanned;
    const session = new SqlSession({ access: 'restricted', limits: this.limits });
    session.register('changes', {
      columns,
      async *scan(request) {
        const indices = request.columns.map((c) => columns.findIndex((column) => column.name === c.name));
        // Feed the last total for each group first. The SQL engine performs the
        // merge, preserving nulls, ordering, result limits and signed overflow.
        const rows = previous.value.rows;
        if (rows.length)
          yield {
            rowCount: rows.length,
            vectors: indices.map((i) => ({ get: (j: number) => rows[j]![i]! })),
          };
        for await (const batch of added.scan({ columns: inputs, signal: request.signal })) {
          scanned += batch.rowCount;
          if (scanned > maxRows)
            throw new SqlLimitError(
              'maxScannedRows',
              maxRows,
              scanned,
              `Table scans exceeded their row limit of ${maxRows}`,
              'Scan',
            );
          yield {
            rowCount: batch.rowCount,
            vectors: indices.map((i) => {
              const field = fields[i]!;
              const vector = batch.vectors[slots[i]!];
              if (field.kind === 'key') return vector!;
              if (field.kind === 'count') return { get: (j: number) => (vector?.get(j) === null ? 0n : 1n) };
              return {
                get(j: number) {
                  const value = vector!.get(j);
                  return typeof value === 'number' ? BigInt(value) : value;
                },
              };
            }),
          };
        }
      },
    });
    const { rows } = await session.query(this.sql, { ...options, signal });
    this.#scanned = scanned;
    return { columns: previous.value.columns, rows };
  }
}
