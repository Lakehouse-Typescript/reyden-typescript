import { deserialize, serialize } from 'node:v8';
import type { SqlLimits, QueryExecutionOptions, QueryResult, SqlRow } from 'iceberg-sql';
import type { TableSnapshot } from './tables.js';

export interface WarehouseOptions {
  readonly concurrency?: number;
  readonly maxQueued?: number;
  readonly timeoutMs?: number;
  readonly metadataTtlMs?: number;
  readonly cacheBytes?: number;
  readonly cacheEntryBytes?: number;
  readonly limits?: SqlLimits;
}

export interface QueryOptions extends QueryExecutionOptions {
  readonly timeoutMs?: number;
  readonly fresh?: boolean;
  /** Only these registered tables are visible to the SQL planner. */
  readonly allowedTables?: readonly string[];
}

export interface WatchOptions extends Omit<QueryOptions, 'fresh'> {
  readonly intervalMs?: number;
  /** Reuse totals across append-only Delta versions for eligible SUM and COUNT queries. */
  readonly incremental?: boolean;
  /** Opt in to bounded retries of the first read and subsequent polls. */
  readonly retry?: {
    readonly maxRetries: number;
    /** Defaults to the watch interval. The warehouse slot is free during this delay. */
    readonly delayMs?: number;
    /** The first retry is 1. A successful poll resets the counter. */
    readonly shouldRetry: (error: unknown, retry: number) => boolean;
  };
}

export interface Result extends QueryResult {
  readonly snapshots: Readonly<Record<string, TableSnapshot>>;
  readonly elapsedMs: number;
  readonly queueMs: number;
}

export function hasObjects(row: SqlRow) {
  return row.some((value) => value !== null && typeof value === 'object');
}

// The SQL engine can return a parameter itself in a result row. Copy nested
// values, including the visible bytes of views into much larger shared buffers.
export function copyObjects(row: SqlRow): SqlRow {
  return deserialize(serialize(row));
}

export function bindOptions<T extends QueryOptions>(options: T): T {
  const copy = { ...options };
  const values = copy.parameters;
  if (values === undefined) return copy;
  return { ...copy, parameters: hasObjects(values) ? copyObjects(values) : values.slice() };
}
