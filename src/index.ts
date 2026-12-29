import { hash } from 'node:crypto';
import { deserialize, serialize } from 'node:v8';
import { setTimeout as sleep } from 'node:timers/promises';
import {
  SqlSession,
  validateSqlLimits,
  type SqlLimits,
  type QueryExecutionOptions,
  type QueryResult,
  type QueryStream,
  type SqlRow,
  type TableProviderWithCapabilities,
  type PlanStep,
  type AnalyzedPlanStep,
} from 'iceberg-sql';
import { hiveTable, HiveLookups, type HiveMetastore, type HiveTableOptions } from './hive.js';
import { ScanCache, type ScanReader } from './cache.js';
import { Scheduler, integer } from './scheduler.js';
import { aggregateWatch, type AggregateWatch } from './incremental.js';
import {
  icebergTable,
  snapshotTable,
  type TableLoader,
  type SnapshotProvider,
  deltaTable,
  type IcebergInput,
  type IcebergCatalog,
  type TableIdentifier,
  type IcebergOptions,
  type DeltaInput,
  type DeltaOptions,
  type TableBinding,
  type TableSnapshot,
} from './tables.js';

export type { HiveMetastore, HiveTableOptions } from './hive.js';
export { WarehouseBusyError } from './scheduler.js';
export {
  getSqlErrorCode,
  SqlError,
  SqlLimitError,
  date,
  decimal,
  interval,
  time,
  timestamp,
  binary,
  formatDate,
  formatDecimal,
  formatInterval,
  formatTimestamp,
} from 'iceberg-sql';
export type { SqlValue, SqlRow, SqlLimits, IcebergColumn, PlanStep, AnalyzedPlanStep } from 'iceberg-sql';
export type {
  IcebergInput,
  IcebergOptions,
  DeltaInput,
  DeltaOptions,
  TableSnapshot,
  SnapshotProvider,
  TableLoader,
  IcebergCatalog,
  IcebergHandle,
  DeltaHandle,
  TableIdentifier,
} from './tables.js';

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

type Timing = { started: number; queueMs: number };
type View = Awaited<ReturnType<TableBinding['resolve']>>;

function hasObjects(row: SqlRow) {
  return row.some((value) => value !== null && typeof value === 'object');
}

// The SQL engine can return a parameter itself in a result row. Copy nested
// values, including the visible bytes of views into much larger shared buffers.
function copyObjects(row: SqlRow): SqlRow {
  return deserialize(serialize(row));
}

function bindOptions<T extends QueryOptions>(options: T): T {
  const copy = { ...options };
  const values = copy.parameters;
  if (values === undefined) return copy;
  return { ...copy, parameters: hasObjects(values) ? copyObjects(values) : values.slice() };
}

async function resolveTables(
  tables: ReadonlyMap<string, TableBinding>,
  names: readonly string[],
  signal: AbortSignal,
  fresh = false,
) {
  if (names.length === 1) return [await tables.get(names[0]!)!.resolve(signal, fresh)];
  const group = new AbortController();
  const reader = AbortSignal.any([signal, group.signal]);
  try {
    return await Promise.all(names.map((name) => tables.get(name)!.resolve(reader, fresh)));
  } catch (error) {
    // Detach just this statement's waiters. Other readers can still finish the same refresh.
    group.abort(error);
    throw error;
  }
}

// Bound the digest input, the number of statements and the I/O per statement.
const maxHintSqlLength = 8192;
const maxHints = 64;
const maxPrefetchTables = 8;

// Let the SQL planner resolve identifiers and CTE shadowing. Its snapshot hook is
// synchronous, so a cold binding suspends planning before any scans can run.
class NeedsSnapshot {
  constructor(readonly name: string) {}
}

function deferred(name: string): TableProviderWithCapabilities {
  const load = (): never => {
    throw new NeedsSnapshot(name);
  };
  return { columns: [], snapshotForStatement: load, scan: load };
}

function closedByCaller(error: unknown, close: AbortSignal) {
  return (
    close.aborted && (error === close.reason || (error instanceof Error && error.cause === close.reason))
  );
}

// Native generators queue return() behind an outstanding next(). Interrupt
// the poll or queue wait first, so closing a quiet watch always completes.
function cancellable<T>(
  parent: AbortSignal | undefined,
  open: (signal: AbortSignal, close: AbortSignal) => AsyncGenerator<T, void, unknown>,
): AsyncGenerator<T, void, unknown> {
  const close = new AbortController();
  const signal = parent ? AbortSignal.any([parent, close.signal]) : close.signal;
  const iterator = open(signal, close.signal);
  const finish = iterator.return.bind(iterator);
  const fail = iterator.throw.bind(iterator);
  iterator.throw = (error) => {
    close.abort();
    return fail(error);
  };
  iterator.return = (value) => {
    close.abort();
    return finish(value);
  };
  return iterator;
}

export class Reyden {
  readonly #tables = new Map<string, TableBinding>();
  readonly #hive = new HiveLookups();
  #hints: Map<string, string[]> | undefined;
  readonly #scheduler: Scheduler;
  readonly #cache: ScanCache;
  #cacheEpoch = 0;
  readonly #ttl: number;
  readonly #timeout: number;
  readonly #limits: SqlLimits;

  constructor(options: WarehouseOptions = {}) {
    this.#scheduler = new Scheduler(options.concurrency ?? 8, options.maxQueued ?? 256);
    this.#cache = new ScanCache(options.cacheBytes ?? 16 * 1024 * 1024, options.cacheEntryBytes);
    this.#ttl = integer('metadataTtlMs', options.metadataTtlMs ?? 0);
    this.#timeout = integer('timeoutMs', options.timeoutMs ?? 60_000, 1, 2_147_483_647);
    validateSqlLimits(options.limits);
    this.#limits = { ...options.limits };
  }

  registerIceberg(name: string, table: IcebergInput, options: IcebergOptions = {}): this {
    return this.#add(name, icebergTable(table, options));
  }

  /** Follow catalog commits, or supply snapshotId for a repeatable historical view. */
  registerIcebergCatalog(
    name: string,
    catalog: IcebergCatalog,
    identifier: TableIdentifier,
    options: IcebergOptions = {},
  ): this {
    const table = { namespace: [...identifier.namespace], name: identifier.name };
    return this.registerIceberg(name, (signal) => catalog.loadTable(table, { signal }), options);
  }

  /** Follow the Iceberg metadata pointer or Delta table location published in Hive. */
  registerHive(name: string, metastore: HiveMetastore, options: HiveTableOptions): this {
    return this.#add(name, hiveTable(this.#hive, metastore, options));
  }

  /** Load a single read-only view from a trusted host such as Optima. */
  registerSnapshot(name: string, load: TableLoader<SnapshotProvider>): this {
    return this.#add(name, snapshotTable(load));
  }

  registerDelta(name: string, table: DeltaInput, options: DeltaOptions = {}): this {
    return this.#add(name, deltaTable(table, options));
  }

  #add(name: string, table: TableBinding): this {
    if (!name.trim() || this.#tables.has(name.toLowerCase()))
      throw new TypeError(`Empty or duplicate table name: ${name}`);
    this.#tables.set(name.toLowerCase(), table);
    this.#hints = undefined;
    return this;
  }

  clearCache(): void {
    this.#cacheEpoch++;
    this.#hints = undefined;
    this.#cache.clear();
  }

  stats() {
    return { ...this.#scheduler.stats(), cache: this.#cache.stats() };
  }

  async query(sql: string, options: QueryOptions = {}): Promise<Result> {
    options = bindOptions(options);
    return this.#run(options, (signal, timing) => this.#collect(sql, options, signal, timing, new Map()));
  }

  /** @internal Consume rows immediately, sharing cold scans under one warehouse deadline. */
  async consume<T>(
    sql: string,
    options: QueryOptions,
    read: (stream: QueryStream, signal: AbortSignal, snapshotKey: () => string) => Promise<T>,
  ) {
    options = bindOptions(options);
    return this.#run(options, async (signal) => {
      const epoch = this.#cacheEpoch;
      const views = new Map<string, View>();
      const { value, snapshots } = await this.#prepare(
        sql,
        options,
        signal,
        (session) => session.stream(sql, { ...options, signal }),
        { views },
      );
      try {
        return await read(value, signal, () =>
          JSON.stringify([epoch, Object.keys(snapshots).map((name) => [name, views.get(name)!.identity])]),
        );
      } finally {
        await value.rows.return();
      }
    });
  }

  /** Emit the first result, then refresh on changes to the referenced live tables. */
  watch(sql: string, options: WatchOptions = {}): AsyncGenerator<Result, void, unknown> {
    options = bindOptions(options);
    return cancellable(options.signal, (signal, close) => this.#watch(sql, { ...options, signal }, close));
  }

  async *#watch(
    sql: string,
    options: WatchOptions,
    close: AbortSignal,
  ): AsyncGenerator<Result, void, unknown> {
    try {
      const interval = integer('intervalMs', options.intervalMs ?? 1000, 1, 2_147_483_647);
      const { retry, ...query } = options;
      if (retry !== undefined && typeof retry?.shouldRetry !== 'function')
        throw new TypeError('Expected retry.shouldRetry to be a function');
      const maxRetries = retry === undefined ? 0 : integer('retry.maxRetries', retry.maxRetries);
      const delay = integer('retry.delayMs', retry?.delayMs ?? interval, 1, 2_147_483_647);
      const read = { ...query, fresh: true };
      const aggregate =
        options.incremental && options.parameters === undefined
          ? aggregateWatch(sql, this.#limits)
          : undefined;
      // Compare with the last delivered result. A read can fail after metadata
      // has advanced, and the retry must still scan that same snapshot.
      let published: Map<string, string> | undefined;
      let failures = 0;
      for (;;) {
        if (published || failures)
          await sleep(failures ? delay : interval, undefined, { signal: options.signal });
        const views = new Map<string, View>();
        let result: Result | undefined;
        try {
          result = await this.#run(read, async (signal, timing) => {
            const last = published;
            if (last) {
              const live = [...last.keys()];
              const tables = read.allowedTables ? this.#visibleTables(read.allowedTables) : this.#tables;
              // Let the planner report a changed grant before calling a revoked loader.
              if (live.every((name) => tables.has(name))) {
                const next = await resolveTables(tables, live, signal, true);
                if (live.every((name, i) => last.get(name) === next[i]!.identity)) return;
                for (const [i, name] of live.entries()) views.set(name, next[i]!);
              }
            }
            // Keep the watch's original bindings private across versions and retries.
            const current = read.parameters && hasObjects(read.parameters) ? bindOptions(read) : read;
            return this.#collect(sql, current, signal, timing, views, aggregate);
          });
        } catch (error) {
          if (
            options.signal?.aborted ||
            !retry ||
            failures >= maxRetries ||
            retry.shouldRetry(error, failures + 1) !== true
          )
            throw error;
          failures++;
          continue;
        }
        failures = 0;
        if (!result) continue;
        published = new Map();
        for (const name of Object.keys(result.snapshots)) {
          if (this.#tables.get(name)!.live) published.set(name, views.get(name)!.identity);
        }
        yield result;
        if (!published.size) return;
      }
    } catch (error) {
      if (!closedByCaller(error, close)) throw error;
    }
  }

  async #collect(
    sql: string,
    options: QueryOptions,
    signal: AbortSignal,
    { started, queueMs }: Timing,
    views: Map<string, View>,
    aggregate?: AggregateWatch,
  ): Promise<Result> {
    const epoch = this.#cacheEpoch;
    if (aggregate && this.#visibleTables(options.allowedTables).has(aggregate.name)) {
      const view = views.get(aggregate.name);
      const result = view && (await aggregate.refresh(view, epoch, options, signal));
      if (view && result) {
        aggregate.save(view, result, epoch);
        const snapshots: Record<string, TableSnapshot> = Object.create(null);
        snapshots[aggregate.name] = { ...view.snapshot };
        return { ...result, snapshots, queueMs, elapsedMs: performance.now() - started };
      }
    }
    const { value, snapshots } = await this.#prepare(
      sql,
      options,
      signal,
      (session) => session.query(sql, { ...options, signal }),
      { views, aggregate },
    );
    if (aggregate && snapshots[aggregate.name]) aggregate.save(views.get(aggregate.name)!, value, epoch);
    return { ...value, snapshots, queueMs, elapsedMs: performance.now() - started };
  }

  async explain(sql: string, options: QueryOptions = {}): Promise<PlanStep> {
    options = bindOptions(options);
    return this.#run(options, async (signal) => {
      const plan = await this.#prepare(sql, options, signal, (session) =>
        session.explain(sql, { ...options, signal }),
      );
      return plan.value;
    });
  }

  async explainAnalyze(sql: string, options: QueryOptions = {}): Promise<AnalyzedPlanStep> {
    options = bindOptions(options);
    return this.#run(options, async (signal) => {
      const plan = await this.#prepare(sql, options, signal, (session) =>
        session.explainAnalyze(sql, { ...options, signal }),
      );
      return plan.value;
    });
  }

  stream(sql: string, options: QueryOptions = {}): AsyncGenerator<SqlRow, void, unknown> {
    options = bindOptions(options);
    return cancellable(options.signal, (signal, close) => this.#stream(sql, { ...options, signal }, close));
  }

  async *#stream(
    sql: string,
    options: QueryOptions,
    close: AbortSignal,
  ): AsyncGenerator<SqlRow, void, unknown> {
    const { signal, check } = this.#deadline(options);
    let admitted = false;
    const release = () => {
      if (admitted) this.#scheduler.leave();
      admitted = false;
    };
    try {
      await this.#scheduler.enter(signal);
      admitted = true;
      check();
      const { value } = await this.#prepare(
        sql,
        options,
        signal,
        (session) => session.stream(sql, { ...options, signal }),
        { streaming: true },
      );
      // A paused consumer may never request another row. Close its cursor on
      // cancellation so a stalled client cannot occupy a slot indefinitely.
      const abort = () => {
        void value.rows.return().then(release, release);
      };
      check();
      signal.addEventListener('abort', abort, { once: true });
      try {
        const isolate = options.parameters && hasObjects(options.parameters);
        for await (const row of value.rows) {
          check();
          yield isolate && hasObjects(row) ? copyObjects(row) : row;
          check();
        }
        check();
      } finally {
        signal.removeEventListener('abort', abort);
      }
    } catch (error) {
      if (!closedByCaller(error, close)) throw error;
    } finally {
      release();
    }
  }

  #deadline(options: QueryOptions) {
    const started = performance.now();
    const ms = integer('timeoutMs', options.timeoutMs ?? this.#timeout, 1, 2_147_483_647);
    const timeout = AbortSignal.timeout(ms);
    const signal = options.signal ? AbortSignal.any([options.signal, timeout]) : timeout;
    // A chain of ready promises can hand off slots and deliver rows before timers run.
    function check() {
      signal.throwIfAborted();
      const elapsed = performance.now() - started;
      if (elapsed >= ms) throw new DOMException('The operation was aborted due to timeout', 'TimeoutError');
      return elapsed;
    }
    return { signal, started, check };
  }

  async #run<T>(options: QueryOptions, run: (signal: AbortSignal, timing: Timing) => Promise<T>): Promise<T> {
    const { signal, started, check } = this.#deadline(options);
    await this.#scheduler.enter(signal);
    try {
      const queueMs = check();
      const result = await run(signal, { started, queueMs });
      check();
      return result;
    } finally {
      this.#scheduler.leave();
    }
  }

  #visibleTables(grants: readonly string[] | undefined) {
    if (grants === undefined) return new Map(this.#tables);
    if (!Array.isArray(grants)) throw new TypeError('Expected an array of allowed tables');
    const tables = new Map<string, TableBinding>();
    for (const grant of grants) {
      const name = grant.toLowerCase();
      const binding = this.#tables.get(name);
      if (binding) tables.set(name, binding);
    }
    return tables;
  }

  async #prepare<T>(
    sql: string,
    options: QueryOptions,
    signal: AbortSignal,
    open: (session: SqlSession) => Promise<T>,
    {
      views = new Map<string, View>(),
      streaming = false,
      aggregate,
    }: { views?: Map<string, View>; streaming?: boolean; aggregate?: AggregateWatch | undefined } = {},
  ) {
    const reader: ScanReader | undefined = streaming ? undefined : {};
    const cache = this.#cache;
    const tables = this.#visibleTables(options.allowedTables);
    let needsRefresh = false;
    for (const [name, binding] of tables) {
      if (views.has(name)) continue;
      const cached = binding.cached(options.fresh ? 0 : this.#ttl);
      if (cached) views.set(name, cached);
      else if (binding.live) needsRefresh = true;
    }

    // A previous plan can tell us which metadata checks to start together.
    // Keep only names and a digest, and let the planner resolve all names again.
    // Capture the map so in-flight reads cannot repopulate it after a clear.
    const hints = (this.#hints ??= new Map<string, string[]>());
    const key =
      needsRefresh && sql.length <= maxHintSqlLength
        ? hash('sha256', Buffer.from(sql, 'utf16le'))
        : undefined;
    const names = key && hints.get(key);
    if (names && names.every((name) => tables.has(name))) {
      const missing = names.filter((name) => !views.has(name));
      if (missing.length) {
        const loaded = await resolveTables(tables, missing, signal, options.fresh);
        for (const [i, name] of missing.entries()) views.set(name, loaded[i]!);
      }
    }
    for (;;) {
      signal.throwIfAborted();
      const snapshots: Record<string, TableSnapshot> = Object.create(null);
      const session = new SqlSession({ access: 'restricted', limits: this.#limits });
      for (const name of tables.keys()) {
        const view = views.get(name);
        session.register(
          name,
          view
            ? {
                columns: view.source.columns,
                scan: view.source.scan,
                snapshotForStatement() {
                  snapshots[name] = { ...view.snapshot };
                  const source = cache.wrap(view.source, reader, view.generation);
                  return aggregate?.name === name ? aggregate.track(source) : source;
                },
              }
            : deferred(name),
        );
      }
      try {
        const value = await open(session);
        if (key) {
          const used = Object.keys(snapshots);
          if (used.length <= maxPrefetchTables && used.some((name) => tables.get(name)!.live)) {
            hints.delete(key);
            hints.set(key, used);
            if (hints.size > maxHints) hints.delete(hints.keys().next().value!);
          }
        }
        return { value, snapshots };
      } catch (error) {
        if (!(error instanceof NeedsSnapshot) || views.has(error.name)) throw error;
        views.set(error.name, await tables.get(error.name)!.resolve(signal, options.fresh));
      }
    }
  }
}
export { isSqlError } from './error-catalog.js';
