import { setTimeout as sleep } from 'node:timers/promises';
import {
  SqlSession,
  validateSqlLimits,
  type SqlLimits,
  type QueryExecutionOptions,
  type QueryResult,
  type SqlRow,
  type TableProviderWithCapabilities,
  type PlanStep,
  type AnalyzedPlanStep,
} from 'iceberg-sql';
import { ScanCache } from './cache.js';
import { Scheduler, integer } from './scheduler.js';
import {
  icebergTable,
  deltaTable,
  type IcebergInput,
  type IcebergOptions,
  type DeltaInput,
  type DeltaOptions,
  type TableBinding,
  type TableSnapshot,
} from './tables.js';

export { WarehouseBusyError } from './scheduler.js';
export {
  getSqlErrorCode,
  SqlError,
  SqlLimitError,
  date,
  decimal,
  timestamp,
  binary,
  formatDate,
  formatDecimal,
  formatTimestamp,
} from 'iceberg-sql';
export type { SqlValue, SqlRow, SqlLimits, IcebergColumn, PlanStep, AnalyzedPlanStep } from 'iceberg-sql';
export type { IcebergInput, IcebergOptions, DeltaInput, DeltaOptions, TableSnapshot } from './tables.js';

export interface WarehouseOptions {
  readonly concurrency?: number;
  readonly maxQueued?: number;
  readonly timeoutMs?: number;
  readonly metadataTtlMs?: number;
  readonly cacheBytes?: number;
  readonly limits?: SqlLimits;
}

export interface QueryOptions extends QueryExecutionOptions {
  readonly timeoutMs?: number;
  readonly fresh?: boolean;
}

export interface WatchOptions extends Omit<QueryOptions, 'fresh'> {
  readonly intervalMs?: number;
}

export interface Result extends QueryResult {
  readonly snapshots: Readonly<Record<string, TableSnapshot>>;
  readonly elapsedMs: number;
  readonly queueMs: number;
}

type View = Awaited<ReturnType<TableBinding['resolve']>>;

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

export class Reyden {
  readonly #tables = new Map<string, TableBinding>();
  readonly #scheduler: Scheduler;
  readonly #cache: ScanCache;
  readonly #ttl: number;
  readonly #timeout: number;
  readonly #limits: SqlLimits;

  constructor(options: WarehouseOptions = {}) {
    this.#scheduler = new Scheduler(options.concurrency ?? 8, options.maxQueued ?? 256);
    this.#cache = new ScanCache(options.cacheBytes ?? 16 * 1024 * 1024);
    this.#ttl = integer('metadataTtlMs', options.metadataTtlMs ?? 0);
    this.#timeout = integer('timeoutMs', options.timeoutMs ?? 60_000, 1, 2_147_483_647);
    validateSqlLimits(options.limits);
    this.#limits = { ...options.limits };
  }

  registerIceberg(name: string, table: IcebergInput, options: IcebergOptions = {}): this {
    return this.#add(name, icebergTable(table, options, this.#cache));
  }

  registerDelta(name: string, table: DeltaInput, options: DeltaOptions = {}): this {
    return this.#add(name, deltaTable(table, options, this.#cache));
  }

  #add(name: string, table: TableBinding): this {
    if (!name.trim() || this.#tables.has(name.toLowerCase()))
      throw new TypeError(`Empty or duplicate table name: ${name}`);
    this.#tables.set(name.toLowerCase(), table);
    return this;
  }

  clearCache(): void {
    this.#cache.clear();
  }

  stats() {
    return { ...this.#scheduler.stats(), cache: this.#cache.stats() };
  }

  async query(sql: string, options: QueryOptions = {}): Promise<Result> {
    return this.#collect(sql, options, new Map());
  }

  /** Emit the first result, then refresh on changes to the referenced live tables. */
  async *watch(sql: string, options: WatchOptions = {}): AsyncGenerator<Result> {
    const interval = integer('intervalMs', options.intervalMs ?? 1000, 1, 2_147_483_647);
    const read = { ...options, fresh: true };
    const views = new Map<string, View>();
    const initial = await this.#collect(sql, read, views);
    const live = Object.keys(initial.snapshots).filter((name) => this.#tables.get(name)!.live);
    yield initial;
    if (!live.length) return;

    for (;;) {
      await sleep(interval, undefined, { signal: options.signal });
      const changed = await this.#run(read, async (signal) => {
        const next = await Promise.all(live.map((name) => this.#tables.get(name)!.resolve(signal)));
        let changed = false;
        for (const [index, name] of live.entries()) {
          if (views.get(name) !== next[index]) changed = true;
          views.set(name, next[index]!);
        }
        return changed;
      });
      // Reuse the exact versions that triggered this update, even if a writer
      // commits again before we get a query slot.
      if (changed) yield await this.#collect(sql, read, views);
    }
  }

  async #collect(sql: string, options: QueryOptions, views: Map<string, View>): Promise<Result> {
    const started = performance.now();
    return this.#run(options, async (signal) => {
      const queueMs = performance.now() - started;
      const { value, snapshots } = await this.#prepare(
        options,
        signal,
        (session) => session.query(sql, { ...options, signal }),
        views,
      );
      return { ...value, snapshots, queueMs, elapsedMs: performance.now() - started };
    });
  }

  async explain(sql: string, options: QueryOptions = {}): Promise<PlanStep> {
    return this.#run(options, async (signal) => {
      const plan = await this.#prepare(options, signal, (session) =>
        session.explain(sql, { ...options, signal }),
      );
      return plan.value;
    });
  }

  async explainAnalyze(sql: string, options: QueryOptions = {}): Promise<AnalyzedPlanStep> {
    return this.#run(options, async (signal) => {
      const plan = await this.#prepare(options, signal, (session) =>
        session.explainAnalyze(sql, { ...options, signal }),
      );
      return plan.value;
    });
  }

  async *stream(sql: string, options: QueryOptions = {}): AsyncGenerator<SqlRow> {
    const signal = this.#signal(options);
    await this.#scheduler.enter(signal);
    let released = false;
    const release = () => {
      if (!released) this.#scheduler.leave();
      released = true;
    };
    try {
      const { value } = await this.#prepare(options, signal, (session) =>
        session.stream(sql, { ...options, signal }),
      );
      // A paused consumer may never request another row. Close its cursor on
      // cancellation so a stalled client cannot occupy a slot indefinitely.
      const abort = () => {
        void value.rows.return().then(release, release);
      };
      signal.throwIfAborted();
      signal.addEventListener('abort', abort, { once: true });
      try {
        for await (const row of value.rows) {
          yield row;
          signal.throwIfAborted();
        }
        signal.throwIfAborted();
      } finally {
        signal.removeEventListener('abort', abort);
      }
    } finally {
      release();
    }
  }

  #signal(options: QueryOptions) {
    const ms = integer('timeoutMs', options.timeoutMs ?? this.#timeout, 1, 2_147_483_647);
    const timeout = AbortSignal.timeout(ms);
    return options.signal ? AbortSignal.any([options.signal, timeout]) : timeout;
  }

  async #run<T>(options: QueryOptions, run: (signal: AbortSignal) => Promise<T>): Promise<T> {
    const signal = this.#signal(options);
    await this.#scheduler.enter(signal);
    try {
      return await run(signal);
    } finally {
      this.#scheduler.leave();
    }
  }

  async #prepare<T>(
    options: QueryOptions,
    signal: AbortSignal,
    open: (session: SqlSession) => Promise<T>,
    views = new Map<string, View>(),
  ) {
    const tables = new Map(this.#tables);
    for (const [name, binding] of tables) {
      const cached = binding.cached(options.fresh ? 0 : this.#ttl);
      if (cached && !views.has(name)) views.set(name, cached);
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
                  return view.source;
                },
              }
            : deferred(name),
        );
      }
      try {
        return { value: await open(session), snapshots };
      } catch (error) {
        if (!(error instanceof NeedsSnapshot) || views.has(error.name)) throw error;
        views.set(error.name, await tables.get(error.name)!.resolve(signal));
      }
    }
  }
}
