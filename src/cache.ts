import {
  columnVector,
  type ScanPredicate,
  type ScanRequest,
  type SqlColumnBatch,
  type SqlValue,
  type TableProviderWithCapabilities,
} from 'iceberg-sql';
import { integer, Waiters } from './scheduler.js';

export interface ScanReader {
  order?: number;
}

type Outcome = 'ready' | 'retry' | 'oversized';
type Fill = {
  order: number;
  readers: Waiters<Outcome>;
  oversized: boolean;
  finish: (outcome: Outcome) => void;
};
type Entry = { bytes: number; batches: SqlColumnBatch[] };
const scalar = new Set(['integer', 'bigint', 'double', 'boolean', 'string']);

function dynamic(predicate: ScanPredicate): boolean {
  return predicate.op === 'runtime' || ('predicates' in predicate && predicate.predicates.some(dynamic));
}

function scanKey(generation: number, request: ScanRequest) {
  const { where, columns } = request;
  if (
    ('partitionTopN' in request && request.partitionTopN) ||
    (where && dynamic(where)) ||
    columns.some((c) => !scalar.has(c.type))
  )
    return;
  return JSON.stringify([generation, columns.map((c) => c.name), where], (_, value) => {
    if (typeof value === 'bigint') return { bigint: String(value) };
    if (typeof value === 'number' && !Number.isFinite(value)) return { number: String(value) };
    return value;
  });
}

// Vectors borrowed from a reader can be backed by a much larger Parquet buffer.
// Retain just the projected primitive values, with a conservative size estimate.
function capture(entry: Entry, batch: SqlColumnBatch, budget: number): boolean {
  const { rowCount, vectors } = batch;
  entry.bytes += 128 + vectors.length * (128 + 32 * rowCount);
  if (entry.bytes > budget) return false;
  const copied = [];
  for (const vector of vectors) {
    const values: SqlValue[] = [];
    for (let i = 0; i < rowCount; i++) {
      const value = vector.get(i);
      if (typeof value === 'string') entry.bytes += 32 + value.length * 2;
      if (entry.bytes > budget || (value !== null && typeof value === 'object')) return false;
      values.push(value);
    }
    copied.push(columnVector(values));
  }
  entry.batches.push({ rowCount, vectors: copied });
  return true;
}

export class ScanCache {
  readonly #entries = new Map<string, Entry>();
  readonly #budget: number;
  readonly #entryLimit: number;
  #bytes = 0;
  readonly #staged = new Map<Entry, number>();
  #pendingBytes = 0;
  #peakBytes = 0;
  #hits = 0;
  #misses = 0;
  #evictions = 0;
  readonly #generations = new WeakMap<TableProviderWithCapabilities, number>();
  readonly #pending = new Map<string, Fill>();
  #generation = 0;
  #order = 0;
  #epoch = 0;

  constructor(bytes: number, entryBytes = 512 * 1024) {
    this.#budget = integer('cacheBytes', bytes);
    this.#entryLimit = Math.min(this.#budget, integer('cacheEntryBytes', entryBytes, 1));
  }

  clear() {
    this.#entries.clear();
    this.#bytes = 0;
    this.#epoch++;
    for (const entry of this.#staged.keys()) this.#discard(entry);
    for (const fill of this.#pending.values()) fill.finish('retry');
  }

  stats() {
    return {
      hits: this.#hits,
      misses: this.#misses,
      evictions: this.#evictions,
      entries: this.#entries.size,
      bytes: this.#bytes,
      pendingBytes: this.#pendingBytes,
      peakBytes: this.#peakBytes,
    };
  }

  wrap(source: TableProviderWithCapabilities, reader?: ScanReader): TableProviderWithCapabilities {
    if (!this.#budget) return source;
    const generation = this.#generations.get(source) ?? ++this.#generation;
    this.#generations.set(source, generation);
    return { ...source, scan: (request) => this.#scan(source, generation, request, reader) };
  }

  async *#scan(
    source: TableProviderWithCapabilities,
    generation: number,
    request: ScanRequest,
    reader?: ScanReader,
  ) {
    const key = scanKey(generation, request);
    if (!key) {
      yield* source.scan(request);
      return;
    }
    request.signal?.throwIfAborted();
    const epoch = this.#epoch;
    let pending = this.#pending.get(key);
    // A join may hold one scan open while starting another. Waiting only on
    // earlier readers prevents cycles. Pausable streams never own a fill.
    const order = reader && (reader.order ??= ++this.#order);
    for (let attempt = 0; pending && order !== undefined && pending.order < order; attempt++) {
      const outcome = pending.oversized ? 'oversized' : await pending.readers.wait(request.signal);
      request.signal?.throwIfAborted();
      if (outcome === 'oversized') {
        // Avoid copying the same batches up to the size limit for every waiter.
        this.#misses++;
        yield* source.scan(request);
        return;
      }
      // Share one replacement after a failed or partial scan. Repeated LIMIT
      // queries must not queue behind every other reader in the burst.
      if (attempt === 1 || outcome !== 'retry' || epoch !== this.#epoch) break;
      pending = this.#pending.get(key);
    }
    const found = this.#entries.get(key);
    if (found) {
      this.#hits++;
      this.#entries.delete(key);
      this.#entries.set(key, found);
      for (const batch of found.batches) {
        request.signal?.throwIfAborted();
        yield batch;
      }
      return;
    }

    this.#misses++;
    const entry: Entry = { bytes: 256 + key.length * 2, batches: [] };
    if (entry.bytes > this.#entryLimit || epoch !== this.#epoch) {
      yield* source.scan(request);
      return;
    }

    const fill = order !== undefined && !pending ? this.#startFill(key, order) : undefined;
    const release = () => {
      this.#discard(entry);
      fill?.finish('retry');
    };
    request.signal?.addEventListener('abort', release, { once: true });
    try {
      let cacheable = true;
      for await (const batch of source.scan(request)) {
        yield batch;
        request.signal?.throwIfAborted();
        if (cacheable && (epoch !== this.#epoch || this.#entries.has(key) || !this.#stage(entry, batch))) {
          cacheable = false;
          this.#discard(entry);
          fill?.finish('oversized');
        }
      }
      // Only a completed scan can be replayed, including an empty one.
      request.signal?.throwIfAborted();
      if (cacheable && epoch === this.#epoch && !this.#entries.has(key)) this.#publish(key, entry);
    } finally {
      request.signal?.removeEventListener('abort', release);
      release();
    }
  }

  #startFill(key: string, order: number): Fill {
    const fill: Fill = {
      order,
      readers: new Waiters<Outcome>(),
      oversized: false,
      finish: (outcome) => {
        if (this.#pending.get(key) !== fill) return;
        // Keep the size decision available until the scan closes.
        if (outcome !== 'oversized') {
          this.#pending.delete(key);
        }
        fill.oversized = outcome === 'oversized';
        fill.readers.settle({ value: outcome });
      },
    };
    this.#pending.set(key, fill);
    return fill;
  }

  // A paused stream can hold copied batches for its entire lifetime. Account
  // for them alongside completed entries, including concurrent duplicate scans.
  #stage(entry: Entry, batch?: SqlColumnBatch) {
    const others = this.#pendingBytes - (this.#staged.get(entry) ?? 0);
    const available = Math.min(this.#budget - others, this.#entryLimit);
    if (entry.bytes > available || (batch && !capture(entry, batch, available))) return false;
    this.#staged.set(entry, entry.bytes);
    this.#pendingBytes = others + entry.bytes;
    while (this.#bytes + this.#pendingBytes > this.#budget) {
      const oldest = this.#entries.entries().next().value!;
      this.#entries.delete(oldest[0]);
      this.#bytes -= oldest[1].bytes;
      this.#evictions++;
    }
    this.#peakBytes = Math.max(this.#peakBytes, this.#bytes + this.#pendingBytes);
    return true;
  }

  #discard(entry: Entry) {
    const reserved = this.#staged.get(entry);
    if (reserved === undefined) return;
    this.#pendingBytes -= reserved;
    this.#staged.delete(entry);
    entry.batches.length = 0;
  }

  #publish(key: string, entry: Entry) {
    if (!this.#staged.has(entry) && !this.#stage(entry)) return;
    this.#staged.delete(entry);
    this.#pendingBytes -= entry.bytes;
    this.#entries.set(key, entry);
    this.#bytes += entry.bytes;
    // A stream or an earlier reader can finish before the original owner.
    this.#pending.get(key)?.finish('ready');
  }
}
