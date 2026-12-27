import {
  columnVector,
  type ScanPredicate,
  type ScanRequest,
  type SqlColumnBatch,
  type SqlValue,
  type TableProviderWithCapabilities,
} from 'iceberg-sql';
import { integer, waitFor } from './scheduler.js';

export interface ScanReader {
  order?: number;
}

type Outcome = 'ready' | 'retry' | 'oversized';
type Fill = { order: number; done: Promise<Outcome>; finish: (outcome: Outcome) => void };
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
  #bytes = 0;
  #hits = 0;
  #misses = 0;
  #evictions = 0;
  readonly #generations = new WeakMap<TableProviderWithCapabilities, number>();
  readonly #pending = new Map<string, Fill>();
  #generation = 0;
  #order = 0;
  #epoch = 0;

  constructor(bytes: number) {
    this.#budget = integer('cacheBytes', bytes);
  }

  clear() {
    this.#entries.clear();
    this.#bytes = 0;
    this.#epoch++;
    for (const fill of this.#pending.values()) fill.finish('retry');
  }

  stats() {
    return {
      hits: this.#hits,
      misses: this.#misses,
      evictions: this.#evictions,
      entries: this.#entries.size,
      bytes: this.#bytes,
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
      const outcome = await (request.signal ? waitFor(pending.done, request.signal) : pending.done);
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
    const budget = Math.min(this.#budget, 512 * 1024);
    const entry: Entry = { bytes: 256 + key.length * 2, batches: [] };
    if (entry.bytes > budget || epoch !== this.#epoch) {
      yield* source.scan(request);
      return;
    }

    const fill = order !== undefined && !pending ? this.#startFill(key, order, request.signal) : undefined;
    try {
      let cacheable = true;
      for await (const batch of source.scan(request)) {
        yield batch;
        if (cacheable && (epoch !== this.#epoch || !capture(entry, batch, budget))) {
          cacheable = false;
          entry.batches.length = 0;
          fill?.finish('oversized');
        }
      }
      // Only a completed scan can be replayed, including an empty one.
      request.signal?.throwIfAborted();
      if (cacheable && epoch === this.#epoch && !this.#entries.has(key)) this.#publish(key, entry);
    } finally {
      fill?.finish('retry');
    }
  }

  #startFill(key: string, order: number, signal?: AbortSignal): Fill {
    const { promise, resolve } = Promise.withResolvers<Outcome>();
    const abort = () => fill.finish('retry');
    const fill: Fill = {
      order,
      done: promise,
      finish: (outcome) => {
        if (this.#pending.get(key) !== fill) return;
        // Keep the size decision available until the scan closes.
        if (outcome !== 'oversized') {
          this.#pending.delete(key);
          signal?.removeEventListener('abort', abort);
        }
        resolve(outcome);
      },
    };
    this.#pending.set(key, fill);
    signal?.addEventListener('abort', abort, { once: true });
    return fill;
  }

  #publish(key: string, entry: Entry) {
    while (this.#bytes + entry.bytes > this.#budget) {
      const oldest = this.#entries.entries().next().value!;
      this.#entries.delete(oldest[0]);
      this.#bytes -= oldest[1].bytes;
      this.#evictions++;
    }
    this.#entries.set(key, entry);
    this.#bytes += entry.bytes;
    // A stream or an earlier reader can finish before the original owner.
    this.#pending.get(key)?.finish('ready');
  }
}
