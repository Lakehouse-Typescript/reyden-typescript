import {
  columnVector,
  type ScanPredicate,
  type ScanRequest,
  type SqlColumnBatch,
  type SqlValue,
  type TableProviderWithCapabilities,
} from 'iceberg-sql';
import { integer } from './scheduler.js';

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
  #generation = 0;
  #epoch = 0;

  constructor(bytes: number) {
    this.#budget = integer('cacheBytes', bytes);
  }

  clear() {
    this.#entries.clear();
    this.#bytes = 0;
    this.#epoch++;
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

  wrap(source: TableProviderWithCapabilities): TableProviderWithCapabilities {
    if (!this.#budget) return source;
    const generation = ++this.#generation;
    return { ...source, scan: (request) => this.#scan(source, generation, request) };
  }

  async *#scan(source: TableProviderWithCapabilities, generation: number, request: ScanRequest) {
    const key = scanKey(generation, request);
    if (!key) {
      yield* source.scan(request);
      return;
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
    const epoch = this.#epoch;
    const budget = Math.min(this.#budget, 512 * 1024);
    let entry: Entry | undefined = { bytes: 256 + key.length * 2, batches: [] };
    for await (const batch of source.scan(request)) {
      yield batch;
      if (entry && !capture(entry, batch, budget)) entry = undefined;
    }
    // LIMIT, cancellation, and failed reads must never publish a partial scan.
    if (!entry || entry.bytes > budget || epoch !== this.#epoch || this.#entries.has(key)) return;
    while (this.#bytes + entry.bytes > this.#budget) {
      const oldest = this.#entries.entries().next().value!;
      this.#entries.delete(oldest[0]);
      this.#bytes -= oldest[1].bytes;
      this.#evictions++;
    }
    this.#entries.set(key, entry);
    this.#bytes += entry.bytes;
  }
}
