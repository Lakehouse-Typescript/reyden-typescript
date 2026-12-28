import {
  columnVector,
  type ColumnVector,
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
type Entry = {
  group: string;
  projection: string;
  positions: Map<string, number>;
  bytes: number;
  batches: SqlColumnBatch[];
};
// Bound the work on an exact miss even for tables with many different projections.
const maxProjectionChecks = 8;
type NumericType = 'integer' | 'bigint' | 'double';
type Column = ScanRequest['columns'][number];
type ScalarColumn = Column & { readonly type: NumericType | 'string' | 'boolean' };

function scalar(column: Column): column is ScalarColumn {
  const { type } = column;
  return (
    type === 'integer' || type === 'bigint' || type === 'double' || type === 'boolean' || type === 'string'
  );
}

function dynamic(predicate: ScanPredicate): boolean {
  return predicate.op === 'runtime' || ('predicates' in predicate && predicate.predicates.some(dynamic));
}

function predicateValue(_key: string, value: unknown) {
  if (typeof value === 'bigint') return { bigint: String(value) };
  if (typeof value === 'number' && !Number.isFinite(value)) return { number: String(value) };
  return value;
}

function scanKey(generation: number, request: ScanRequest) {
  const { where, columns } = request;
  if (
    ('partitionTopN' in request && request.partitionTopN) ||
    (where && dynamic(where)) ||
    !columns.every(scalar)
  )
    return;
  const group = where ? JSON.stringify([generation, where], predicateValue) : String(generation);
  const fields = columns.map(({ type, name }) => `${type}:${name}`);
  return { group, fields, projection: JSON.stringify(fields), columns };
}

type LabelVector = ColumnVector & { labelAt?(code: number): string | null | undefined };

function copyStrings(
  vector: ColumnVector,
  rows: number,
  entry: Entry,
  budget: number,
  previous: LabelVector | undefined,
): LabelVector | undefined {
  // Code zero is null. Widen only when a new label needs a larger code.
  let codes: Uint8Array | Uint16Array | Uint32Array = new Uint8Array(rows);
  const labels: (string | null)[] = [null];
  const ids = new Map<string, number>();
  for (let i = 0; i < rows; i++) {
    let value = vector.get(i);
    if (value === null) continue;
    if (typeof value !== 'string') return;
    let id = ids.get(value);
    if (id === undefined) {
      id = labels.length;
      // Adjacent batches often encounter labels in the same order. Reuse
      // a matching string and charge only the new dictionary slot.
      const prior = previous?.labelAt?.(id);
      if (prior === value) {
        value = prior;
        entry.bytes += 16;
      } else {
        entry.bytes += 48 + value.length * 2;
      }
      if (entry.bytes > budget) return;
      if (id === 256 || id === 65536) {
        // Both transitions double the buffer size.
        entry.bytes += codes.byteLength;
        if (entry.bytes > budget) return;
        codes = id === 256 ? new Uint16Array(codes) : new Uint32Array(codes);
      }
      labels.push(value);
      ids.set(value, id);
    }
    codes[i] = id;
  }
  const dictionary = columnVector(labels);
  return { get: (i) => dictionary.get(codes[i]!), labelAt: (id) => labels[id] };
}

function copyBooleans(vector: ColumnVector, rows: number): ColumnVector | undefined {
  // Four two-bit codes per byte. Zero is null, one is false and two is true.
  const codes = new Uint8Array(Math.ceil(rows / 4));
  for (let i = 0; i < rows; i++) {
    const value = vector.get(i);
    if (value === null) continue;
    if (typeof value !== 'boolean') return;
    codes[i >> 2] = codes[i >> 2]! | ((value ? 2 : 1) << ((i & 3) * 2));
  }
  return {
    get(i) {
      const code = (codes[i >> 2]! >> ((i & 3) * 2)) & 3;
      return code === 0 ? null : code === 2;
    },
  };
}

function copyNumeric(
  vector: ColumnVector,
  rows: number,
  type: NumericType,
  entry: Entry,
  budget: number,
): ColumnVector | undefined {
  // Start integers at one byte. Widen only the current batch, without
  // rereading borrowed vectors or converting large bigints through Number.
  let values: Int8Array | Int16Array | Int32Array | BigInt64Array | Float64Array =
    type === 'double' ? new Float64Array(rows) : new Int8Array(rows);
  let nulls: Uint8Array | undefined;
  for (let i = 0; i < rows; i++) {
    let value = vector.get(i);
    if (value === null) {
      if (!nulls) {
        const size = Math.ceil(rows / 8);
        entry.bytes += size;
        if (entry.bytes > budget) return;
        nulls = new Uint8Array(size);
      }
      nulls[i >> 3] = nulls[i >> 3]! | (1 << (i & 7));
      continue;
    }
    if (type === 'bigint' && !(values instanceof BigInt64Array)) {
      if (typeof value !== 'bigint') return;
      if (value < -2147483648n || value > 2147483647n) {
        entry.bytes += rows * 8 - values.byteLength;
        if (entry.bytes > budget) return;
        const wide = new BigInt64Array(rows);
        for (let j = 0; j < i; j++) wide[j] = BigInt(values[j]!);
        values = wide;
      } else {
        value = Number(value);
      }
    }
    if (values instanceof BigInt64Array) {
      if (typeof value !== 'bigint') return;
      values[i] = value;
      if (values[i] !== value) return;
      continue;
    }
    if (typeof value !== 'number') return;
    values[i] = value;
    if (Object.is(values[i], value)) continue;
    // Reject fractions, signed zero and values outside the integer domain.
    if (!Object.is(value, value | 0)) return;
    const Wide = value >= -32768 && value <= 32767 ? Int16Array : Int32Array;
    entry.bytes += rows * Wide.BYTES_PER_ELEMENT - values.byteLength;
    if (entry.bytes > budget) return;
    values = new Wide(values);
    values[i] = value;
  }
  const stored = values;
  const copied =
    type === 'bigint' && !(stored instanceof BigInt64Array)
      ? { get: (i: number) => BigInt(stored[i]!) }
      : columnVector(stored);
  if (!nulls) return copied;
  const mask = nulls;
  return { get: (i) => (mask[i >> 3]! & (1 << (i & 7)) ? null : copied.get(i)) };
}

// Vectors borrowed from a reader can be backed by a much larger Parquet buffer.
// Reserve the minimum cost for the entire batch before allocating any buffers.
function capture(
  entry: Entry,
  batch: SqlColumnBatch,
  columns: readonly ScalarColumn[],
  budget: number,
): boolean {
  const { rowCount, vectors } = batch;
  // Small batches cost less to keep as plain arrays.
  const packed = rowCount >= 32;
  entry.bytes += 128;
  for (let i = 0; i < vectors.length; i++) {
    const type = packed && columns[i]?.type;
    if (!type) entry.bytes += 128 + 32 * rowCount;
    else if (type === 'boolean') entry.bytes += 512 + Math.ceil(rowCount / 4);
    else entry.bytes += 512 + (type === 'double' ? 8 : 1) * rowCount;
  }
  if (entry.bytes > budget) return false;
  const copied: ColumnVector[] = [];
  for (const [index, vector] of vectors.entries()) {
    const type = packed && columns[index]?.type;
    if (type) {
      const copy =
        type === 'string'
          ? copyStrings(vector, rowCount, entry, budget, entry.batches.at(-1)?.vectors[index])
          : type === 'boolean'
            ? copyBooleans(vector, rowCount)
            : copyNumeric(vector, rowCount, type, entry, budget);
      if (!copy) return false;
      copied.push(copy);
      continue;
    }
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
  readonly #lru = new Set<Entry>();
  readonly #groups = new Map<string, Map<string, Entry>>();
  readonly #budget: number;
  readonly #entryLimit: number;
  #bytes = 0;
  readonly #staged = new Map<Entry, number>();
  #pendingBytes = 0;
  #peakBytes = 0;
  #hits = 0;
  #misses = 0;
  #evictions = 0;
  readonly #generations = new WeakMap<object, number>();
  readonly #pending = new Map<string, Fill>();
  #generation = 0;
  #order = 0;
  #epoch = 0;

  constructor(bytes: number, entryBytes = 512 * 1024) {
    this.#budget = integer('cacheBytes', bytes);
    this.#entryLimit = Math.min(this.#budget, integer('cacheEntryBytes', entryBytes, 1));
  }

  clear() {
    this.#lru.clear();
    this.#groups.clear();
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
      entries: this.#lru.size,
      bytes: this.#bytes,
      pendingBytes: this.#pendingBytes,
      peakBytes: this.#peakBytes,
    };
  }

  wrap(
    source: TableProviderWithCapabilities,
    reader?: ScanReader,
    identity: object = source,
  ): TableProviderWithCapabilities {
    if (!this.#budget) return source;
    const generation = this.#generations.get(identity) ?? ++this.#generation;
    this.#generations.set(identity, generation);
    return { ...source, scan: (request) => this.#scan(source, generation, request, reader) };
  }

  #lookup(group: string, projection: string, fields: string[]) {
    const candidates = this.#groups.get(group);
    if (!candidates) return;
    const exact = candidates.get(projection);
    if (exact) return { entry: exact, indices: undefined };

    // Select vectors from one complete scan. Separate scans need not share row order.
    let checked = 0;
    for (const entry of candidates.values()) {
      if (++checked > maxProjectionChecks) break;
      if (!fields.every((field) => entry.positions.has(field))) continue;
      return { entry, indices: fields.map((field) => entry.positions.get(field)!) };
    }
  }

  async *#scan(
    source: TableProviderWithCapabilities,
    generation: number,
    request: ScanRequest,
    reader?: ScanReader,
  ) {
    const scan = scanKey(generation, request);
    if (!scan) {
      yield* source.scan(request);
      return;
    }
    request.signal?.throwIfAborted();
    const epoch = this.#epoch;
    const { group, projection, fields } = scan;
    const key = group + projection;
    let found = this.#lookup(group, projection, fields);
    let pending = found ? undefined : this.#pending.get(key);
    // A join may hold one scan open while starting another. Waiting only on
    // earlier readers prevents cycles. Pausable streams never own a fill.
    const order = reader && (reader.order ??= ++this.#order);
    for (let attempt = 0; pending && order !== undefined && pending.order < order; attempt++) {
      const outcome = pending.oversized ? 'oversized' : await pending.readers.wait(request.signal);
      request.signal?.throwIfAborted();
      found = this.#lookup(group, projection, fields);
      if (found) break;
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
    if (found) {
      this.#hits++;
      const { entry, indices } = found;
      this.#lru.delete(entry);
      this.#lru.add(entry);
      for (const batch of entry.batches) {
        request.signal?.throwIfAborted();
        yield indices ? { rowCount: batch.rowCount, vectors: indices.map((i) => batch.vectors[i]!) } : batch;
      }
      return;
    }

    this.#misses++;
    // Account for the projection index as well as the serialized keys.
    const bytes = fields.reduce((n, field) => n + 48 + field.length * 2, 256 + key.length * 2);
    if (bytes > this.#entryLimit || epoch !== this.#epoch) {
      yield* source.scan(request);
      return;
    }

    const positions = new Map(fields.map((field, i) => [field, i]));
    const entry: Entry = { group, projection, positions, bytes, batches: [] };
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
        if (
          cacheable &&
          (epoch !== this.#epoch ||
            this.#groups.get(group)?.has(projection) ||
            !this.#stage(entry, batch, scan.columns))
        ) {
          cacheable = false;
          this.#discard(entry);
          fill?.finish('oversized');
        }
      }
      // Only a completed scan can be replayed, including an empty one.
      request.signal?.throwIfAborted();
      if (cacheable && epoch === this.#epoch && !this.#groups.get(group)?.has(projection))
        this.#publish(key, entry);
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
  #stage(entry: Entry, batch?: SqlColumnBatch, columns: readonly ScalarColumn[] = []) {
    const others = this.#pendingBytes - (this.#staged.get(entry) ?? 0);
    const available = Math.min(this.#budget - others, this.#entryLimit);
    if (entry.bytes > available || (batch && !capture(entry, batch, columns, available))) return false;
    this.#staged.set(entry, entry.bytes);
    this.#pendingBytes = others + entry.bytes;
    while (this.#bytes + this.#pendingBytes > this.#budget) {
      const oldest = this.#lru.values().next().value!;
      this.#lru.delete(oldest);
      const group = this.#groups.get(oldest.group)!;
      group.delete(oldest.projection);
      if (!group.size) this.#groups.delete(oldest.group);
      this.#bytes -= oldest.bytes;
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
    this.#lru.add(entry);
    const group = this.#groups.get(entry.group);
    if (group) group.set(entry.projection, entry);
    else this.#groups.set(entry.group, new Map([[entry.projection, entry]]));
    this.#bytes += entry.bytes;
    // A stream or an earlier reader can finish before the original owner.
    this.#pending.get(key)?.finish('ready');
  }
}
