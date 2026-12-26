import { openTable, type DeltaTable } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { LocalTable, type IcebergTable } from 'iceberg-typescript/table';
import { icebergSource, type TableProviderWithCapabilities } from 'iceberg-sql';
import type { ScanCache } from './cache.js';
import { integer, waitFor } from './scheduler.js';

export type IcebergInput = string | URL | IcebergTable<string | undefined>;
export type DeltaInput =
  string | URL | (Parameters<typeof deltaSource>[0] & Pick<DeltaTable, 'version' | 'metadata' | 'atVersion'>);
export interface IcebergOptions {
  readonly snapshotId?: bigint | number;
}
export interface DeltaOptions {
  readonly version?: bigint | number;
}

export type TableSnapshot =
  | { readonly format: 'iceberg'; readonly snapshotId: bigint | null }
  | { readonly format: 'delta'; readonly version: bigint };

interface Loaded {
  identity: string;
  snapshot: TableSnapshot;
  source: TableProviderWithCapabilities;
}

function location(value: unknown): value is string | URL {
  return typeof value === 'string' || value instanceof URL;
}

function versionId(name: string, value?: number | bigint) {
  if (value === undefined) return;
  if (typeof value === 'number') integer(name, value);
  if ((typeof value !== 'number' && typeof value !== 'bigint') || value < 0) {
    throw new RangeError(`${name} must be a nonnegative integer`);
  }
  return BigInt(value);
}

export function icebergTable(input: IcebergInput, options: IcebergOptions, cache: ScanCache) {
  const id = versionId('snapshotId', options.snapshotId);
  return new TableBinding(location(input) && id === undefined, cache, async () => {
    const table = location(input) ? await LocalTable.open(input) : input;
    const metadata = table.metadata;
    if (id !== undefined && !metadata.snapshots?.some((s) => BigInt(s['snapshot-id']) === id)) {
      throw new RangeError(`Unknown Iceberg snapshot ${id}`);
    }
    const current = metadata['current-snapshot-id'];
    const snapshotId = id ?? (current == null || current === -1n ? null : BigInt(current));
    return {
      identity: JSON.stringify([
        metadata['table-uuid'],
        table.metadataLocation,
        String(snapshotId),
        metadata['current-schema-id'],
      ]),
      snapshot: { format: 'iceberg', snapshotId },
      source: icebergSource(table, id === undefined ? {} : { snapshotId: id, useSnapshotSchema: true }),
    };
  });
}

export function deltaTable(input: DeltaInput, options: DeltaOptions, cache: ScanCache) {
  const version = versionId('version', options.version);
  return new TableBinding(location(input) && version === undefined, cache, async () => {
    const table = location(input)
      ? await openTable(input, version === undefined ? {} : { version })
      : version === undefined
        ? input
        : await input.atVersion(version);
    return {
      identity: JSON.stringify([table.metadata.id, String(table.version)]),
      snapshot: { format: 'delta', version: table.version },
      source: deltaSource(table),
    };
  });
}

export class TableBinding {
  readonly live: boolean;
  readonly #cache: ScanCache;
  readonly #load: () => Promise<Loaded>;
  #current?: Loaded;
  #pending: Promise<Loaded> | undefined;
  #checked = 0;

  constructor(live: boolean, cache: ScanCache, load: () => Promise<Loaded>) {
    this.live = live;
    this.#cache = cache;
    this.#load = load;
  }

  cached(ttl: number) {
    if (!this.live || performance.now() - this.#checked < ttl) return this.#current;
  }

  async resolve(signal: AbortSignal) {
    signal.throwIfAborted();
    this.#pending ??= this.#load()
      .then((next) => {
        this.#checked = performance.now();
        if (this.#current?.identity !== next.identity) {
          this.#current = { ...next, source: this.#cache.wrap(next.source) };
        }
        return this.#current;
      })
      .finally(() => {
        this.#pending = undefined;
      });
    return waitFor(this.#pending, signal);
  }
}
