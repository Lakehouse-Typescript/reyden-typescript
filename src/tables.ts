import { openTable, type DeltaTable } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { LocalTable, type IcebergTable } from 'iceberg-typescript/table';
import { icebergSource, type TableProviderWithCapabilities } from 'iceberg-sql';
import { integer, Waiters } from './scheduler.js';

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

export function icebergTable(input: IcebergInput, options: IcebergOptions) {
  const id = versionId('snapshotId', options.snapshotId);
  return new TableBinding(location(input) && id === undefined, async () => {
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

export function deltaTable(input: DeltaInput, options: DeltaOptions) {
  const version = versionId('version', options.version);
  return new TableBinding(location(input) && version === undefined, async () => {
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
  readonly #load: () => Promise<Loaded>;
  #current?: Loaded;
  #running: Waiters<Loaded> | undefined;
  #next: Waiters<Loaded> | undefined;
  #checked = 0;

  constructor(live: boolean, load: () => Promise<Loaded>) {
    this.live = live;
    this.#load = load;
  }

  cached(ttl: number) {
    if (!this.live || performance.now() - this.#checked < ttl) return this.#current;
  }

  async resolve(signal: AbortSignal, fresh = false) {
    signal.throwIfAborted();
    if (this.#running && !(fresh && this.live)) return this.#running.wait(signal);
    // A fresh reader may share a check that has yet to start. Serialize checks
    // so a slow read can never overwrite a more recent view.
    if (!this.#next) {
      this.#next = new Waiters<Loaded>();
      if (!this.#running) queueMicrotask(() => void this.#refresh());
    }
    return this.#next.wait(signal);
  }

  async #refresh() {
    while (this.#next) {
      const readers = this.#next;
      this.#next = undefined;
      if (!readers.size) return;
      this.#running = readers;
      const started = performance.now();
      try {
        const next = await this.#load();
        this.#checked = started;
        if (this.#current?.identity !== next.identity) this.#current = next;
        readers.settle({ value: this.#current });
      } catch (error) {
        readers.settle({ error });
      } finally {
        this.#running = undefined;
      }
    }
  }
}
