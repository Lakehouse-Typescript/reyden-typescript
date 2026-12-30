import { createHash } from 'node:crypto';
import { openTable, DeltaTable } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { LocalTable, type IcebergTable } from 'iceberg-typescript/table';
import { icebergSource, type TableProviderWithCapabilities } from 'iceberg-sql';
import { integer, Waiters } from './scheduler.js';

import type { RestTable, TableIdentifier } from 'iceberg-typescript/rest';

export type IcebergHandle = IcebergTable<string | undefined> | RestTable;
export type DeltaHandle = Parameters<typeof deltaSource>[0] &
  Pick<DeltaTable, 'version' | 'metadata' | 'atVersion'>;
export type TableLoader<T> = (signal: AbortSignal) => Promise<T>;
export type IcebergInput = string | URL | IcebergHandle | TableLoader<IcebergHandle>;
export type DeltaInput = string | URL | DeltaHandle | TableLoader<DeltaHandle>;

export interface IcebergCatalog {
  loadTable(identifier: TableIdentifier, options: { signal: AbortSignal }): Promise<IcebergHandle>;
}
export type { TableIdentifier };
export interface IcebergOptions {
  readonly snapshotId?: bigint | number;
}
export interface DeltaOptions {
  readonly version?: bigint | number;
}

export type TableSnapshot =
  | { readonly format: 'iceberg'; readonly snapshotId: bigint | null }
  | { readonly format: 'enzyme'; readonly version: bigint }
  | { readonly format: 'delta'; readonly version: bigint };

/** The host must provide a stable identity for the entire immutable view, including its schema. */
export interface SnapshotProvider {
  readonly identity: string;
  readonly snapshot: TableSnapshot;
  readonly source: Pick<
    TableProviderWithCapabilities,
    'columns' | 'scan' | 'estimatedRows' | 'supportsPredicatePushdown'
  >;
}

export function snapshotTable(load: TableLoader<SnapshotProvider>) {
  return new TableBinding(true, async (signal) => {
    const { identity, snapshot, source } = await load(signal);
    signal.throwIfAborted();
    if (typeof identity !== 'string' || !identity)
      throw new TypeError('A snapshot provider needs an identity');
    const versioned = snapshot.format === 'delta' || snapshot.format === 'enzyme';
    const version = versioned ? snapshot.version : snapshot.snapshotId;
    if (
      (!versioned && snapshot.format !== 'iceberg') ||
      ((versioned || version !== null) && (typeof version !== 'bigint' || version < 0n))
    )
      throw new TypeError('Expected a Delta version or Iceberg snapshot ID');
    // Only pass the read surface into the planner. Keep final predicate checks in SQL.
    return {
      identity: JSON.stringify([identity, snapshot.format, String(version)]),
      snapshot: { ...snapshot },
      source: {
        columns: source.columns,
        estimatedRows: source.estimatedRows,
        supportsPredicatePushdown: source.supportsPredicatePushdown,
        exactColumnPredicates: false,
        scan: source.scan.bind(source),
      },
    };
  });
}

interface Loaded {
  delta?: DeltaHandle;
  deltaLocation?: string;
  generation?: object;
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

export function icebergView(table: IcebergHandle, id?: bigint): Loaded {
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
}

export function icebergTable(input: IcebergInput, options: IcebergOptions) {
  const id = versionId('snapshotId', options.snapshotId);
  return new TableBinding(
    (location(input) || typeof input === 'function') && id === undefined,
    async (signal) => {
      const table = location(input)
        ? await LocalTable.open(input)
        : typeof input === 'function'
          ? await input(signal)
          : input;
      signal.throwIfAborted();
      return icebergView(table, id);
    },
  );
}

// Immutable native handles can be returned on many consecutive polls.
const deltaIdentities = new WeakMap<DeltaTable, string>();

function deltaIdentity(
  table: DeltaHandle & Partial<Pick<DeltaTable, 'files' | 'protocol'>>,
  signal: AbortSignal,
) {
  const cached = table instanceof DeltaTable && deltaIdentities.get(table);
  if (cached) return cached;
  const metadata = table.metadata;
  const protocol = table.protocol;
  const digest = createHash('sha256');
  digest.update(
    JSON.stringify([
      metadata.id,
      String(table.version),
      metadata.schemaString,
      metadata.partitionColumns,
      Object.entries(metadata.configuration).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
      protocol?.minReaderVersion,
      protocol?.readerFeatures?.slice().sort(),
    ]),
  );

  // A backup can fork at the same UUID and version. Normalize the active file
  // set so writing a checkpoint alone (reordering actions or widening longs)
  // keeps the same view. No Parquet data is read.
  if (typeof table.files === 'function') {
    const entries = table.files().map((file) => {
      signal.throwIfAborted();
      const dv = file.deletionVector;
      return JSON.stringify([
        file.path,
        String(file.size),
        String(file.modificationTime),
        Object.keys(file.partitionValues)
          .sort()
          .map((key) => [key, file.partitionValues[key]]),
        dv && [dv.storageType, dv.pathOrInlineDv, dv.offset ?? null, dv.sizeInBytes, String(dv.cardinality)],
      ]);
    });
    for (const entry of entries.sort()) digest.update(entry);
  }
  const identity = digest.digest('hex');
  if (table instanceof DeltaTable) deltaIdentities.set(table, identity);
  return identity;
}

export function deltaView(table: DeltaHandle, signal: AbortSignal): Loaded {
  return {
    identity: deltaIdentity(table, signal),
    snapshot: { format: 'delta', version: table.version },
    source: deltaSource(table),
    delta: table,
  };
}

export function deltaTable(input: DeltaInput, options: DeltaOptions) {
  const version = versionId('version', options.version);
  return new TableBinding(
    (location(input) || typeof input === 'function') && version === undefined,
    async (signal) => {
      const resolved = typeof input === 'function' ? await input(signal) : input;
      signal.throwIfAborted();
      const table = location(resolved)
        ? await openTable(resolved, version === undefined ? {} : { version })
        : version === undefined
          ? resolved
          : await resolved.atVersion(version);
      signal.throwIfAborted();
      return deltaView(table, signal);
    },
  );
}

export class TableBinding {
  readonly live: boolean;
  readonly #load: TableLoader<Loaded>;
  #current?: Loaded;
  #running: { readers: Waiters<Loaded>; controller: AbortController } | undefined;
  #next: Waiters<Loaded> | undefined;
  #checked = 0;

  constructor(live: boolean, load: TableLoader<Loaded>) {
    this.live = live;
    this.#load = load;
  }

  cached(ttl: number) {
    if (!this.live || performance.now() - this.#checked < ttl) return this.#current;
  }

  async resolve(signal: AbortSignal, fresh = false) {
    signal.throwIfAborted();
    if (this.#running && !this.#running.controller.signal.aborted && !(fresh && this.live))
      return this.#running.readers.wait(signal);
    // A fresh reader may share a check that has yet to start. Serialize checks
    // so a slow read can never overwrite a more recent view.
    if (!this.#next) {
      const readers = new Waiters<Loaded>((reason) => {
        // Give a reader already admitted by the scheduler a chance to attach.
        queueMicrotask(() => {
          if (!readers.size && this.#running?.readers === readers) this.#running.controller.abort(reason);
        });
      });
      this.#next = readers;
      if (!this.#running) queueMicrotask(() => void this.#refresh());
    }
    return this.#next.wait(signal);
  }

  async #refresh() {
    while (this.#next) {
      const readers = this.#next;
      this.#next = undefined;
      if (!readers.size) return;
      const controller = new AbortController();
      this.#running = { readers, controller };
      const started = performance.now();
      try {
        // Detach from an uncooperative loader when the last reader leaves. Its late
        // result must never replace the view installed by a subsequent refresh.
        const { signal } = controller;
        const next = await new Promise<Loaded>((resolve, reject) => {
          signal.addEventListener('abort', () => reject(signal.reason), { once: true });
          this.#load(signal).then(resolve, reject);
        });
        signal.throwIfAborted();
        this.#checked = started;
        // A fresh handle can carry renewed storage credentials for unchanged data.
        const generation = this.#current?.identity === next.identity ? this.#current.generation : {};
        this.#current = { ...next, generation: generation ?? {} };
        readers.settle({ value: this.#current });
      } catch (error) {
        readers.settle({ error });
      } finally {
        this.#running = undefined;
      }
    }
  }
}

export async function resolveTables(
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
