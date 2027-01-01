import { isAbsolute } from 'node:path';
import { fileURLToPath } from 'node:url';
import { openTable } from 'delta-typescript';
import { IcebergTable } from 'iceberg-typescript/table';
import { TableBinding, deltaView, icebergView, type IcebergHandle, type DeltaHandle } from './tables.js';

interface Entry {
  readonly tableName?: string;
  readonly parameters?: Readonly<Record<string, string>>;
  readonly sd?: { readonly location?: string };
}

/** Shared by an embedded Hive Metastore and its Thrift client. */
export interface HiveMetastore {
  call(
    method: 'get_table_objects_by_name_req',
    request: {
      dbName: string;
      tblNames: string[];
      projectionSpec: { fieldList: string[] };
    },
  ): Promise<{ tables: readonly Entry[] }>;
}

interface Request {
  name: string;
  signal: AbortSignal;
  resolve: (entry: Entry) => void;
  reject: (error: unknown) => void;
}

// A repeated join starts its metadata checks together. Fetch only those tables
// in a single Thrift request per database and keep independent clients separate.
export class HiveLookups {
  readonly #pending = new WeakMap<HiveMetastore, Map<string, Request[]>>();

  get(client: HiveMetastore, database: string, name: string, signal: AbortSignal) {
    let batches = this.#pending.get(client);
    if (!batches) {
      batches = new Map();
      this.#pending.set(client, batches);
    }
    let requests = batches.get(database);
    if (!requests) {
      const group = batches;
      const batch: Request[] = [];
      batches.set(database, batch);
      requests = batch;
      // TableBinding starts in a microtask. Let the remaining planner promises
      // resolve cold names before sending the names from a remembered plan.
      process.nextTick(() => {
        group.delete(database);
        void fetchEntries(client, database, batch);
      });
    }
    const { promise, resolve, reject } = Promise.withResolvers<Entry>();
    requests.push({ name, signal, resolve, reject });
    return promise;
  }
}

async function fetchEntries(client: HiveMetastore, database: string, requests: Request[]) {
  try {
    const names = new Set<string>();
    for (const { signal, name, reject } of requests) {
      if (signal.aborted) reject(signal.reason);
      else names.add(name);
    }
    if (!names.size) return;
    const { tables } = await client.call('get_table_objects_by_name_req', {
      dbName: database,
      tblNames: [...names],
      projectionSpec: { fieldList: ['tableName', 'sd.location', 'parameters'] },
    });
    const byName = new Map(tables.map((entry) => [entry.tableName?.toLowerCase(), entry]));
    for (const { name, resolve, reject } of requests) {
      const entry = byName.get(name.toLowerCase());
      if (entry) resolve(entry);
      else reject(new Error('Unknown Hive table: ' + database + '.' + name));
    }
  } catch (error) {
    for (const request of requests) request.reject(error);
  }
}

export interface HiveTableOptions {
  readonly database: string;
  readonly table: string;
  /** Resolve the published metadata file using host-managed storage. */
  readonly openIceberg?: (metadataLocation: string, signal: AbortSignal) => Promise<IcebergHandle>;
  /** Resolve the current log at the table root using host-managed storage. */
  readonly openDelta?: (location: string, signal: AbortSignal) => Promise<DeltaHandle>;
}

function localDelta(location: string) {
  if (isAbsolute(location)) return openTable(location);
  // Hive stores raw Hadoop paths. URL parsing also strips trailing whitespace
  // and treats backslashes as separators, which can select a different table.
  if (/^file:\//i.test(location)) {
    const escaped = location.replace(/[%?#\s\\]/g, encodeURIComponent);
    return openTable(fileURLToPath(escaped));
  }
  throw new TypeError('Supply openDelta for a remote Hive location or use an absolute local path');
}

export function hiveTable(
  lookups: HiveLookups,
  metastore: HiveMetastore,
  { database, table, openIceberg, openDelta }: HiveTableOptions,
) {
  if (!database.trim() || !table.trim()) throw new TypeError('Hive requires a database and table name');
  // Iceberg publishes immutable metadata files. Keep just the latest local handle.
  // A custom loader may rotate storage credentials even for the same pointer.
  let local: { path: string; handle: IcebergHandle } | undefined;
  return new TableBinding(true, async (signal) => {
    const { parameters, sd } = await lookups.get(metastore, database, table, signal);
    signal.throwIfAborted();
    const type = parameters?.table_type?.trim().toLowerCase();
    const provider = parameters?.['spark.sql.sources.provider']?.trim().toLowerCase();
    if (type && provider && type !== provider) throw new TypeError('Conflicting Hive table format markers');
    const format = provider || type;
    if (format === 'iceberg') {
      const path = parameters?.metadata_location;
      if (!path?.trim()) throw new TypeError('An Iceberg Hive table requires metadata_location');
      const handle = openIceberg
        ? await openIceberg(path, signal)
        : local?.path === path
          ? local.handle
          : await IcebergTable.fromMetadata(path);
      signal.throwIfAborted();
      if (!openIceberg) local = { path, handle };
      const view = icebergView(handle);
      return { ...view, identity: JSON.stringify(['iceberg', path, view.identity]) };
    }
    if (format === 'delta') {
      const path = sd?.location;
      if (!path?.trim()) throw new TypeError('A Delta Hive table requires sd.location');
      const handle = await (openDelta ?? localDelta)(path, signal);
      signal.throwIfAborted();
      local = undefined;
      const view = deltaView(handle, signal);
      return { ...view, deltaLocation: path, identity: JSON.stringify(['delta', path, view.identity]) };
    }
    throw new TypeError('Expected an Iceberg or Delta Hive table');
  });
}

export type { Entry as HiveTableEntry };
