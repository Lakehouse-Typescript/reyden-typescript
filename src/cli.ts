#!/usr/bin/env node
import { createRequire } from 'node:module';
import { parseArgs } from 'node:util';
import { once } from 'node:events';
import { IcebergTable } from 'iceberg-typescript/table';
import { Reyden, type WarehouseOptions } from './index.js';
import { bearerToken, createReydenServer } from './http.js';
import { json } from './response.js';
import { integer } from './scheduler.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName =
  invokedName === 'reyden-ts' || invokedName === 'reyden-typescript'
    ? invokedName
    : 'reyden';

const help = `Usage: ${cliName} <query|watch|explain|serve> [options]

Examples:
  ${cliName} query --iceberg stores=/lake/stores --delta orders=/lake/orders --sql 'SELECT * FROM orders'
  ${cliName} watch --delta orders=/lake/orders --interval-ms 500 --sql 'SELECT count(*) FROM orders'
  ${cliName} explain --delta orders=/lake/orders --sql 'SELECT count(*) FROM orders'
  ${cliName} serve --iceberg stores=/lake/stores --delta orders=/lake/orders --port 8080

  -h, --help  Show this help
  --version   Print the installed version when used alone

Repeat --iceberg NAME=PATH and --delta NAME=PATH for each table.
Use --iceberg-metadata NAME=FILE for a committed local Iceberg metadata file.
Add --version NAME=ID to pin an Iceberg snapshot or Delta version.
Use --params '[42]' for positional SQL parameters ($1, $2, ...).
Use --timeout-ms for each statement and --cache-bytes for scan caching.
Use --cache-entry-bytes to cap each projected scan (default 524288).
Set --metadata-ttl-ms for repeated reads (default 0).
With serve, tune --concurrency and --max-queued.
Use --token-env NAME to require the bearer token stored in that environment variable.
With explain, add --analyze to execute and profile the query.
The server listens on 127.0.0.1 and uses warehouse ID local.`;

function split(input: string) {
  const pos = input.indexOf('=');
  if (pos < 1 || pos === input.length - 1) throw new TypeError(`Expected NAME=VALUE, received ${input}`);
  return [input.slice(0, pos).toLowerCase(), input.slice(pos + 1)] as const;
}

function numeric(name: string, value: string) {
  if (!/^\d+$/.test(value)) throw new TypeError(`Use a nonnegative integer for --${name}`);
  return Number(value);
}

async function main() {
  if (process.argv.length === 3 && process.argv[2] === '--version') {
    console.log(createRequire(import.meta.url)('../package.json').version);
    return;
  }
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      iceberg: { type: 'string', multiple: true },
      'iceberg-metadata': { type: 'string', multiple: true },
      delta: { type: 'string', multiple: true },
      version: { type: 'string', multiple: true },
      sql: { type: 'string', short: 'e' },
      params: { type: 'string' },
      port: { type: 'string' },
      'token-env': { type: 'string' },
      analyze: { type: 'boolean' },
      concurrency: { type: 'string' },
      'max-queued': { type: 'string' },
      'timeout-ms': { type: 'string' },
      'cache-bytes': { type: 'string' },
      'cache-entry-bytes': { type: 'string' },
      'metadata-ttl-ms': { type: 'string' },
      'interval-ms': { type: 'string' },
    },
  });
  if (values.help || process.argv.length === 2) return console.log(help);
  const [command = 'query'] = positionals;
  if (positionals.length > 1 || !['query', 'explain', 'serve', 'watch'].includes(command))
    throw new TypeError(help);
  if (values['interval-ms'] !== undefined && command !== 'watch')
    throw new TypeError('Use --interval-ms with watch');
  if (values.analyze && command !== 'explain') throw new TypeError('Use --analyze with explain');
  for (const key of ['port', 'concurrency', 'max-queued', 'token-env'] as const) {
    if (values[key] !== undefined && command !== 'serve') throw new TypeError(`Use --${key} with serve`);
  }
  const settings = {
    'metadata-ttl-ms': 'metadataTtlMs',
    'timeout-ms': 'timeoutMs',
    'cache-bytes': 'cacheBytes',
    'cache-entry-bytes': 'cacheEntryBytes',
    concurrency: 'concurrency',
    'max-queued': 'maxQueued',
  } as const satisfies Record<string, keyof WarehouseOptions>;
  const config: Partial<Record<(typeof settings)[keyof typeof settings], number>> = {};
  for (const key of Object.keys(settings) as (keyof typeof settings)[]) {
    const value = values[key];
    if (value !== undefined) config[settings[key]] = numeric(key, value);
  }
  const db = new Reyden(config);
  const versions = new Map<string, bigint>();
  for (const spec of values.version ?? []) {
    const [name, id] = split(spec);
    if (!/^\d+$/.test(id) || versions.has(name)) throw new TypeError(`Invalid version: ${spec}`);
    versions.set(name, BigInt(id));
  }
  for (const format of ['iceberg', 'iceberg-metadata', 'delta'] as const) {
    for (const spec of values[format] ?? []) {
      const [name, path] = split(spec);
      const id = versions.get(name);
      versions.delete(name);
      if (format === 'delta') {
        db.registerDelta(name, path, id === undefined ? {} : { version: id });
      } else {
        const table = format === 'iceberg-metadata' ? await IcebergTable.fromMetadata(path) : path;
        db.registerIceberg(name, table, id === undefined ? {} : { snapshotId: id });
      }
    }
  }
  if (versions.size) throw new TypeError('Each --version requires a matching table');
  if (command === 'serve') {
    if (values.sql !== undefined || values.params !== undefined)
      throw new TypeError('Supply SQL and parameters in the HTTP request');
    const variable = values['token-env'];
    if (variable !== undefined && !/^[A-Za-z_]\w*$/.test(variable))
      throw new TypeError('Expected a variable name for --token-env');
    const server = createReydenServer(
      db,
      variable === undefined ? {} : { authenticate: bearerToken(process.env[variable] ?? '') },
    );
    server.listen(integer('port', numeric('port', values.port ?? '8080'), 0, 65535), '127.0.0.1');
    await once(server, 'listening');
    // Stop accepting requests and let the current responses finish.
    const stop = () => server.close();
    process.once('SIGINT', stop);
    process.once('SIGTERM', stop);
    const address = server.address();
    if (address && typeof address === 'object') {
      console.log(`http://127.0.0.1:${address.port}/api/2.0/sql/warehouses/local/statements`);
    }
    return;
  }
  if (!values.sql) throw new TypeError('Supply a query with --sql');
  const parameters: unknown = JSON.parse(values.params ?? '[]');
  if (
    !Array.isArray(parameters) ||
    parameters.some(
      (v) =>
        (v !== null && !['boolean', 'string', 'number'].includes(typeof v)) ||
        (typeof v === 'number' && (!Number.isFinite(v) || (Number.isInteger(v) && !Number.isSafeInteger(v)))),
    )
  ) {
    throw new TypeError('Use an array of JSON scalars and pass large integers as strings with CAST');
  }
  if (command === 'watch') {
    for await (const result of db.watch(values.sql, {
      parameters,
      intervalMs: numeric('interval-ms', values['interval-ms'] ?? '1000'),
    })) {
      if (!process.stdout.write(json(result) + '\n')) await once(process.stdout, 'drain');
    }
    return;
  }
  const method = values.analyze ? 'explainAnalyze' : command === 'explain' ? 'explain' : 'query';
  console.log(json(await db[method](values.sql, { parameters })));
}

main().catch((error) => {
  let message = error instanceof Error ? error.message : String(error);
  if (error instanceof TypeError && 'code' in error && String(error.code).startsWith('ERR_PARSE_ARGS_')) {
    message = `${message.split('. To specify a positional argument')[0]}\nRun ${cliName} --help for usage.`;
  }
  console.error(message);
  process.exitCode = 1;
});
