#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { once } from 'node:events';
import { Reyden } from './index.js';
import { createReydenServer } from './http.js';
import { json } from './response.js';
import { integer } from './scheduler.js';

const help = `reyden query --iceberg stores=/lake/stores --delta orders=/lake/orders --sql 'SELECT * FROM orders'
reyden watch --delta orders=/lake/orders --interval-ms 500 --sql 'SELECT count(*) FROM orders'
reyden explain --delta orders=/lake/orders --sql 'SELECT count(*) FROM orders'
reyden serve --iceberg stores=/lake/stores --delta orders=/lake/orders --port 8080

Repeat --iceberg NAME=PATH and --delta NAME=PATH for each table.
Add --version NAME=ID to pin an Iceberg snapshot or Delta version.
Use --params '[42]' for positional SQL parameters ($1, $2, ...).
Set --metadata-ttl-ms for repeated reads (default 0).
The server listens on 127.0.0.1 and uses warehouse ID local.`;

function split(input: string) {
  const pos = input.indexOf('=');
  if (pos < 1 || pos === input.length - 1) throw new TypeError(`Expected NAME=VALUE, received ${input}`);
  return [input.slice(0, pos), input.slice(pos + 1)] as const;
}

async function main() {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      iceberg: { type: 'string', multiple: true },
      delta: { type: 'string', multiple: true },
      version: { type: 'string', multiple: true },
      sql: { type: 'string', short: 'e' },
      params: { type: 'string' },
      port: { type: 'string' },
      'metadata-ttl-ms': { type: 'string' },
      'interval-ms': { type: 'string' },
    },
  });
  if (values.help || process.argv.length === 2) return console.log(help);
  const [command = 'query'] = positionals;
  if (positionals.length > 1 || !['query', 'explain', 'serve', 'watch'].includes(command))
    throw new TypeError(help);
  if (values['interval-ms'] && command !== 'watch') throw new TypeError('Use --interval-ms with watch');
  const db = new Reyden({ metadataTtlMs: Number(values['metadata-ttl-ms'] ?? 0) });
  const versions = new Map<string, bigint>();
  for (const spec of values.version ?? []) {
    const [name, id] = split(spec);
    if (!/^\d+$/.test(id) || versions.has(name)) throw new TypeError(`Invalid version: ${spec}`);
    versions.set(name, BigInt(id));
  }
  for (const format of ['iceberg', 'delta'] as const) {
    for (const spec of values[format] ?? []) {
      const [name, path] = split(spec);
      const id = versions.get(name);
      versions.delete(name);
      if (format === 'iceberg') db.registerIceberg(name, path, id === undefined ? {} : { snapshotId: id });
      else db.registerDelta(name, path, id === undefined ? {} : { version: id });
    }
  }
  if (versions.size) throw new TypeError('Each --version requires a matching table');
  if (command === 'serve') {
    if (values.sql || values.params) throw new TypeError('Supply SQL and parameters in the HTTP request');
    const server = createReydenServer(db);
    server.listen(integer('port', Number(values.port ?? 8080), 0, 65535), '127.0.0.1');
    await once(server, 'listening');
    const address = server.address();
    if (address && typeof address === 'object') {
      console.log(`http://127.0.0.1:${address.port}/api/2.0/sql/warehouses/local/statements`);
    }
    return;
  }
  if (values.port) throw new TypeError('Use --port with serve');
  if (!values.sql) throw new TypeError('Supply a query with --sql');
  const parameters: unknown = JSON.parse(values.params ?? '[]');
  if (
    !Array.isArray(parameters) ||
    parameters.some(
      (v) =>
        (v !== null && !['boolean', 'string', 'number'].includes(typeof v)) ||
        (typeof v === 'number' && Number.isInteger(v) && !Number.isSafeInteger(v)),
    )
  ) {
    throw new TypeError('Use an array of JSON scalars and pass large integers as strings with CAST');
  }
  if (command === 'watch') {
    for await (const result of db.watch(values.sql, {
      parameters,
      intervalMs: Number(values['interval-ms'] ?? 1000),
    })) {
      if (!process.stdout.write(json(result) + '\n')) await once(process.stdout, 'drain');
    }
    return;
  }
  console.log(json(await db[command === 'explain' ? 'explain' : 'query'](values.sql, { parameters })));
}

main().catch((error) => {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
});
