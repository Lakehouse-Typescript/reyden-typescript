import assert from 'node:assert/strict';
import { cp } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable } from 'iceberg-typescript/table';
import { Reyden } from 'reyden-typescript';
import { dashboard, fixture } from './fixture.mjs';

const source = (table) => ({ database: 'sales', table });

function catalog(entries) {
  const requests = [];
  return {
    requests,
    async call(method, request) {
      assert.equal(method, 'get_table_objects_by_name_req');
      assert.deepEqual(request.projectionSpec.fieldList, ['tableName', 'sd.location', 'parameters']);
      requests.push(request);
      const tables = request.tblNames.flatMap((name) => (entries[name] ? [entries[name]] : []));
      return { tables: tables.reverse() };
    },
  };
}

const locations = (iceberg, events) => ({
  people: {
    tableName: 'People',
    parameters: { table_type: 'ICEBERG', metadata_location: iceberg.metadataLocation },
  },
  events: {
    tableName: 'events',
    sd: { location: events },
    parameters: { 'spark.sql.sources.provider': 'delta' },
  },
});

test('Hive follows the published Iceberg metadata pointer as new files arrive', async (t) => {
  const { iceberg, events, delta } = await fixture(t);
  const next = await iceberg.append([{ id: 3, city: 'Rome' }]);
  const entries = locations(iceberg, events);
  const client = catalog(entries);
  const read = t.mock.method(IcebergTable, 'fromMetadata');
  const options = source('people');
  const db = new Reyden({ metadataTtlMs: 60000 })
    .registerHive('people', client, options)
    .registerHive('events', client, source('events'));
  options.table = 'later';
  assert.equal(client.requests.length, 0);
  const result = await db.query(dashboard);
  assert.deepEqual(result.rows, [
    ['Paris', 19n],
    ['Oslo', 11n],
  ]);
  assert.equal(result.snapshots.people.snapshotId, iceberg.metadata['current-snapshot-id']);
  assert.equal(result.snapshots.events.version, delta.version);
  assert.equal(read.mock.callCount(), 1);

  client.requests.length = 0;
  await db.query(dashboard, { fresh: true });
  assert.equal(client.requests.length, 1);
  assert.equal(client.requests[0].dbName, 'sales');
  assert.deepEqual(client.requests[0].tblNames.sort(), ['events', 'people']);
  assert.equal(read.mock.callCount(), 1);
  entries.people.parameters.metadata_location = next.metadataLocation;
  const newer = await delta.append([{ user_id: 3, cost: 27n, note: null }]);
  assert.deepEqual((await db.query(dashboard)).rows, result.rows);
  const advanced = await db.query(dashboard, { fresh: true });
  assert.deepEqual(advanced.rows, [['Rome', 27n], ...result.rows]);
  assert.equal(advanced.snapshots.people.snapshotId, next.metadata['current-snapshot-id']);
  assert.equal(advanced.snapshots.events.version, newer.version);
  assert.equal(read.mock.callCount(), 2);
});

test('Hive storage locations keep literal Hadoop characters and custom loaders see remote locations', async (t) => {
  const { events, iceberg, delta } = await fixture(t);
  const path = join(events, '..', 'sales %2F #12?');
  await cp(events, path, { recursive: true });
  const entries = locations(iceberg, 'file:' + path);
  const client = catalog(entries);
  const db = new Reyden().registerHive('events', client, source('events'));
  assert.deepEqual((await db.query('select sum(cost) from events')).rows, [[30n]]);
  entries.events.sd.location = 's3://warehouse/receipts';
  await assert.rejects(db.query('select * from events', { fresh: true }), /openDelta/);
  const calls = [];
  entries.people.parameters.metadata_location = 's3://warehouse/stores/metadata/v2.metadata.json';
  const connected = new Reyden()
    .registerHive('events', client, {
      ...source('events'),
      openDelta: async (path, signal) => {
        signal.throwIfAborted();
        calls.push(path);
        return delta;
      },
    })
    .registerHive('people', client, {
      ...source('people'),
      openIceberg: async (path, signal) => {
        signal.throwIfAborted();
        calls.push(path);
        return iceberg;
      },
    });
  await connected.query(dashboard);
  assert.deepEqual(calls.sort(), [
    's3://warehouse/receipts',
    's3://warehouse/stores/metadata/v2.metadata.json',
  ]);
  calls.length = 0;
  await connected.query(dashboard, { fresh: true });
  assert.equal(calls.length, 2);
});

test('Hive aliases share lookups and a failed request can be retried', async (t) => {
  const { events, iceberg } = await fixture(t);
  const client = catalog(locations(iceberg, events));
  const db = new Reyden({ metadataTtlMs: 0 })
    .registerHive('a', client, source('people'))
    .registerHive('b', client, source('people'));
  const sql = 'select a.city from a join b on a.id=b.id order by a.city';
  await db.query(sql);
  client.requests.length = 0;
  assert.deepEqual((await db.query(sql)).rows, [['Oslo'], ['Paris']]);
  assert.equal(client.requests.length, 1);
  assert.deepEqual(client.requests[0].tblNames, ['people']);
  const call = client.call;
  const outage = new Error('connection reset');
  client.call = async () => {
    throw outage;
  };
  await assert.rejects(db.query(sql), (error) => error === outage);
  client.call = call;
  assert.deepEqual((await db.query(sql)).rows, [['Oslo'], ['Paris']]);
});

test(
  'Hive preserves a literal trailing space when a sibling Delta directory exists',
  {
    skip: process.platform === 'win32',
  },
  async (t) => {
    const { events, iceberg, delta } = await fixture(t);
    const copy = events + ' ';
    await cp(events, copy, { recursive: true });
    await delta.append([{ user_id: 3, cost: 99n, note: null }]);
    const client = catalog(locations(iceberg, 'file:' + copy));
    const db = new Reyden().registerHive('events', client, source('events'));
    assert.deepEqual((await db.query('select sum(cost) from events')).rows, [[30n]]);
  },
);

test('Hive batches a repeated plan with new lookups and isolates a missing table', async (t) => {
  const { events, iceberg } = await fixture(t);
  const client = catalog(locations(iceberg, events));
  const db = new Reyden()
    .registerHive('people', client, source('people'))
    .registerHive('events', client, source('events'))
    .registerHive('absent', client, source('missing'));
  const sql = 'select count(*) from people';
  await db.query(sql);
  client.requests.length = 0;
  const [people, eventsResult] = await Promise.all([
    db.query(sql),
    db.query('select sum(cost) from events'),
    assert.rejects(db.query('select * from absent'), /Unknown Hive table: sales.missing/),
  ]);
  assert.deepEqual(people.rows, [[2n]]);
  assert.deepEqual(eventsResult.rows, [[30n]]);
  assert.equal(client.requests.length, 1);
  assert.deepEqual(client.requests[0].tblNames.sort(), ['events', 'missing', 'people']);
});

test('Hive loaders validate ambiguous, incomplete and missing tables before opening files', async () => {
  const read = async (entry) =>
    new Reyden()
      .registerHive('orders', catalog({ orders: entry }), source('orders'))
      .query('select * from orders');
  await assert.rejects(read(undefined), /Unknown Hive table/);
  for (const [parameters, expected] of [
    [{ table_type: 'ICEBERG', 'spark.sql.sources.provider': 'delta' }, /Conflicting/],
    [{ table_type: 'ICEBERG' }, /metadata_location/],
    [{ 'spark.sql.sources.provider': 'delta' }, /sd.location/],
    [{}, /Iceberg or Delta/],
  ]) {
    await assert.rejects(read({ tableName: 'orders', parameters }), expected);
  }
  assert.throws(() => new Reyden().registerHive('bad', catalog({}), source('  ')), /database and table/);
});
