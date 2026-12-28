import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createTable, FileStorage, s } from 'delta-typescript';
import { Reyden } from 'reyden-typescript';

const sql =
  'SELECT region, SUM(price) AS total, COUNT(*) AS orders, COUNT(price) AS paid FROM sales GROUP BY region ORDER BY region DESC';
const row = (i) => ({ region: i % 3 === 0 ? null : i % 2 ? 'A' : 'B', price: i % 3 ? BigInt(i) : null });

async function setup(t, options = {}, count = 16) {
  const root = await mkdtemp(join(tmpdir(), 'reyden-append-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const storage = new FileStorage(root);
  const reads = new Set();
  const read = storage.read.bind(storage);
  storage.read = async (key, ...args) => {
    if (key.endsWith('.parquet') && !key.startsWith('_delta_log/')) reads.add(key);
    return read(key, ...args);
  };
  let table = await createTable(
    storage,
    s.struct({ region: s.string().nullable(), price: s.long().nullable() }),
  );
  if (count)
    table = await table.append(
      Array.from({ length: count }, (_, i) => row(i)),
      { maxRowsPerFile: 1 },
    );
  const db = new Reyden({ cacheBytes: 0, ...options }).registerDelta('sales', async () => table);
  const watch = (query = sql, opts = {}) => {
    const it = db.watch(query, {
      incremental: true,
      intervalMs: 1,
      signal: AbortSignal.timeout(10000),
      ...opts,
    });
    t.after(() => it.return());
    return it;
  };
  return {
    get table() {
      return table;
    },
    set table(value) {
      table = value;
    },
    db,
    reads,
    watch,
    storage,
    async check(it, query = sql) {
      reads.clear();
      const { value } = await it.next();
      const files = [...reads];
      reads.clear();
      const expected = await db.query(query, { fresh: true });
      assert.deepEqual(value.rows, expected.rows);
      assert.deepEqual(value.columns, expected.columns);
      assert.deepEqual(value.snapshots, expected.snapshots);
      return { value, files, fullFiles: [...reads] };
    },
  };
}

test('incremental grouped watch reads only new Parquet files and isolates prior output', async (t) => {
  const f = await setup(t);
  const it = f.watch();
  const initial = await f.check(it);
  assert.equal(initial.files.length, 16);
  initial.value.rows[0][1] = -100n;
  initial.value.columns[0].name = 'changed';
  f.table = await f.table.append([row(16)]);
  const update = await f.check(it);
  assert.deepEqual(update.files, [f.table.files().at(-1).path]);
  assert.equal(update.fullFiles.length, 17);
  f.table = await f.table.append([row(17)]);
  f.table = await f.table.append([{ region: 'C', price: 9007199254740993n }]);
  assert.equal((await f.check(it)).files.length, 2);
});

test('changes to the file prefix, schema, identity and cache start a new baseline', async (t) => {
  const f = await setup(t, {}, 4);
  const it = f.watch();
  await f.check(it);
  f.table = await f.table.delete({ where: 'price = 1' });
  f.table = await f.table.append([row(6), row(7)], { maxRowsPerFile: 1 });
  assert.equal((await f.check(it)).files.length, f.table.files().length);
  f.table = await f.table.append([row(8)]);
  assert.equal((await f.check(it)).files.length, 1);
  f.table = await f.table.addColumns([{ name: 'info', type: 'string', nullable: true, metadata: {} }]);
  f.table = await f.table.append([{ ...row(9), info: 'x' }]);
  assert.equal((await f.check(it)).files.length, f.table.files().length);
  f.db.clearCache();
  f.table = await f.table.append([{ ...row(10), info: null }]);
  assert.equal((await f.check(it)).files.length, f.table.files().length);
  const replacement = await setup(t, {}, 11);
  f.table = replacement.table;
  const result = (await it.next()).value;
  assert.deepEqual(result.rows, (await replacement.db.query(sql)).rows);
  assert.equal(result.snapshots.sales.version, f.table.version);
});

test('scalar watches handle empty inputs and null sums', async (t) => {
  const f = await setup(t, {}, 0);
  const query = 'SELECT sum(price), count(*), count(price) FROM sales';
  const it = f.watch(query);
  assert.deepEqual((await f.check(it, query)).value.rows, [[null, 0n, 0n]]);
  f.table = await f.table.append([row(0)]);
  assert.deepEqual((await f.check(it, query)).value.rows, [[null, 1n, 0n]]);
  f.table = await f.table.append([row(5)]);
  const update = await f.check(it, query);
  assert.deepEqual(update.value.rows, [[5n, 2n, 1n]]);
  assert.equal(update.files.length, 1);
});

test('only eligible SQL and opted-in watches use partial inputs', async (t) => {
  const f = await setup(t, {}, 3);
  for (const [query, opts] of [
    ['SELECT COUNT(DISTINCT price) FROM sales', {}],
    ['SELECT SUM(price) FROM sales WHERE region IS NOT NULL', {}],
    [sql, { incremental: false }],
  ]) {
    const it = f.watch(query, opts);
    await it.next();
    f.table = await f.table.append([row(9)]);
    const { files, fullFiles } = await f.check(it, query);
    assert.deepEqual(files, fullFiles);
    await it.return();
  }
});

test('the scan budget covers the old snapshot plus new rows', async (t) => {
  const f = await setup(t, { limits: { maxScannedRows: 5 }, cacheBytes: 4096 }, 4);
  const query = 'select sum(price) from sales';
  await f.db.query(query);
  const it = f.watch(query);
  await it.next();
  assert.ok(f.db.stats().cache.hits);
  f.table = await f.table.append([row(4)]);
  await it.next();
  f.table = await f.table.append([row(5)]);
  await assert.rejects(it.next(), { limitName: 'maxScannedRows', actual: 6 });
  assert.equal(f.db.stats().running, 0);
});

test('COUNT(*) includes every row and preserves the result type', async (t) => {
  const f = await setup(t, {}, 3);
  const query = 'SELECT count(*) AS n FROM sales';
  const it = f.watch(query);
  await f.check(it, query);
  f.table = await f.table.append([row(0), row(1)]);
  assert.deepEqual((await f.check(it, query)).value.rows, [[5n]]);
});

test('the result limit covers all groups and revoked grants prevent further reads', async (t) => {
  const f = await setup(t, {}, 3);
  const it = f.watch(sql, { maxResultRows: 3 });
  const allowedTables = ['sales'];
  const other = f.watch(sql, { allowedTables });
  await it.next();
  await other.next();
  allowedTables.pop();
  f.table = await f.table.append([{ region: 'C', price: 0n }]);
  await assert.rejects(it.next(), { limitName: 'maxResultRows' });
  f.reads.clear();
  await assert.rejects(other.next(), /registered table view/i);
  assert.equal(f.reads.size, 0);
  assert.equal(f.db.stats().running, 0);
});

test('closing a watch interrupts an appended file read and releases its slot', async (t) => {
  const f = await setup(t, {}, 3);
  const it = f.watch();
  await it.next();
  f.table = await f.table.append([row(5)]);
  const started = Promise.withResolvers();
  const read = f.storage.read;
  f.storage.read = async (key, range, signal) => {
    if (!key.endsWith('.parquet')) return read(key, range, signal);
    started.resolve();
    return new Promise((_, reject) =>
      signal.addEventListener('abort', () => reject(signal.reason), { once: true }),
    );
  };
  const pending = it.next();
  await started.promise;
  await it.return();
  assert.equal((await pending).done, true);
  assert.equal(f.db.stats().running, 0);
});

test('an empty scalar baseline leaves the full scan budget available to the first append', async (t) => {
  const f = await setup(t, { limits: { maxScannedRows: 1 } }, 0);
  const query = 'select count(*) from sales';
  const it = f.watch(query);
  assert.deepEqual((await it.next()).value.rows, [[0n]]);
  f.table = await f.table.append([row(1)]);
  assert.deepEqual((await f.check(it, query)).value.rows, [[1n]]);
});

test('merging previous totals preserves intermediate signed overflow', async (t) => {
  const f = await setup(t, {}, 0);
  f.table = await f.table.append([{ region: 'A', price: 9223372036854775807n }]);
  const query = 'SELECT SUM(price) FROM sales';
  const it = f.watch(query);
  await it.next();
  f.table = await f.table.append([
    { region: 'A', price: 1n },
    { region: 'A', price: -1n },
  ]);
  await assert.rejects(f.db.query(query), /overflow|range/i);
  await assert.rejects(it.next(), /overflow|range/i);
});
