import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Reyden, WarehouseBusyError } from 'reyden-typescript';
import { fixture, dashboard } from './fixture.mjs';

test('mixed snapshots, cache reuse, new commits, and pinned handles', async (t) => {
  const { people, events, iceberg, delta, engine } = await fixture(t);
  const db = engine().registerDelta('original', delta).registerIceberg('first_people', iceberg);
  const initial = await db.query(dashboard);
  assert.deepEqual(initial.rows, [
    ['Paris', 19n],
    ['Oslo', 11n],
  ]);
  assert.equal(initial.snapshots.people.snapshotId, iceberg.currentSnapshot()['snapshot-id']);
  assert.equal(initial.snapshots.events.version, 1n);
  assert.deepEqual((await db.query(dashboard)).rows, initial.rows);
  assert.equal(db.stats().cache.hits, 2);
  await delta.append([{ user_id: 1, cost: 17n, note: null }]);
  assert.deepEqual((await db.query(dashboard)).rows, [
    ['Oslo', 28n],
    ['Paris', 19n],
  ]);
  await iceberg.deleteWhere({ op: 'eq', column: ['id'], value: 1 });
  assert.deepEqual((await db.query(dashboard)).rows, [['Paris', 19n]]);
  const latest = await delta.latest();
  await latest.delete({ where: 'user_id = 2' });
  assert.deepEqual((await db.query(dashboard)).rows, []);
  const pinnedSql = dashboard.replace('people', 'first_people').replace('events', 'original');
  assert.deepEqual((await db.query(pinnedSql)).rows, initial.rows);
  db.registerIceberg('old_people', people, { snapshotId: initial.snapshots.people.snapshotId }).registerDelta(
    'old_events',
    events,
    { version: 1 },
  );
  assert.deepEqual(
    (await db.query(dashboard.replace('people', 'old_people').replace('events', 'old_events'))).rows,
    initial.rows,
  );
  db.registerDelta('empty', events, { version: 0 });
  assert.deepEqual((await db.query('select count(*) from empty')).rows, [[0n]]);
  db.registerIceberg('missing', people, { snapshotId: 0n });
  await assert.rejects(db.query('select * from missing'), /Unknown Iceberg snapshot/);
});

test('TTL, refresh on demand, projection, plan and independent parameters', async (t) => {
  const { delta, engine } = await fixture(t);
  const db = engine({ metadataTtlMs: 60000 });
  const sql = 'select cost, note from events where user_id = $1 order by cost';
  const run = (id, fresh = false) => db.query(sql, { parameters: [id], fresh });
  assert.deepEqual((await run(1)).rows, [[11n, null]]);
  assert.deepEqual((await run(2)).rows, [[19n, 'ok']]);
  await delta.append([{ user_id: 1, cost: 9007199254740993n, note: 'paid' }]);
  assert.deepEqual((await run(1)).rows, [[11n, null]]);
  assert.deepEqual((await run(1, true)).rows, [
    [11n, null],
    [9007199254740993n, 'paid'],
  ]);
  assert.deepEqual((await run(1)).rows, (await run(1, true)).rows);
  assert.ok((await db.explain(dashboard)).operator);
  assert.ok((await db.explainAnalyze(dashboard)).operator);
  db.clearCache();
  assert.equal(db.stats().cache.bytes, 0);
  await assert.rejects(db.query('select * from events', { maxResultRows: 1 }), {
    limitName: 'maxResultRows',
  });
});

test('borrowed stream cleanup, FIFO, cancellation and queue saturation', async (t) => {
  const { engine } = await fixture(t);
  const db = engine({ concurrency: 1, maxQueued: 1 });
  const cursor = db.stream('select cost from events');
  await cursor.next();
  assert.equal(db.stats().running, 1);
  const controller = new AbortController();
  const queued = db.query('select 1', { signal: controller.signal });
  assert.equal(db.stats().queued, 1);
  await assert.rejects(db.query('select 2'), WarehouseBusyError);
  controller.abort();
  await assert.rejects(queued, { name: 'AbortError' });
  assert.equal(db.stats().queued, 0);
  const waiting = db.query('select 3');
  await cursor.return();
  assert.deepEqual((await waiting).rows, [[3]]);
  assert.equal(db.stats().running, 0);
  assert.equal(db.stats().cache.entries, 0);
  assert.deepEqual(await Array.fromAsync(db.stream('select cost from events order by cost')), [[11n], [19n]]);
  await assert.rejects(db.query('select 1', { signal: AbortSignal.abort() }), { name: 'AbortError' });
  assert.equal(db.stats().running, 0);
});

test('bounded scan cache and concurrent reads', async (t) => {
  const { engine } = await fixture(t);
  const db = engine({ cacheBytes: 1024, concurrency: 3 });
  const rows = await Promise.all(
    Array.from({ length: 12 }, (_, i) =>
      db.query('select cost from events where user_id=$1', { parameters: [(i % 2) + 1] }),
    ),
  );
  rows.forEach((r, i) => assert.deepEqual(r.rows, [[i % 2 ? 19n : 11n]]));
  assert.ok(db.stats().cache.bytes <= 1024);
  assert.ok(db.stats().cache.evictions > 0);
  const off = engine({ cacheBytes: 0 });
  assert.deepEqual((await off.query(dashboard)).rows, [
    ['Paris', 19n],
    ['Oslo', 11n],
  ]);
  assert.equal(off.stats().cache.entries, 0);
});

test('only referenced tables open, CTEs shadow registrations, writes are denied', async () => {
  const db = new Reyden().registerDelta('broken', './missing-delta-table');
  assert.deepEqual((await db.query('with broken as (select 42 as id) select * from broken')).rows, [[42]]);
  await assert.rejects(db.query('select * from broken'));
  await assert.rejects(db.query('drop table broken'), { sqlCode: 'ACCESS_DENIED' });
  await assert.rejects(db.query('delete from broken'), { sqlCode: 'ACCESS_DENIED' });
  assert.throws(() => db.registerIceberg('BROKEN', '.'), /duplicate/);
  assert.throws(() => db.registerDelta('bad', '.', { version: 2 ** 54 }), RangeError);
  assert.throws(() => new Reyden({ concurrency: 0 }), RangeError);
  assert.throws(() => new Reyden({ cacheBytes: -1 }), RangeError);
});

test('aborting a paused consumer frees its slot before the consumer resumes', async () => {
  const db = new Reyden({ concurrency: 1 });
  const controller = new AbortController();
  const stream = db.stream('select 1 union all select 2', { signal: controller.signal });
  assert.deepEqual((await stream.next()).value, [1]);
  const waiting = db.query('select 3');
  controller.abort();
  assert.deepEqual((await waiting).rows, [[3]]);
  await assert.rejects(stream.next(), { name: 'AbortError' });
  assert.equal(db.stats().running, 0);
});

test('a stream keeps one snapshot while a newer statement reads an append', async (t) => {
  const { delta, engine } = await fixture(t);
  const db = engine({ concurrency: 2 });
  const stream = db.stream('select cost from events');
  const first = await stream.next();
  await delta.append([{ user_id: 1, cost: 81n, note: 'new' }]);
  const next = await db.query('select cost from events');
  const old = [first.value, ...(await Array.fromAsync(stream))];
  assert.deepEqual(old.flat().sort(), [11n, 19n]);
  assert.deepEqual(next.rows.flat().sort(), [11n, 19n, 81n]);
  assert.deepEqual((await db.query('select cost from events')).rows, next.rows);
});

test('timeouts cover queued work and release the queue position', async (t) => {
  const db = new Reyden({ concurrency: 1 });
  const stream = db.stream('select 1');
  await stream.next();
  t.after(() => stream.return());
  const keepAlive = setTimeout(() => {}, 1000);
  t.after(() => clearTimeout(keepAlive));
  await assert.rejects(db.query('select 2', { timeoutMs: 10 }), { name: 'TimeoutError' });
  assert.equal(db.stats().queued, 0);
});

test('expired waiters skip planning and pass the slot on before timers run', async (t) => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const db = new Reyden({ concurrency: 1 });
  const held = db.stream('select 1');
  await held.next();
  const expired = { timeoutMs: 30_000 };
  const query = assert.rejects(db.query('invalid sql', expired), { name: 'TimeoutError' });
  const stream = assert.rejects(db.stream('select 2', expired).next(), { name: 'TimeoutError' });
  const next = db.query('select 3');
  assert.equal(db.stats().queued, 3);
  now += 30_000;
  await held.return();
  await Promise.all([query, stream]);
  assert.deepEqual((await next).rows, [[3]]);
  assert.equal(db.stats().queued, 0);
  assert.equal(db.stats().running, 0);
});

test('a scan that crosses its deadline cannot deliver a result or a stream row', async (t) => {
  const { delta } = await fixture(t);
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const scan = delta.scanColumnar.bind(delta);
  t.mock.method(delta, 'scanColumnar', async function* (options) {
    for await (const batch of scan(options)) {
      now += 30_000;
      yield batch;
    }
  });
  const db = new Reyden({ concurrency: 1, cacheBytes: 0 }).registerDelta('events', delta);
  const sql = 'select cost from events';
  await assert.rejects(db.query(sql, { timeoutMs: 30_000 }), { name: 'TimeoutError' });
  await assert.rejects(db.stream(sql, { timeoutMs: 30_000 }).next(), { name: 'TimeoutError' });
  assert.equal(db.stats().running, 0);
  assert.deepEqual((await db.query('select 1')).rows, [[1]]);
});

test(
  'watch follows both formats, skips unchanged versions and stops on abort',
  { timeout: 30000 },
  async (t) => {
    const { delta, iceberg, engine } = await fixture(t);
    const db = engine({ metadataTtlMs: 60000 }).registerDelta('unused', './missing');
    const controller = new AbortController();
    const updates = db.watch(dashboard, { intervalMs: 10, signal: controller.signal });
    const first = (await updates.next()).value;
    assert.equal(db.stats().running, 0);
    const pending = updates.next();
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(db.stats().cache.hits, 0);
    await delta.append([{ user_id: 1, cost: 15n, note: null }]);
    const second = (await pending).value;
    assert.equal(second.snapshots.events.version, first.snapshots.events.version + 1n);
    assert.deepEqual(second.rows, [
      ['Oslo', 26n],
      ['Paris', 19n],
    ]);
    await iceberg.deleteWhere({ op: 'eq', column: ['id'], value: 1 });
    assert.deepEqual((await updates.next()).value.rows, [['Paris', 19n]]);
    const next = updates.next();
    controller.abort();
    await assert.rejects(next, { name: 'AbortError' });
    assert.equal(db.stats().running, 0);
    const pinned = db.registerDelta('pinned', delta).watch('select count(*) from pinned');
    assert.equal((await pinned.next()).done, false);
    assert.equal((await pinned.next()).done, true);
  },
);

test(
  'closing a watch interrupts a pending poll even when no commits arrive',
  { timeout: 3000 },
  async (t) => {
    const { engine } = await fixture(t);
    const db = engine();
    const updates = db.watch('select cost from events', { intervalMs: 60_000 });
    await updates.next();
    const waiting = updates.next();
    const close = updates.return();
    assert.equal((await waiting).done, true);
    assert.equal((await close).done, true);
    assert.equal(db.stats().running, 0);
  },
);

test('closing a queued cursor withdraws it immediately', { timeout: 3000 }, async (t) => {
  const db = new Reyden({ concurrency: 1 });
  const active = db.stream('select 1');
  await active.next();
  t.after(() => active.return());
  for (const cursor of [db.watch('select 2'), db.stream('select 3')]) {
    const waiting = cursor.next();
    assert.equal(db.stats().queued, 1);
    await cursor.return();
    assert.equal((await waiting).done, true);
    assert.equal(db.stats().queued, 0);
    assert.equal(db.stats().running, 1);
  }
});

test('a paused stream never blocks another cold scan', { timeout: 3000 }, async (t) => {
  const { engine } = await fixture(t);
  const db = engine({ concurrency: 2 });
  const sql = 'select cost from events';
  const active = db.stream(sql);
  await active.next();
  t.after(() => active.return());
  assert.deepEqual((await db.query(sql)).rows.flat().sort(), [11n, 19n]);
  assert.equal(db.stats().cache.entries, 1);
});

test('an explicit iterator error interrupts a queued read and preserves the error', async (t) => {
  const db = new Reyden({ concurrency: 1 });
  const active = db.stream('select 1');
  await active.next();
  t.after(() => active.return());
  const watch = db.watch('select 2');
  const pending = watch.next();
  const failure = new Error('consumer stopped');
  await assert.rejects(watch.throw(failure), (error) => error === failure);
  assert.equal((await pending).done, true);
  assert.equal(db.stats().queued, 0);
});

test('a pinned Delta handle can select an earlier version and a fixed watch ends', async (t) => {
  const { delta } = await fixture(t);
  const db = new Reyden().registerDelta('original', delta, { version: 0n });
  const updates = await Array.fromAsync(db.watch('select count(*) from original'));
  assert.equal(updates.length, 1);
  assert.equal(updates[0].snapshots.original.version, 0n);
  assert.deepEqual(updates[0].rows, [[0n]]);
  assert.throws(() => db.registerDelta('negative', delta, { version: -1n }), RangeError);
});

test(
  'canceling an active Delta scan leaves its dashboard readers one replacement',
  { timeout: 5000 },
  async (t) => {
    const { delta } = await fixture(t);
    const started = Promise.withResolvers();
    const scan = delta.scanColumnar.bind(delta);
    let scans = 0;
    t.mock.method(delta, 'scanColumnar', async function* (options) {
      if (++scans === 1) {
        started.resolve();
        await new Promise((resolve) => options.signal.addEventListener('abort', resolve, { once: true }));
        options.signal.throwIfAborted();
      }
      yield* scan(options);
    });
    const db = new Reyden({ concurrency: 8 }).registerDelta('events', delta);
    const sql = 'select sum(cost) from events';
    const controller = new AbortController();
    const first = db.query(sql, { signal: controller.signal });
    await started.promise;
    const readers = Promise.all(Array.from({ length: 7 }, () => db.query(sql)));
    await new Promise(setImmediate);
    assert.equal(db.stats().running, 8);
    controller.abort();
    await assert.rejects(first, { name: 'AbortError' });
    for (const result of await readers) assert.deepEqual(result.rows, [[30n]]);
    assert.equal(scans, 2);
    assert.equal(db.stats().cache.hits, 6);
    assert.equal(db.stats().running, 0);
  },
);
