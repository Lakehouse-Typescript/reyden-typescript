import { once } from 'node:events';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { promisify } from 'node:util';
import { setTimeout as sleep } from 'node:timers/promises';
import { createReydenServer } from 'reyden-typescript/http';
import { Reyden } from 'reyden-typescript';
import { fixture, dashboard, forkEvents } from './fixture.mjs';

const path = '/api/2.0/sql/warehouses/local/statements';
async function listen(t, db, options) {
  const server = createReydenServer(db, options);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const url = 'http://127.0.0.1:' + server.address().port;
  return async (
    body,
    target = path,
    status = 200,
    { signal, prefer, cacheControl, contentType = 'application/json' } = {},
  ) => {
    const response = await fetch(
      url + target,
      body === undefined
        ? { signal, headers: prefer ? { prefer } : {} }
        : {
            signal,
            method: 'POST',
            headers: { 'content-type': contentType, ...(cacheControl && { 'cache-control': cacheControl }) },
            body: JSON.stringify(body),
          },
    );
    const output = await response.json();
    assert.equal(response.status, status, JSON.stringify(output));
    return output;
  };
}

test('execute a real join, poll, page, truncate and inspect cache metrics', async (t) => {
  const { engine } = await fixture(t);
  const request = await listen(t, engine(), { chunkRows: 1 });
  const body = { statement: dashboard, format: 'JSON_ARRAY', disposition: 'INLINE' };
  const first = await request(body);
  assert.equal(first.status.state, 'SUCCEEDED', JSON.stringify(first));
  assert.equal(first.manifest.total_row_count, 2);
  assert.deepEqual(first.result.data_array, [['Paris', '19']]);
  const last = await request(undefined, first.result.next_chunk_internal_link);
  assert.deepEqual(last.data_array, [['Oslo', '11']]);
  assert.equal(last.row_offset, 1);
  assert.deepEqual(await request(undefined, path + '/' + first.statement_id), first);
  const short = await request({ ...body, row_limit: 1 });
  assert.equal(short.manifest.truncated, true);
  assert.equal(short.manifest.total_chunk_count, 1);
  assert.equal((await request(undefined, '/metrics')).cache.hits, 2);
  await request(undefined, path + '/' + first.statement_id + '/result/chunks/2', 404);
});

test('named parameters bind as values and keep exact integers and nulls', async (t) => {
  const request = await listen(t, new Reyden());
  const text = "x' OR true --";
  const result = await request({
    statement:
      "select :id as id, :txt as label, ':txt' as quoted, :id as same_id, :missing as optional, $$:id$$ as raw /* :foo /* :bar */ */ -- :id",
    parameters: [
      { name: 'txt', value: text },
      { name: 'id', type: 'BIGINT', value: '9007199254740993' },
      { name: 'missing' },
    ],
  });
  assert.equal(result.status.state, 'SUCCEEDED', JSON.stringify(result));
  assert.deepEqual(result.result.data_array, [
    ['9007199254740993', text, ':txt', '9007199254740993', null, ':id'],
  ]);
  await request({ statement: 'select 1', format: 'CSV' }, path, 400);
  await request({ statement: 'select :x', parameters: [{ name: 'x', type: 'unknown' }] }, path, 400);
  await request({ statement: 'select :x', parameters: [{ name: 'x' }, { name: 'x' }] }, path, 400);
  const failed = await request({ statement: 'DROP TABLE t' });
  assert.equal(failed.status.state, 'FAILED');
  assert.match(failed.status.error.message, /read query/);
});

test('cancel a queued statement, release capacity and evict old statements', async (t) => {
  const db = new Reyden({ concurrency: 1 });
  const request = await listen(t, db, { maxStatements: 1 });
  const cursor = db.stream('select 1');
  await cursor.next();
  try {
    const pending = await request({ statement: 'select 2', wait_timeout: '0s' });
    assert.equal(pending.status.state, 'RUNNING');
    await request({ statement: 'select 3' }, path, 429);
    const target = path + '/' + pending.statement_id;
    await request({}, target + '/cancel');
    assert.equal((await request(undefined, target)).status.state, 'CANCELED');
    assert.equal(db.stats().queued, 0);
    await cursor.return();
    const completed = await request({ statement: 'select 3' });
    assert.deepEqual(completed.result.data_array, [['3']]);
    await request(undefined, target, 404);
  } finally {
    await cursor.return();
  }
});

test('asynchronous results are available until retention elapses', async (t) => {
  const request = await listen(t, new Reyden(), { retentionMs: 250 });
  const start = await request({ statement: 'select 7', wait_timeout: '0s' });
  const target = path + '/' + start.statement_id;
  let result;
  for (let i = 0; i < 20; i++) {
    result = await request(undefined, target);
    if (result.status.state === 'SUCCEEDED') break;
    await sleep(5);
  }
  assert.deepEqual(result.result.data_array, [['7']]);
  await sleep(270);
  await request(undefined, target, 404);
});

test('CLI accepts both formats and a pinned version', async (t) => {
  const { people, events, delta } = await fixture(t);
  await delta.append([{ user_id: 1, cost: 500n, note: null }]);
  const run = (...args) => promisify(execFile)(process.execPath, ['dist/cli.js', ...args]);
  const result = await run(
    'query',
    '--iceberg',
    'people=' + people,
    '--delta',
    'events=' + events,
    '--version',
    'EVENTS=1',
    '--sql',
    dashboard,
  );
  assert.deepEqual(JSON.parse(result.stdout).rows, [
    ['Paris', '19'],
    ['Oslo', '11'],
  ]);
  await assert.rejects(run('query', '--sql', 'select 1', '--version', 'missing=2'), /matching table/);
});

test('CLI reads a fixed catalog metadata file and can select a historical snapshot', async (t) => {
  const { iceberg } = await fixture(t);
  const latest = await iceberg.append([{ id: 3, city: 'Tokyo' }]);
  const earlier = iceberg.currentSnapshot()['snapshot-id'];
  const run = async (table, ...args) => {
    const { stdout } = await promisify(execFile)(
      process.execPath,
      [
        'dist/cli.js',
        'watch',
        '--iceberg-metadata',
        'people=' + table.metadataLocation,
        '--sql',
        'select city from people order by id',
        ...args,
      ],
      { timeout: 10000 },
    );
    return JSON.parse(stdout);
  };
  const original = await run(iceberg);
  assert.deepEqual(original.rows, [['Oslo'], ['Paris']]);
  assert.equal(original.snapshots.people.snapshotId, String(earlier));
  assert.deepEqual((await run(latest, '--version', 'PEOPLE=' + earlier)).rows, original.rows);
});

test('decimal parameters preserve their precision, scale and trailing zeros', async (t) => {
  const request = await listen(t, new Reyden());
  const body = {
    statement: 'select :amount as amount',
    parameters: [{ name: 'amount', type: 'decimal(22, 3)', value: '9007199254740993.120' }],
  };
  const first = await request(body);
  assert.deepEqual(first.manifest.schema.columns, [
    {
      name: 'amount',
      position: 0,
      type_name: 'DECIMAL',
      type_text: 'DECIMAL(22,3)',
      type_precision: 22,
      type_scale: 3,
    },
  ]);
  assert.deepEqual(first.result.data_array, [['9007199254740993.120']]);
  assert.deepEqual(await request(undefined, path + '/' + first.statement_id), first);
  for (const type of ['DECIMAL(0,0)', 'DECIMAL(39,0)', 'DECIMAL(3,4)', 'DECIMAL(2,-1)']) {
    await request({ ...body, parameters: [{ name: 'amount', type }] }, path, 400);
  }
  await request({ ...body, parameters: null }, path, 400);
});

test('chunk replay preserves escaping, Unicode, nulls and empty results', async (t) => {
  const request = await listen(t, new Reyden(), { chunkRows: 1 });
  const text = 'München 🛶 "quoted"\n\\path';
  const first = await request({
    statement: 'select :label as label union all select null',
    parameters: [{ name: 'label', value: text }],
  });
  const base = path + '/' + first.statement_id;
  assert.deepEqual(first.result.data_array, [[text]]);
  assert.deepEqual(await request(undefined, base + '/result/chunks/0'), first.result);
  const second = await request(undefined, first.result.next_chunk_internal_link);
  assert.deepEqual(second.data_array, [[null]]);
  assert.equal(second.next_chunk_index, undefined);
  const empty = await request({ statement: 'select 1 where false' });
  assert.equal(empty.manifest.total_row_count, 0);
  assert.equal(empty.manifest.truncated, false);
  assert.deepEqual(empty.result.data_array, []);
});

test('HTTP failures distinguish deadlines, result limits and invalid snapshots', async (t) => {
  const { people, engine } = await fixture(t);
  const db = engine({ concurrency: 1, limits: { maxResultRows: 1 } }).registerIceberg('missing', people, {
    snapshotId: 0n,
  });
  const request = await listen(t, db);
  const missing = await request({ statement: 'select * from missing' });
  assert.equal(missing.status.error.error_code, 'BAD_REQUEST');
  const limited = await request({ statement: 'select * from people' });
  assert.equal(limited.status.error.error_code, 'RESOURCE_EXHAUSTED');
  const single = new Reyden({ concurrency: 1, timeoutMs: 20 });
  const blocked = await listen(t, single);
  const cursor = single.stream('select 1', { timeoutMs: 5000 });
  await cursor.next();
  t.after(() => cursor.return());
  const timed = await blocked({ statement: 'select 2' });
  assert.equal(timed.status.error.error_code, 'DEADLINE_EXCEEDED');
  assert.equal(single.stats().queued, 0);
});

test('CLI profiles queries and validates numeric options and JSON numbers', async () => {
  const run = (...args) => promisify(execFile)(process.execPath, ['dist/cli.js', ...args]);
  const sql = ['--sql', 'select $1', '--params', '[42]'];
  const plan = await run('explain', '--analyze', '--timeout-ms', '1000', '--cache-bytes', '0', ...sql);
  assert.equal(JSON.parse(plan.stdout).outputRows, '1');
  await assert.rejects(run('query', '--analyze', ...sql), /with explain/);
  await assert.rejects(run('query', '--timeout-ms', '0', ...sql), /timeoutMs/);
  await assert.rejects(run('query', '--cache-bytes=', ...sql), /integer/);
  await assert.rejects(run('query', '--sql', 'select $1', '--params', '[1e400]'), /JSON scalars/);
});

test(
  'CLI serves a real table with configurable admission and cache settings',
  { timeout: 10000 },
  async (t) => {
    const { events } = await fixture(t);
    const child = spawn(process.execPath, [
      'dist/cli.js',
      'serve',
      '--port',
      '0',
      '--delta',
      'events=' + events,
      '--concurrency',
      '1',
      '--max-queued',
      '0',
      '--cache-entry-bytes',
      '512',
      '--timeout-ms',
      '5000',
    ]);
    t.after(async () => {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill();
        await once(child, 'exit');
      }
    });
    const [address] = await once(child.stdout, 'data');
    const url = address.toString().trim();
    assert.match(url, /^http:\/\/127\.0\.0\.1:\d+\//);
    const response = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ statement: 'select cost from events order by cost' }),
    });
    assert.deepEqual((await response.json()).result.data_array, [['11'], ['19']]);
    const metrics = await (await fetch(new URL('/metrics', url))).json();
    assert.equal(metrics.cache.entries, 0);
    assert.equal(metrics.running, 0);
    const exit = once(child, 'exit');
    child.kill('SIGTERM');
    assert.deepEqual(await exit, [0, null]);
  },
);

test('a CLI watch on a pinned table prints one result and exits', { timeout: 10000 }, async (t) => {
  const { events } = await fixture(t);
  const { stdout } = await promisify(execFile)(
    process.execPath,
    [
      'dist/cli.js',
      'watch',
      '--delta',
      'events=' + events,
      '--version',
      'events=1',
      '--interval-ms',
      '5',
      '--sql',
      'select sum(cost) from events',
    ],
    { timeout: 5000 },
  );
  const result = JSON.parse(stdout);
  assert.deepEqual(result.rows, [['30']]);
  assert.equal(result.snapshots.events.version, '1');
});

test('byte_limit keeps whole UTF-8 rows and links only to available chunks', async (t) => {
  const request = await listen(t, new Reyden(), { chunkRows: 1 });
  const statement = "select '🛶' as label union all select null union all select 'last'";
  const firstBytes = Buffer.byteLength(JSON.stringify(['🛶']));
  const twoBytes = firstBytes + Buffer.byteLength('[null]');
  const empty = await request({ statement, byte_limit: firstBytes - 1 });
  assert.equal(empty.manifest.truncated, true);
  assert.equal(empty.manifest.total_row_count, 0);
  assert.deepEqual(empty.result.data_array, []);
  const first = await request({ statement, byte_limit: firstBytes });
  assert.deepEqual(first.result.data_array, [['🛶']]);
  assert.equal(first.result.next_chunk_internal_link, undefined);
  const two = await request({ statement, byte_limit: twoBytes });
  assert.equal(two.manifest.total_chunk_count, 2);
  assert.equal(two.manifest.truncated, true);
  const second = await request(undefined, two.result.next_chunk_internal_link);
  assert.deepEqual(second.data_array, [[null]]);
  assert.equal(second.next_chunk_index, undefined);
  assert.equal(
    (await request({ statement, byte_limit: twoBytes, row_limit: 1 })).manifest.total_row_count,
    1,
  );
  const all = await request({ statement, byte_limit: twoBytes + Buffer.byteLength('["last"]') });
  assert.equal(all.manifest.truncated, false);
  for (const byte_limit of [0, -1, 1.5, 2 ** 53, '100', null]) {
    await request({ statement, byte_limit }, path, 400);
  }
});

test('disconnecting before a statement ID arrives withdraws queued work', { timeout: 5000 }, async (t) => {
  const db = new Reyden({ concurrency: 1, maxQueued: 1 });
  const cursor = db.stream('select 1');
  await cursor.next();
  const request = await listen(t, db, { maxStatements: 1 });
  const controller = new AbortController();
  try {
    const waiting = request({ statement: 'select 2' }, path, 200, { signal: controller.signal });
    for (let i = 0; i < 100 && !db.stats().queued; i++) await sleep(5);
    assert.equal(db.stats().queued, 1);
    controller.abort();
    await assert.rejects(waiting, { name: 'AbortError' });
    for (let i = 0; i < 100 && db.stats().queued; i++) await sleep(5);
    assert.equal(db.stats().queued, 0);
    const accepted = await request({ statement: 'select 3', wait_timeout: '0s' });
    assert.equal(db.stats().queued, 1);
    await cursor.return();
    const polled = await request(undefined, path + '/' + accepted.statement_id);
    assert.deepEqual(polled.result.data_array, [['3']]);
  } finally {
    await cursor.return();
  }
});

test('malformed requests leave the previous result available', async (t) => {
  const request = await listen(t, new Reyden(), { maxStatements: 1 });
  const original = await request({ statement: 'select 42' });
  const parameter = { name: 'x', value: '42' };
  for (const body of [
    null,
    {},
    { statement: ' ' },
    { statement: 'select 1', row_limit: '1' },
    { statement: 'select 1', wait_timeout: '51s' },
    { statement: 'select :x', parameters: [{ name: 'x', value: 42 }] },
    { statement: 'select :missing', parameters: [parameter] },
    { statement: 'select :x, $1', parameters: [parameter] },
    { statement: 'select :x /* unfinished', parameters: [parameter] },
    { statement: 'select :x, $tag$unfinished', parameters: [parameter] },
    { statement: 'x'.repeat(1024 * 1024) },
  ]) {
    assert.equal((await request(body, path, 400)).error_code, 'BAD_REQUEST');
  }
  await request({ statement: 'select 1' }, path, 400, { contentType: 'text/plain' });
  assert.deepEqual(await request(undefined, path + '/' + original.statement_id), original);
});

test('named markers respect doubled quotes and preserve nested exact values', async (t) => {
  const request = await listen(t, new Reyden());
  const answer = await request({
    statement: "select 'it''s :id' as label, array(:id, null) as ids",
    parameters: [{ name: 'id', type: 'BIGINT', value: '9007199254740993' }],
  });
  const [[label, ids]] = answer.result.data_array;
  assert.equal(label, "it's :id");
  assert.equal(answer.manifest.schema.columns[1].type_name, 'ARRAY');
  assert.deepEqual(JSON.parse(ids).elements, ['9007199254740993', null]);
});

test(
  'server accounts for pending encoders and releases bytes on cancellation',
  { timeout: 20000 },
  async (t) => {
    const { delta } = await fixture(t);
    const db = new Reyden({ concurrency: 2 }).registerDelta('events', delta);
    const entered = Promise.withResolvers();
    t.mock.method(delta, 'scanColumnar', async function* ({ signal }) {
      yield { rowCount: 1, columns: { note: ['x'.repeat(800)] } };
      entered.resolve();
      await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      signal.throwIfAborted();
    });
    const request = await listen(t, db, { maxResultBytes: 1024 });
    const held = await request({ statement: 'select note from events', wait_timeout: '0s' });
    await entered.promise;
    const metrics = async () => (await request(undefined, '/metrics')).statements;
    assert.equal((await metrics()).pendingBytes, 804);
    const other = await request({ statement: 'select 42' });
    assert.equal(other.status.error.error_code, 'RESOURCE_EXHAUSTED');
    assert.equal((await metrics()).pendingBytes, 804);
    await request({}, path + '/' + held.statement_id + '/cancel');
    assert.equal((await request(undefined, path + '/' + held.statement_id)).status.state, 'CANCELED');
    assert.equal((await metrics()).pendingBytes, 0);
    assert.deepEqual((await request({ statement: 'select 42' })).result.data_array, [['42']]);
    const stats = await metrics();
    assert.ok(stats.bytes > 0 && stats.peakBytes <= 1024);
    assert.equal(stats.active, 0);
  },
);

test('HTTP evicts completed results in order and charges the manifest against the statement limit', async (t) => {
  const request = await listen(t, new Reyden(), { maxResultBytes: 600, maxInlineBytes: 450 });
  const first = await request({ statement: 'select 1' });
  const second = await request({ statement: 'select 2' });
  assert.deepEqual(second.result.data_array, [['2']]);
  await request(undefined, path + '/' + first.statement_id, 404);
  assert.deepEqual(await request(undefined, path + '/' + second.statement_id), second);
  const before = (await request(undefined, '/metrics')).statements;
  assert.equal(before.evicted, 1);
  assert.equal(before.retained, 1);
  const large = await request({ statement: "select repeat('x', 220) as label" });
  assert.equal(large.status.error.error_code, 'RESOURCE_EXHAUSTED');
  assert.equal(large.manifest, undefined);
  assert.equal((await request(undefined, '/metrics')).statements.pendingBytes, 0);
  const tiny = await listen(t, new Reyden(), { maxResultBytes: 1 });
  assert.equal((await tiny({ statement: 'select 1' })).status.error.error_code, 'RESOURCE_EXHAUSTED');
});

test('HTTP truncation still applies SQL limits and recovers after a late error', async (t) => {
  const db = new Reyden({ limits: { maxResultRows: 1 } });
  const request = await listen(t, db);
  const result = await request({ statement: 'select 1 union all select 2', row_limit: 1 });
  assert.equal(result.status.error.error_code, 'RESOURCE_EXHAUSTED');
  const metrics = await request(undefined, '/metrics');
  assert.equal(metrics.statements.pendingBytes + metrics.statements.bytes + metrics.running, 0);
  assert.deepEqual((await request({ statement: 'select 3' })).result.data_array, [['3']]);
});

test(
  'waiting status polls detach independently and wake together on cancellation',
  { timeout: 20000 },
  async (t) => {
    const db = new Reyden({ concurrency: 1 });
    const cursor = db.stream('select 1');
    await cursor.next();
    const request = await listen(t, db);
    const waiters = async (count) => {
      for (let i = 0; i < 100; i++) {
        if ((await request(undefined, '/metrics')).statements.waiting === count) return;
        await sleep(5);
      }
      assert.fail('expected ' + count + ' waiting requests');
    };
    try {
      const job = await request({ statement: 'select 2', wait_timeout: '0s' });
      const target = path + '/' + job.statement_id;
      const poll = (signal) => request(undefined, target, 200, { prefer: 'respond-async, wait=10', signal });
      const abort = new AbortController();
      const detached = poll(abort.signal);
      const watching = Promise.all([poll(), poll()]);
      await waiters(3);
      abort.abort();
      await assert.rejects(detached, { name: 'AbortError' });
      await waiters(2);
      assert.equal(db.stats().queued, 1);
      assert.equal((await request(undefined, target, 200, { prefer: 'wait=0' })).status.state, 'RUNNING');
      await request({}, target + '/cancel');
      for (const result of await watching) assert.equal(result.status.state, 'CANCELED');
      await waiters(0);
      assert.equal(db.stats().queued, 0);
      const next = await request({ statement: 'select 3', wait_timeout: '0s' });
      const done = request(undefined, path + '/' + next.statement_id, 200, { prefer: 'wait=10' });
      await waiters(1);
      await cursor.return();
      assert.deepEqual((await done).result.data_array, [['3']]);
      await waiters(0);
    } finally {
      await cursor.return();
    }
  },
);

test('a no-cache submission refreshes both tables while earlier pages keep their snapshots', async (t) => {
  const { engine, iceberg, delta } = await fixture(t);
  const request = await listen(t, engine({ metadataTtlMs: 60000 }), { chunkRows: 1 });
  const body = { statement: dashboard };
  const first = await request(body);
  assert.deepEqual(first.result.data_array, [['Paris', '19']]);
  await Promise.all([
    iceberg.append([{ id: 3, city: 'Lisbon' }]),
    delta.append([{ user_id: 3, cost: 100n, note: 'new' }]),
  ]);
  const cached = await request(body);
  assert.equal(cached.manifest.total_row_count, 2);
  const latest = await request(body, path, 200, { cacheControl: 'max-age=60, No-Cache' });
  assert.equal(latest.manifest.total_row_count, 3);
  assert.deepEqual(latest.result.data_array, [['Lisbon', '100']]);
  assert.deepEqual((await request(body)).result.data_array, latest.result.data_array);
  assert.deepEqual((await request(undefined, first.result.next_chunk_internal_link)).data_array, [
    ['Oslo', '11'],
  ]);
  assert.deepEqual(await request(undefined, path + '/' + first.statement_id), first);
});

test('dashboard reuse follows commits, parameters, limits and explicit refresh', async (t) => {
  const { engine, iceberg, delta } = await fixture(t);
  const statement = dashboard.replace('GROUP BY', 'WHERE e.cost >= :minimum GROUP BY');
  const request = await listen(t, engine(), { sharedDashboards: [statement] });
  const query = (min, options = {}, cacheControl) =>
    request(
      { statement, parameters: [{ name: 'minimum', type: 'BIGINT', value: String(min) }], ...options },
      path,
      200,
      { cacheControl },
    );
  const reused = async () => (await request(undefined, '/metrics')).statements.reused;
  const first = await query(0);
  assert.deepEqual((await query(0)).result, first.result);
  assert.equal(await reused(), 1);
  assert.deepEqual((await query(15)).result.data_array, [['Paris', '19']]);
  assert.equal((await query(0, { row_limit: 1 })).manifest.total_row_count, 1);
  assert.equal((await query(0, { byte_limit: 1 })).manifest.total_row_count, 0);
  assert.deepEqual((await query(0, {}, 'no-cache')).result, first.result);
  assert.equal(await reused(), 1);
  await delta.append([{ user_id: 1, cost: 25n, note: 'new' }]);
  assert.deepEqual((await query(0)).result.data_array, [
    ['Oslo', '36'],
    ['Paris', '19'],
  ]);
  assert.equal(await reused(), 1);
  await iceberg.deleteWhere({ op: 'eq', column: ['id'], value: 1 });
  assert.deepEqual((await query(0)).result.data_array, [['Paris', '19']]);
  assert.equal(await reused(), 1);
  assert.deepEqual((await query(0)).result.data_array, [['Paris', '19']]);
  assert.equal(await reused(), 2);
  assert.deepEqual(await request(undefined, path + '/' + first.statement_id), first);
});

test('dashboard reuse distinguishes two Delta histories with the same version', async (t) => {
  const { original, restored } = await forkEvents(t);
  let table = original;
  const db = new Reyden().registerDelta('events', async () => table);
  const statement = 'SELECT SUM(cost) FROM events';
  const request = await listen(t, db, { sharedDashboards: [statement] });
  const prior = await request({ statement });
  assert.deepEqual(prior.result.data_array, [['31']]);
  table = restored;
  assert.deepEqual((await request({ statement })).result.data_array, [['530']]);
  assert.equal((await request(undefined, '/metrics')).statements.reused, 0);
  assert.deepEqual((await request({ statement })).result.data_array, [['530']]);
  assert.equal((await request(undefined, '/metrics')).statements.reused, 1);
  assert.deepEqual(await request(undefined, path + '/' + prior.statement_id), prior);
});

test('a retained result is the only backing store for approved dashboards', async (t) => {
  const db = new Reyden();
  const statement = 'select 1';
  assert.throws(() => createReydenServer(db, { sharedDashboards: statement }), /array/);
  assert.throws(() => createReydenServer(db, { sharedDashboards: [' '] }), /template/);
  const request = await listen(t, db, { maxStatements: 2, sharedDashboards: [statement] });
  for (const sql of [statement, 'select 2', 'select 3', statement]) {
    assert.equal((await request({ statement: sql })).status.state, 'SUCCEEDED');
  }
  const { statements } = await request(undefined, '/metrics');
  assert.equal(statements.evicted, 2);
  assert.equal(statements.reused, 0);
});

// Disable scan caching so each execution reaches the real Delta adapter.
// Hold its first read while the other clients receive their statement IDs.
async function dashboardBurst(t, beforeScan) {
  const { delta } = await fixture(t);
  const db = new Reyden({ cacheBytes: 0 }).registerDelta('events', delta);
  const statement = 'select cost from events order by cost';
  const request = await listen(t, db, { sharedDashboards: [statement], chunkRows: 1 });
  const started = Promise.withResolvers();
  const scan = delta.scanColumnar.bind(delta);
  let scans = 0;
  t.mock.method(delta, 'scanColumnar', async function* (options) {
    started.resolve();
    await beforeScan(++scans);
    yield* scan(options);
  });
  const submit = async () => (await request({ statement, wait_timeout: '0s' })).statement_id;
  const first = await submit();
  await started.promise;
  const readers = [];
  for (let i = 0; i < 5; i++) readers.push(await submit());
  return {
    first,
    readers,
    request,
    statement,
    scans: () => scans,
    cancel: (id) => request({}, path + '/' + id + '/cancel'),
    poll: (id) => request(undefined, path + '/' + id, 200, { prefer: 'wait=5' }),
    metrics: async () => (await request(undefined, '/metrics')).statements,
  };
}

test('a cold dashboard burst runs once and gives each reader its own pages and byte charge', async (t) => {
  const gate = Promise.withResolvers();
  const { first, readers, request, statement, scans, cancel, poll, metrics } = await dashboardBurst(
    t,
    () => gate.promise,
  );
  try {
    const canceled = readers.pop();
    await cancel(canceled);
    assert.equal((await poll(canceled)).status.state, 'CANCELED');
    assert.equal((await metrics()).active, 5);
    assert.equal(scans(), 1);
  } finally {
    gate.resolve();
  }
  const ids = [first, ...readers];
  const results = await Promise.all(ids.map(poll));
  assert.equal(new Set(ids).size, ids.length);
  for (const { statement_id, result } of results) {
    assert.deepEqual(result.data_array, [['11']]);
    assert.equal(result.next_chunk_internal_link, path + '/' + statement_id + '/result/chunks/1');
    assert.deepEqual((await request(undefined, result.next_chunk_internal_link)).data_array, [['19']]);
  }
  const stats = await metrics();
  assert.equal(stats.reused, readers.length);
  assert.equal(stats.active + stats.pendingBytes, 0);
  await request({ statement });
  assert.equal((await metrics()).bytes, stats.bytes + stats.bytes / ids.length);
  assert.equal(scans(), 1);
});

test('canceling a dashboard producer lets readers share one replacement before its scan returns', async (t) => {
  const gate = Promise.withResolvers();
  const { first, readers, scans, cancel, poll, metrics } = await dashboardBurst(t, (n) =>
    n === 1 ? gate.promise : undefined,
  );
  try {
    await cancel(first);
    for (const job of await Promise.all(readers.map(poll))) {
      assert.deepEqual(job.result.data_array, [['11']]);
    }
    assert.equal(scans(), 2);
    assert.equal((await metrics()).reused, readers.length - 1);
  } finally {
    gate.resolve();
  }
  assert.equal((await poll(first)).status.state, 'CANCELED');
  assert.equal((await metrics()).active, 0);
});

test('two failed dashboard attempts release the remaining readers to run independently', async (t) => {
  const failing = Promise.withResolvers();
  const fallback = Promise.withResolvers();
  const { first, readers, scans, poll, metrics } = await dashboardBurst(t, (n) =>
    n <= 2 ? failing.promise : fallback.promise,
  );
  try {
    failing.reject(new Error('read failed'));
    for (const id of [first, readers.shift()]) assert.equal((await poll(id)).status.state, 'FAILED');
    assert.equal(scans(), 2 + readers.length);
  } finally {
    fallback.resolve();
  }
  for (const job of await Promise.all(readers.map(poll))) assert.equal(job.status.state, 'SUCCEEDED');
  assert.equal((await metrics()).reused, 0);
});
