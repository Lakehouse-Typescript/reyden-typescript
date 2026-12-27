import { once } from 'node:events';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { promisify } from 'node:util';
import { setTimeout as sleep } from 'node:timers/promises';
import { createReydenServer } from 'reyden-typescript/http';
import { Reyden } from 'reyden-typescript';
import { fixture, dashboard } from './fixture.mjs';

const path = '/api/2.0/sql/warehouses/local/statements';
async function listen(t, db, options) {
  const server = createReydenServer(db, options);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const url = 'http://127.0.0.1:' + server.address().port;
  return async (body, target = path, status = 200) => {
    const response = await fetch(
      url + target,
      body === undefined
        ? {}
        : { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) },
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
      '--cache-bytes',
      '0',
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
