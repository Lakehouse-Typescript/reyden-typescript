import { once } from 'node:events';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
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
    'events=1',
    '--sql',
    dashboard,
  );
  assert.deepEqual(JSON.parse(result.stdout).rows, [
    ['Paris', '19'],
    ['Oslo', '11'],
  ]);
  await assert.rejects(run('query', '--sql', 'select 1', '--version', 'missing=2'), /matching table/);
});
