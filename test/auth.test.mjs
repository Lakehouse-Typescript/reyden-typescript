import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { test } from 'node:test';
import { promisify } from 'node:util';
import { Reyden } from 'reyden-typescript';
import { bearerToken, createReydenServer } from 'reyden-typescript/http';
import { dashboard, fixture } from './fixture.mjs';

const path = '/api/2.0/sql/warehouses/local/statements';

async function serve(t, db, options) {
  const server = createReydenServer(db, options).listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const base = 'http://127.0.0.1:' + server.address().port;
  return async (token, payload, target = path, status = 200) => {
    const headers = { 'content-type': 'application/json' };
    if (token) headers.authorization = 'Bearer ' + token;
    const result = await fetch(base + target, {
      headers,
      method: payload === undefined ? 'GET' : 'POST',
      body: JSON.stringify(payload),
    });
    const body = await result.json();
    assert.equal(result.status, status, JSON.stringify(body));
    if (status === 401) assert.equal(result.headers.get('www-authenticate'), 'Bearer realm="reyden"');
    return body;
  };
}

test('service identity authenticates requests before parsing SQL or admitting work', async (t) => {
  const db = new Reyden();
  assert.throws(() => bearerToken(''), /bearer token/);
  assert.throws(() => bearerToken('two words'), /bearer token/);
  assert.throws(() => createReydenServer(db, { authenticate: null }), /authenticate/);
  const request = await serve(t, db, { authenticate: bearerToken('app.token_42+=') });
  for (const token of [undefined, 'invalid', 'two words']) {
    await request(token, {}, path, 401);
    await request(token, undefined, '/metrics', 401);
  }
  const answer = await request('app.token_42+=', { statement: 'select 1' });
  assert.deepEqual(answer.result.data_array, [['1']]);
  assert.equal((await request('app.token_42+=', undefined, '/metrics')).running, 0);
});

test('table grants apply before planning and cached results stay with their owner and grants', async (t) => {
  const { engine } = await fixture(t);
  const db = engine({ metadataTtlMs: 60000 });
  const users = new Map([
    ['editor', { subject: 'a', tables: ['PEOPLE', 'events'], monitor: true }],
    ['renewed', { subject: 'a', tables: ['events', 'people', 'people'] }],
    ['reduced', { subject: 'a', tables: ['people'] }],
    ['viewer', { subject: 'b', tables: ['people', 'events'] }],
    ['empty', { subject: 'c', tables: [] }],
  ]);
  const request = await serve(t, db, {
    chunkRows: 1,
    authenticate: async (token) => users.get(token) ?? null,
  });
  const result = await request('editor', { statement: dashboard });
  assert.deepEqual(result.result.data_array, [['Paris', '19']]);
  const id = path + '/' + result.statement_id;
  const next = result.result.next_chunk_internal_link;
  assert.deepEqual(await request('renewed', undefined, id), result);
  assert.deepEqual((await request('renewed', undefined, next)).data_array, [['Oslo', '11']]);
  for (const token of ['viewer', 'reduced']) {
    await request(token, undefined, id, 404);
    await request(token, undefined, next, 404);
    await request(token, {}, id + '/cancel', 404);
    await request(token, undefined, '/metrics', 403);
  }
  assert.equal((await request('editor', undefined, '/metrics')).cache.entries, 2);
  assert.equal((await request('reduced', { statement: dashboard })).status.state, 'FAILED');
  assert.equal((await request('empty', { statement: 'select * from people' })).status.state, 'FAILED');
  assert.deepEqual(
    (await request('reduced', { statement: 'select count(*) from PEOPLE' })).result.data_array,
    [['2']],
  );
  const cte = await request('empty', { statement: 'with people as (select 3 as n) select n from people' });
  assert.deepEqual(cte.result.data_array, [['3']]);
  await request('viewer', { statement: dashboard, allowedTables: ['people'] }, path, 400);
});

test('queued work counts toward the per-user limit until its owner cancels', async (t) => {
  const db = new Reyden({ concurrency: 1 });
  const hold = db.stream('select 1');
  await hold.next();
  t.after(() => hold.return());
  const request = await serve(t, db, {
    authenticate: (subject) => ({ subject, tables: '*' }),
    maxActivePerUser: 1,
  });
  const payload = { statement: 'select 2', wait_timeout: '0s' };
  const first = await request('alice', payload);
  const id = path + '/' + first.statement_id;
  await request('alice', payload, path, 429);
  const other = await request('bob', payload);
  await request('bob', {}, id + '/cancel', 404);
  assert.equal(db.stats().queued, 2);
  await request('alice', {}, id + '/cancel');
  assert.equal((await request('alice', undefined, id)).status.state, 'CANCELED');
  assert.equal(db.stats().queued, 1);
  await hold.return();
  assert.deepEqual((await request('bob', undefined, path + '/' + other.statement_id)).result.data_array, [
    ['2'],
  ]);
  assert.deepEqual((await request('alice', { statement: 'select 3' })).result.data_array, [['3']]);
});

test('provider errors, invalid grants and timeout fail closed and recovery works', async (t) => {
  let aborted = false;
  const db = new Reyden();
  const request = await serve(t, db, {
    authTimeoutMs: 30,
    authenticate: async (token, signal) => {
      if (token === 'slow')
        return new Promise(() =>
          signal.addEventListener('abort', () => {
            aborted = true;
          }),
        );
      if (token === 'broken') throw new Error('private provider message');
      if (token === 'empty') return { subject: '', tables: '*' };
      if (token === 'invalid') return { subject: 'user', tables: [null] };
      if (token === 'unknown') return null;
      return { subject: 'user', tables: '*' };
    },
  });
  for (const token of ['broken', 'empty', 'invalid', 'slow']) {
    const error = await request(token, { statement: 'select 1' }, path, 503);
    assert.equal(error.message, 'Authentication unavailable');
  }
  assert.ok(aborted);
  await request('unknown', { statement: 'select 1' }, path, 401);
  assert.equal(db.stats().running, 0);
  assert.equal((await request('valid', { statement: 'select 1' })).status.state, 'SUCCEEDED');
});

test(
  'CLI loads a service token from the named variable and requires it at startup',
  { timeout: 20000 },
  async (t) => {
    const args = ['dist/cli.js', 'serve', '--token-env', 'REYDEN_TEST_TOKEN', '--port', '0'];
    const env = { ...process.env, REYDEN_TEST_TOKEN: '' };
    await assert.rejects(promisify(execFile)(process.execPath, args, { env }), /bearer token/);
    const child = spawn(process.execPath, args, { env: { ...env, REYDEN_TEST_TOKEN: 'local-test-token' } });
    t.after(async () => {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill();
        await once(child, 'exit');
      }
    });
    const [output] = await once(child.stdout, 'data');
    const url = output.toString().trim();
    assert.doesNotMatch(url, /local-test-token/);
    const metrics = new URL('/metrics', url);
    assert.equal((await fetch(metrics)).status, 401);
    const result = await fetch(metrics, { headers: { authorization: 'Bearer local-test-token' } });
    assert.equal((await result.json()).running, 0);
  },
);

test('approved dashboard reuse has separate IDs, owners, links and grant scopes', async (t) => {
  const { engine } = await fixture(t);
  const db = engine();
  const statement = 'select cost from events order by cost';
  const request = await serve(t, db, {
    sharedDashboards: [statement],
    chunkRows: 1,
    authenticate: (subject) => ({
      subject,
      monitor: true,
      tables: subject === 'extra' ? ['people', 'events'] : ['events'],
    }),
  });
  const stats = async () => (await request('alice', undefined, '/metrics')).statements;
  const first = await request('alice', { statement });
  const next = await request('bob', { statement });
  assert.equal((await stats()).reused, 1);
  assert.notEqual(first.statement_id, next.statement_id);
  assert.equal(next.result.next_chunk_internal_link, path + '/' + next.statement_id + '/result/chunks/1');
  assert.deepEqual((await request('bob', undefined, next.result.next_chunk_internal_link)).data_array, [
    ['19'],
  ]);
  await request('bob', undefined, first.result.next_chunk_internal_link, 404);
  assert.deepEqual(await request('alice', undefined, path + '/' + first.statement_id), first);
  assert.deepEqual(await request('bob', undefined, path + '/' + next.statement_id), next);
  await request('extra', { statement });
  await request('bob', { statement: statement + ' ' });
  assert.equal((await stats()).reused, 1);
  db.clearCache();
  await request('bob', { statement });
  assert.equal((await stats()).reused, 1);
});
