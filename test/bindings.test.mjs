import assert from 'node:assert/strict';
import { test } from 'node:test';
import { memorySource } from 'iceberg-sql';
import { binary, decimal, Reyden } from 'reyden-typescript';
import { fixture } from './fixture.mjs';

test('queued queries use the bindings submitted for each Iceberg and Delta join', async (t) => {
  const { engine } = await fixture(t);
  const db = engine({ concurrency: 1, metadataTtlMs: 60000 });
  const options = { parameters: [0] };
  const sql = 'select city, cost from people join events on people.id = events.user_id where id = $1';
  const queries = [];
  for (let i = 0; i < 12; i++) {
    options.parameters[0] = (i % 2) + 1;
    queries.push(db.query(sql, options));
  }
  options.parameters = [99];
  for (const [i, result] of (await Promise.all(queries)).entries()) {
    assert.deepEqual(result.rows, [i % 2 ? ['Paris', 19n] : ['Oslo', 11n]]);
  }
});

test('nested parameters retain decimal and binary values without copying a whole backing store', async () => {
  const bytes = new Uint8Array(new SharedArrayBuffer(65536), 10, 2);
  bytes.set([1, 2]);
  const price = decimal('19.95');
  const fields = { price, image: { kind: 'binary', bytes } };
  const parameters = [{ kind: 'struct', fields }];
  const pending = new Reyden().query('select $1', { parameters });
  bytes.fill(0);
  price.coefficient = 5n;
  const [[item]] = (await pending).rows;
  assert.deepEqual(item.fields.price, decimal('19.95'));
  assert.deepEqual(item.fields.image.bytes, Uint8Array.of(1, 2));
  assert.ok(item.fields.image.bytes.buffer.byteLength < bytes.buffer.byteLength);
});

test('a stream keeps its initial values when earlier rows and inputs change', async () => {
  const db = new Reyden();
  const parameters = [binary(Uint8Array.of(2, 5))];
  const rows = db.stream('select $1 from (values (1), (2)) as t(n)', { parameters });
  parameters[0].bytes[0] = 7;
  const first = (await rows.next()).value;
  assert.deepEqual(first[0].bytes, Uint8Array.of(2, 5));
  first[0].bytes[1] = 9;
  assert.deepEqual((await rows.next()).value[0].bytes, Uint8Array.of(2, 5));
  await rows.return();
});

test('watches isolate filters and projected values across versions and output edits', async (t) => {
  let version = 1n;
  const db = new Reyden().registerSnapshot('sales', async () => ({
    identity: 'orders',
    snapshot: { format: 'enzyme', version },
    source: memorySource([{ name: 'cost', type: 'bigint' }], [[7n], [12n], [20n]]),
  }));
  const parameters = [10n, binary(Uint8Array.of(11))];
  const updates = db.watch('select cost, $2 from sales where cost >= $1 order by cost', {
    parameters,
    intervalMs: 1,
    signal: AbortSignal.timeout(5000),
  });
  t.after(() => updates.return());
  const first = (await updates.next()).value;
  assert.deepEqual(
    first.rows.map(([cost]) => cost),
    [12n, 20n],
  );
  first.rows[0][1].bytes.fill(42);
  parameters[0] = 20n;
  version++;
  const next = (await updates.next()).value;
  assert.deepEqual(
    next.rows.map(([cost, b]) => [cost, b.bytes[0]]),
    [
      [12n, 11],
      [20n, 11],
    ],
  );
});

test('explain and analyze retain their own parameter list while queued', async () => {
  const db = new Reyden({ concurrency: 1 });
  for (const method of ['explain', 'explainAnalyze']) {
    const parameters = [3n];
    const pending = db[method]('select $1 + 1 as next_value', { parameters });
    parameters.length = 0;
    assert.equal((await pending).operator, 'Project');
  }
});
