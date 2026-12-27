import assert from 'node:assert/strict';
import { test } from 'node:test';
import { columnVector } from 'iceberg-sql';
import { ScanCache } from '../dist/cache.js';
import { fixture, dashboard } from './fixture.mjs';

const columns = [{ name: 'n', type: 'integer' }];
const batch = (value) => ({ rowCount: 1, vectors: [columnVector([value])] });

function setup(scan, budget = 4096) {
  const cache = new ScanCache(budget);
  const source = { columns, scan };
  const read = (reader = {}, signal) => cache.wrap(source, reader).scan({ columns, signal });
  const values = (reader, signal) => Array.fromAsync(read(reader, signal), (b) => b.vectors[0].get(0));
  const stream = (signal) => cache.wrap(source).scan({ columns, signal });
  return { cache, read, values, stream };
}

test('a burst of mixed-format joins reads each cold projection once', async (t) => {
  const { engine } = await fixture(t);
  const db = engine({ concurrency: 16 });
  const results = await Promise.all(Array.from({ length: 16 }, () => db.query(dashboard)));
  for (const result of results)
    assert.deepEqual(result.rows, [
      ['Paris', 19n],
      ['Oslo', 11n],
    ]);
  const { hits, misses, entries } = db.stats().cache;
  assert.deepEqual({ hits, misses, entries }, { hits: 30, misses: 2, entries: 2 });
});

test('canceling a waiting reader leaves the original scan and other readers intact', async () => {
  let scans = 0;
  const { read, values, cache } = setup(async function* () {
    scans++;
    yield batch(1);
    yield batch(2);
  });
  const leader = read();
  await leader.next();
  const controller = new AbortController();
  const canceled = values({}, controller.signal);
  const follower = values();
  controller.abort();
  await assert.rejects(canceled, { name: 'AbortError' });
  await Array.fromAsync(leader);
  assert.deepEqual(await follower, [1, 2]);
  assert.equal(scans, 1);
  assert.equal(cache.stats().hits, 1);
});

test('short, failed and aborted scans release waiters without publishing partial results', async () => {
  for (const reason of ['limit', 'failure', 'abort']) {
    let scans = 0;
    const { read, values, cache } = setup(async function* () {
      const first = ++scans === 1;
      yield batch(1);
      if (first && reason === 'failure') throw new Error('read failed');
      if (!first) yield batch(2);
    });
    const controller = new AbortController();
    const leader = read({}, controller.signal);
    await leader.next();
    const followers = Promise.all(Array.from({ length: 8 }, () => values()));
    if (reason === 'limit') await leader.return();
    if (reason === 'failure') await assert.rejects(leader.next(), /read failed/);
    if (reason === 'abort') {
      controller.abort();
      await assert.rejects(leader.next(), { name: 'AbortError' });
    }
    for (const rows of await followers) assert.deepEqual(rows, [1, 2]);
    assert.equal(cache.stats().entries, 1);
    assert.equal(cache.stats().hits, 7);
    assert.equal(scans, 2);
  }
});

test(
  'a completed stream serves waiting and new readers while the first scan is blocked',
  { timeout: 3000 },
  async () => {
    let scans = 0;
    const { read, values, cache, stream } = setup(async function* () {
      scans++;
      yield batch(1);
      yield batch(2);
    });
    const leader = read();
    await leader.next();
    const waiting = values();
    // Streams do not own a fill, but can finish and publish one first.
    await Array.fromAsync(stream());
    assert.deepEqual(await waiting, [1, 2]);
    assert.deepEqual(await values(), [1, 2]);
    assert.equal(scans, 2);
    assert.equal(cache.stats().hits, 2);
    await leader.return();
  },
);

test('a second short scan lets the remaining waiters read independently', { timeout: 3000 }, async () => {
  let scans = 0;
  const { read, cache } = setup(async function* () {
    scans++;
    yield batch(1);
  });
  const leader = read();
  await leader.next();
  const replacement = read();
  const first = replacement.next();
  const others = [read(), read()];
  const pending = others.map((cursor) => cursor.next());
  await leader.return();
  await first;
  assert.equal(scans, 2);
  await replacement.return();
  await Promise.all(pending);
  assert.equal(scans, 4);
  await Promise.all(others.map((cursor) => cursor.return()));
  assert.equal(cache.stats().entries, 0);
});

test('clearing during a scan wakes waiters and keeps pre-clear reads out of the cache', async () => {
  let scans = 0;
  const { read, values, cache } = setup(async function* () {
    yield batch(++scans);
  });
  const leader = read();
  await leader.next();
  const follower = values();
  cache.clear();
  assert.deepEqual(await follower, [2]);
  assert.equal(cache.stats().entries, 0);
  assert.deepEqual(await values(), [3]);
  await leader.next();
  assert.deepEqual(await values(), [3]);
});

test('a self-join and an oversized scan can continue while a cursor is paused', async () => {
  const { read, values } = setup(async function* () {
    yield batch(1);
  });
  const reader = {};
  const first = read(reader);
  await first.next();
  assert.deepEqual(await values(reader), [1]);
  await first.return();

  const large = setup(async function* () {
    yield batch(1);
    yield batch(2);
  }, 512);
  const leader = large.read();
  await leader.next();
  const follower = large.values();
  await leader.next();
  assert.deepEqual(await follower, [1, 2]);
  await leader.return();
  assert.equal(large.cache.stats().entries, 0);
});

test('readers skip copying batches once a matching scan exceeds the budget', async () => {
  let copies = 0;
  const { read, cache } = setup(async function* () {
    yield { rowCount: 1, vectors: [{ get: () => ++copies }] };
    yield batch(2);
    yield batch(3);
  }, 768);
  const leader = read();
  await leader.next();
  const waiting = Array.fromAsync(read());
  await leader.next();
  await leader.next();
  assert.equal((await waiting).length, 3);
  assert.equal((await Array.fromAsync(read())).length, 3);
  assert.equal(copies, 1);
  assert.equal(cache.stats().misses, 3);
  await leader.return();
});

test('readers can recover as soon as the original scan is aborted', async () => {
  let scans = 0;
  const { read, values } = setup(async function* () {
    yield batch(++scans);
  });
  const controller = new AbortController();
  const leader = read({}, controller.signal);
  await leader.next();
  const follower = values();
  controller.abort();
  assert.deepEqual(await follower, [2]);
  await leader.return();
  assert.deepEqual(await values(), [2]);
});

test('runtime filters, ranked partitions and complex projections pass through', async () => {
  const cache = new ScanCache(4096);
  let scans = 0;
  const source = cache.wrap(
    {
      columns,
      async *scan() {
        yield batch(++scans);
      },
    },
    {},
  );
  for (const request of [
    { columns, where: { op: 'and', predicates: [{ op: 'runtime', evaluate: () => true }] } },
    { columns, partitionTopN: { limit: 1 } },
    { columns: [{ name: 'n', type: 'decimal' }] },
  ]) {
    for (let i = 0; i < 2; i++) await Array.fromAsync(source.scan(request));
  }
  assert.equal(scans, 6);
  assert.equal(cache.stats().entries, 0);
});

test('paused copies share one cache budget and release it on abort, close and clear', async () => {
  let copies = 0;
  const { cache, read, stream } = setup(async function* () {
    yield {
      rowCount: 4,
      vectors: [
        {
          get: (index) => {
            copies++;
            return index;
          },
        },
      ],
    };
    yield batch(4);
  }, 1024);
  const controllers = Array.from({ length: 32 }, () => new AbortController());
  const scans = controllers.map((c) => stream(c.signal));
  const pause = async (cursor) => {
    await cursor.next();
    await cursor.next();
  };
  await Promise.all(scans.map(pause));
  assert.equal(copies, 4);
  const { bytes, pendingBytes, peakBytes } = cache.stats();
  assert.equal(bytes, 0);
  assert.ok(pendingBytes > 0 && pendingBytes <= 1024);
  assert.equal(peakBytes, pendingBytes);
  controllers[0].abort();
  assert.equal(cache.stats().pendingBytes, 0);
  await Promise.all(scans.map((scan) => scan.return()));

  for (const action of ['return', 'clear']) {
    const scan = read();
    await pause(scan);
    assert.equal(cache.stats().pendingBytes, pendingBytes);
    if (action === 'clear') cache.clear();
    else await scan.return();
    assert.equal(cache.stats().pendingBytes, 0);
    await scan.return();
    assert.equal(cache.stats().entries, 0);
  }
});

test('a failed fill releases its copied batches before a retry', async () => {
  let attempts = 0;
  const { cache, values } = setup(async function* () {
    yield batch(1);
    if (++attempts === 1) throw new Error('interrupted');
    yield batch(2);
  }, 1024);
  await assert.rejects(values(), /interrupted/);
  assert.equal(cache.stats().pendingBytes, 0);
  assert.deepEqual(await values(), [1, 2]);
  assert.equal(cache.stats().pendingBytes, 0);
  assert.ok(cache.stats().peakBytes <= 1024);
  assert.equal(cache.stats().bytes, cache.stats().peakBytes);
});

test('the per-entry limit controls reuse within the shared budget', async (t) => {
  const { engine } = await fixture(t);
  for (const [cacheBytes, cacheEntryBytes, hits] of [
    [4096, 512, 0],
    [4096, 1024, 1],
    [512, 4096, 0],
  ]) {
    const db = engine({ cacheBytes, cacheEntryBytes });
    const read = () => db.query('select cost from events order by cost');
    assert.deepEqual((await read()).rows, [[11n], [19n]]);
    assert.deepEqual((await read()).rows, [[11n], [19n]]);
    assert.equal(db.stats().cache.hits, hits);
    assert.ok(db.stats().cache.peakBytes <= Math.min(cacheBytes, cacheEntryBytes));
  }
  assert.throws(() => engine({ cacheEntryBytes: 0 }), /cacheEntryBytes/);
});

test('a 32K-row integer and bigint projection fits the default entry limit', async () => {
  const cache = new ScanCache(1024 * 1024);
  const projection = [...columns, { name: 'cost', type: 'bigint' }];
  let scans = 0;
  const source = {
    columns: projection,
    async *scan() {
      scans++;
      for (let start = 0; start < 32768; start += 4096) {
        yield {
          rowCount: 4096,
          vectors: [{ get: (i) => start + i }, { get: (i) => 9007199254740993n + BigInt(start + i) }],
        };
      }
    },
  };
  const read = () => Array.fromAsync(cache.wrap(source, {}).scan({ columns: projection }));
  await Promise.all([read(), read(), read()]);
  assert.equal(scans, 1);
  assert.equal(cache.stats().hits, 2);
  assert.equal(cache.stats().pendingBytes, 0);
  assert.ok(cache.stats().peakBytes <= 512 * 1024);
  const batches = await read();
  assert.equal(batches.length, 8);
  for (const [index, batch] of batches.entries()) {
    assert.equal(batch.vectors[0].get(0), index * 4096);
    assert.equal(batch.vectors[1].get(4095), 9007199254740993n + BigInt(index * 4096 + 4095));
  }
});

test('a 128K-row dashboard shares one compact scan within the default entry limit', async () => {
  const cache = new ScanCache(512 * 1024);
  const projection = [...columns, { name: 'cents', type: 'bigint' }];
  let scans = 0;
  const source = {
    columns: projection,
    async *scan() {
      scans++;
      for (let start = 0; start < 131072; start += 4096) {
        yield {
          rowCount: 4096,
          vectors: [{ get: (i) => i % 64 }, { get: (i) => BigInt(((start + i) % 7919) - 100) }],
        };
      }
    },
  };
  const read = (columns) => Array.fromAsync(cache.wrap(source, {}).scan({ columns }));
  await Promise.all(Array.from({ length: 8 }, () => read(projection)));
  const batches = await read([projection[1]]);
  assert.equal(scans, 1);
  assert.equal(cache.stats().hits, 8);
  assert.equal(cache.stats().pendingBytes, 0);
  assert.ok(cache.stats().peakBytes <= 512 * 1024);
  assert.equal(batches.length, 32);
  for (const [index, batch] of batches.entries()) {
    assert.equal(batch.vectors[0].get(4095), BigInt(((index * 4096 + 4095) % 7919) - 100));
  }
});

test('late integer widening preserves earlier values, nulls and signed boundaries', async () => {
  for (const type of ['integer', 'bigint']) {
    const cache = new ScanCache(16384);
    const columns = [{ name: 'v', type }];
    const bounds = [-128, 127, -129, 128, -32768, 32767, -32769, 32768, -(2 ** 31), 2 ** 31 - 1];
    const values =
      type === 'integer'
        ? bounds
        : [
            ...bounds.map(BigInt),
            -(2n ** 31n) - 1n,
            2n ** 31n,
            9007199254740993n,
            -(2n ** 63n),
            2n ** 63n - 1n,
          ];
    const expected = Array.from({ length: 137 }, (_, i) => (i % 9 === 0 ? (values[i / 9] ?? null) : null));
    const buffer = expected.slice();
    const source = {
      columns,
      async *scan() {
        yield { rowCount: buffer.length, vectors: [columnVector(buffer)] };
        buffer.fill(null);
      },
    };
    const read = () => Array.fromAsync(cache.wrap(source, {}).scan({ columns }));
    await read();
    const [batch] = await read();
    assert.equal(cache.stats().hits, 1);
    assert.deepEqual(
      expected.map((_, i) => batch.vectors[0].get(i)),
      expected,
    );
  }
});

test('cache charges the stored integer width and only allocates a bitmap for nulls', async () => {
  const rows = 129;
  const columns = [{ name: 'v', type: 'bigint' }];
  async function bytes(last, budget = 4096) {
    const cache = new ScanCache(budget);
    const source = {
      columns,
      async *scan() {
        yield { rowCount: rows, vectors: [{ get: (i) => (i === rows - 1 ? last : -128n) }] };
      },
    };
    const read = () => Array.fromAsync(cache.wrap(source, {}).scan({ columns }));
    await read();
    const [batch] = await read();
    assert.equal(batch.vectors[0].get(0), -128n);
    assert.equal(batch.vectors[0].get(rows - 1), last);
    assert.equal(cache.stats().hits, cache.stats().entries);
    return cache.stats().bytes;
  }
  const base = await bytes(127n);
  assert.ok(base > 0);
  assert.equal(await bytes(128n), base + rows);
  assert.equal(await bytes(-32769n), base + 3 * rows);
  assert.equal(await bytes(2n ** 31n), base + 7 * rows);
  const nullable = base + Math.ceil(rows / 8);
  assert.equal(await bytes(null, nullable), nullable);
  assert.equal(await bytes(null, nullable - 1), 0);
});

test('late widening beyond the entry limit drops all staged batches', async () => {
  const cache = new ScanCache(8192, 4096);
  const columns = [{ name: 'cents', type: 'bigint' }];
  const source = {
    columns,
    async *scan() {
      yield { rowCount: 512, vectors: [{ get: () => 1n }] };
      yield { rowCount: 512, vectors: [{ get: (i) => (i === 511 ? 2n ** 50n : 1n) }] };
    },
  };
  const scan = cache.wrap(source, {}).scan({ columns });
  await scan.next();
  await scan.next();
  assert.ok(cache.stats().pendingBytes > 0);
  assert.equal((await scan.next()).done, true);
  assert.equal(cache.stats().pendingBytes, 0);
  assert.equal(cache.stats().entries, 0);
  assert.ok(cache.stats().peakBytes <= 4096);
});

test('cached numeric vectors preserve nulls, signed bounds and floating point values', async () => {
  const cache = new ScanCache(8192);
  const projection = [...columns, { name: 'cost', type: 'bigint' }, { name: 'x', type: 'double' }];
  const rows = Array.from({ length: 131 }, (_, i) => [
    [null, -2147483648, 0, 2147483647][i % 4],
    [-(2n ** 63n), 2n ** 63n - 1n, null, 0n, 42n][i % 5],
    [-0, NaN, Infinity, -Infinity, null, 1.25, Number.MIN_VALUE][i % 7],
  ]);
  const buffers = projection.map((_, i) => rows.map((row) => row[i]));
  const source = {
    columns: projection,
    async *scan() {
      yield { rowCount: rows.length, vectors: buffers.map(columnVector) };
      for (const values of buffers) values.fill(null);
    },
  };
  const read = () => Array.fromAsync(cache.wrap(source, {}).scan({ columns: projection }));
  await read();
  const [cached] = await read();
  assert.equal(cache.stats().hits, 1);
  for (const [i, row] of rows.entries()) {
    assert.deepEqual(
      cached.vectors.map((vector) => vector.get(i)),
      row,
    );
  }
});

test('values that would change in packed storage never produce a lossy cache hit', async () => {
  for (const [type, value] of [
    ['integer', 2 ** 31],
    ['integer', 1.5],
    ['integer', -0],
    ['bigint', 2n ** 63n],
    ['bigint', -(2n ** 63n) - 1n],
    ['bigint', 12],
    ['boolean', 1],
    ['string', 42],
  ]) {
    const cache = new ScanCache(8192);
    const projection = [{ name: 'value', type }];
    const source = {
      columns: projection,
      async *scan() {
        yield { rowCount: 128, vectors: [columnVector(Array(128).fill(value))] };
      },
    };
    for (let i = 0; i < 2; i++) {
      const [batch] = await Array.fromAsync(cache.wrap(source, {}).scan({ columns: projection }));
      assert.equal(batch.vectors[0].get(0), value);
      assert.equal(cache.stats().entries, 0);
    }
    assert.equal(cache.stats().pendingBytes, 0);
  }
});

test('a mixed scan releases staged numeric buffers when a later batch exceeds the budget', async () => {
  const cache = new ScanCache(8192);
  const projection = [...columns, { name: 'label', type: 'string' }];
  let copies = 0;
  const source = {
    columns: projection,
    async *scan() {
      for (const rowCount of [64, 4096, 64]) {
        yield {
          rowCount,
          vectors: [{ get: () => ++copies }, { get: () => 'ok' }],
        };
      }
    },
  };
  const scan = cache.wrap(source, {}).scan({ columns: projection });
  await scan.next();
  await scan.next();
  assert.ok(cache.stats().pendingBytes > 0);
  await scan.next();
  assert.equal(cache.stats().pendingBytes, 0);
  await scan.next();
  assert.equal(copies, 64);
  assert.equal(cache.stats().entries, 0);
});

test('concurrent dashboard scans reuse packed labels and nullable flags within 512 KiB', async () => {
  const cache = new ScanCache(1024 * 1024);
  const projection = [
    { name: 'region', type: 'string' },
    { name: 'active', type: 'boolean' },
    { name: 'cents', type: 'bigint' },
  ];
  const labels = [null, '', 'Hà Nội', '東京', '🚲', '__proto__'];
  const flags = [false, null, true, false, true];
  let scans = 0;
  const source = {
    columns: projection,
    async *scan() {
      scans++;
      for (let start = 0; start < 32768; start += 4096) {
        const regions = Array.from({ length: 4096 }, (_, i) => labels[(start + i) % labels.length]);
        const active = Array.from({ length: 4096 }, (_, i) => flags[(start + i) % flags.length]);
        yield {
          rowCount: 4096,
          vectors: [columnVector(regions), columnVector(active), { get: (i) => BigInt(start + i) }],
        };
        // The adapter can reuse both buffers after yielding a batch.
        regions.fill('changed');
        active.fill(null);
      }
    },
  };
  const read = () => Array.fromAsync(cache.wrap(source, {}).scan({ columns: projection }));
  const results = await Promise.all(Array.from({ length: 16 }, read));
  assert.equal(scans, 1);
  assert.equal(cache.stats().hits, 15);
  assert.ok(cache.stats().peakBytes <= 512 * 1024);
  assert.equal(cache.stats().pendingBytes, 0);
  let row = 0;
  for (const { vectors, rowCount } of results[1]) {
    for (let i = 0; i < rowCount; i++, row++) {
      assert.equal(vectors[0].get(i), labels[row % labels.length]);
      assert.equal(vectors[1].get(i), flags[row % flags.length]);
      assert.equal(vectors[2].get(i), BigInt(row));
    }
  }
  assert.equal(row, 32768);
});

test('dictionary codes preserve the last distinct string across width boundaries', async () => {
  for (const rowCount of [255, 256, 65535, 65536]) {
    const cache = new ScanCache(8 * 1024 * 1024, 8 * 1024 * 1024);
    const columns = [{ name: 'label', type: 'string' }];
    const source = {
      columns,
      async *scan() {
        yield { rowCount, vectors: [{ get: (i) => String(i) }] };
      },
    };
    const read = () => Array.fromAsync(cache.wrap(source, {}).scan({ columns }));
    await read();
    const [batch] = await read();
    assert.equal(cache.stats().hits, 1);
    for (let i = 0; i < rowCount; i++) assert.equal(batch.vectors[0].get(i), String(i));
  }
});

test('a dictionary that grows past the limit drops the entire staged scan', async () => {
  const cache = new ScanCache(8192, 4096);
  const columns = [{ name: 'label', type: 'string' }];
  const source = {
    columns,
    async *scan() {
      yield { rowCount: 128, vectors: [{ get: () => 'shared' }] };
      yield { rowCount: 128, vectors: [{ get: (i) => 'distinct-' + i }] };
      yield { rowCount: 128, vectors: [{ get: () => 'tail' }] };
    },
  };
  const scan = cache.wrap(source, {}).scan({ columns });
  await scan.next();
  await scan.next();
  assert.ok(cache.stats().pendingBytes > 0);
  assert.equal((await scan.next()).value.vectors[0].get(0), 'tail');
  assert.equal(cache.stats().pendingBytes, 0);
  assert.equal((await scan.next()).done, true);
  assert.equal(cache.stats().entries, 0);
});

test('narrower Iceberg and Delta reads reuse only the matching filter and snapshot', async (t) => {
  const { engine, delta, iceberg } = await fixture(t);
  const db = engine();
  await db.query('select * from people where id = 1');
  await db.query('select * from events where user_id = 1');
  const before = db.stats().cache;
  const city = 'select city from people where id = 1';
  const sum = 'select sum(cost) from events where user_id = $1';
  assert.deepEqual(await Array.fromAsync(db.stream(city)), [['Oslo']]);
  assert.deepEqual((await db.query(sum, { parameters: [1] })).rows, [[11n]]);
  assert.deepEqual(db.stats().cache, { ...before, hits: before.hits + 2 });

  assert.deepEqual((await db.query(sum, { parameters: [2] })).rows, [[19n]]);
  assert.deepEqual((await db.query('select sum(cost) from events')).rows, [[30n]]);
  await delta.append([{ user_id: 1, cost: 13n, note: null }]);
  await iceberg.deleteWhere({ op: 'eq', column: ['id'], value: 1 });
  assert.deepEqual((await db.query(sum, { parameters: [1] })).rows, [[24n]]);
  assert.deepEqual((await db.query(city)).rows, []);
  assert.equal(db.stats().cache.misses, before.misses + 4);
});

test('a cached projection replays vectors in request order and preserves batch counts', async () => {
  const cache = new ScanCache(16384);
  const projection = [...columns, { name: 'tag', type: 'string' }, { name: 'cost', type: 'bigint' }];
  let scans = 0;
  const source = {
    columns: projection,
    async *scan({ columns }) {
      scans++;
      for (const rowCount of [64, 3]) {
        const data = { n: 7, tag: null, cost: 9007199254740993n };
        yield {
          rowCount,
          vectors: columns.map(({ name }) => columnVector(Array(rowCount).fill(data[name]))),
        };
      }
    },
  };
  const read = (columns) => Array.fromAsync(cache.wrap(source, {}).scan({ columns }));
  await read(projection);
  for (const selected of [[2, 0], [1], [1, 2, 0], []]) {
    const batches = await read(selected.map((i) => projection[i]));
    assert.deepEqual(
      batches.map((b) => b.rowCount),
      [64, 3],
    );
    for (const { vectors, rowCount } of batches) {
      assert.deepEqual(
        vectors.map((v) => v.get(rowCount - 1)),
        selected.map((i) => [7, null, 9007199254740993n][i]),
      );
    }
  }
  assert.equal(scans, 1);
  assert.equal(cache.stats().entries, 1);
  assert.equal(cache.stats().hits, 4);
});

test('projection hits refresh the original entry and respect eviction and clear', async () => {
  const projection = [...columns, { name: 'm', type: 'integer' }];
  const source = {
    columns: projection,
    async *scan({ columns, where }) {
      yield { rowCount: 1, vectors: columns.map(() => columnVector([where.value])) };
    },
  };
  const read = async (cache, value, selected = projection) => {
    const where = { op: 'eq', column: ['n'], value };
    const [batch] = await Array.fromAsync(cache.wrap(source, {}).scan({ columns: selected, where }));
    assert.equal(batch.vectors[0].get(0), value);
  };
  const probe = new ScanCache(4096);
  await read(probe, 1);
  const cache = new ScanCache(2 * probe.stats().bytes);
  await read(cache, 1);
  await read(cache, 2);
  await read(cache, 1, columns);
  await read(cache, 3);
  await read(cache, 1, columns);
  assert.equal(cache.stats().hits, 2);
  assert.equal(cache.stats().evictions, 1);
  await read(cache, 2, columns);
  assert.equal(cache.stats().misses, 4);
  cache.clear();
  await read(cache, 1, columns);
  assert.equal(cache.stats().misses, 5);
});

test(
  'a paused scan cannot serve a subset and separate projections never combine',
  { timeout: 3000 },
  async () => {
    const cache = new ScanCache(8192);
    const projection = [...columns, { name: 'm', type: 'integer' }];
    let scans = 0;
    const source = {
      columns: projection,
      async *scan({ columns }) {
        const value = ++scans;
        yield { rowCount: 1, vectors: columns.map(() => columnVector([value])) };
      },
    };
    const read = (columns) => cache.wrap(source, {}).scan({ columns });
    const paused = read(projection);
    await paused.next();
    for (const column of projection) await Array.fromAsync(read([column]));
    await paused.return();
    const [wide] = await Array.fromAsync(read(projection));
    assert.deepEqual(
      wide.vectors.map((v) => v.get(0)),
      [4, 4],
    );
    const [differentType] = await Array.fromAsync(read([{ name: 'n', type: 'double' }]));
    assert.equal(differentType.vectors[0].get(0), 5);
    assert.equal(cache.stats().pendingBytes, 0);
  },
);
