import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Reyden } from 'reyden-typescript';
import { createReydenServer } from 'reyden-typescript/http';

const share = process.argv.includes('--share');
const burst = process.argv.includes('--burst');
const longPoll = !process.argv.includes('--poll');
const clients = 128;
const rounds = 8;
const storeCount = 64;
const orderCount = 65536;
const cacheBytes = 8 * 1024 * 1024;
const maxResultBytes = 512 * 1024;
const path = '/api/2.0/sql/warehouses/local/statements';
const statement = `SELECT s.id, s.city, sum(o.cents) AS revenue
  FROM orders o JOIN stores s ON o.store_id = s.id
  WHERE o.store_id >= :lo AND o.store_id < :hi
  GROUP BY s.id, s.city ORDER BY s.id`;

async function run(root) {
  const stores = await LocalTable.create(
    join(root, 'stores'),
    defineSchema([required('id', 'int'), required('city', 'string')]),
  );
  const orders = await createTable(
    join(root, 'orders'),
    s.struct({ store_id: s.integer(), cents: s.long() }),
  );
  const locations = Array.from({ length: storeCount }, (_, id) => ({ id, city: 'Store ' + id }));
  const totals = locations.map(() => 0n);
  const facts = Array.from({ length: orderCount }, (_, i) => {
    const store_id = i % storeCount;
    const cents = BigInt(((i * 19) % 5000) + 1);
    totals[store_id] += cents;
    return { store_id, cents };
  });
  const db = new Reyden({ cacheBytes, concurrency: 8, maxQueued: clients })
    .registerIceberg('stores', await stores.append(locations))
    .registerDelta('orders', await orders.append(facts));
  const tokens = Array.from({ length: clients }, () => randomUUID());
  const identities = new Map(
    tokens.map((token, i) => [
      token,
      { subject: 'user-' + i, tables: ['stores', 'orders'], monitor: i === 0 },
    ]),
  );
  const server = createReydenServer(db, {
    sharedDashboards: share ? [statement] : [],
    maxActivePerUser: 1,
    maxStatements: clients * 2,
    chunkRows: 2,
    maxResultBytes,
    authenticate: (token) => identities.get(token) ?? null,
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const base = 'http://127.0.0.1:' + server.address().port;
  let requests = 0;
  async function request(i, target, payload) {
    requests++;
    const reply = await fetch(base + target, {
      method: payload ? 'POST' : 'GET',
      headers: {
        authorization: 'Bearer ' + tokens[i],
        'content-type': 'application/json',
        ...(!payload && longPoll && { prefer: 'wait=30' }),
      },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(60000),
    });
    const body = await reply.json();
    assert.equal(reply.status, 200, JSON.stringify(body));
    return body;
  }
  const times = [];
  const roundMs = [];
  const started = performance.now();
  try {
    for (let round = 0; round < rounds; round++) {
      const beginRound = performance.now();
      await Promise.all(
        tokens.map(async (_, i) => {
          // In burst mode every client asks for the same new range each round.
          const lo = ((burst ? round : i + round) % 16) * 4;
          const expected = locations
            .slice(lo, lo + 4)
            .map(({ id, city }) => [String(id), city, String(totals[id])]);
          const begin = performance.now();
          let job = await request(i, path, {
            statement,
            wait_timeout: i % 8 ? '10s' : '0s',
            parameters: [
              { name: 'lo', type: 'INT', value: String(lo) },
              { name: 'hi', type: 'INT', value: String(lo + 4) },
            ],
          });
          while (job.status.state === 'RUNNING') {
            if (!longPoll) await sleep(10);
            job = await request(i, path + '/' + job.statement_id);
          }
          assert.equal(job.status.state, 'SUCCEEDED', JSON.stringify(job.status));
          assert.equal(job.manifest.total_chunk_count, 2);
          const next = await request(i, job.result.next_chunk_internal_link);
          assert.deepEqual(job.result.data_array.concat(next.data_array), expected);
          times.push(performance.now() - begin);
        }),
      );
      roundMs.push(Math.round(performance.now() - beginRound));
    }
    const seconds = (performance.now() - started) / 1000;
    const stats = await request(0, '/metrics');
    assert.equal(stats.running + stats.queued + stats.rejected + stats.cache.pendingBytes, 0);
    assert.equal(
      stats.statements.pendingBytes +
        stats.statements.active +
        stats.statements.waiting +
        stats.statements.rejected,
      0,
    );
    assert.ok(stats.statements.peakBytes <= maxResultBytes && stats.cache.peakBytes <= cacheBytes);
    assert.equal(
      stats.statements.retained + stats.statements.evicted + stats.statements.expired,
      times.length,
    );
    if (share && burst) assert.equal(stats.statements.reused, times.length - rounds);
    else if (share) assert.ok(stats.statements.reused >= clients * (rounds - 1));
    else assert.equal(stats.statements.reused, 0);
    function latency(sample) {
      sample.sort((a, b) => a - b);
      const percentile = (p) => Number(sample[Math.ceil(sample.length * p) - 1].toFixed(2));
      return { p50: percentile(0.5), p95: percentile(0.95), p99: percentile(0.99) };
    }
    console.log(
      JSON.stringify(
        {
          share,
          burst,
          longPoll,
          clients,
          rounds,
          roundMs,
          orderCount,
          queries: times.length,
          requests,
          queriesPerSecond: Number((times.length / seconds).toFixed(2)),
          ...(!burst && {
            coldBurstMs: latency(times.slice(0, clients)),
            warmBurstsMs: latency(times.slice(clients)),
          }),
          endToEndMs: latency(times),
          ...stats,
        },
        null,
        2,
      ),
    );
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

const root = await mkdtemp(join(tmpdir(), 'reyden-http-'));
try {
  await run(root);
} finally {
  await rm(root, { recursive: true, force: true });
}
