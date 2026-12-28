import assert from 'node:assert/strict';
import { test } from 'node:test';
import { memorySource } from 'iceberg-sql';
import { Reyden } from 'reyden-typescript';
import { dashboard, fixture } from './fixture.mjs';

const offline = new Error('catalog offline');
const retry = { maxRetries: 2, delayMs: 1, shouldRetry: (error) => error === offline };
const sql = 'SELECT amount FROM sales';

function snapshot(version) {
  return {
    identity: 'sales',
    snapshot: { format: 'enzyme', version },
    source: memorySource([{ name: 'amount', type: 'bigint' }], [[version * 100n]]),
  };
}

function follow(t, db, options = {}) {
  const it = db.watch(sql, { intervalMs: 1, signal: AbortSignal.timeout(10000), retry, ...options });
  t.after(() => it.return());
  return it;
}

test('the first read and later polls each get a fresh retry budget', async (t) => {
  const attempts = [];
  let loads = 0;
  const db = new Reyden({ concurrency: 1 }).registerSnapshot('sales', async () => {
    if (++loads % 3) throw offline;
    return snapshot(BigInt(loads / 3));
  });
  const feed = follow(t, db, {
    retry: {
      ...retry,
      shouldRetry(error, attempt) {
        assert.equal(db.stats().running, 0);
        attempts.push(attempt);
        return error === offline;
      },
    },
  });
  assert.deepEqual((await feed.next()).value.rows, [[100n]]);
  assert.deepEqual((await feed.next()).value.rows, [[200n]]);
  assert.deepEqual(attempts, [1, 2, 1, 2]);
  assert.equal(loads, 6);
});

test('a failed scan keeps the changed snapshot eligible for the next attempt', async (t) => {
  let loads = 0;
  const db = new Reyden().registerSnapshot('sales', async () => {
    const view = snapshot(++loads === 1 ? 1n : 2n);
    if (loads === 2)
      view.source.scan = async function* () {
        throw offline;
      };
    return view;
  });
  const feed = follow(t, db, { retry: { ...retry, shouldRetry: () => true } });
  assert.deepEqual((await feed.next()).value.rows, [[100n]]);
  const next = (await feed.next()).value;
  assert.deepEqual(next.rows, [[200n]]);
  assert.equal(next.snapshots.sales.version, 2n);
  assert.equal(loads, 3);
});

test('a retry reloads both sides of a live join and skips unchanged snapshots', async (t) => {
  let { iceberg, delta } = await fixture(t);
  const newer = await iceberg.append([{ id: 3, city: 'Berlin' }]);
  const appended = await delta.append([{ user_id: 3, cost: 45n, note: null }]);
  let checks = 0;
  const db = new Reyden({ metadataTtlMs: 60000 })
    .registerIceberg('people', async () => {
      if (++checks === 3) throw offline;
      return iceberg;
    })
    .registerDelta('events', async () => delta);
  const feed = db.watch(dashboard, {
    intervalMs: 1,
    signal: AbortSignal.timeout(20000),
    retry: {
      ...retry,
      shouldRetry(error) {
        iceberg = newer;
        delta = appended;
        return error === offline;
      },
    },
  });
  t.after(() => feed.return());
  await feed.next();
  const { value } = await feed.next();
  assert.equal(checks, 4);
  assert.deepEqual(value.rows, [
    ['Berlin', 45n],
    ['Paris', 19n],
    ['Oslo', 11n],
  ]);
  assert.equal(value.snapshots.people.snapshotId, newer.currentSnapshot()['snapshot-id']);
  assert.equal(value.snapshots.events.version, appended.version);
});

test('default, declined and exhausted retries report the original error', async (t) => {
  for (const [policy, expected] of [
    [undefined, 1],
    [{ ...retry, shouldRetry: () => false }, 1],
    [{ ...retry, maxRetries: 0 }, 1],
    [retry, 3],
  ]) {
    let loads = 0;
    const db = new Reyden().registerSnapshot('sales', async () => {
      loads++;
      throw offline;
    });
    const it = follow(t, db, { retry: policy });
    await assert.rejects(it.next(), (error) => error === offline);
    assert.equal(loads, expected);
    assert.equal((await it.next()).done, true);
  }
});

test('close and abort interrupt retry delays while other queries can run', { timeout: 10000 }, async (t) => {
  for (const close of [true, false]) {
    const waiting = Promise.withResolvers();
    const controller = new AbortController();
    const db = new Reyden({ concurrency: 1, maxQueued: 0 }).registerSnapshot('sales', async () => {
      throw offline;
    });
    const it = follow(t, db, {
      signal: controller.signal,
      retry: {
        maxRetries: 1,
        delayMs: 60000,
        shouldRetry() {
          waiting.resolve();
          return true;
        },
      },
    });
    const pending = it.next();
    await waiting.promise;
    assert.equal(db.stats().running, 0);
    assert.equal((await db.query('select 1')).rows.length, 1);
    if (close) {
      await it.return();
      assert.equal((await pending).done, true);
    } else {
      controller.abort();
      await assert.rejects(pending, { name: 'AbortError' });
    }
  }
});

test('invalid retry options fail before loading any table', async (t) => {
  const db = new Reyden().registerSnapshot('sales', assert.fail);
  for (const invalid of [{ maxRetries: -1 }, { maxRetries: 1.5 }, { delayMs: 0 }, { shouldRetry: 'all' }]) {
    await assert.rejects(follow(t, db, { retry: { ...retry, ...invalid } }).next(), /retry/i);
  }
});

test('a retry checks the latest grants before calling a table loader again', async (t) => {
  let loads = 0;
  const db = new Reyden().registerSnapshot('sales', async () => {
    if (++loads === 1) return snapshot(1n);
    throw offline;
  });
  const allowedTables = ['sales'];
  const feed = follow(t, db, {
    allowedTables,
    retry: {
      ...retry,
      shouldRetry(error) {
        allowedTables.length = 0;
        return error === offline;
      },
    },
  });
  await feed.next();
  await assert.rejects(feed.next(), /registered table view/i);
  assert.equal(loads, 2);
});
