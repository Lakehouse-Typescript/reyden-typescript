import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Statements } from '../dist/statements.js';
import { InlineLimitError } from '../dist/response.js';

const alice = { owner: 'alice', subject: 'alice' };
const bob = { owner: 'bob', subject: 'bob' };

function succeed(jobs, job, result) {
  job.result = result;
  job.status = { state: 'SUCCEEDED' };
  jobs.finish(job);
}

test('a reservation that cannot fit alongside active encoders keeps retained pages', (t) => {
  const jobs = new Statements({ maxResultBytes: 1000 });
  t.after(() => jobs.close());
  const saved = jobs.start(alice);
  jobs.reserve(saved, 200);
  succeed(jobs, saved, { bytes: 200 });

  const encoder = jobs.start(bob);
  jobs.reserve(encoder, 700);
  const other = jobs.start(alice);
  jobs.reserve(other, 100);
  const before = jobs.stats();
  assert.throws(() => jobs.reserve(other, 300), InlineLimitError);
  assert.deepEqual(jobs.stats(), before);
  assert.equal(jobs.get(saved.id, alice.owner), saved);

  // A smaller reservation really can reclaim those bytes.
  jobs.reserve(other, 200);
  assert.equal(jobs.get(saved.id, alice.owner), undefined);
  assert.equal(jobs.stats().evicted, 1);
  assert.equal(jobs.stats().pendingBytes, 1000);
  assert.equal(jobs.stats().peakBytes, 1000);
});

test('disconnect and late completion release a subject and pending bytes exactly once', (t) => {
  const jobs = new Statements({ maxActivePerUser: 1, maxResultBytes: 100 });
  t.after(() => jobs.close());
  const first = jobs.start(alice);
  jobs.reserve(first, 100);
  assert.equal(jobs.start(alice), undefined);
  jobs.discard(first);
  assert.ok(first.controller.signal.aborted);
  const next = jobs.start(alice);
  jobs.reserve(next, 100);
  first.status = { state: 'CANCELED' };
  jobs.finish(first);
  jobs.discard(first);
  assert.equal(jobs.start(alice), undefined);
  assert.equal(jobs.stats().pendingBytes, 100);
  assert.equal(jobs.stats().active, 1);
  assert.equal(jobs.stats().retained, 0);
  next.status = { state: 'CANCELED' };
  jobs.finish(next);
  assert.equal(jobs.stats().pendingBytes, 0);
  assert.equal(jobs.stats().bytes, 0);
  assert.ok(jobs.start(alice));
});

test('dashboard reuse survives partial expiry and ends with the last retained copy', async (t) => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const jobs = new Statements({ retentionMs: 1000, maxStatements: 3 });
  t.after(() => jobs.close());
  const lookup = (job) => jobs.reuse(job, 'dashboard', job.controller.signal);
  const original = jobs.start(alice);
  assert.equal(await lookup(original), undefined);
  jobs.reserve(original, 100);
  const result = { bytes: 100 };
  succeed(jobs, original, result);
  now = 500;
  const copy = jobs.start(bob);
  succeed(jobs, copy, await lookup(copy));
  assert.equal(jobs.stats().bytes, 200);

  now = 1000;
  const last = jobs.start(alice);
  assert.equal(jobs.get(original.id, alice.owner), undefined);
  assert.equal(await lookup(last), result);
  succeed(jobs, last, result);
  jobs.discard(last);
  assert.equal(jobs.stats().bytes, 100);
  now = 1500;
  assert.equal(await lookup(jobs.start(bob)), undefined);
  assert.equal(jobs.stats().expired, 2);
  assert.equal(jobs.stats().bytes, 0);
  assert.equal(jobs.stats().reused, 2);
});

test('reuse can evict its own source and leave the new statement pageable', async (t) => {
  const jobs = new Statements({ maxResultBytes: 100 });
  t.after(() => jobs.close());
  const original = jobs.start(alice);
  const lookup = (job) => jobs.reuse(job, 'same', job.controller.signal);
  assert.equal(await lookup(original), undefined);
  jobs.reserve(original, 100);
  const result = { bytes: 100 };
  succeed(jobs, original, result);
  const copy = jobs.start(bob);
  succeed(jobs, copy, await lookup(copy));
  assert.equal(jobs.get(original.id, alice.owner), undefined);
  assert.equal(jobs.get(copy.id, bob.owner).result, result);
  assert.equal(jobs.stats().evicted, 1);
  assert.equal(jobs.stats().bytes, 100);
  jobs.discard(copy);
  assert.equal(await lookup(jobs.start(alice)), undefined);
  assert.equal(jobs.stats().reused, 1);
});
