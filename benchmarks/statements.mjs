import assert from 'node:assert/strict';
import { Statements } from '../dist/statements.js';

// Isolate admission, reuse, accounting and eviction from SQL and networking.
// Cycle through half as many keys as slots so the timed submissions are all hits.
const rounds = 7;
const submissions = 1024;
const users = Array.from({ length: 64 }, (_, i) => ({ owner: 'user-' + i, subject: 'user-' + i }));

async function run(capacity) {
  const jobs = new Statements({ maxStatements: capacity, maxActivePerUser: 1 });
  const results = Array.from({ length: capacity / 2 }, (_, i) => ({ key: 'dashboard-' + i, bytes: 512 }));
  async function submit(i) {
    const job = jobs.start(users[i % users.length]);
    const result = results[i % results.length];
    const hit = await jobs.reuse(job, result.key, job.controller.signal);
    if (!hit) jobs.reserve(job, result.bytes);
    job.result = hit ?? result;
    job.status = { state: 'SUCCEEDED' };
    jobs.finish(job);
    assert.equal(job.result, result);
  }

  try {
    for (let i = 0; i < capacity; i++) await submit(i);
    const samples = [];
    for (let round = 0; round < rounds; round++) {
      const start = performance.now();
      for (let i = 0; i < submissions; i++) await submit(round * submissions + i);
      samples.push(performance.now() - start);
    }
    const stats = jobs.stats();
    assert.equal(stats.reused, rounds * submissions + capacity - results.length);
    assert.equal(stats.retained, capacity);
    assert.equal(stats.evicted, rounds * submissions);
    assert.equal(stats.bytes, 512 * capacity);
    assert.equal(stats.active + stats.pendingBytes + stats.rejected, 0);
    samples.sort((a, b) => a - b);
    const medianMs = samples[Math.floor(rounds / 2)];
    console.log({ capacity, rounds, submissions, medianMs: +medianMs.toFixed(2) });
  } finally {
    jobs.close();
  }
}

for (const capacity of [128, 1024, 8192]) await run(capacity);
