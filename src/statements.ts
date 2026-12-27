import { randomUUID } from 'node:crypto';
import { InlineLimitError, type encodeResult } from './response.js';
import { integer } from './scheduler.js';

export interface RetentionOptions {
  readonly maxStatements?: number;
  readonly maxActivePerUser?: number;
  readonly retentionMs?: number;
  readonly maxResultBytes?: number;
}

type Status =
  | { state: 'RUNNING' | 'CANCELED' | 'SUCCEEDED' }
  | { state: 'FAILED'; error: { error_code: string; message: string } };

export interface Statement {
  id: string;
  reuseKey?: string;
  owner: string;
  subject: string;
  controller: AbortController;
  waiting: Set<() => void>;
  status: Status;
  result?: Awaited<ReturnType<typeof encodeResult>>;
  bytes: number;
  expires: number;
}

// Keep completed jobs in completion order. Running jobs keep their allocation
// until the encoder publishes a complete result or unwinds.
export class Statements {
  readonly #jobs = new Map<string, Statement>();
  readonly #maxStatements: number;
  readonly #maxActive: number;
  readonly #retentionMs: number;
  readonly #maxBytes: number;
  #bytes = 0;
  #peakBytes = 0;
  #evicted = 0;
  #expired = 0;
  #rejected = 0;
  #reused = 0;
  #timer: NodeJS.Timeout | undefined;

  constructor(options: RetentionOptions) {
    this.#maxStatements = integer('maxStatements', options.maxStatements ?? 128, 1);
    this.#maxActive = integer('maxActivePerUser', options.maxActivePerUser ?? this.#maxStatements, 1);
    this.#retentionMs = integer('retentionMs', options.retentionMs ?? 300_000, 1, 2_147_483_647);
    this.#maxBytes = integer('maxResultBytes', options.maxResultBytes ?? 64 * 1024 * 1024, 1);
  }

  start({ owner, subject }: Pick<Statement, 'owner' | 'subject'>): Statement | undefined {
    this.#expire();
    let active = 0;
    for (const job of this.#jobs.values()) {
      if (job.subject === subject && job.status.state === 'RUNNING') active++;
    }
    if (active >= this.#maxActive || (this.#jobs.size >= this.#maxStatements && !this.#evict())) {
      this.#rejected++;
      return;
    }
    const job: Statement = {
      id: randomUUID(),
      owner,
      subject,
      controller: new AbortController(),
      waiting: new Set(),
      status: { state: 'RUNNING' },
      bytes: 0,
      expires: Infinity,
    };
    this.#jobs.set(job.id, job);
    return job;
  }

  get(id: string, owner: string) {
    this.#expire();
    const job = this.#jobs.get(id);
    if (job?.owner === owner) return job;
  }

  // Reuse only published results still inside the retention window. Charge
  // each job in full so eviction and ownership stay independent.
  reuse(job: Statement, key: string) {
    this.#expire();
    job.reuseKey = key;
    for (const other of this.#jobs.values()) {
      if (other.reuseKey === key && other.result) {
        this.reserve(job, other.result.bytes);
        this.#reused++;
        return other.result;
      }
    }
  }

  reserve(job: Statement, size: number) {
    job.controller.signal.throwIfAborted();
    if (job.bytes + size > this.#maxBytes) throw new InlineLimitError('Result exceeds server budget');
    while (this.#bytes + size > this.#maxBytes) {
      if (!this.#evict(true)) throw new InlineLimitError('Server result budget in use');
    }
    job.bytes += size;
    this.#bytes += size;
    this.#peakBytes = Math.max(this.#peakBytes, this.#bytes);
  }

  finish(job: Statement) {
    for (const wake of job.waiting) wake();
    if (!this.#jobs.delete(job.id)) return;
    if (!job.result) {
      this.#bytes -= job.bytes;
      job.bytes = 0;
    }
    job.expires = performance.now() + this.#retentionMs;
    this.#jobs.set(job.id, job);
    this.#expire();
  }

  discard(job: Statement) {
    if (this.#jobs.delete(job.id)) this.#bytes -= job.bytes;
    if (job.status.state === 'RUNNING') job.controller.abort();
  }

  #evict(needsBytes = false) {
    for (const job of this.#jobs.values()) {
      if (job.status.state === 'RUNNING' || (needsBytes && !job.bytes)) continue;
      this.discard(job);
      this.#evicted++;
      return true;
    }
    return false;
  }

  #expire() {
    const now = performance.now();
    for (const job of this.#jobs.values()) {
      if (job.status.state === 'RUNNING') continue;
      if (job.expires <= now) {
        this.discard(job);
        this.#expired++;
        continue;
      }
      this.#timer ??= setTimeout(
        () => {
          this.#timer = undefined;
          this.#expire();
        },
        Math.ceil(job.expires - now),
      ).unref();
      break;
    }
  }

  stats() {
    this.#expire();
    let active = 0;
    let waiting = 0;
    let pendingBytes = 0;
    for (const job of this.#jobs.values()) {
      if (job.status.state === 'RUNNING') {
        active++;
        pendingBytes += job.bytes;
        waiting += job.waiting.size;
      }
    }
    return {
      active,
      waiting,
      retained: this.#jobs.size - active,
      bytes: this.#bytes - pendingBytes,
      pendingBytes,
      peakBytes: this.#peakBytes,
      evicted: this.#evicted,
      expired: this.#expired,
      rejected: this.#rejected,
      reused: this.#reused,
    };
  }

  close() {
    clearTimeout(this.#timer);
    this.#timer = undefined;
    for (const job of this.#jobs.values()) this.discard(job);
  }
}
