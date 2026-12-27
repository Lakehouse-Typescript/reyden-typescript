import { randomUUID } from 'node:crypto';
import { InlineLimitError, type encodeResult } from './response.js';
import { integer, Waiters } from './scheduler.js';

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
  readonly #active = new Map<string, Statement>();
  readonly #bySubject = new Map<string, number>();
  readonly #retained = new Map<string, Statement>();
  readonly #reusable = new Map<string, Set<Statement>>();
  readonly #pending = new Map<string, { job: Statement; readers: Waiters<void>; finish: () => void }>();
  readonly #maxStatements: number;
  readonly #maxActive: number;
  readonly #retentionMs: number;
  readonly #maxBytes: number;
  #bytes = 0;
  #pendingBytes = 0;
  #peakBytes = 0;
  #evicted = 0;
  #expired = 0;
  #rejected = 0;
  #reused = 0;
  #timer: { expires: number; handle: NodeJS.Timeout } | undefined;

  constructor(options: RetentionOptions) {
    this.#maxStatements = integer('maxStatements', options.maxStatements ?? 128, 1);
    this.#maxActive = integer('maxActivePerUser', options.maxActivePerUser ?? this.#maxStatements, 1);
    this.#retentionMs = integer('retentionMs', options.retentionMs ?? 300_000, 1, 2_147_483_647);
    this.#maxBytes = integer('maxResultBytes', options.maxResultBytes ?? 64 * 1024 * 1024, 1);
  }

  start({ owner, subject }: Pick<Statement, 'owner' | 'subject'>): Statement | undefined {
    this.#expire();
    const active = this.#bySubject.get(subject) ?? 0;
    if (active >= this.#maxActive || this.#active.size >= this.#maxStatements) {
      this.#rejected++;
      return;
    }
    if (this.#active.size + this.#retained.size >= this.#maxStatements) {
      this.#evict(this.#retained.values().next().value!);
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
    this.#active.set(job.id, job);
    this.#bySubject.set(subject, active + 1);
    return job;
  }

  get(id: string, owner: string) {
    this.#expire();
    const job = this.#active.get(id) ?? this.#retained.get(id);
    if (job?.owner === owner) return job;
  }

  async reuse(job: Statement, key: string, signal: AbortSignal) {
    job.reuseKey = key;
    for (let waits = 0; ; waits++) {
      signal.throwIfAborted();
      // Recheck retention after every wake. Only a published success can be
      // reused, and each statement pays for its own copy of the result.
      this.#expire();
      const result = this.#reusable.get(key)?.values().next().value?.result;
      if (result) {
        this.reserve(job, result.bytes);
        this.#reused++;
        return result;
      }
      const pending = this.#pending.get(key);
      if (!pending) break;
      // Share one replacement, then let readers execute independently so
      // repeated failures cannot serialize an entire burst.
      if (waits === 2) return;
      await pending.readers.wait(signal);
    }

    const readers = new Waiters<void>();
    const finish = () => {
      signal.removeEventListener('abort', finish);
      this.#pending.delete(key);
      readers.settle({ value: undefined });
    };
    this.#pending.set(key, { job, readers, finish });
    // A canceled scan may still be unwinding when its readers can retry.
    signal.addEventListener('abort', finish, { once: true });
  }

  reserve(job: Statement, size: number) {
    job.controller.signal.throwIfAborted();
    if (job.bytes + size > this.#maxBytes) throw new InlineLimitError('Result exceeds server budget');
    // Active encoders cannot be evicted. Keep existing pages if even evicting
    // every completed result would leave this reservation short.
    if (this.#pendingBytes + size > this.#maxBytes) throw new InlineLimitError('Server result budget in use');
    if (this.#bytes + size > this.#maxBytes) {
      for (const other of this.#retained.values()) {
        if (other.bytes) this.#evict(other);
        if (this.#bytes + size <= this.#maxBytes) break;
      }
    }
    job.bytes += size;
    this.#pendingBytes += size;
    this.#bytes += size;
    this.#peakBytes = Math.max(this.#peakBytes, this.#bytes);
  }

  // A client may disconnect before its encoder finishes unwinding.
  #leave(job: Statement) {
    if (!this.#active.delete(job.id)) return false;
    const count = this.#bySubject.get(job.subject)!;
    if (count === 1) this.#bySubject.delete(job.subject);
    else this.#bySubject.set(job.subject, count - 1);
    this.#pendingBytes -= job.bytes;
    return true;
  }

  finish(job: Statement) {
    const pending = job.reuseKey && this.#pending.get(job.reuseKey);
    if (pending && (pending.job === job || job.result)) pending.finish();
    for (const wake of job.waiting) wake();
    if (!this.#leave(job)) return;
    if (!job.result) {
      this.#bytes -= job.bytes;
      job.bytes = 0;
    } else if (job.reuseKey) {
      const copies = this.#reusable.get(job.reuseKey);
      if (copies) copies.add(job);
      else this.#reusable.set(job.reuseKey, new Set([job]));
    }
    job.expires = performance.now() + this.#retentionMs;
    this.#retained.set(job.id, job);
    this.#expire();
  }

  discard(job: Statement) {
    if (this.#leave(job)) {
      this.#bytes -= job.bytes;
      job.controller.abort();
    } else if (this.#retained.delete(job.id)) {
      this.#bytes -= job.bytes;
      if (job.reuseKey && job.result) {
        const copies = this.#reusable.get(job.reuseKey)!;
        copies.delete(job);
        if (!copies.size) this.#reusable.delete(job.reuseKey);
      }
    }
  }

  #evict(job: Statement) {
    this.discard(job);
    this.#evicted++;
  }

  #expire() {
    const now = performance.now();
    // Retention is fixed. Evicting the oldest job can only move expiry later.
    if (this.#timer && now < this.#timer.expires) return;
    for (const job of this.#retained.values()) {
      if (job.expires <= now) {
        this.discard(job);
        this.#expired++;
        continue;
      }
      this.#timer ??= {
        expires: job.expires,
        handle: setTimeout(
          () => {
            this.#timer = undefined;
            this.#expire();
          },
          Math.ceil(job.expires - now),
        ).unref(),
      };
      break;
    }
  }

  stats() {
    this.#expire();
    let waiting = 0;
    for (const job of this.#active.values()) waiting += job.waiting.size;
    return {
      active: this.#active.size,
      waiting,
      retained: this.#retained.size,
      bytes: this.#bytes - this.#pendingBytes,
      pendingBytes: this.#pendingBytes,
      peakBytes: this.#peakBytes,
      evicted: this.#evicted,
      expired: this.#expired,
      rejected: this.#rejected,
      reused: this.#reused,
    };
  }

  close() {
    clearTimeout(this.#timer?.handle);
    this.#timer = undefined;
    for (const job of this.#active.values()) this.discard(job);
    for (const job of this.#retained.values()) this.discard(job);
  }
}
