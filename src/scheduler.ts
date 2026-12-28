export class WarehouseBusyError extends Error {
  readonly code = 'WAREHOUSE_BUSY';
  constructor() {
    super('The query queue is full');
    this.name = 'WarehouseBusyError';
  }
}

export function integer(name: string, value: number, min = 0, max = Number.MAX_SAFE_INTEGER): number {
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new RangeError(`${name} must be an integer between ${min} and ${max}`);
  }
  return value;
}

// Canceled readers detach immediately, even if the underlying I/O stalls.
export class Waiters<T> {
  constructor(private readonly onEmpty?: (reason: unknown) => void) {}
  readonly #readers = new Set<(result: { value: T } | { error: unknown }) => void>();

  get size() {
    return this.#readers.size;
  }

  wait(signal?: AbortSignal): Promise<T> {
    return new Promise((resolve, reject) => {
      signal?.throwIfAborted();
      const abort = () => {
        this.#readers.delete(finish);
        if (!this.#readers.size) this.onEmpty?.(signal!.reason);
        reject(signal!.reason);
      };
      const finish = (result: { value: T } | { error: unknown }) => {
        signal?.removeEventListener('abort', abort);
        if ('error' in result) reject(result.error);
        else resolve(result.value);
      };
      this.#readers.add(finish);
      signal?.addEventListener('abort', abort, { once: true });
    });
  }

  settle(result: { value: T } | { error: unknown }) {
    for (const finish of this.#readers) finish(result);
    this.#readers.clear();
  }
}

export class Scheduler {
  readonly #queue = new Set<() => void>();
  readonly #slots: number;
  readonly #maxQueued: number;
  #running = 0;
  #rejected = 0;

  constructor(slots: number, maxQueued: number) {
    this.#slots = integer('concurrency', slots, 1);
    this.#maxQueued = integer('maxQueued', maxQueued);
  }

  stats() {
    return { running: this.#running, queued: this.#queue.size, rejected: this.#rejected };
  }

  async enter(signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();
    if (this.#running < this.#slots) {
      this.#running++;
      return;
    }
    if (this.#queue.size >= this.#maxQueued) {
      this.#rejected++;
      throw new WarehouseBusyError();
    }
    await new Promise<void>((resolve, reject) => {
      const abort = () => {
        this.#queue.delete(start);
        reject(signal.reason);
      };
      const start = () => {
        signal.removeEventListener('abort', abort);
        resolve();
      };
      this.#queue.add(start);
      signal.addEventListener('abort', abort, { once: true });
    });
  }

  leave() {
    const next = this.#queue.values().next().value;
    if (next) {
      this.#queue.delete(next);
      next();
    } else {
      this.#running--;
    }
  }
}
