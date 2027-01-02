import type { TableProviderWithCapabilities } from 'iceberg-sql';

// Let the SQL planner resolve identifiers and CTE shadowing. Its snapshot hook is
// synchronous, so a cold binding suspends planning before any scans can run.
export class NeedsSnapshot {
  constructor(readonly name: string) {}
}

export function deferred(name: string): TableProviderWithCapabilities {
  const load = (): never => {
    throw new NeedsSnapshot(name);
  };
  return { columns: [], snapshotForStatement: load, scan: load };
}

export function closedByCaller(error: unknown, close: AbortSignal) {
  return (
    close.aborted && (error === close.reason || (error instanceof Error && error.cause === close.reason))
  );
}

// Native generators queue return() behind an outstanding next(). Interrupt
// the poll or queue wait first, so closing a quiet watch always completes.
export function cancellable<T>(
  parent: AbortSignal | undefined,
  open: (signal: AbortSignal, close: AbortSignal) => AsyncGenerator<T, void, unknown>,
): AsyncGenerator<T, void, unknown> {
  const close = new AbortController();
  const signal = parent ? AbortSignal.any([parent, close.signal]) : close.signal;
  const iterator = open(signal, close.signal);
  const finish = iterator.return.bind(iterator);
  const fail = iterator.throw.bind(iterator);
  iterator.throw = (error) => {
    close.abort();
    return fail(error);
  };
  iterator.return = (value) => {
    close.abort();
    return finish(value);
  };
  return iterator;
}
