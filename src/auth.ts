import { createHash, timingSafeEqual } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';

/** A stable application identity and the table registrations it may query. */
export interface Principal {
  readonly subject: string;
  readonly tables: '*' | readonly string[];
  readonly monitor?: boolean;
}

export type Authenticate = (
  token: string,
  signal: AbortSignal,
) => Principal | null | Promise<Principal | null>;

const tokenSyntax = /^[A-Za-z0-9._~+/-]+=*$/;

function digest(token: string) {
  return createHash('sha256').update(token).digest();
}

/** One service identity with access to the warehouse and metrics. */
export function bearerToken(token: string): Authenticate {
  if (typeof token !== 'string' || !tokenSyntax.test(token)) throw new TypeError('Expected a bearer token');
  const expected = digest(token);
  return (provided) =>
    timingSafeEqual(digest(provided), expected) ? { subject: 'service', tables: '*', monitor: true } : null;
}

function credentials(request: IncomingMessage): string | undefined {
  const headers = request.headersDistinct.authorization;
  if (headers?.length !== 1) return;
  const token = /^Bearer +(.+)$/i.exec(headers[0]!)?.[1];
  if (token && tokenSyntax.test(token)) return token;
}

export function access(principal: Principal) {
  const { subject, tables, monitor = false } = principal;
  if (typeof subject !== 'string' || !subject.trim() || typeof monitor !== 'boolean')
    throw new TypeError('Invalid principal');
  if (
    tables !== '*' &&
    (!Array.isArray(tables) || tables.some((name) => typeof name !== 'string' || !name.trim()))
  )
    throw new TypeError('Invalid table grants');
  const allowedTables: string[] | undefined =
    tables === '*' ? undefined : [...new Set(tables.map((name) => name.toLowerCase()))].sort();
  // A change in table grants also changes which retained results can be read.
  return { subject, monitor, allowedTables, owner: JSON.stringify([subject, allowedTables]) };
}

export async function identify(
  request: IncomingMessage,
  reply: ServerResponse,
  authenticate: Authenticate,
  timeoutMs: number,
) {
  const token = credentials(request);
  if (!token) return;
  const controller = new AbortController();
  const stop = () => controller.abort();
  reply.once('close', stop);
  const started = performance.now();
  const timer = setTimeout(stop, timeoutMs);
  const { signal } = controller;
  const timeout = Promise.withResolvers<never>();
  const reject = () => timeout.reject(signal.reason);
  signal.addEventListener('abort', reject, { once: true });
  try {
    const principal = await Promise.race([authenticate(token, signal), timeout.promise]);
    // Synchronous verification can finish before a delayed timer fires.
    if (performance.now() - started >= timeoutMs) stop();
    signal.throwIfAborted();
    if (principal) return access(principal);
  } finally {
    clearTimeout(timer);
    signal.removeEventListener('abort', reject);
    reply.off('close', stop);
  }
}
