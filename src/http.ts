import { randomUUID } from 'node:crypto';
import { createServer, type IncomingMessage, type Server } from 'node:http';
import { WarehouseBusyError, SqlLimitError, type Reyden } from './index.js';
import { bind, object } from './parameters.js';
import { encodeResult, InlineLimitError, json } from './response.js';
import { integer } from './scheduler.js';

export interface ServerOptions {
  readonly warehouseId?: string;
  readonly chunkRows?: number;
  readonly maxStatements?: number;
  readonly retentionMs?: number;
}

type Status =
  | { state: 'RUNNING' | 'CANCELED' | 'SUCCEEDED' }
  | { state: 'FAILED'; error: { error_code: string; message: string } };

interface Statement {
  id: string;
  controller: AbortController;
  status: Status;
  result?: ReturnType<typeof encodeResult>;
  expires: number;
}

async function readRequest(request: IncomingMessage) {
  if (request.headers['content-type']?.split(';')[0]?.trim().toLowerCase() !== 'application/json') {
    throw new TypeError('Set Content-Type to application/json');
  }
  const chunks: Buffer[] = [];
  let bytes = 0;
  for await (const chunk of request) {
    bytes += chunk.length;
    if (bytes > 1024 * 1024) throw new RangeError('Request exceeds 1 MiB');
    chunks.push(chunk);
  }
  const input: unknown = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  if (!object(input) || typeof input.statement !== 'string' || !input.statement.trim()) {
    throw new TypeError('Supply a SQL statement');
  }
  const allowed = new Set(['statement', 'parameters', 'wait_timeout', 'row_limit', 'format', 'disposition']);
  for (const key of Object.keys(input)) {
    if (!allowed.has(key)) throw new TypeError(`Unsupported option ${key}`);
  }
  const {
    parameters = [],
    format = 'JSON_ARRAY',
    disposition = 'INLINE',
    wait_timeout = '10s',
    row_limit = Number.MAX_SAFE_INTEGER,
  } = input;
  if (format !== 'JSON_ARRAY' || disposition !== 'INLINE')
    throw new TypeError('Use INLINE JSON_ARRAY results');
  if (typeof wait_timeout !== 'string' || !/^(?:0|[1-9]|[1-4]\d|50)s$/.test(wait_timeout))
    throw new TypeError('Use wait_timeout from 0s to 50s');
  if (typeof row_limit !== 'number') throw new TypeError('Expected a numeric row_limit');
  return {
    ...bind(input.statement, parameters),
    waitMs: parseInt(wait_timeout, 10) * 1000,
    limit: integer('row_limit', row_limit, 1),
  };
}

function response(job: Statement) {
  const status = json({ statement_id: job.id, status: job.status });
  if (!job.result) return status;
  // Both fragments are already JSON. Polling reuses the original bytes.
  return `${status.slice(0, -1)},"manifest":${job.result.manifest},"result":${job.result.data[0]}}`;
}

/** Local, unauthenticated subset of Statement Execution v2. Bind to loopback. */
export function createReydenServer(warehouse: Reyden, options: ServerOptions = {}): Server {
  const { warehouseId = 'local' } = options;
  if (!/^[\w-]+$/.test(warehouseId)) throw new TypeError('Invalid warehouseId');
  const path = `/api/2.0/sql/warehouses/${warehouseId}/statements`;
  const chunkRows = integer('chunkRows', options.chunkRows ?? 1000, 1);
  const maxStatements = integer('maxStatements', options.maxStatements ?? 128, 1);
  const retentionMs = integer('retentionMs', options.retentionMs ?? 300_000, 1, 2_147_483_647);
  const jobs = new Map<string, Statement>();
  let closed = false;
  let expiry: NodeJS.Timeout | undefined;

  function prune(reserve = 0) {
    let bytes = 0;
    const now = performance.now();
    for (const [id, job] of jobs) {
      if (job.expires <= now) jobs.delete(id);
      else bytes += job.result?.bytes ?? 0;
    }
    for (const [id, job] of jobs) {
      if (jobs.size + reserve <= maxStatements && bytes <= 64 * 1024 * 1024) break;
      if (job.status.state !== 'RUNNING') {
        bytes -= job.result?.bytes ?? 0;
        jobs.delete(id);
      }
    }
    // Completed statements are in expiry order. One timer also frees idle results.
    if (!expiry && !closed) {
      for (const job of jobs.values()) {
        if (job.status.state === 'RUNNING') continue;
        expiry = setTimeout(
          () => {
            expiry = undefined;
            prune();
          },
          Math.ceil(job.expires - now),
        ).unref();
        break;
      }
    }
  }

  async function execute(job: Statement, input: Awaited<ReturnType<typeof readRequest>>) {
    const { signal } = job.controller;
    try {
      const result = await warehouse.query(input.sql, { signal, parameters: input.parameters });
      signal.throwIfAborted();
      job.result = encodeResult(result, chunkRows, path + '/' + job.id, input.limit);
      job.status = { state: 'SUCCEEDED' };
    } catch (error) {
      const error_code =
        error instanceof WarehouseBusyError ||
        error instanceof SqlLimitError ||
        error instanceof InlineLimitError
          ? 'RESOURCE_EXHAUSTED'
          : error instanceof Error && error.name === 'TimeoutError'
            ? 'DEADLINE_EXCEEDED'
            : 'BAD_REQUEST';
      job.status = signal.aborted
        ? { state: 'CANCELED' }
        : {
            state: 'FAILED',
            error: { error_code, message: error instanceof Error ? error.message : 'Query failed' },
          };
    } finally {
      job.expires = performance.now() + retentionMs;
      // Expire oldest completed statements first, including out-of-order completions.
      if (jobs.delete(job.id) && !closed) jobs.set(job.id, job);
      prune();
    }
  }

  const server = createServer(async (request, reply) => {
    const sendJson = (status: number, body: string) => {
      reply.writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      reply.end(body);
    };
    const send = (status: number, body: unknown) => sendJson(status, json(body));
    const missing = () =>
      send(404, { error_code: 'NOT_FOUND', message: 'Unknown warehouse, statement or chunk' });
    try {
      const target = request.url?.split('?')[0] ?? '';
      if (target === '/metrics' && request.method === 'GET') return send(200, warehouse.stats());
      if (target === path && request.method === 'POST') {
        const input = await readRequest(request);
        prune(1);
        if (jobs.size >= maxStatements)
          return send(429, { error_code: 'RESOURCE_EXHAUSTED', message: 'Statement capacity reached' });
        const job: Statement = {
          id: randomUUID(),
          controller: new AbortController(),
          status: { state: 'RUNNING' },
          expires: Infinity,
        };
        jobs.set(job.id, job);
        const done = execute(job, input);
        if (input.waitMs) {
          let timer: NodeJS.Timeout | undefined;
          await Promise.race([
            done,
            new Promise<void>((resolve) => {
              timer = setTimeout(resolve, input.waitMs);
            }),
          ]);
          clearTimeout(timer);
        }
        return sendJson(200, response(job));
      }
      if (!target.startsWith(path + '/')) return missing();
      prune();
      const [id, ...tail] = target.slice(path.length + 1).split('/');
      const job = jobs.get(id!);
      if (!job) return missing();
      if (!tail.length && request.method === 'GET') return sendJson(200, response(job));
      if (tail.length === 1 && tail[0] === 'cancel' && request.method === 'POST') {
        if (job.status.state === 'RUNNING') job.controller.abort();
        return send(200, {});
      }
      if (
        request.method === 'GET' &&
        tail.length === 3 &&
        tail[0] === 'result' &&
        tail[1] === 'chunks' &&
        /^\d+$/.test(tail[2]!)
      ) {
        const chunk = job.result?.data[Number(tail[2])];
        if (chunk) return sendJson(200, chunk);
      }
      return missing();
    } catch (error) {
      send(400, {
        error_code: 'BAD_REQUEST',
        message: error instanceof Error ? error.message : 'Invalid request',
      });
    }
  });
  server.on('listening', () => {
    closed = false;
  });
  server.on('close', () => {
    closed = true;
    clearTimeout(expiry);
    expiry = undefined;
    for (const job of jobs.values()) job.controller.abort();
    jobs.clear();
  });
  return server;
}
