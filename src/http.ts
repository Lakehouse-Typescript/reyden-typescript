import { createHash } from 'node:crypto';
import { Statements, type Statement, type RetentionOptions } from './statements.js';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { WarehouseBusyError, SqlLimitError, type Reyden } from './index.js';
import { bind, object } from './parameters.js';
import { defaultInlineBytes, encodeResult, InlineLimitError, json, resultChunk } from './response.js';
import { integer } from './scheduler.js';
import { access, identify, type Authenticate } from './auth.js';

export { bearerToken, type Authenticate, type Principal } from './auth.js';

export interface ServerOptions extends RetentionOptions {
  readonly warehouseId?: string;
  /** Exact, deterministic SQL templates whose results may be shared across equivalent table grants. */
  readonly sharedDashboards?: readonly string[];
  readonly authenticate?: Authenticate;
  readonly authTimeoutMs?: number;
  readonly maxInlineBytes?: number;
  readonly chunkRows?: number;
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
  const allowed = new Set([
    'statement',
    'parameters',
    'wait_timeout',
    'row_limit',
    'byte_limit',
    'format',
    'disposition',
  ]);
  for (const key of Object.keys(input)) {
    if (!allowed.has(key)) throw new TypeError(`Unsupported option ${key}`);
  }
  const {
    parameters = [],
    format = 'JSON_ARRAY',
    disposition = 'INLINE',
    wait_timeout = '10s',
    row_limit = Number.MAX_SAFE_INTEGER,
    byte_limit = Number.MAX_SAFE_INTEGER,
  } = input;
  if (format !== 'JSON_ARRAY' || disposition !== 'INLINE')
    throw new TypeError('Use INLINE JSON_ARRAY results');
  if (typeof wait_timeout !== 'string' || !/^(?:0|[1-9]|[1-4]\d|50)s$/.test(wait_timeout))
    throw new TypeError('Use wait_timeout from 0s to 50s');
  if (typeof byte_limit !== 'number') throw new TypeError('Expected a numeric byte_limit');
  if (typeof row_limit !== 'number') throw new TypeError('Expected a numeric row_limit');
  return {
    statement: input.statement,
    ...bind(input.statement, parameters),
    fresh:
      request.headers['cache-control']?.split(',').some((part) => part.trim().toLowerCase() === 'no-cache') ??
      false,
    waitMs: parseInt(wait_timeout, 10) * 1000,
    limit: integer('row_limit', row_limit, 1),
    byteLimit: integer('byte_limit', byte_limit, 1),
  };
}

function response(job: Statement, path: string) {
  const status = json({ statement_id: job.id, status: job.status });
  if (!job.result) return status;
  // Both fragments are already JSON. Polling reuses the original bytes.
  return `${status.slice(0, -1)},"manifest":${job.result.manifest},"result":${resultChunk(job.result, 0, path + '/' + job.id)}}`;
}

// A poll may finish, expire, or lose its connection independently of the job.
function waitForStatement(job: Statement, reply: ServerResponse, ms: number) {
  return new Promise<void>((resolve) => {
    const wake = () => {
      clearTimeout(timer);
      reply.off('close', wake);
      job.waiting.delete(wake);
      resolve();
    };
    const timer = setTimeout(wake, ms);
    job.waiting.add(wake);
    reply.once('close', wake);
  });
}

function preferredWait(header?: string) {
  const seconds = header?.match(/(?:^|,)\s*wait\s*=\s*(\d+)\s*(?:,|$)/i)?.[1];
  return seconds ? Math.min(Number(seconds), 50) * 1000 : 0;
}

/** Inline Statement Execution v2. Use loopback or a trusted TLS proxy. */
export function createReydenServer(warehouse: Reyden, options: ServerOptions = {}): Server {
  const { warehouseId = 'local', authenticate } = options;
  if (authenticate !== undefined && typeof authenticate !== 'function')
    throw new TypeError('Invalid authenticate');
  const authTimeoutMs = integer('authTimeoutMs', options.authTimeoutMs ?? 5000, 1, 2_147_483_647);
  const local = access({ subject: 'local', tables: '*', monitor: true });
  if (!/^[\w-]+$/.test(warehouseId)) throw new TypeError('Invalid warehouseId');
  const path = `/api/2.0/sql/warehouses/${warehouseId}/statements`;
  const chunkRows = integer('chunkRows', options.chunkRows ?? 1000, 1);
  const maxBytes = integer('maxInlineBytes', options.maxInlineBytes ?? defaultInlineBytes, 1);
  const jobs = new Statements(options);
  if (options.sharedDashboards !== undefined && !Array.isArray(options.sharedDashboards))
    throw new TypeError('Expected an array of dashboard templates');
  const dashboards = new Set<string>(options.sharedDashboards);
  for (const sql of dashboards) {
    if (typeof sql !== 'string' || !sql.trim()) throw new TypeError('Expected a dashboard SQL template');
  }

  async function execute(
    job: Statement,
    input: Awaited<ReturnType<typeof readRequest>>,
    allowedTables?: readonly string[],
  ) {
    const { signal } = job.controller;
    try {
      const result = await warehouse.consume(
        input.sql,
        { signal, parameters: input.parameters, fresh: input.fresh, ...(allowedTables && { allowedTables }) },
        async (stream, deadline, snapshotKey) => {
          if (!input.fresh && dashboards.has(input.statement)) {
            const key = createHash('sha256')
              .update(
                JSON.stringify([
                  input.statement,
                  input.sql,
                  input.parameters,
                  input.limit,
                  input.byteLimit,
                  allowedTables,
                  snapshotKey(),
                ]),
              )
              .digest('hex');
            const cached = await jobs.reuse(job, key, deadline);
            if (cached) return cached;
          }
          return encodeResult(stream, chunkRows, path + '/' + job.id, input.limit, input.byteLimit, {
            signal: deadline,
            maxBytes,
            reserve: (size) => jobs.reserve(job, size),
          });
        },
      );
      signal.throwIfAborted();
      job.result = result;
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
      jobs.finish(job);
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
      let user = local;
      if (authenticate) {
        try {
          const identity = await identify(request, reply, authenticate, authTimeoutMs);
          if (!identity) {
            reply.setHeader('www-authenticate', 'Bearer realm="reyden"');
            return send(401, { error_code: 'UNAUTHENTICATED', message: 'Bearer authentication required' });
          }
          user = identity;
        } catch {
          if (!reply.destroyed)
            send(503, { error_code: 'TEMPORARILY_UNAVAILABLE', message: 'Authentication unavailable' });
          return;
        }
      }
      const target = request.url?.split('?')[0] ?? '';
      if (target === '/metrics' && request.method === 'GET') {
        if (!user.monitor)
          return send(403, { error_code: 'PERMISSION_DENIED', message: 'Monitoring permission required' });
        return send(200, { ...warehouse.stats(), statements: jobs.stats() });
      }
      if (target === path && request.method === 'POST') {
        const input = await readRequest(request);
        if (reply.destroyed) return;
        const job = jobs.start(user);
        if (!job)
          return send(429, { error_code: 'RESOURCE_EXHAUSTED', message: 'Statement capacity reached' });
        // Until the response finishes, the client has no ID to poll or cancel.
        reply.once('close', () => {
          if (reply.writableFinished) return;
          jobs.discard(job);
        });
        void execute(job, input, user.allowedTables);
        if (input.waitMs && job.status.state === 'RUNNING') await waitForStatement(job, reply, input.waitMs);
        if (reply.destroyed) return;
        return sendJson(200, response(job, path));
      }
      if (!target.startsWith(path + '/')) return missing();
      const [id, ...tail] = target.slice(path.length + 1).split('/');
      const job = jobs.get(id!, user.owner);
      if (!job) return missing();
      if (!tail.length && request.method === 'GET') {
        const waitMs = preferredWait(request.headersDistinct.prefer?.join(','));
        if (waitMs && job.status.state === 'RUNNING') {
          await waitForStatement(job, reply, waitMs);
          if (reply.destroyed) return;
        }
        return sendJson(200, response(job, path));
      }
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
        const chunk = job.result && resultChunk(job.result, Number(tail[2]), path + '/' + job.id);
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
  server.on('close', () => jobs.close());
  return server;
}
