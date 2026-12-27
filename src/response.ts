import { formatDate, formatDecimal, formatInterval, formatTimestamp, type SqlValue } from 'iceberg-sql';
import { setImmediate as yieldToIO } from 'node:timers/promises';
import type { QueryResult, QueryStream } from 'iceberg-sql';

export function json(value: unknown) {
  return JSON.stringify(value, (_, item) => {
    if (typeof item === 'bigint' || (typeof item === 'number' && !Number.isFinite(item))) return String(item);
    if (item instanceof Uint8Array) return Buffer.from(item).toString('base64');
    return item;
  });
}

function cell(value: SqlValue): string | null {
  if (value === null) return null;
  if (typeof value !== 'object') return String(value);
  switch (value.kind) {
    case 'decimal':
      return formatDecimal(value);
    case 'date':
      return formatDate(value);
    case 'interval':
      return formatInterval(value);
    case 'timestamp':
      return formatTimestamp(value);
    case 'time': {
      const seconds = Number(value.microseconds / 1_000_000n);
      const clock = [Math.floor(seconds / 3600), Math.floor(seconds / 60) % 60, seconds % 60]
        .map((part) => String(part).padStart(2, '0'))
        .join(':');
      const fraction = String(value.microseconds % 1_000_000n)
        .padStart(6, '0')
        .replace(/0+$/, '');
      return fraction ? `${clock}.${fraction}` : clock;
    }
    case 'binary':
      return Buffer.from(value.bytes).toString('base64');
    default:
      return json(value);
  }
}

export const defaultInlineBytes = 16 * 1024 * 1024;

export class InlineLimitError extends RangeError {
  constructor(message: string) {
    super(message);
  }
}

export async function encodeResult(
  result: QueryResult | QueryStream,
  chunkSize: number,
  path: string,
  limit: number,
  byteLimit = Number.MAX_SAFE_INTEGER,
  options: { maxBytes?: number; reserve?: (bytes: number) => void; signal?: AbortSignal } = {},
) {
  const columns = result.columns.map(({ name, type, icebergType }, position) => {
    const type_name =
      type === 'integer'
        ? 'INT'
        : type === 'list'
          ? 'ARRAY'
          : type === 'timestamptz'
            ? 'TIMESTAMP'
            : type.toUpperCase();
    const decimal = type === 'decimal' && icebergType?.match(/^decimal\((\d+),\s*(\d+)\)$/i);
    if (decimal) {
      return {
        name,
        position,
        type_name,
        type_text: decimal[0].toUpperCase(),
        type_precision: Number(decimal[1]),
        type_scale: Number(decimal[2]),
      };
    }
    return { name, position, type_name, type_text: type_name };
  });
  const chunks: { chunk_index: number; row_offset: number; row_count: number }[] = [];
  const data: string[] = [];
  const rows: string[] = [];
  let count = 0;
  let rowBytes = 0;
  let bytes = 0;
  let truncated = false;
  const maxBytes = options.maxBytes ?? defaultInlineBytes;
  function charge(size: number) {
    if (bytes + size > maxBytes) throw new InlineLimitError(`Inline result exceeds ${maxBytes} bytes`);
    options.reserve?.(size);
    bytes += size;
  }

  function flush(more: boolean) {
    const i = chunks.length;
    const chunk = { chunk_index: i, row_offset: count - rows.length, row_count: rows.length };
    chunks.push(chunk);
    const header = JSON.stringify({
      ...chunk,
      ...(more && {
        next_chunk_index: i + 1,
        next_chunk_internal_link: `${path}/result/chunks/${i + 1}`,
      }),
    });
    const prefix = header.slice(0, -1) + ',"data_array":[';
    charge(Buffer.byteLength(prefix) + 2);
    data.push(prefix + rows.join(',') + ']}');
    rows.length = 0;
  }

  let nextYield = performance.now() + 8;
  for await (const values of result.rows) {
    // Long chains of ready rows still need to service cancellation and timers.
    if (performance.now() >= nextYield) {
      await yieldToIO();
      nextYield = performance.now() + 8;
    }
    options.signal?.throwIfAborted();
    // Finish executing SQL so late errors and warehouse limits still apply.
    if (truncated || count === limit) {
      truncated = true;
      continue;
    }
    const row = JSON.stringify(values.map(cell));
    const size = Buffer.byteLength(row);
    if (rowBytes + size > byteLimit) {
      truncated = true;
      continue;
    }
    if (rows.length === chunkSize) flush(true);
    rowBytes += size;
    charge(size + (rows.length ? 1 : 0));
    rows.push(row);
    count++;
  }
  flush(false);
  const manifest = JSON.stringify({
    format: 'JSON_ARRAY',
    schema: { column_count: columns.length, columns },
    total_chunk_count: chunks.length,
    total_row_count: count,
    truncated,
    chunks,
  });
  charge(Buffer.byteLength(manifest));
  return { manifest, data, bytes, path };
}

// Only nonterminal chunk headers include a link. Replace its fixed-width
// statement path, leaving every encoded cell and the byte count unchanged.
export function resultChunk(result: Awaited<ReturnType<typeof encodeResult>>, index: number, path: string) {
  const encoded = result.data[index];
  if (!encoded || path === result.path || index === result.data.length - 1) return encoded;
  return encoded.replace(result.path, () => path);
}
