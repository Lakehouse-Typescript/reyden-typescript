import { formatDate, formatDecimal, formatInterval, formatTimestamp, type SqlValue } from 'iceberg-sql';
import type { Result } from './index.js';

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

const inlineBytes = 16 * 1024 * 1024;

export class InlineLimitError extends RangeError {
  constructor() {
    super('Inline result exceeds 16 MiB');
  }
}

export function encodeResult(result: Result, chunkSize: number, path: string, limit: number) {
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
  const count = Math.min(limit, result.rows.length);
  const chunks = [];
  const data = [];
  let bytes = 0;
  for (let offset = 0; offset < count || offset === 0; offset += chunkSize) {
    const rows: string[] = [];
    const end = Math.min(count, offset + chunkSize);
    // Bound the encoded data as we go, even for a single very large chunk.
    for (let index = offset; index < end; index++) {
      const row = JSON.stringify(result.rows[index]!.map(cell));
      bytes += Buffer.byteLength(row) + (rows.length ? 1 : 0);
      if (bytes > inlineBytes) throw new InlineLimitError();
      rows.push(row);
    }
    const i: number = chunks.length;
    const chunk = { chunk_index: i, row_offset: offset, row_count: rows.length };
    chunks.push(chunk);
    const header = JSON.stringify({
      ...chunk,
      ...(offset + chunkSize < count && {
        next_chunk_index: i + 1,
        next_chunk_internal_link: `${path}/result/chunks/${i + 1}`,
      }),
    });
    const prefix = header.slice(0, -1) + ',"data_array":[';
    bytes += Buffer.byteLength(prefix) + 2;
    if (bytes > inlineBytes) throw new InlineLimitError();
    data.push(prefix + rows.join(',') + ']}');
  }
  const manifest = JSON.stringify({
    format: 'JSON_ARRAY',
    schema: { column_count: columns.length, columns },
    total_chunk_count: chunks.length,
    total_row_count: count,
    truncated: count < result.rows.length,
    chunks,
  });
  return { manifest, data, bytes: bytes + Buffer.byteLength(manifest) };
}
