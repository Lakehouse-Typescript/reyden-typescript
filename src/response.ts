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
    case 'binary':
      return Buffer.from(value.bytes).toString('base64');
    default:
      return json(value);
  }
}

export function encodeResult(result: Result, chunkSize: number, path: string, limit: number) {
  const columns = result.columns.map(({ name, type }, position) => {
    const type_name =
      type === 'integer'
        ? 'INT'
        : type === 'list'
          ? 'ARRAY'
          : type === 'timestamptz'
            ? 'TIMESTAMP'
            : type.toUpperCase();
    return { name, position, type_name, type_text: type_name };
  });
  const count = Math.min(limit, result.rows.length);
  const chunks = [];
  const data = [];
  let bytes = 0;
  for (let offset = 0; offset < count || offset === 0; offset += chunkSize) {
    const rows = result.rows.slice(offset, Math.min(count, offset + chunkSize)).map((row) => row.map(cell));
    const i: number = chunks.length;
    const chunk = { chunk_index: i, row_offset: offset, row_count: rows.length };
    chunks.push(chunk);
    const body = json({
      ...chunk,
      data_array: rows,
      ...(offset + chunkSize < count && {
        next_chunk_index: i + 1,
        next_chunk_internal_link: `${path}/result/chunks/${i + 1}`,
      }),
    });
    bytes += Buffer.byteLength(body);
    if (bytes > 16 * 1024 * 1024) throw new RangeError('Inline result exceeds 16 MiB');
    data.push(body);
  }
  const manifest = {
    format: 'JSON_ARRAY',
    schema: { column_count: columns.length, columns },
    total_chunk_count: chunks.length,
    total_row_count: count,
    truncated: count < result.rows.length,
    chunks,
  };
  return { manifest, data, bytes: bytes + Buffer.byteLength(json(manifest)) };
}
