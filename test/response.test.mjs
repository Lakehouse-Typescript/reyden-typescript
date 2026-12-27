import { test } from 'node:test';
import assert from 'node:assert/strict';
import { binary, date, interval, time, timestamp, Reyden } from 'reyden-typescript';
import { encodeResult, InlineLimitError } from '../dist/response.js';

test('inline values preserve temporal precision, binary bytes and special floats', async () => {
  const result = await new Reyden().query('select $1, $2, $3, $4, $5, $6, $7, $8', {
    parameters: [
      date('2024-02-29'),
      time(0n),
      time(45_296_120_000n),
      timestamp('2024-02-29T12:34:56.123456'),
      interval('3', 'interval day'),
      binary(Uint8Array.of(0, 255)),
      NaN,
      Infinity,
    ],
  });
  const encoded = await encodeResult(result, 1, '/test', 1);
  assert.deepEqual(JSON.parse(encoded.data[0]).data_array, [
    [
      '2024-02-29',
      '00:00:00',
      '12:34:56.12',
      '2024-02-29T12:34:56.123456',
      "INTERVAL '3' DAY",
      'AP8=',
      'NaN',
      'Infinity',
    ],
  ]);
});

test('inline limits count UTF-8 bytes across chunks and stop before encoding the rest', async () => {
  const value = '🛶'.repeat(256 * 1024);
  const rows = Array.from({ length: 16 }, () => [value]);
  const result = { columns: [{ name: 'label', type: 'string' }], rows };
  const small = await encodeResult(result, 2, '/test', 3);
  assert.equal(
    small.bytes,
    Buffer.byteLength(small.manifest) + small.data.reduce((size, data) => size + Buffer.byteLength(data), 0),
  );
  assert.equal(JSON.parse(small.manifest).truncated, true);
  Object.defineProperty(rows, 16, {
    get() {
      assert.fail('read beyond byte limit');
    },
  });
  for (const chunkSize of [4, 100]) {
    await assert.rejects(encodeResult(result, chunkSize, '/test', 17), InlineLimitError);
  }
});
