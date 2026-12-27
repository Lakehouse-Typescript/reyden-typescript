import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SqlError, isSqlError } from 'reyden-typescript/errors';
import { isSqlError as fromRoot } from 'reyden-typescript';

test('isSqlError matches the public class and sqlCode', () => {
  assert.equal(fromRoot, isSqlError);
  const error = new SqlError('TABLE_NOT_FOUND', 'Missing table');
  assert.ok(isSqlError(error));
  assert.ok(isSqlError(error, 'TABLE_NOT_FOUND'));
  assert.ok(isSqlError(error, 'different', 'TABLE_NOT_FOUND'));
  assert.equal(isSqlError(error, 'different'), false);
  assert.equal(isSqlError({ sqlCode: 'TABLE_NOT_FOUND' }), false);
  assert.equal(isSqlError(null), false);
});
