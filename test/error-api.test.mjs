import assert from 'node:assert/strict';
import { test } from 'node:test';
import { WarehouseBusyError } from 'reyden-typescript';
import { WarehouseBusyError as CatalogError } from 'reyden-typescript/errors';

test('the error entry point preserves WarehouseBusyError identity', () => {
  assert.equal(CatalogError, WarehouseBusyError);
});
