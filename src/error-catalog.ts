import { SqlError } from 'iceberg-sql';

export { WarehouseBusyError } from './scheduler.js';
export { SqlError, SqlLimitError, getSqlErrorCode, type SqlErrorCode } from 'iceberg-sql';

/** Match SqlError and optionally narrow its sqlCode. */
export function isSqlError<Value extends SqlError['sqlCode']>(
  error: unknown,
  code: Value,
  ...others: Value[]
): error is SqlError & { readonly sqlCode: Value };
export function isSqlError(error: unknown, ...codes: SqlError['sqlCode'][]): error is SqlError;
export function isSqlError(error: unknown, ...codes: SqlError['sqlCode'][]): error is SqlError {
  return error instanceof SqlError && (codes.length === 0 || codes.includes(error.sqlCode));
}
