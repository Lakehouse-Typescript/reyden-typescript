import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Reyden, type Result } from 'reyden-typescript';

export async function typedTables() {
  const iceberg = await LocalTable.create('items', defineSchema([required('id', 'long')]));
  const delta = await createTable('orders', s.struct({ id: s.long() }));
  const engine = new Reyden().registerIceberg('items', iceberg).registerDelta('orders', delta);
  const result: Result = await engine.query('select id from orders where id = $1', { parameters: [42n] });
  // @ts-expect-error Iceberg selects a snapshot ID.
  engine.registerIceberg('other', iceberg, { version: 1 });
  // @ts-expect-error Delta selects a log version.
  engine.registerDelta('earlier', delta, { snapshotId: 1n });
  return result;
}
