import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Reyden, time, interval, type Result, type SqlRow } from 'reyden-typescript';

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

export async function typedCursors(db: Reyden) {
  const watch = db.watch('select 1');
  const update = await watch.next();
  // @ts-expect-error A completed watch has no result.
  update.value.rows;
  if (!update.done) update.value.snapshots;
  await watch.return();

  const cursor = db.stream('select $1, $2', { parameters: [time(0n), interval('1', 'interval day')] });
  const row = await cursor.next();
  const value: SqlRow | void = row.value;
  await cursor.return();
  return value;
}
