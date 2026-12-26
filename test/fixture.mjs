import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Reyden } from 'reyden-typescript';

export async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'reyden-test-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const people = join(dir, 'people');
  const events = join(dir, 'events');
  const users = await LocalTable.create(
    people,
    defineSchema([required('id', 'int'), required('city', 'string')]),
  );
  const log = await createTable(
    events,
    s.struct({ user_id: s.integer(), cost: s.long(), note: s.string().nullable() }),
  );
  const iceberg = await users.append([
    { id: 1, city: 'Oslo' },
    { id: 2, city: 'Paris' },
  ]);
  const delta = await log.append([
    { user_id: 1, cost: 11n, note: null },
    { user_id: 2, cost: 19n, note: 'ok' },
  ]);
  const engine = (options) =>
    new Reyden(options).registerIceberg('people', people).registerDelta('events', events);
  return { people, events, iceberg, delta, engine };
}

export const dashboard =
  'SELECT p.city, SUM(e.cost) AS total FROM people p JOIN events e ON p.id=e.user_id GROUP BY p.city ORDER BY total DESC';
