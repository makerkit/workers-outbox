// Compiled outside the workspace against the packed package, with no tsconfig paths.
import type { JobStatus, Outbox } from '@makerkit/workers-outbox';
import type { OutboxAttemptRow, OutboxJobRow } from '@makerkit/workers-outbox/drizzle';

import { createOutbox, defineJobFor, ok } from '@makerkit/workers-outbox';
import { outboxAttempt, outboxJob, verifyOutboxSchema } from '@makerkit/workers-outbox/drizzle';
import {
  OUTBOX_FAIRNESS_MIGRATION,
  OUTBOX_PERFORMANCE_MIGRATION,
} from '@makerkit/workers-outbox/sql';
import { createOutboxTestDatabase, runUntilIdle } from '@makerkit/workers-outbox/testing';
import { eq } from 'drizzle-orm';
import assert from 'node:assert/strict';
import { z } from 'zod';

export type { QueueHandlerOptions } from '@makerkit/workers-outbox/cloudflare';
export type { InspectBound } from '@makerkit/workers-outbox/inspect';
export type { PgConnectorOptions } from '@makerkit/workers-outbox/pg';
export type { OutboxMigration } from '@makerkit/workers-outbox/sql';

// A missing alias in the bundled declarations can silently turn into any with skipLibCheck.
type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
type Check<T extends true> = T;
type Result<K extends keyof Outbox & string> = Awaited<ReturnType<Outbox[K]>>;
type Cancel = 'already_terminal' | 'cancelled' | 'in_flight' | 'not_found';
type Replay = 'not_found' | 'not_replayable' | 'replayed';

export type Results = [
  Check<Equal<Result<'cancel'>, Cancel>>,
  Check<Equal<Result<'replay'>, Replay>>,
  Check<Equal<Result<'retryNow'>, 'not_found' | 'not_waiting' | 'rescheduled'>>,
  Check<Equal<Result<'cancelMany'>[string], Cancel>>,
  Check<Equal<Result<'replayMany'>[string], Replay>>,
];

const { db, client, connect, close } = await createOutboxTestDatabase();
const ledger = () =>
  db
    .select({ created: outboxJob.createdAt, outcome: outboxAttempt.outcome })
    .from(outboxJob)
    .leftJoin(outboxAttempt, eq(outboxJob.id, outboxAttempt.jobId));
type Row = Awaited<ReturnType<typeof ledger>>[number];

export type Schema = [
  Check<Equal<OutboxJobRow['id'], string>>,
  Check<Equal<OutboxJobRow['status'], JobStatus>>,
  Check<Equal<OutboxAttemptRow['startedAt'], Date>>,
  Check<Equal<Row['created'], Date>>,
  Check<Equal<Row['outcome'], OutboxAttemptRow['outcome']>>,
];

type Delivery = { mode: 'send'; send(): void } | { mode: 'record'; sent: string[] };
const job = defineJobFor<Delivery>()({
  kind: 'deliver',
  timeoutMs: 1_000,
  payload: z.string(),
  handle: async () => ok(),
});
export function invalidDependencies() {
  // @ts-expect-error a union of valid choices still requires deps
  createOutbox({ jobs: [job], connect });
  // @ts-expect-error the chosen variant requires its own service
  createOutbox({ jobs: [job], connect, deps: { mode: 'send' } });
}

try {
  const outbox = createOutbox({ jobs: [job], connect, deps: { mode: 'record', sent: [] } });
  assert.deepEqual(await verifyOutboxSchema(db), []);
  for (const statement of OUTBOX_PERFORMANCE_MIGRATION.statements) {
    await client.exec(statement);
  }
  assert.deepEqual(await verifyOutboxSchema(db), []);
  assert.equal((await verifyOutboxSchema(db, { fairness: true })).length, 1);
  for (const statement of OUTBOX_FAIRNESS_MIGRATION.statements) {
    await client.exec(statement);
  }
  assert.deepEqual(await verifyOutboxSchema(db, { fairness: true }), []);
  await outbox.transaction(db, (_, enqueue) =>
    enqueue(job, { payload: 'hello', dedupeKey: 'one' }),
  );
  assert.equal((await runUntilIdle(outbox)).succeeded, 1);
  const rows = await ledger();
  assert.equal(rows.length, 1);
  assert.equal(rows[0]?.outcome, 'succeeded');
  assert.ok(rows[0]?.created instanceof Date);
} finally {
  await close();
}
