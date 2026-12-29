import { sql } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';

import type { SqlRunner } from '../drizzle/catalog';
import type { OutboxDb, QueueSender } from './types';

import { createScheduledHandler } from '../cloudflare/scheduled-handler';
import { defineJob } from '../core/define-job';
import { cancel, fail, MAX_CODE_LENGTH, MAX_REASON_LENGTH, ok } from '../core/outcome';
import { queryRows } from '../drizzle/catalog';
import { getJob, insertJob } from '../store/outbox-store';
import { testDrivers, type TestDriver } from '../test-support/drivers';
import { newJob } from '../test-support/store-fixtures';
import {
  createOutbox,
  EnqueueRefusedError,
  RUNTIME,
  type OutboxBaseOptions,
} from './create-outbox';
import {
  laneConnector,
  recordingEvents,
  recordingQueue,
  SqlFaults,
  connectionReset,
  testClock,
} from './runtime-harness.test-support';

const mail = defineJob({
  kind: 'mail',
  payload: z.object({ n: z.number() }).nullable(),
  timeoutMs: 1_000,
  handle: async () => ok(),
});
const other = defineJob({
  kind: 'other',
  payload: z.number(),
  timeoutMs: 1_000,
  handle: async () => ok(),
});

/** A Cloudflare-like queue: `sendBatch` enforces the platform's limits. */
function batchingQueue(options: { fail?: boolean } = {}) {
  const calls: { body: { ids: string[] }; delaySeconds?: number }[][] = [];
  const queue: QueueSender = {
    send: async (body, opts) => void calls.push([{ body, ...opts } as never]),
    sendBatch: async (messages) => {
      const batch = [...messages];
      if (batch.length > 100) throw new Error('Batch count out of bounds');
      const bytes = batch.reduce((sum, m) => sum + JSON.stringify(m.body).length + 100, 0);
      if (bytes > 256_000) throw new Error('Batch size out of bounds');
      if (options.fail) throw new Error('queue down');
      calls.push(batch as never);
    },
  };
  return { queue, calls };
}

describe.each(testDrivers())('fan-out on $name', ({ create }) => {
  let driver: TestDriver;

  beforeAll(async () => {
    driver = await create();
  });

  beforeEach(() => driver.reset());

  afterAll(() => driver.close());

  function setup(options: Partial<OutboxBaseOptions<[typeof mail, typeof other]>> = {}) {
    const events = recordingEvents();
    const outbox = createOutbox({
      jobs: [mail, other],
      connect: laneConnector(driver).connect,
      events: events.sink,
      ...options,
    });
    return { outbox, events };
  }

  const db = () => driver.db as unknown as OutboxDb;
  const count = async () =>
    (
      await queryRows<{ n: number }>(driver.db, sql`SELECT count(*)::int AS n FROM "outbox"."job"`)
    )[0]!.n;

  describe('enqueueMany', () => {
    it('stores exactly what enqueue stores', async () => {
      const { outbox } = setup({
        clock: testClock(),
        version: { timestamp: '2026-01-01T00:00:00Z' },
      });
      const requests = [
        { payload: { n: 1 } },
        { payload: null },
        {
          payload: { n: 2 },
          tenantKey: 'org',
          correlationId: 'c "quoted"',
          metadata: { a: ['é', null] },
        },
        { payload: { n: 3 }, delayMs: 1_500.5 },
        { payload: { n: 4 }, delayMs: -5 },
      ];
      for (const [i, request] of requests.entries()) {
        await outbox.enqueue(driver.db, mail, { ...request, dedupeKey: `one:${i}` });
      }
      await outbox.enqueueMany(
        driver.db,
        mail,
        requests.map((request, i) => ({ ...request, dedupeKey: `many:${i}` })),
      );
      const rows = (prefix: string) =>
        queryRows(
          driver.db,
          sql`SELECT split_part(dedupe_key, ':', 2) AS i, kind, payload::text AS payload, payload IS NULL AS missing,
                metadata, tenant_key, correlation_id, min_version_ms, status, available_at::text, created_at::text
              FROM "outbox"."job" WHERE dedupe_key LIKE ${`${prefix}:%`} ORDER BY i`,
        );
      expect(await rows('many')).toEqual(await rows('one'));
    });

    it('answers in request order, for duplicates, conflicts and refusals alike', async () => {
      const { outbox, events } = setup();
      const taken = await outbox.enqueue(driver.db, other, { payload: 1, dedupeKey: 'taken' });
      const before = await outbox.enqueue(driver.db, mail, { payload: null, dedupeKey: 'before' });
      const results = await outbox.enqueueMany(driver.db, mail, [
        { payload: { n: 1 }, dedupeKey: 'z' },
        { payload: { n: 'no' } as never, dedupeKey: 'invalid' },
        { payload: { n: 2 }, dedupeKey: 'taken' },
        { payload: { n: 3 }, dedupeKey: 'before' },
        { payload: { n: 4 }, dedupeKey: 'a' },
        { payload: { n: 5 }, dedupeKey: 'z' },
        { payload: { n: 6 }, dedupeKey: 'z', tenantKey: 'org' },
      ]);
      expect(results.map((r) => r.status)).toEqual([
        'created',
        'invalid_payload',
        'dedupe_conflict',
        'exists',
        'created',
        'exists',
        'created',
      ]);
      const id = (i: number) => (results[i] as { id: string }).id;
      expect([id(2), id(3), id(5)]).toEqual([
        (taken as { id: string }).id,
        (before as { id: string }).id,
        id(0),
      ]);
      const [first] = await queryRows<{ payload: unknown }>(
        driver.db,
        sql`SELECT payload FROM "outbox"."job" WHERE id = ${id(0)}`,
      );
      expect(first!.payload).toEqual({ n: 1 });
      expect(events.of('enqueued')).toHaveLength(7);
      expect(await outbox.enqueueMany(driver.db, mail, [])).toEqual([]);
    });

    it('spreads thousands of jobs over few statements', async () => {
      const { outbox } = setup();
      let statements = 0;
      const counting: SqlRunner = {
        execute: (query) => {
          statements++;
          return driver.db.execute(query);
        },
      };
      const results = await outbox.enqueueMany(
        counting,
        mail,
        Array.from({ length: 2_500 }, (_, n) => ({ payload: { n }, dedupeKey: `k${n}` })),
      );
      expect(new Set(results.map((r) => (r as { id: string }).id)).size).toBe(2_500);
      expect(results.every((r) => r.status === 'created')).toBe(true);
      expect(await count()).toBe(2_500);
      expect(statements).toBe(5);
    });

    it('announces what it created, and nothing after a rollback', async () => {
      const { queue, calls } = batchingQueue();
      const { outbox } = setup({ queue });
      const requests = [
        { payload: null, dedupeKey: 'a' },
        { payload: null, dedupeKey: 'b' },
      ];
      await expect(
        outbox.transaction(db(), async (_tx, _enqueue, enqueueMany) => {
          await enqueueMany(mail, requests);
          throw new Error('business failure');
        }),
      ).rejects.toThrow('business failure');
      expect(calls).toEqual([]);
      const created = await outbox.transaction(db(), (_tx, _enqueue, enqueueMany) =>
        enqueueMany(mail, requests),
      );
      expect(calls.flat().map((m) => m.body.ids)).toEqual([
        created.map((r) => (r as { id: string }).id),
      ]);
      await outbox.transaction(db(), (_tx, _enqueue, enqueueMany) => enqueueMany(mail, requests));
      expect(calls).toHaveLength(1);
    });

    it('throws a refusal on a strict outbox before inserting anything', async () => {
      const { outbox } = setup({ strictEnqueue: true });
      await expect(
        outbox.enqueueMany(driver.db, mail, [
          { payload: null, dedupeKey: 'fine' },
          { payload: 'no' as never, dedupeKey: 'bad' },
        ]),
      ).rejects.toThrow(EnqueueRefusedError);
      expect(await count()).toBe(0);
    });

    it('announces the rows a caller keeps after catching a strict conflict', async () => {
      const { queue, calls } = batchingQueue();
      const { outbox } = setup({ strictEnqueue: true, queue });
      await insertJob(driver.db, newJob({ kind: 'foreign', dedupeKey: 'taken' }), null);
      await outbox.transaction(db(), async (_tx, _enqueue, enqueueMany) => {
        await expect(
          enqueueMany(mail, [
            { payload: null, dedupeKey: 'first' },
            { payload: null, dedupeKey: 'taken' },
            { payload: null, dedupeKey: 'last' },
          ]),
        ).rejects.toThrow(EnqueueRefusedError);
      });
      expect(await count()).toBe(3);
      expect(calls.flat().flatMap((m) => m.body.ids)).toHaveLength(2);
    });

    it('names itself when misused', async () => {
      const { outbox } = setup();
      await expect(
        outbox.enqueueMany(driver.db, mail, [{ payload: null, dedupeKey: '' }]),
      ).rejects.toThrow(/outbox\.enqueueMany:/);
    });
  });

  it.each([Number.NaN, Number.POSITIVE_INFINITY, 1e18, '5' as never])(
    'rejects delayMs %s before SQL, so the transaction survives',
    async (delayMs) => {
      const { outbox } = setup();
      await driver.db.transaction(async (tx) => {
        const request = { payload: null, delayMs };
        await expect(outbox.enqueue(tx, mail, { ...request, dedupeKey: 'x' })).rejects.toThrow(
          /delayMs/,
        );
        await expect(
          outbox.enqueueMany(tx, mail, [{ ...request, dedupeKey: 'x' }]),
        ).rejects.toThrow(/delayMs/);
        await outbox.enqueue(tx, mail, { payload: null, dedupeKey: 'x' });
      });
      expect(await count()).toBe(1);
    },
  );

  it('inserts again when the job holding its dedupe key is deleted in between', async () => {
    const holder = await insertJob(driver.db, newJob({ dedupeKey: 'raced' }), null);
    let selects = 0;
    const racing = (tx: SqlRunner): SqlRunner => ({
      execute: async (query) => {
        const result = await tx.execute(query);
        // After the insert lost to the holder, cleanup removes the holder.
        if (selects++ === 0) {
          await tx.execute(sql`DELETE FROM "outbox"."job" WHERE id = ${holder.id}`);
        }
        return result;
      },
    });
    const one = newJob({ dedupeKey: 'raced' });
    expect(await insertJob(racing(driver.db), one, null)).toMatchObject({
      id: one.id,
      created: true,
    });

    selects = 0;
    await driver.reset();
    const again = await insertJob(driver.db, newJob({ dedupeKey: 'raced', kind: 'mail' }), null);
    holder.id = again.id;
    const { outbox } = setup();
    const [result] = await outbox.enqueueMany(racing(driver.db), mail, [
      { payload: null, dedupeKey: 'raced' },
    ]);
    expect(result).toMatchObject({ status: 'created' });
    expect(result).not.toMatchObject({ id: again.id });
  });

  describe('notifications', () => {
    const ids = (n: number) =>
      Array.from({ length: n }, (_, i) => ({
        id: `0190b2a0-0000-7000-8000-${i.toString(16).padStart(12, '0')}`,
        kind: 'mail',
      }));

    it('announces 25,000 jobs in a handful of queue calls', async () => {
      const { queue, calls } = batchingQueue();
      const { outbox, events } = setup({ queue });
      await outbox.nudge(ids(25_000));
      expect(events.of('nudge_failed')).toEqual([]);
      expect(calls).toHaveLength(5);
      expect(calls.flat().every((m) => m.body.ids.length <= 100)).toBe(true);
      expect(new Set(calls.flat().flatMap((m) => m.body.ids)).size).toBe(25_000);
      expect(events.of('nudge_sent')).toHaveLength(250);
    });

    it('batches jobs with different delays together', async () => {
      const { queue, calls } = batchingQueue();
      const { outbox } = setup({ queue, clock: testClock() });
      await outbox.transaction(db(), (_tx, _enqueue, enqueueMany) =>
        enqueueMany(
          mail,
          Array.from({ length: 150 }, (_, n) => ({
            payload: null,
            dedupeKey: `d${n}`,
            delayMs: n * 1_000,
          })),
        ),
      );
      expect(calls.map((batch) => batch.length)).toEqual([100, 50]);
      expect(calls.flat().map((m) => m.delaySeconds ?? 0)).toEqual(
        Array.from({ length: 150 }, (_, n) => n),
      );
    });

    it('reports every job of a failed batch', async () => {
      const { outbox, events } = setup({ queue: batchingQueue({ fail: true }).queue });
      await outbox.nudge(ids(250));
      expect(events.of('nudge_failed').flatMap((e) => e.ids)).toHaveLength(250);
      expect(events.of('nudge_sent')).toEqual([]);
    });

    it('still sends one by one through a sender without sendBatch', async () => {
      const { queue, sent } = recordingQueue();
      await setup({ queue }).outbox.nudge(ids(250));
      expect(sent).toHaveLength(3);
    });

    it('returns after the commit and leaves the notification to waitUntil', async () => {
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const background: Promise<unknown>[] = [];
      const { outbox, events } = setup({
        queue: { send: () => gate },
        waitUntil: (promise) => void background.push(promise),
      });
      await outbox.transaction(db(), (_tx, enqueue) =>
        enqueue(mail, { payload: null, dedupeKey: 'w' }),
      );
      expect(await count()).toBe(1);
      expect(events.of('nudge_sent')).toEqual([]);
      release();
      expect(background).toHaveLength(1);
      await background[0];
      expect(events.of('nudge_sent')).toHaveLength(1);
    });

    it('leaves a direct nudge to waitUntil too', async () => {
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const background: Promise<unknown>[] = [];
      const { outbox, events } = setup({
        queue: { send: () => gate },
        waitUntil: (promise) => void background.push(promise),
      });
      // Resolves while the send is still pending: waiting for it would use up the 10 s budget.
      await outbox.nudge(ids(1));
      expect(events.of('nudge_sent')).toEqual([]);
      release();
      expect(background).toHaveLength(1);
      await background[0];
      expect(events.of('nudge_sent')).toHaveLength(1);
    });

    it('waits itself when the invocation has already ended', async () => {
      const { queue, sent } = recordingQueue();
      const { outbox } = setup({
        queue,
        waitUntil: () => {
          throw new Error('cannot call waitUntil after the response');
        },
      });
      await outbox.transaction(db(), (_tx, enqueue) =>
        enqueue(mail, { payload: null, dedupeKey: 'w' }),
      );
      expect(sent).toHaveLength(1);
      await outbox.nudge(ids(1));
      expect(sent).toHaveLength(2);
    });
  });

  describe('run schedules', () => {
    const cron = '0 * * * *';
    const fire = (
      outbox: ReturnType<typeof setup>['outbox'],
      schedules: NonNullable<Parameters<typeof createScheduledHandler>[1]>['schedules'],
    ) =>
      createScheduledHandler(() => outbox, { schedules: schedules! })(
        { cron, scheduledTime: Date.UTC(2026, 0, 1) },
        {},
        {},
      );

    it('may outlast operationTimeoutMs', async () => {
      const { outbox, events } = setup({ operationTimeoutMs: 200 });
      await fire(outbox, [
        {
          cron,
          name: 'fan-out',
          run: async ({ enqueueMany, scheduledAt }) => {
            await new Promise((resolve) => setTimeout(resolve, 500));
            await enqueueMany(
              mail,
              Array.from({ length: 700 }, (_, n) => ({
                payload: { n },
                dedupeKey: `${scheduledAt.toISOString()}:${n}`,
              })),
            );
          },
        },
      ]);
      expect(events.of('schedule_failed')).toEqual([]);
      expect(events.of('schedule_ran')).toMatchObject([{ created: 700 }]);
    });

    it('stops at its own timeoutMs, and later schedules still run', async () => {
      const { outbox, events } = setup();
      await fire(outbox, [
        // Not forever: pglite has one session, which the abandoned transaction still holds.
        {
          cron,
          name: 'slow',
          timeoutMs: 100,
          run: () => new Promise((resolve) => setTimeout(resolve, 400)),
        },
        { cron, name: 'next', job: mail, payload: () => null },
      ]);
      expect(events.of('schedule_failed')).toMatchObject([{ name: 'slow' }]);
      expect(events.of('schedule_ran')).toMatchObject([{ name: 'next' }]);
    });

    it.each([
      [1, 300_000],
      [4, 172_500],
      [20, 60_000],
    ])('gives %i schedules %i ms each by default', async (n, expected) => {
      const { outbox } = setup({ clock: testClock() });
      const limits: number[] = [];
      const runtime = outbox[RUNTIME];
      const withConnection = runtime.withConnection;
      runtime.withConnection = (work, deadlineAt, timeoutMs) => {
        limits.push(timeoutMs!);
        return withConnection(work, deadlineAt, timeoutMs);
      };
      await fire(
        outbox,
        Array.from({ length: n }, (_, i) => ({ cron, name: `s${i}`, run: async () => {} })),
      );
      expect(limits[0]).toBe(expected);
    });

    it.each([0, 1.5, Number.NaN])('rejects timeoutMs %s', (timeoutMs) => {
      expect(() =>
        createScheduledHandler(() => setup().outbox, {
          schedules: [{ cron, name: 'bad', timeoutMs, run: async () => {} }],
        }),
      ).toThrow(/timeoutMs/);
    });
  });

  it('erases a tenant however long that takes, a batch at a time', async () => {
    const clock = testClock();
    const base = laneConnector(driver);
    const { outbox } = setup({
      clock,
      operationTimeoutMs: 1_000,
      connect: async () => {
        const connection = await base.connect();
        const slow: OutboxDb = {
          execute: async (query) => {
            const result = await connection.db.execute(query);
            clock.advance(400);
            return result;
          },
          transaction: (fn) => connection.db.transaction(fn),
        };
        return { ...connection, db: slow };
      },
    });
    await outbox.enqueueMany(
      driver.db,
      mail,
      Array.from({ length: 95 }, (_, n) => ({
        payload: null,
        dedupeKey: `t${n}`,
        tenantKey: 'gone',
      })),
    );
    await outbox.enqueue(driver.db, mail, { payload: null, dedupeKey: 'kept', tenantKey: 'stays' });
    expect(await outbox.eraseTenant('gone', { batch: 10 })).toBe(95);
    expect(await count()).toBe(1);
    expect(clock.nowMs() - testClock().nowMs()).toBeGreaterThan(1_000);
  });

  it('cleans up the kinds an app retired, and no other app’s', async () => {
    const { outbox } = setup();
    for (const kind of ['mail', 'retired', 'foreign']) {
      const { id } = await insertJob(driver.db, newJob({ kind }), null);
      await driver.db.execute(
        sql`UPDATE "outbox"."job" SET status = 'succeeded', finished_at = now() - interval '100 days' WHERE id = ${id}`,
      );
    }
    const left = async () =>
      (
        await queryRows<{ kind: string }>(
          driver.db,
          sql`SELECT kind FROM "outbox"."job" ORDER BY kind`,
        )
      ).map((row) => row.kind);
    await createScheduledHandler(() => outbox)({}, {}, {});
    expect(await left()).toEqual(['foreign', 'retired']);
    await createScheduledHandler(() => outbox, { retention: { retiredKinds: ['retired'] } })(
      {},
      {},
      {},
    );
    expect(await left()).toEqual(['foreign']);
    expect(() =>
      createScheduledHandler(() => outbox, { retention: { retiredKinds: [''] } }),
    ).toThrow(/retiredKinds/);
    for (const retiredKinds of ['gone', { 0: 'gone', length: 1 }, new Set(['gone']), [1]]) {
      expect(() =>
        createScheduledHandler(() => outbox, {
          retention: { retiredKinds: retiredKinds as never },
        }),
      ).toThrow(/must be an array of non-empty strings/);
    }
  });

  it('bounds what a handler can store as a code or a reason', async () => {
    const long = `${'x'.repeat(MAX_CODE_LENGTH - 1)}😀${'y'.repeat(2_000_000)}`;
    const failing = defineJob({
      kind: 'failing',
      payload: z.enum(['fail', 'cancel']),
      timeoutMs: 1_000,
      handle: async (how) => (how === 'fail' ? fail({ code: long }) : cancel({ reason: long })),
    });
    const { queue } = recordingQueue();
    const outbox = createOutbox({ jobs: [failing], connect: laneConnector(driver).connect, queue });
    const requests = (['fail', 'cancel'] as const).map((payload) => ({
      payload,
      dedupeKey: payload,
    }));
    const [failed, cancelled] = await outbox.enqueueMany(driver.db, failing, requests);
    await outbox[RUNTIME].drain({ maxJobs: 5, deadlineMs: 60_000 }, 'sweep');
    const row = async (result: unknown) =>
      (
        await queryRows<{ status: string; code: string; reason: string }>(
          driver.db,
          sql`SELECT status, last_error_code AS code, terminal_reason AS reason FROM "outbox"."job"
              WHERE id = ${(result as { id: string }).id}`,
        )
      )[0]!;
    // The cut goes through an emoji: what is left of it is replaced, not half stored.
    expect(await row(failed)).toMatchObject({
      status: 'dead',
      code: `${'x'.repeat(MAX_CODE_LENGTH - 1)}\uFFFD`,
    });
    expect((await row(cancelled)).reason).toHaveLength(MAX_REASON_LENGTH);
  });

  describe('a session that dies before the handler starts', () => {
    const run = async (connectFails: boolean, connectDelayMs = 0) => {
      const faults = new SqlFaults();
      const lanes = laneConnector(driver, faults);
      const events = recordingEvents();
      let connects = 0;
      let handled = 0;
      const job = defineJob({
        kind: 'clocked',
        payload: z.number(),
        timeoutMs: connectDelayMs > 0 ? 200 : 1_000,
        handle: async (_, ctx) => {
          await ctx.db.execute(sql`SELECT 1`);
          handled++;
          return ok();
        },
      });
      const outbox = createOutbox({
        jobs: [job],
        connect: async () => {
          connects++;
          if (connects === 2) await new Promise((resolve) => setTimeout(resolve, connectDelayMs));
          if (connectFails && (connects === 2 || connects === 3)) throw connectionReset();
          return lanes.connect();
        },
        events: events.sink,
      });
      const { id } = (await outbox.enqueue(driver.db, job, { payload: 1, dedupeKey: 'k' })) as {
        id: string;
      };
      faults.failNext(/SELECT clock_timestamp\(\)/, connectionReset);
      vi.stubGlobal('WebSocketPair', () => ({}));
      try {
        const report = await outbox[RUNTIME].drain({ maxJobs: 1, deadlineMs: 60_000 }, 'sweep');
        return { report, handled, events, job: (await getJob(driver.db, { id }))! };
      } finally {
        vi.unstubAllGlobals();
      }
    };

    it('runs the handler on a replacement', async () => {
      const t = await run(false);
      expect(t.handled).toBe(1);
      expect(t.job.status).toBe('succeeded');
      expect(t.report.errored).toBe(0);
    });

    it('gives the job back uncharged when the replacement takes the whole timeout', async () => {
      const t = await run(false, 600);
      expect(t.handled).toBe(0);
      expect(t.job).toMatchObject({ status: 'retrying', spentAttempts: 0 });
      expect(t.events.of('infra_error')).toMatchObject([{ operation: 'run_job', transient: true }]);
    });

    it('gives the job back uncharged when there is none, instead of leaving it leased', async () => {
      const t = await run(true);
      expect(t.handled).toBe(0);
      expect(t.job).toMatchObject({ status: 'retrying', spentAttempts: 0 });
      expect(t.report).toMatchObject({ claimed: 1, errored: 1 });
      expect(t.events.of('infra_error')).toMatchObject([{ operation: 'run_job', transient: true }]);
    });
  });
});
