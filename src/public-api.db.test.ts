import type { NodePgDatabase } from 'drizzle-orm/node-postgres';

// The documented developer surface, imported only through the package entry points, so README
// drift shows up here as a type error or a failing test.
import { sql } from 'drizzle-orm';
import { afterAll, beforeEach, describe, expect, expectTypeOf, it } from 'vitest';
import { z } from 'zod';

import {
  createOutbox,
  defineJob,
  defineJobFor,
  ok,
  retry,
  type JobContext,
  type OutboxOptions,
  type QueueSender,
} from './index';
import { createOutboxTestDatabase, createTestClock, runUntilIdle } from './testing';

const test = await createOutboxTestDatabase();

afterAll(() => test.close());

beforeEach(() => test.reset());

const status = async (id: string) => {
  const result = await test.db.execute<{ status: string }>(
    sql`SELECT status FROM "outbox"."job" WHERE id = ${id}`,
  );

  return result.rows[0]?.status;
};

const idOf = (result: { status: string } & ({ id: string } | object)) =>
  'id' in result ? result.id : '';

function recordingQueue() {
  const sent: unknown[] = [];
  /** `delaySeconds` of each send, in order; 0 when sent without a delay. */
  const delays: number[] = [];
  const queue: QueueSender = {
    send: async (body, options) => {
      sent.push(body);
      delays.push(options?.delaySeconds ?? 0);
    },
  };

  return { queue, sent, delays };
}

describe('testing harness', () => {
  it('README: runs a job end to end on the in-memory database', async () => {
    const seen: string[] = [];
    const welcome = defineJob({
      kind: 'welcome',
      timeoutMs: 1_000,
      payload: z.object({ userId: z.string() }),
      handle: async ({ userId }) => {
        seen.push(userId);

        return ok();
      },
    });
    const outbox = createOutbox({ jobs: [welcome], connect: test.connect });

    await outbox.enqueue(test.db, welcome, { payload: { userId: 'u1' }, dedupeKey: 'u1' });
    const report = await runUntilIdle(outbox);

    expect(seen).toEqual(['u1']);
    expect(report).toMatchObject({ claimed: 1, succeeded: 1 });
  });

  it('with a test clock, skips ahead through retries until the job settles', async () => {
    let calls = 0;
    const flaky = defineJob({
      kind: 'flaky',
      timeoutMs: 1_000,
      payload: z.number(),
      handle: async () => (++calls < 3 ? retry({ code: 'busy', after: 60_000 }) : ok()),
    });
    const clock = createTestClock();
    const outbox = createOutbox({ jobs: [flaky], connect: test.connect, clock });

    const job = await outbox.enqueue(test.db, flaky, { payload: 1, dedupeKey: 'f' });
    const report = await runUntilIdle(outbox, { clock, db: test.db });

    expect(calls).toBe(3);
    expect(report).toMatchObject({ retrying: 2, succeeded: 1 });
    expect(await status(idOf(job))).toBe('succeeded');
  });

  it('without a clock, leaves jobs that are not due yet', async () => {
    const later = defineJob({
      kind: 'later',
      timeoutMs: 1_000,
      payload: z.number(),
      handle: async () => ok(),
    });
    const outbox = createOutbox({ jobs: [later], connect: test.connect });

    const job = await outbox.enqueue(test.db, later, {
      payload: 1,
      dedupeKey: 'l',
      delayMs: 3_600_000,
    });

    expect(await runUntilIdle(outbox)).toMatchObject({ claimed: 0 });
    expect(await status(idOf(job))).toBe('pending');
  });

  it('advances past foreign jobs and respects the version gate of each registered job', async () => {
    const clock = createTestClock();
    const start = clock.nowMs();
    const seen: [string, number][] = [];
    const job = defineJob({
      kind: 'mail',
      timeoutMs: 1_000,
      payload: z.string(),
      handle: async (payload) => {
        seen.push([payload, clock.nowMs() - start]);
        return ok();
      },
    });
    const other = defineJob({
      kind: 'foreign',
      timeoutMs: 1_000,
      payload: z.string(),
      handle: async () => ok(),
    });
    const options = { connect: test.connect, clock };
    const newer = createOutbox({ ...options, jobs: [job, other], version: { timestamp: 2 } });
    const older = createOutbox({ ...options, jobs: [job], version: { timestamp: 1, gateMs: 500 } });
    const foreign = await newer.enqueue(test.db, other, { payload: 'unrelated', dedupeKey: 'a' });
    await newer.enqueue(test.db, job, { payload: 'gated', dedupeKey: 'b' });
    await older.enqueue(test.db, job, { payload: 'own', dedupeKey: 'c', delayMs: 100 });
    expect(await runUntilIdle(older, { clock, db: test.db })).toMatchObject({ succeeded: 2 });
    expect(seen).toEqual([
      ['own', 100],
      ['gated', 500],
    ]);
    expect(await status(idOf(foreign))).toBe('pending');
  });

  it('runs the longest supported job and advances past a crashed attempt’s exact expiry', async () => {
    const clock = createTestClock();
    const job = defineJob({
      kind: 'long',
      timeoutMs: 600_000,
      payload: z.number(),
      handle: async () => ok(),
    });
    const outbox = createOutbox({ jobs: [job], connect: test.connect, clock });
    const first = idOf(await outbox.enqueue(test.db, job, { payload: 1, dedupeKey: 'long' }));
    expect(await runUntilIdle(outbox)).toMatchObject({ succeeded: 1 });
    expect(await status(first)).toBe('succeeded');

    const crashed = idOf(await outbox.enqueue(test.db, job, { payload: 2, dedupeKey: 'crash' }));
    const start = clock.nowMs();
    await test.db.execute(sql`WITH claimed AS (
        UPDATE outbox.job SET status='processing', started_attempts=1, lease_token=gen_random_uuid(),
          leased_until=${new Date(start + job.leaseMs).toISOString()}::timestamptz
        WHERE id=${crashed} RETURNING *
      ) INSERT INTO outbox.attempt (job_id, kind, attempt_no, lease_token, trigger, started_at)
        SELECT id, kind, 1, lease_token, 'sweep', created_at FROM claimed`);
    expect(await runUntilIdle(outbox, { clock, db: test.db })).toMatchObject({
      retrying: 1,
      succeeded: 1,
    });
    expect(clock.nowMs()).toBe(start + job.leaseMs + 1);
    expect(await status(crashed)).toBe('succeeded');
  });

  it('throws rather than hang on a job that retries forever', async () => {
    const forever = defineJob({
      kind: 'forever',
      timeoutMs: 1_000,
      payload: z.number(),
      retry: { maxAttempts: 1_000 },
      handle: async () => retry({ code: 'busy', after: 1_000 }),
    });
    const clock = createTestClock();
    const outbox = createOutbox({ jobs: [forever], connect: test.connect, clock });
    await outbox.enqueue(test.db, forever, { payload: 1, dedupeKey: 'x' });

    await expect(runUntilIdle(outbox, { clock, db: test.db, maxRounds: 5 })).rejects.toThrow(
      /still busy after 5 rounds/,
    );
  });

  it('requires db alongside clock', async () => {
    const noop = defineJob({
      kind: 'noop',
      timeoutMs: 1_000,
      payload: z.number(),
      handle: async () => ok(),
    });
    const outbox = createOutbox({ jobs: [noop], connect: test.connect });

    await expect(runUntilIdle(outbox, { clock: createTestClock() })).rejects.toThrow(/pass `db`/);
  });
});

describe('outbox.transaction', () => {
  const email = defineJob({
    kind: 'email',
    lane: 'mail',
    timeoutMs: 1_000,
    payload: z.string(),
    handle: async () => ok(),
  });

  it('closes the enqueue scope on return and refuses to commit with pending enqueues', async () => {
    const outbox = createOutbox({ jobs: [email], connect: test.connect });
    const request = { payload: 'a', dedupeKey: 'a' };
    const late = await outbox.transaction(
      test.db,
      async (_tx, enqueue) => () => enqueue(email, request),
    );
    await expect(late()).rejects.toThrow(/callback has finished/);
    await expect(
      outbox.transaction(test.db, async (_tx, enqueue) => {
        void enqueue(email, request);
      }),
    ).rejects.toThrow(/await all scoped enqueues/);
    expect(await runUntilIdle(outbox)).toMatchObject({ claimed: 0 });
    const results = await outbox.transaction(test.db, async (_tx, enqueue) =>
      Promise.all([enqueue(email, request), enqueue(email, { ...request, dedupeKey: 'b' })]),
    );
    expect(results.map((result) => result.status)).toEqual(['created', 'created']);
  });

  it('drains an active insert before rollback and fences the follow-up dedupe read', async () => {
    const outbox = createOutbox({ jobs: [email], connect: test.connect });
    const events: string[] = [];
    let started!: () => void;
    const inserting = new Promise<void>((resolve) => {
      started = resolve;
    });
    let delayed!: Promise<unknown>;
    const db = {
      async transaction<T>(work: (tx: { execute(): Promise<unknown> }) => Promise<T>) {
        try {
          return await work({
            async execute() {
              events.push('start');
              started();
              await new Promise((resolve) => setTimeout(resolve, 5));
              events.push('finish');
              return { rows: [] }; // dedupe conflict
            },
          });
        } finally {
          events.push('end');
        }
      },
    };
    await expect(
      outbox.transaction(db, async (_tx, enqueue) => {
        delayed = enqueue(email, { payload: 'a', dedupeKey: 'a' });
        await inserting;
        throw new Error('rollback');
      }),
    ).rejects.toThrow('rollback');
    await expect(delayed).rejects.toThrow(/callback has finished/);
    expect(events).toEqual(['start', 'finish', 'end']);
  });

  it('nudges the jobs it created, on their lane, once the transaction commits', async () => {
    const mail = recordingQueue();
    const outbox = createOutbox({
      jobs: [email],
      connect: test.connect,
      queue: { mail: mail.queue },
    });
    let sentInside = -1;

    const value = await outbox.transaction(test.db, async (tx, enqueue) => {
      const first = await enqueue(email, { payload: 'a', dedupeKey: 'a' });
      await enqueue(email, { payload: 'a', dedupeKey: 'a' }); // exists: no second nudge
      sentInside = mail.sent.length;

      return idOf(first);
    });

    expect(sentInside).toBe(0);
    expect(mail.sent).toEqual([{ v: 1, type: 'nudge', ids: [value] }]);
    expect(await status(value)).toBe('pending');
  });

  it('nudges a delayed job for when it falls due, and leaves delays past 24 h to the sweep', async () => {
    const mail = recordingQueue();
    const outbox = createOutbox({
      jobs: [email],
      connect: test.connect,
      queue: { mail: mail.queue },
    });

    const ids = await outbox.transaction(test.db, async (_tx, enqueue) => {
      const now = await enqueue(email, { payload: 'now', dedupeKey: 'now' });
      const minute = await enqueue(email, { payload: 'm1', dedupeKey: 'm1', delayMs: 60_000 });
      const minuteToo = await enqueue(email, { payload: 'm2', dedupeKey: 'm2', delayMs: 60_000 });
      // Rounded up, so the nudge never arrives before the job is due.
      const partial = await enqueue(email, { payload: 'p', dedupeKey: 'p', delayMs: 1_500 });
      await enqueue(email, { payload: 'd', dedupeKey: 'd', delayMs: 2 * 86_400_000 });

      return [now, minute, minuteToo, partial].map(idOf);
    });

    const [now, minute, minuteToo, partial] = ids;
    const byDelay = Object.fromEntries(mail.delays.map((delay, i) => [delay, mail.sent[i]]));

    expect(mail.sent).toHaveLength(3); // one message per delay; nothing for the 2-day job
    expect(byDelay).toEqual({
      0: { v: 1, type: 'nudge', ids: [now] },
      60: { v: 1, type: 'nudge', ids: [minute, minuteToo] },
      2: { v: 1, type: 'nudge', ids: [partial] },
    });
  });

  it('drops the notification list when a transaction decorator retries the callback', async () => {
    const mail = recordingQueue();
    const outbox = createOutbox({
      jobs: [email],
      connect: test.connect,
      queue: { mail: mail.queue },
    });
    type Tx = Parameters<Parameters<typeof test.db.transaction>[0]>[0];
    const db = {
      async transaction<T>(fn: (tx: Tx) => Promise<T>) {
        await expect(
          test.db.transaction(async (tx) => {
            await fn(tx);
            throw new Error('retry');
          }),
        ).rejects.toThrow('retry');
        return test.db.transaction(fn);
      },
    };
    const result = await outbox.transaction(db, (_, enqueue) =>
      enqueue(email, { payload: 'a', dedupeKey: 'a' }),
    );
    expect(mail.sent).toEqual([{ v: 1, type: 'nudge', ids: [idOf(result)] }]);
  });

  it('forgets only nudges rolled back to a nested savepoint', async () => {
    const mail = recordingQueue();
    const outbox = createOutbox({
      jobs: [email],
      connect: test.connect,
      queue: { mail: mail.queue },
    });
    const kept = await outbox.transaction(test.db, async (tx, enqueue) => {
      const first = await enqueue(email, { payload: 'a', dedupeKey: 'first' });
      await expect(
        tx.transaction(async () => {
          await enqueue(email, { payload: 'b', dedupeKey: 'rolled-back' });
          throw new Error('cancel step');
        }),
      ).rejects.toThrow('cancel step');
      const last = await enqueue(email, { payload: 'c', dedupeKey: 'last' });
      return [idOf(first), idOf(last)];
    });
    expect(mail.sent).toEqual([{ v: 1, type: 'nudge', ids: kept }]);
  });

  it('keeps parent enqueues separate from unfinished savepoints', async () => {
    const outbox = createOutbox({ jobs: [email], connect: test.connect });
    const request = { payload: 'a', dedupeKey: 'parent' };
    await outbox.transaction(test.db, async (tx, enqueue) => {
      const first = enqueue(email, request);
      await expect(tx.transaction(async () => {})).rejects.toThrow(/await all scoped enqueues/);
      await first;
      await expect(
        tx.transaction(async () => {
          void enqueue(email, { ...request, dedupeKey: 'child' });
        }),
      ).rejects.toThrow(/await all scoped enqueues/);
    });
    await expect(
      outbox.transaction(test.db, async (tx, enqueue) => {
        await enqueue(email, { ...request, dedupeKey: 'rolled-back' });
        void tx.transaction(async () => {});
      }),
    ).rejects.toThrow(/await the current savepoint/);
    const { rows } = await test.db.execute(sql`SELECT dedupe_key FROM outbox.job`);
    expect(rows).toEqual([{ dedupe_key: 'parent' }]);
  });

  it('bounds notification time across delay groups and manual nudge chunks', async () => {
    const clock = createTestClock();
    const sent: unknown[] = [];
    const outbox = createOutbox({
      jobs: [email],
      connect: test.connect,
      clock,
      operationTimeoutMs: 1000,
      queue: {
        mail: {
          send: async (body) => {
            sent.push(body);
            clock.advance(600);
            throw new Error('queue unavailable');
          },
        },
      },
    });
    const jobs = await outbox.transaction(test.db, async (_, enqueue) => {
      const created = [];
      for (let i = 0; i < 5; i++) {
        const result = await enqueue(email, {
          payload: 'x',
          dedupeKey: String(i),
          delayMs: i * 1000,
        });
        created.push({ id: idOf(result), kind: email.kind });
      }
      return created;
    });
    expect(sent).toHaveLength(2);
    expect(await status(jobs[4]!.id)).toBe('pending');
    sent.length = 0;
    await outbox.nudge(Array.from({ length: 350 }, (_, i) => jobs[i % jobs.length]!));
    expect(sent).toHaveLength(2);
  });

  it('rejects lossy identity keys before they can alias another tenant or job', async () => {
    const outbox = createOutbox({ jobs: [email], connect: test.connect, strictEnqueue: true });
    const good = { payload: 'a', dedupeKey: 'key\ufffd', tenantKey: 't\ufffd' };
    const valid = await outbox.enqueue(test.db, email, good);
    for (const key of ['key\ud83d', 'key\udc00', 'key\0']) {
      await expect(outbox.enqueue(test.db, email, { ...good, dedupeKey: key })).rejects.toThrow(
        /dedupeKey/,
      );
      await expect(outbox.enqueue(test.db, email, { ...good, tenantKey: key })).rejects.toThrow(
        /tenantKey/,
      );
      await expect(
        outbox.cancel({ dedupeKey: key, tenantKey: good.tenantKey }, 'stop'),
      ).rejects.toThrow(/dedupeKey/);
    }
    await expect(outbox.eraseTenant('t\ud83d')).rejects.toThrow(/tenantKey/);
    await expect(outbox.cancel({ id: valid.id }, 'stop', { tenantKey: 't\ud83d' })).rejects.toThrow(
      /tenantKey/,
    );
    expect(await status(valid.id)).toBe('pending');
    await expect(
      outbox.enqueue(test.db, email, { ...good, dedupeKey: 'key\ud83d\udc4b' }),
    ).resolves.toMatchObject({ status: 'created' });
  });

  it('nudges nothing and keeps nothing when the work throws', async () => {
    const mail = recordingQueue();
    const outbox = createOutbox({
      jobs: [email],
      connect: test.connect,
      queue: { mail: mail.queue },
    });

    await expect(
      outbox.transaction(test.db, async (_tx, enqueue) => {
        await enqueue(email, { payload: 'b', dedupeKey: 'b' });
        throw new Error('business rule failed');
      }),
    ).rejects.toThrow('business rule failed');

    expect(mail.sent).toEqual([]);
    const result = await test.db.execute<{ n: number }>(
      sql`SELECT count(*)::int AS n FROM "outbox"."job"`,
    );
    expect(result.rows[0]?.n).toBe(0);
  });

  it('accepts a node-postgres drizzle db as well (type-level)', () => {
    const outbox = createOutbox({ jobs: [email], connect: test.connect });
    const withPg = (db: NodePgDatabase) =>
      outbox.transaction(db, async (tx, enqueue) => {
        expectTypeOf(tx).toHaveProperty('select');

        return enqueue(email, { payload: 'c', dedupeKey: 'c' });
      });

    expectTypeOf(withPg).returns.resolves.toHaveProperty('status');
  });

  it("passes the driver's own transaction type through", async () => {
    const outbox = createOutbox({ jobs: [email], connect: test.connect });

    await outbox.transaction(test.db, async (tx) => {
      expectTypeOf(tx).toHaveProperty('select');
    });
  });
});

describe('deps typing', () => {
  interface Mailer {
    send(to: string): Promise<void>;
  }

  const needsMailer = defineJob({
    kind: 'needs-mailer',
    timeoutMs: 1_000,
    payload: z.string(),
    handle: async (to, ctx: JobContext<{ mailer: Mailer }>) => {
      await ctx.deps.mailer.send(to);

      return ok();
    },
  });

  const needsClock = defineJobFor<{ now: () => number }>()({
    kind: 'needs-clock',
    timeoutMs: 1_000,
    payload: z.string(),
    handle: async (_, ctx) => {
      expectTypeOf(ctx.deps.now).toEqualTypeOf<() => number>();

      return ok();
    },
  });

  const noDeps = defineJob({
    kind: 'no-deps',
    timeoutMs: 1_000,
    payload: z.string(),
    handle: async () => ok(),
  });

  const mailer: Mailer = { send: async () => undefined };

  it('requires deps once a job declares them, and checks their shape', () => {
    // @ts-expect-error deps is missing
    createOutbox({ jobs: [needsMailer], connect: test.connect });
    // @ts-expect-error deps has the wrong shape
    createOutbox({ jobs: [needsMailer], connect: test.connect, deps: { mailer: 1 } });

    createOutbox({ jobs: [needsMailer], connect: test.connect, deps: { mailer } });
  });

  it('requires every job’s deps at once', () => {
    // @ts-expect-error a plain job cannot make mailer optional
    createOutbox({ jobs: [needsMailer, noDeps], connect: test.connect });
    // @ts-expect-error a plain job cannot erase the required service type
    createOutbox({ jobs: [noDeps, needsMailer], connect: test.connect, deps: { mailer: 123 } });
    createOutbox({
      jobs: [needsClock, noDeps, needsMailer],
      connect: test.connect,
      // @ts-expect-error both services are required even with a plain job
      deps: { mailer },
    });
    // @ts-expect-error needs-clock's `now` is missing
    createOutbox({ jobs: [needsMailer, needsClock], connect: test.connect, deps: { mailer } });

    createOutbox({
      jobs: [needsMailer, needsClock, noDeps],
      connect: test.connect,
      deps: { mailer, now: () => 0 },
    });
  });

  it('allows either dependency variant while requiring the other jobs’ services', () => {
    type Delivery = { mode: 'send'; mailer: Mailer } | { mode: 'record'; sent: string[] };
    const deliver = defineJobFor<Delivery>()({
      kind: 'deliver',
      timeoutMs: 1_000,
      payload: z.string(),
      handle: async (to, { deps }) => {
        if (deps.mode === 'send') await deps.mailer.send(to);
        else deps.sent.push(to);
        return ok();
      },
    });
    const options = { jobs: [deliver, noDeps, needsClock], connect: test.connect };

    createOutbox({ ...options, deps: { mode: 'send', mailer, now: Date.now } });
    createOutbox({ ...options, deps: { mode: 'record', sent: [], now: Date.now } });
    // @ts-expect-error a union of alternatives is still required
    createOutbox({ jobs: [deliver], connect: test.connect });
    // @ts-expect-error the selected variant requires a mailer
    createOutbox({ ...options, deps: { mode: 'send', now: Date.now } });
    // @ts-expect-error both variants must also satisfy needsClock
    createOutbox({ ...options, deps: { mode: 'record', sent: [] } });
  });

  it('rejects mutually exclusive job requirements', () => {
    const input = { timeoutMs: 1_000, payload: z.string(), handle: async () => ok() };
    const a = defineJobFor<{ mode: 'a' }>()({ kind: 'a', ...input });
    const b = defineJobFor<{ mode: 'b' }>()({ kind: 'b', ...input });
    const options = { jobs: [a, b], connect: test.connect };

    // @ts-expect-error incompatible modes cannot be satisfied by omitting deps
    createOutbox(options);
    // @ts-expect-error satisfying one job is insufficient
    createOutbox({ ...options, deps: { mode: 'a' } });
  });

  it('keeps deps optional when no job declares any', () => {
    createOutbox({ jobs: [noDeps], connect: test.connect });
    expectTypeOf<OutboxOptions<[typeof noDeps]>>().toHaveProperty('jobs');
  });
});
