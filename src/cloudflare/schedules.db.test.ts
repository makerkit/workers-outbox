import { sql } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';

import { defineJob } from '../core/define-job';
import { ok } from '../core/outcome';
import { queryRows } from '../drizzle/catalog';
import { createOutbox } from '../runtime/create-outbox';
import {
  laneConnector,
  pgFault,
  recordingEvents,
  recordingQueue,
  SqlFaults,
  testClock,
} from '../runtime/runtime-harness.test-support';
import { testDrivers, type TestDriver } from '../test-support/drivers';
import { createScheduledHandler } from './scheduled-handler';
import { defineSchedule, type Schedule } from './schedules';

const WEEKLY = '0 9 * * MON';
const SWEEP = '*/5 * * * *';
const MONDAY = Date.parse('2026-11-02T09:00:00.000Z');
const INSERT_JOB = /INSERT INTO "outbox"\."job"/;

describe.each(testDrivers())('schedules on $name', ({ create }) => {
  let driver: TestDriver;

  beforeAll(async () => {
    driver = await create();
  });

  beforeEach(() => driver.reset());

  afterAll(() => driver.close());

  const newsletter = defineJob({
    kind: 'newsletter.weekly',
    payload: z.object({ week: z.string() }),
    timeoutMs: 1_000,
    handle: async () => ok(),
  });
  const sync = defineJob({
    kind: 'insights.sync',
    payload: z.object({ shop: z.string(), day: z.string() }),
    timeoutMs: 1_000,
    handle: async () => ok(),
  });

  function setup(schedules: readonly Schedule[], faults?: SqlFaults) {
    const recorded = recordingEvents();
    const { queue, sent } = recordingQueue();
    const outbox = createOutbox({
      jobs: [newsletter, sync],
      connect: laneConnector(driver, faults).connect,
      events: recorded.sink,
      queue,
      clock: testClock(),
    });
    const tick = createScheduledHandler(() => outbox, { schedules });
    const fire = (cron: string, scheduledTime = MONDAY) => tick({ cron, scheduledTime }, {}, {});

    return { fire, recorded, sent };
  }

  const jobs = () =>
    queryRows<{ kind: string; dedupe_key: string; payload: unknown; tenant_key: string | null }>(
      driver.db,
      sql`SELECT kind, dedupe_key, payload, tenant_key FROM "outbox"."job" ORDER BY dedupe_key`,
    );

  const weekly = defineSchedule({
    cron: WEEKLY,
    name: 'weekly',
    job: newsletter,
    payload: ({ scheduledAt }) => ({ week: scheduledAt.toISOString().slice(0, 10) }),
  });

  it('enqueues one job per occurrence, keyed by the scheduled time, and nudges it', async () => {
    const { fire, recorded, sent } = setup([weekly]);

    await fire(WEEKLY);

    expect(await jobs()).toEqual([
      {
        kind: 'newsletter.weekly',
        dedupe_key: 'schedule:weekly:2026-11-02T09:00:00.000Z',
        payload: { week: '2026-11-02' },
        tenant_key: null,
      },
    ]);
    expect(sent.some((s) => s.message.type === 'nudge')).toBe(true);
    expect(recorded.of('schedule_ran')).toMatchObject([
      { name: 'weekly', cron: WEEKLY, created: 1, existing: 0, rejected: 0, attempts: 1 },
    ]);
  });

  it('a repeated tick finds its job; the next occurrence gets a new one', async () => {
    const { fire, recorded } = setup([weekly]);

    await fire(WEEKLY);
    await fire(WEEKLY); // same scheduledTime: a duplicate delivery
    await fire(WEEKLY, MONDAY + 7 * 86_400_000);

    expect((await jobs()).map((j) => j.dedupe_key)).toEqual([
      'schedule:weekly:2026-11-02T09:00:00.000Z',
      'schedule:weekly:2026-11-09T09:00:00.000Z',
    ]);
    expect(recorded.of('schedule_ran').map((e) => [e.created, e.existing])).toEqual([
      [1, 0],
      [0, 1],
      [1, 0],
    ]);
  });

  it('keeps each callback and key on the original tick even when payloads round their date', async () => {
    const rounded = defineSchedule({
      ...weekly,
      name: 'rounded',
      payload: ({ scheduledAt }) => {
        scheduledAt.setUTCMinutes(0, 0, 0);
        return { week: scheduledAt.toISOString() };
      },
    });
    const keyed = defineSchedule({
      ...rounded,
      name: 'custom',
      dedupeKey: ({ scheduledAt }) => `custom:${scheduledAt.toISOString()}`,
    });
    const { fire, recorded } = setup([rounded, keyed, weekly]);
    const next = MONDAY + 300_000;
    await fire(WEEKLY);
    await fire(WEEKLY, next);
    await fire(WEEKLY, next);

    const iso = new Date(next).toISOString();
    const keys = (await jobs()).map((row) => row.dedupe_key);
    expect(keys).toHaveLength(6);
    expect(keys).toEqual(
      expect.arrayContaining([
        `schedule:rounded:${iso}`,
        `custom:${iso}`,
        `schedule:weekly:${iso}`,
      ]),
    );
    expect(recorded.of('schedule_ran').slice(-3)).toMatchObject(
      Array.from({ length: 3 }, () => ({ scheduledAt: iso, existing: 1 })),
    );
  });

  it('gives retries a fresh date and isolates a failed run from the next occurrence and sweep', async () => {
    const times: number[] = [];
    const { fire, recorded } = setup([
      {
        name: 'broken',
        cron: WEEKLY,
        run: async ({ scheduledAt }) => {
          times.push(scheduledAt.getTime());
          scheduledAt.setTime(NaN);
          if (times.length === 1) throw pgFault('40001');
          throw new Error('bad date arithmetic');
        },
      },
      weekly,
    ]);

    await fire(WEEKLY);

    expect(times).toEqual([MONDAY, MONDAY]);
    expect(recorded.of('schedule_failed')).toMatchObject([
      { name: 'broken', scheduledAt: new Date(MONDAY).toISOString(), attempts: 2 },
    ]);
    expect(recorded.of('sweep_finished')[0]?.report.succeeded).toBe(1);
  });

  it('attempts every occurrence before best-effort notifications can consume the schedule window', async () => {
    const clock = testClock();
    const recorded = recordingEvents();
    const notifications: number[] = [];
    const outbox = createOutbox({
      jobs: [newsletter],
      clock,
      connect: laneConnector(driver).connect,
      events: recorded.sink,
      queue: {
        send: async () => {
          notifications.push((await jobs()).length);
          clock.advance(4_000);
          throw new Error('queue stalled');
        },
      },
    });
    const tick = createScheduledHandler(() => outbox, {
      invocationBudgetMs: 20_000, // 4 s for schedules, 11 s for recovery, 5 s for handoff
      schedules: [weekly, { ...weekly, name: 'billing' }],
    });

    await tick({ cron: WEEKLY, scheduledTime: MONDAY }, {}, {});

    expect(notifications[0]).toBe(2);
    expect(recorded.of('schedule_failed')).toEqual([]);
    expect(recorded.of('schedule_ran').map((e) => e.name)).toEqual(['weekly', 'billing']);
    expect(recorded.of('sweep_finished')).toHaveLength(1);
  });

  it.each([
    [60_000, 2],
    [6_000, 1],
  ])(
    'shares a notification budget across schedules with operationTimeoutMs %i',
    async (operationTimeoutMs, expectedSends) => {
      const clock = testClock();
      let sends = 0;
      let handled = 0;
      const long = defineJob({
        kind: 'long.cron',
        lane: 'cron',
        timeoutMs: 600_000,
        payload: z.number(),
        handle: async () => {
          handled++;
          return ok();
        },
      });
      const outbox = createOutbox({
        jobs: [newsletter, long],
        connect: laneConnector(driver).connect,
        clock,
        operationTimeoutMs,
        queue: {
          send: async () => {
            sends++;
            clock.advance(9_000);
            throw new Error('queue unavailable');
          },
        },
      });
      await outbox.enqueue(driver.db, long, { payload: 1, dedupeKey: 'due' });
      const tick = createScheduledHandler(() => outbox, {
        schedules: ['first', 'second'].map((name) => ({
          cron: WEEKLY,
          name,
          run: async ({ enqueue }) => {
            for (let i = 0; i < 13; i++) {
              await enqueue(newsletter, {
                payload: { week: '17' },
                dedupeKey: name + i,
                delayMs: 3_600_000 + i * 1_000,
              });
            }
          },
        })),
      });
      await tick({ cron: WEEKLY, scheduledTime: MONDAY }, {}, {});
      expect(sends).toBe(expectedSends);
      expect(handled).toBe(1);
      expect(await jobs()).toHaveLength(27);
    },
  );

  it('subtracts time spent on later schedules from a deferred notification delay', async () => {
    const clock = testClock();
    const queue = recordingQueue();
    const outbox = createOutbox({
      jobs: [newsletter],
      clock,
      connect: laneConnector(driver).connect,
      queue: queue.queue,
    });
    const tick = createScheduledHandler(() => outbox, {
      schedules: [
        {
          name: 'mail',
          cron: WEEKLY,
          run: async ({ enqueue }) => {
            await enqueue(newsletter, {
              payload: { week: '17' },
              dedupeKey: 'week',
              delayMs: 60_000,
            });
          },
        },
        { name: 'billing', cron: WEEKLY, run: async () => clock.advance(45_250) },
      ],
    });
    await tick({ cron: WEEKLY, scheduledTime: MONDAY }, {}, {});
    expect(queue.sent.map((item) => item.delaySeconds)).toEqual([15]);
  });

  it('reports the schedule cutoff separately from a failed checkout', async () => {
    const clock = testClock();
    const events = recordingEvents();
    const outbox = createOutbox({
      jobs: [newsletter],
      clock,
      connect: laneConnector(driver).connect,
      queue: recordingQueue().queue,
      events: events.sink,
    });
    const tick = createScheduledHandler(() => outbox, {
      invocationBudgetMs: 20_000,
      schedules: [{ name: 'busy', cron: WEEKLY, run: async () => clock.advance(4_000) }, weekly],
    });
    await tick({ cron: WEEKLY, scheduledTime: MONDAY }, {}, {});
    expect(events.of('schedule_failed')).toMatchObject([
      { name: 'weekly', error: { message: 'scheduling window exceeded its deadline' } },
    ]);
    expect(events.of('sweep_finished')).toHaveLength(1);
  });

  it('requires a usable window after reserves only on handlers with schedules', () => {
    const make = (invocationBudgetMs: number, schedules: Schedule[]) =>
      createScheduledHandler(
        () => {
          throw new Error('unused');
        },
        { invocationBudgetMs, schedules },
      );
    expect(() => make(14_666, [weekly])).toThrow(/0 ms for schedules.*11000 ms.*3666 ms/);
    expect(() => make(15_000, [weekly])).toThrow(/250 ms for schedules/);
    expect(() => make(16_000, [weekly])).not.toThrow();
    expect(() => make(14_666, [])).not.toThrow();
  });

  it('runs only the schedules whose cron fired, and the sweep on every tick', async () => {
    const { fire, recorded } = setup([weekly]);

    await fire(SWEEP);

    expect(await jobs()).toEqual([]);
    expect(recorded.of('schedule_ran')).toEqual([]);
    expect(recorded.of('sweep_finished')).toHaveLength(1);

    await fire(WEEKLY);

    expect(recorded.of('sweep_finished')).toHaveLength(2);
  });

  it('a run schedule fans out in one transaction and counts rejected enqueues', async () => {
    const daily = defineSchedule({
      cron: '0 2 * * *',
      name: 'insights',
      run: async ({ scheduledAt, enqueue }) => {
        const day = scheduledAt.toISOString().slice(0, 10);

        for (const shop of ['a', 'b']) {
          await enqueue(sync, {
            payload: { shop, day },
            dedupeKey: `insights:${shop}:${day}`,
            tenantKey: shop,
          });
        }

        // @ts-expect-error -- the payload is checked against the job's schema
        await enqueue(sync, { payload: { shop: 'c' }, dedupeKey: `insights:c:${day}` });
      },
    });
    const { fire, recorded } = setup([daily]);

    await fire('0 2 * * *');

    expect((await jobs()).map((j) => [j.dedupe_key, j.tenant_key])).toEqual([
      ['insights:a:2026-11-02', 'a'],
      ['insights:b:2026-11-02', 'b'],
    ]);
    expect(recorded.of('schedule_ran')).toMatchObject([{ created: 2, existing: 0, rejected: 1 }]);
  });

  it('counts and announces only enqueues that survive their savepoints', async () => {
    const { fire, recorded, sent } = setup([
      {
        cron: WEEKLY,
        name: 'nested',
        run: async ({ tx, enqueue }) => {
          const kept = { payload: { week: '17' }, dedupeKey: 'kept' };
          await enqueue(newsletter, kept);
          await expect(
            tx.transaction(async (inner) => {
              await enqueue(newsletter, kept);
              await inner.transaction(async () => {
                await enqueue(newsletter, { ...kept, dedupeKey: 'reverted' });
              });
              throw new Error('undo');
            }),
          ).rejects.toThrow('undo');
          await tx.transaction(async () => {
            await enqueue(newsletter, kept);
          });
        },
      },
    ]);
    await fire(WEEKLY);
    expect(recorded.of('schedule_ran')).toMatchObject([{ created: 1, existing: 1, rejected: 0 }]);
    expect((await jobs()).map((job) => job.dedupe_key)).toEqual(['kept']);
    expect(sent.filter((s) => s.message.type === 'nudge').map((s) => s.message)).toMatchObject([
      { ids: [expect.any(String)] },
    ]);
  });

  it('observes a late validator rejection after an unawaited schedule enqueue', async () => {
    let resume!: () => void;
    const promise = new Promise<void>((resolve) => {
      resume = resolve;
    });
    const job = defineJob({
      kind: 'late',
      timeoutMs: 1_000,
      payload: z.string().refine(async () => {
        await promise;
        return true;
      }),
      handle: async () => ok(),
    });
    const events = recordingEvents();
    const outbox = createOutbox({
      jobs: [job],
      connect: laneConnector(driver).connect,
      events: events.sink,
    });
    const tick = createScheduledHandler(() => outbox, {
      schedules: [
        {
          cron: WEEKLY,
          name: 'late',
          run: async ({ enqueue }) => {
            void enqueue(job, { payload: 'late', dedupeKey: 'late' });
          },
        },
      ],
    });
    await tick({ cron: WEEKLY, scheduledTime: MONDAY }, {}, {});
    resume();
    // Vitest also fails the suite if the abandoned operation rejects unobserved.
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(events.of('schedule_failed')).toMatchObject([
      { error: { message: expect.stringMatching(/await all scoped enqueues/) } },
    ]);
    expect(await jobs()).toEqual([]);
  });

  it('retries a transient failure within the tick', async () => {
    const faults = new SqlFaults();
    faults.failNext(INSERT_JOB, () => pgFault('40001'));
    const { fire, recorded } = setup([weekly], faults);

    await fire(WEEKLY);

    expect(await jobs()).toHaveLength(1);
    expect(recorded.of('schedule_ran')).toMatchObject([{ created: 1, attempts: 2 }]);
  });

  it('a failing schedule enqueues nothing and reports it; the others and the sweep still run', async () => {
    const broken = defineSchedule({
      cron: WEEKLY,
      name: 'broken',
      run: async ({ scheduledAt, enqueue }) => {
        await enqueue(newsletter, {
          payload: { week: 'w' },
          dedupeKey: `broken:${scheduledAt.toISOString()}`,
        });
        throw new Error('no subscribers table');
      },
    });
    const { fire, recorded } = setup([broken, weekly]);

    await fire(WEEKLY);

    expect((await jobs()).map((j) => j.dedupe_key)).toEqual([
      'schedule:weekly:2026-11-02T09:00:00.000Z',
    ]);
    expect(recorded.of('schedule_failed')).toMatchObject([
      {
        name: 'broken',
        severity: 'error',
        attempts: 1,
        error: { message: 'no subscribers table' },
      },
    ]);
    expect(recorded.of('sweep_finished')).toHaveLength(1);
  });

  it('a single-job schedule whose payload fails its schema reports a failure', async () => {
    const bad = defineSchedule({
      cron: WEEKLY,
      job: newsletter,
      payload: () => ({ week: 42 }) as unknown as { week: string },
    });
    const { fire, recorded } = setup([bad]);

    await fire(WEEKLY);

    expect(await jobs()).toEqual([]);
    expect(recorded.of('schedule_failed')).toMatchObject([{ name: 'newsletter.weekly' }]);
  });

  it('rejects schedules that cannot work when the handler is created', () => {
    const make = (schedules: readonly Schedule[]) => () =>
      createScheduledHandler(
        () => {
          throw new Error('unused');
        },
        { schedules },
      );

    expect(make([{ ...weekly, cron: ' ' }])).toThrow(/needs a cron/);
    expect(make([weekly, weekly])).toThrow(/two schedules are named "weekly"/);
    expect(make([{ cron: WEEKLY, name: '', run: async () => {} }])).toThrow(/needs a name/);
    expect(
      make([
        {
          cron: WEEKLY,
          name: 'both',
          job: newsletter,
          payload: () => ({ week: 'w' }),
          run: async () => {},
        } as unknown as Schedule,
      ]),
    ).toThrow(/either job \+ payload, or run/);
  });
});
