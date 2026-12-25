import { sql } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';

import type { LaneConnection, OutboxMessage } from '../runtime/types';

import { defineJob } from '../core/define-job';
import { ok } from '../core/outcome';
import { queryRows } from '../drizzle/catalog';
import { createOutbox, RUNTIME } from '../runtime/create-outbox';
import {
  connectionReset,
  laneConnector,
  pgFault,
  recordingEvents,
  recordingQueue,
  SqlFaults,
  testClock,
} from '../runtime/runtime-harness.test-support';
import { testDrivers, type TestDriver } from '../test-support/drivers';
import { createQueueHandler, type QueueHandlerOptions } from './queue-handler';
import { createScheduledHandler, type ScheduledHandlerOptions } from './scheduled-handler';

/** Jobs whose nudges were all lost: only the cron and its messages can run them. */
describe.each(testDrivers())('backlog without nudges on $name', ({ create }) => {
  let driver: TestDriver;

  beforeAll(async () => {
    driver = await create();
  });

  beforeEach(() => driver.reset());

  afterAll(() => driver.close());

  async function setup(options: {
    timeoutMs: number;
    jobs: number;
    lanes?: number;
    connect?: () => Promise<LaneConnection>;
    scheduled?: ScheduledHandlerOptions;
    consumer?: QueueHandlerOptions;
  }) {
    const clock = testClock();
    const events = recordingEvents();
    const { queue, sent } = recordingQueue();
    const ran: string[] = [];
    const job = defineJob({
      kind: 'backlog.job',
      payload: z.number(),
      timeoutMs: options.timeoutMs,
      handle: async (_, ctx) => {
        ran.push(ctx.jobId);
        return ok();
      },
    });
    const outbox = createOutbox({
      jobs: [job],
      connect: options.connect ?? laneConnector(driver).connect,
      lanes: options.lanes ?? 1,
      clock,
      queue,
      events: events.sink,
    });
    const enqueue = (count: number, from = 0) =>
      outbox.enqueueMany(
        driver.db,
        job,
        Array.from({ length: count }, (_, n) => ({ payload: n, dedupeKey: `job:${from + n}` })),
      );
    await enqueue(options.jobs);

    const tick = createScheduledHandler(() => outbox, options.scheduled);
    const consume = createQueueHandler(() => outbox, options.consumer);
    const retried: OutboxMessage[] = [];
    /** Delivers the messages in flight, once each. Returns how many there were. */
    const deliver = async ({ together = false } = {}) => {
      const inFlight = sent.splice(0).map(({ message }) => ({
        body: message,
        attempts: 1,
        ack() {},
        retry: () => void retried.push(message),
      }));
      const batches = together ? [inFlight] : inFlight.map((message) => [message]);
      for (const messages of batches) {
        await consume({ queue: 'outbox', messages }, {}, {});
      }
      return inFlight.length;
    };
    const statuses = () =>
      queryRows<{ status: string; count: number }>(
        driver.db,
        sql`SELECT status, count(*)::int AS count FROM "outbox"."job" GROUP BY status ORDER BY status`,
      );

    return { clock, events, sent, ran, retried, enqueue, tick, deliver, statuses };
  }

  const drains = (sent: { message: OutboxMessage }[]) =>
    sent.filter(({ message }) => message.type === 'drain').length;

  it.each([1_000, 10_000, 10_001, 30_000, 60_000, 150_000, 600_000])(
    'finishes a backlog of %i ms jobs from one tick, whatever the timeout',
    async (timeoutMs) => {
      const t = await setup({ timeoutMs, jobs: 220 });

      await t.tick({}, {}, {});
      for (let hop = 0; hop < 20 && (await t.deliver()) > 0; hop++);

      expect(await t.statuses()).toEqual([{ status: 'succeeded', count: 220 }]);
      expect(new Set(t.ran).size).toBe(220);
      expect(t.ran).toHaveLength(220);
      expect(t.retried).toEqual([]);
    },
  );

  it('honours an explicit drain budget', async () => {
    const t = await setup({
      timeoutMs: 30_000,
      jobs: 70,
      consumer: { drainBudget: { maxJobs: 50, deadlineMs: 45_000 } },
    });
    await t.tick({}, {}, {});
    const done = t.ran.length;
    expect(drains(t.sent)).toBe(1);
    await t.deliver();
    expect(t.ran).toHaveLength(done);
    expect(t.sent).toEqual([]);
  });

  it('never chains a drain that a fresh invocation could not run either', async () => {
    const t = await setup({
      timeoutMs: 600_000,
      jobs: 3,
      consumer: { invocationBudgetMs: 635_000 },
    });
    t.sent.push({ message: { v: 1, type: 'drain', lane: 'default' }, delaySeconds: undefined });
    let hops = 0;
    while (hops < 10 && (await t.deliver()) > 0) {
      hops++;
      t.clock.advance(5);
    }
    expect(hops).toBeLessThanOrEqual(2);
  });

  it('keeps one drain chain per lane, however many ticks pass', async () => {
    const t = await setup({ timeoutMs: 1_000, jobs: 900 });

    for (let i = 0; i < 6; i++) {
      await t.tick({}, {}, {});
      expect(drains(t.sent)).toBe(1);
      await t.deliver();
      t.clock.advance(30_000);
    }
    expect(t.events.of('continuation_skipped')).toMatchObject(
      Array(5).fill({ lane: 'default', reason: 'already_draining' }),
    );
  });

  it('merges the chains that piled up in an undelivered queue', async () => {
    const t = await setup({ timeoutMs: 1_000, jobs: 900 });
    for (let i = 0; i < 4; i++) {
      await t.tick({}, {}, {});
      t.clock.advance(60_000);
    }
    expect(drains(t.sent)).toBe(4);
    const done = t.ran.length;
    expect(await t.deliver({ together: true })).toBe(4);

    expect(drains(t.sent)).toBe(1);
    expect(t.ran).toHaveLength(done + 50);
    for (let hop = 0; hop < 30 && (await t.deliver()) > 0; hop++);
    expect(await t.statuses()).toEqual([{ status: 'succeeded', count: 900 }]);
  });

  it.each(['a', 'b', 'c'])(
    'starts the other lanes when the check of lane %s fails',
    async (bad) => {
      const faults = new SqlFaults();
      const events = recordingEvents();
      const { queue, sent } = recordingQueue();
      const jobs = ['a', 'b', 'c'].map((lane) =>
        defineJob({
          kind: lane,
          lane,
          payload: z.number(),
          timeoutMs: 1_000,
          handle: async () => ok(),
        }),
      );
      const outbox = createOutbox({
        jobs,
        queue: { a: queue, b: queue, c: queue },
        connect: laneConnector(driver, faults).connect,
        events: events.sink,
      });
      for (const job of jobs) {
        await outbox.enqueue(driver.db, job, { payload: 1, dedupeKey: job.kind });
      }
      // One check per lane, in order.
      const position = ['a', 'b', 'c'].indexOf(bad);
      let seen = 0;
      faults.failNext(
        { test: (text: string) => /AS due\s*$/.test(text) && seen++ === position } as RegExp,
        () => pgFault('57014'),
      );
      await outbox[RUNTIME].startDrains();
      expect(sent.map(({ message }) => message.type === 'drain' && message.lane)).toEqual(
        ['a', 'b', 'c'].filter((lane) => lane !== bad),
      );
      expect(events.of('infra_error')).toMatchObject([
        { operation: 'backlog_check', dbCode: '57014' },
      ]);
    },
  );

  it('destroys a session that dies during the check, and starts the lanes already checked', async () => {
    const faults = new SqlFaults();
    const { queue, sent } = recordingQueue();
    const ends: string[] = [];
    const base = laneConnector(driver, faults);
    const jobs = ['a', 'b', 'c'].map((lane) =>
      defineJob({
        kind: lane,
        lane,
        payload: z.number(),
        timeoutMs: 1_000,
        handle: async () => ok(),
      }),
    );
    const outbox = createOutbox({
      jobs,
      queue: { a: queue, b: queue, c: queue },
      connect: async () => {
        const connection = await base.connect();
        return {
          ...connection,
          close: () => {
            ends.push('close');
            return connection.close();
          },
          destroy: () => {
            ends.push('destroy');
            return connection.destroy();
          },
        };
      },
    });
    for (const job of jobs) {
      await outbox.enqueue(driver.db, job, { payload: 1, dedupeKey: job.kind });
    }
    let seen = 0;
    faults.failNext(
      { test: (text: string) => /AS due\s*$/.test(text) && seen++ === 1 } as RegExp,
      connectionReset,
    );
    expect(await outbox[RUNTIME].startDrains()).toBe(true);
    expect(sent.map(({ message }) => message.type === 'drain' && message.lane)).toEqual(['a']);
    expect(ends).toEqual(['destroy']);
  });

  it('opens no connection per lane to find out there is nothing to do', async () => {
    let connects = 0;
    const base = laneConnector(driver);
    const jobs = ['a', 'b', 'c', 'd'].map((lane) =>
      defineJob({
        kind: lane,
        lane,
        payload: z.number(),
        timeoutMs: 1_000,
        handle: async () => ok(),
      }),
    );
    const { queue } = recordingQueue();
    const outbox = createOutbox({
      jobs,
      queue: { a: queue, b: queue, c: queue, d: queue },
      connect: async () => {
        connects++;
        return base.connect();
      },
    });
    await createScheduledHandler(() => outbox)({}, {}, {});
    expect(connects).toBeLessThanOrEqual(5);
  });

  it('starts a new chain once the last one was lost', async () => {
    const t = await setup({ timeoutMs: 1_000, jobs: 300 });
    await t.tick({}, {}, {});
    await t.deliver();
    expect(drains(t.sent.splice(0))).toBe(1); // The successor never arrives.
    t.clock.advance(300_000);
    await t.tick({}, {}, {});
    expect(drains(t.sent)).toBe(1);
  });

  describe('with one of two connections failing', () => {
    /** Fails only the given `connect` calls, counted from 1. */
    const failing = (call: number) => {
      const base = laneConnector(driver);
      let calls = 0;
      return async () => {
        if (++calls === call) throw new Error('no connection slot');
        return base.connect();
      };
    };

    it('reports what the other lane ran, and carries on', async () => {
      // Recovery connects first, then the sweep's two lanes.
      const t = await setup({ timeoutMs: 1_000, jobs: 120, lanes: 2, connect: failing(3) });
      await t.tick({}, {}, {});

      expect(t.events.of('phase_failed')).toMatchObject([{ phase: 'drain' }]);
      expect(t.events.of('sweep_finished')).toMatchObject([
        { continued: true, report: { claimed: 50, succeeded: 50 } },
      ]);
      expect(t.ran).toHaveLength(50);
      expect(drains(t.sent)).toBe(1);
    });

    it('continues a drain message instead of spending its retries', async () => {
      const t = await setup({ timeoutMs: 1_000, jobs: 120, lanes: 2, connect: failing(2) });
      t.sent.push({ message: { v: 1, type: 'drain', lane: 'default' }, delaySeconds: undefined });
      await t.deliver();

      expect(t.ran).toHaveLength(50);
      expect(t.retried).toEqual([]);
      expect(drains(t.sent)).toBe(1);
      expect(t.events.of('infra_error')).toMatchObject([{ operation: 'drain' }]);
    });
  });
});
