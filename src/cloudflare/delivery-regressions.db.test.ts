import { v7 as uuidv7 } from 'uuid';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';

import type { OutboxMessage } from '../runtime/types';

import { createQueueHandler } from '../cloudflare/queue-handler';
import { createScheduledHandler } from '../cloudflare/scheduled-handler';
import { defineJob, MAX_LEASE_MS } from '../core/define-job';
import { ok } from '../core/outcome';
import { createOutbox, RUNTIME } from '../runtime/create-outbox';
import {
  laneConnector,
  recordingEvents,
  recordingQueue,
  SqlFaults,
  testClock,
} from '../runtime/runtime-harness.test-support';
import { claimDue, getJob } from '../store/outbox-store';
import { testDrivers, type TestDriver } from '../test-support/drivers';

describe.each(testDrivers())('delivery on $name', ({ create }) => {
  let driver: TestDriver;
  beforeAll(async () => {
    driver = await create();
  });
  beforeEach(() => driver.reset());
  afterAll(() => driver.close());

  const delivery = (body: OutboxMessage) => ({
    body,
    attempts: 1,
    ack() {},
    retry() {
      throw new Error('unexpected message retry');
    },
  });

  it('backs off across fresh messages during a rollback and still delivers after the gate', async () => {
    const clock = testClock();
    const queue = recordingQueue();
    const events = recordingEvents();
    const start = clock.nowMs();
    const runs: number[] = [];
    const job = defineJob({
      kind: 'review.rollback',
      payload: z.number(),
      timeoutMs: 1_000,
      handle: async () => {
        runs.push(clock.nowMs() - start);
        return ok();
      },
    });
    const options = {
      jobs: [job],
      clock,
      connect: laneConnector(driver).connect,
      queue: queue.queue,
      events: events.sink,
    };
    const producer = createOutbox({ ...options, version: { timestamp: start } });
    const consume = createQueueHandler(() =>
      createOutbox({ ...options, version: { timestamp: start - 1 } }),
    );
    await producer.transaction(driver.db, (_, enqueue) =>
      enqueue(job, { payload: 1, dedupeKey: 'gated' }),
    );

    const delays: number[] = [];
    while (queue.sent.length > 0) {
      const { message, delaySeconds = 0 } = queue.sent.shift()!;
      delays.push(delaySeconds);
      expect(delays.length).toBeLessThan(40);
      clock.advance(delaySeconds * 1_000);
      await consume({ queue: 'default', messages: [delivery(message)] }, {}, {});
    }
    const gate = 6 * 3_600_000;
    expect(delays.slice(0, 5)).toEqual([0, 5, 10, 20, 40]);
    expect(Math.max(...delays)).toBe(900);
    expect(events.of('nudge_miss')).toHaveLength(delays.length - 1);
    expect(runs).toEqual([gate]);
  });

  it('forwards the entire long-job tail without repeated claims and refreshes its cooldown', async () => {
    const clock = testClock();
    const queue = recordingQueue();
    const faults = new SqlFaults();
    const job = defineJob({
      kind: 'review.long-batch',
      timeoutMs: 600_000,
      payload: z.number(),
      handle: async () => {
        clock.advance(590_000);
        return ok();
      },
    });
    const other = defineJob({
      kind: 'review.other',
      lane: 'other',
      timeoutMs: 1_000,
      payload: z.number(),
      handle: async () => ok(),
    });
    const outbox = createOutbox({
      jobs: [job, other],
      connect: laneConnector(driver, faults).connect,
      clock,
      queue: queue.queue,
    });
    for (let i = 0; i < 5; i++) {
      await outbox.enqueue(driver.db, job, { payload: i, dedupeKey: `job-${i}` });
    }
    const foreign = await outbox.enqueue(driver.db, other, { payload: 1, dedupeKey: 'other' });
    if (foreign.status !== 'created') throw new Error('unexpected refusal');
    const runtime = outbox[RUNTIME];
    await runtime.handoff(180_000);
    const initial = queue.sent.shift()?.message;
    if (initial?.type !== 'nudge') throw new Error('missing handoff');
    expect(initial.ids).toHaveLength(5);
    initial.ids.push(foreign.id);
    const consume = createQueueHandler(() => outbox);
    await consume({ queue: 'default', messages: [delivery(initial)] }, {}, {});
    expect(faults.statements.filter((query) => query.includes('req AS'))).toHaveLength(1);
    expect(queue.sent).toEqual([
      { message: { v: 1, type: 'nudge', ids: initial.ids.slice(1) }, delaySeconds: 5 },
    ]);
    expect((await getJob(driver.db, { id: foreign.id }))?.nudgeSentAt).toBeNull();
    clock.advance(360_000); // the original handoff is old, but its successful forwarding is recent
    expect(await runtime.handoff(180_000)).toBe(0);
    clock.advance(600_000);
    expect(await runtime.handoff(180_000)).toBe(4);
  });

  const longJob = (lane: string) =>
    defineJob({
      kind: lane,
      lane,
      payload: z.number(),
      timeoutMs: 300_000,
      handle: async () => ok(),
    });

  it('amortizes slow checkout across all queued routes when a cron-only kind is present', async () => {
    const clock = testClock();
    const connector = laneConnector(driver);
    const jobs = Array.from({ length: 10 }, (_, i) => longJob(`route${i}`));
    const cron = defineJob({
      kind: 'cron',
      payload: z.number(),
      timeoutMs: 1000,
      handle: async () => ok(),
    });
    const queues = jobs.map(() => recordingQueue());
    const outbox = createOutbox({
      jobs: [...jobs, cron],
      clock,
      connect: async () => {
        clock.advance(3200);
        return connector.connect();
      },
      queue: Object.fromEntries(jobs.map((job, i) => [job.lane, queues[i]!.queue])),
    });
    for (const job of jobs) {
      await outbox.enqueue(driver.db, job, { payload: 1, dedupeKey: job.kind });
    }
    await createScheduledHandler(() => outbox)({}, {}, {});
    for (const queue of queues) expect(queue.sent).toHaveLength(1);
    expect(connector.ends).toHaveLength(connector.opened.length);
  });

  it('keeps a version redirect on cooldown even with optional recording disabled', async () => {
    const clock = testClock();
    const queue = recordingQueue();
    const job = longJob('exports');
    const shared = {
      jobs: [job],
      clock,
      queue: { exports: queue.queue },
      connect: laneConnector(driver).connect,
    };
    const current = createOutbox({ ...shared, version: { timestamp: clock.nowMs() } });
    const old = createOutbox({ ...shared, version: { timestamp: clock.nowMs() - 1 } });
    await current.enqueue(driver.db, job, { payload: 1, dedupeKey: 'export' });
    expect(await current[RUNTIME].handoff(180_000)).toBe(1);
    const message = queue.sent.shift()!.message;
    clock.advance(600_000);
    await createQueueHandler(() => old, { lane: job.lane })(
      { queue: job.lane, messages: [delivery(message)] },
      {},
      {},
    );
    expect(queue.sent[0]?.message).toMatchObject({ versionRedirect: 1 });
    clock.advance(360_000);
    expect(await current[RUNTIME].handoff(180_000)).toBe(0);
    clock.advance(540_000);
    expect(await current[RUNTIME].handoff(180_000)).toBe(1);
  });

  it('reserves time for a healthy route when a peer stalls during handoff', async () => {
    const clock = testClock();
    const healthy = recordingQueue();
    const events = recordingEvents();
    const jobs = ['blocked', 'healthy'].map(longJob);
    const outbox = createOutbox({
      jobs,
      connect: laneConnector(driver).connect,
      clock,
      queue: { blocked: { send: () => new Promise(() => {}) }, healthy: healthy.queue },
      events: events.sink,
    });
    for (const job of jobs) {
      await outbox.enqueue(driver.db, job, { payload: 1, dedupeKey: job.kind });
    }
    // A frozen test clock also observes a real-time watchdog. The stalled route
    // must be cut off at half the budget, rather than taking the whole 400 ms.
    await outbox[RUNTIME].handoff(180_000, 100, { deadlineAt: clock.nowMs() + 400 });
    expect(events.of('nudge_failed')).toMatchObject([
      { lane: 'blocked', error: { message: expect.stringContaining('200ms deadline') } },
    ]);
    expect(healthy.sent).toHaveLength(1);
  });

  it('rotates a mixed registry when a synchronous delay overruns the entire handoff window', async () => {
    const clock = testClock();
    const healthy = recordingQueue();
    const jobs = ['blocked', 'healthy'].map(longJob);
    const cronOnly = defineJob({
      kind: 'cron-only',
      payload: z.number(),
      timeoutMs: 1_000,
      handle: async () => ok(),
    });
    const outbox = createOutbox({
      jobs: [...jobs, cronOnly],
      connect: laneConnector(driver).connect,
      clock,
      queue: {
        blocked: { send: async () => clock.advance(10_000) },
        healthy: healthy.queue,
      },
    });
    for (const job of jobs) {
      await outbox.enqueue(driver.db, job, { payload: 1, dedupeKey: job.kind });
    }
    // The lane also gets a drain message; the rotation is about the handoff's nudges.
    const nudges = () => healthy.sent.filter(({ message }) => message.type === 'nudge');
    const tick = createScheduledHandler(() => outbox, { invocationBudgetMs: 40_000 });
    await tick({}, {}, {});
    expect(nudges()).toHaveLength(0);
    clock.advance(300_000);
    await tick({}, {}, {});
    expect(nudges()).toHaveLength(1);
  });

  it('tries later routes after a failed listing and still reports the handoff failure', async () => {
    const clock = testClock();
    const healthy = recordingQueue();
    const events = recordingEvents();
    const faults = new SqlFaults();
    const jobs = ['first', 'second'].map(longJob);
    const outbox = createOutbox({
      jobs,
      connect: laneConnector(driver, faults).connect,
      clock,
      queue: { first: recordingQueue().queue, second: healthy.queue },
      events: events.sink,
    });
    for (const job of jobs) {
      await outbox.enqueue(driver.db, job, { payload: 1, dedupeKey: job.kind });
    }
    faults.failNext(/nudge_sent_at IS NULL/, () => new Error('first failed'));
    await createScheduledHandler(() => outbox)({}, {}, {});
    expect(events.of('phase_failed')).toMatchObject([
      { phase: 'handoff', error: { message: 'first failed' } },
    ]);
    expect(healthy.sent).toHaveLength(1);
  });

  it('only the owning deployment recovers a lease until the version gate expires', async () => {
    const clock = testClock();
    const connect = laneConnector(driver).connect;
    const definition = {
      kind: 'review.version',
      payload: z.number(),
      timeoutMs: 1_000,
      handle: async () => ok(),
    };
    const oldKind = defineJob({ ...definition, retry: { maxCrashes: 1 } });
    const newKind = defineJob({ ...definition, retry: { maxCrashes: 5 } });
    const mineMs = clock.nowMs();
    const oldOutbox = createOutbox({
      jobs: [oldKind],
      clock,
      connect,
      version: { timestamp: mineMs - 60_000 },
    });
    const newOutbox = createOutbox({
      jobs: [newKind],
      clock,
      connect,
      version: { timestamp: mineMs },
    });
    const oldTick = createScheduledHandler(() => oldOutbox);
    const newTick = createScheduledHandler(() => newOutbox);

    async function crash(key: string) {
      const row = await newOutbox.enqueue(driver.db, newKind, { dedupeKey: key, payload: 0 });
      if (row.status !== 'created') throw new Error('expected a fresh job');
      // The old deployment cannot claim this pending job.
      await oldTick({}, {}, {});
      expect(await getJob(driver.db, { id: row.id })).toMatchObject({
        status: 'pending',
        startedAttempts: 0,
      });
      // This is the production claim statement. Losing the invoking process now leaves its real open attempt behind.
      const claimed = await claimDue(driver.db, {
        kinds: [{ kind: newKind.kind, leaseMs: newKind.leaseMs, fits: true }],
        now: clock.dbNow(),
        version: { mineMs, gateMs: 6 * 3_600_000 },
        trigger: 'sweep',
        limit: 1,
        leaseToken: uuidv7(),
      });
      expect(claimed.map((c) => c.id)).toEqual([row.id]);
      clock.advance(newKind.leaseMs + 1);
      return row.id;
    }

    const id = await crash('new-owner');
    await oldTick({}, {}, {});
    expect(await getJob(driver.db, { id })).toMatchObject({
      status: 'processing',
      startedAttempts: 1,
    });
    await newTick({}, {}, {});
    expect(await getJob(driver.db, { id })).toMatchObject({
      status: 'succeeded',
      startedAttempts: 2,
    });

    const rollback = await crash('rollback');
    clock.advance(6 * 3_600_000);
    await oldTick({}, {}, {});
    expect(await getJob(driver.db, { id: rollback })).toMatchObject({
      status: 'dead',
      terminalReason: 'crash_loop',
    });
  });

  it.each([false, true])(
    'runs a cron-only 100-second lease in a 120-second tick (mixed queues %s)',
    async (mixed) => {
      const clock = testClock();
      const events = recordingEvents();
      const job = defineJob({
        kind: 'review.cron-only',
        payload: z.number(),
        timeoutMs: 65_000,
        handle: async () => ok(),
      });
      const long = defineJob({
        kind: 'review.queued',
        lane: 'bulk',
        payload: z.number(),
        timeoutMs: 180_000,
        handle: async () => ok(),
      });
      const queue = recordingQueue();
      const outbox = createOutbox({
        jobs: mixed ? [job, long] : [job],
        ...(mixed ? { queue: { bulk: queue.queue } } : {}),
        connect: laneConnector(driver).connect,
        clock,
        events: events.sink,
      });
      const row = await outbox.enqueue(driver.db, job, { payload: 1, dedupeKey: 'once' });
      if (row.status !== 'created') throw new Error('expected a fresh job');
      const queued = mixed
        ? await outbox.enqueue(driver.db, long, { payload: 2, dedupeKey: 'long' })
        : undefined;
      await createScheduledHandler(() => outbox, { invocationBudgetMs: 120_000 })({}, {}, {});
      expect(events.of('phase_failed')).toEqual([]);
      expect(events.of('nudge_skipped')).toEqual([]);
      if (queued?.status === 'created') {
        expect(queue.sent.filter(({ message }) => message.type === 'nudge')).toMatchObject([
          { message: { ids: [queued.id] } },
        ]);
      }
      expect(await getJob(driver.db, { id: row.id })).toMatchObject({
        status: 'succeeded',
        startedAttempts: 1,
      });
    },
  );

  it('a maximum-size job completes after checkout at the minimum accepted queue budget', async () => {
    const clock = testClock();
    const events = recordingEvents();
    const queue = recordingQueue();
    const connector = laneConnector(driver);
    let checkoutMs = 21_000;
    const job = defineJob({
      kind: 'review.export',
      payload: z.number(),
      timeoutMs: 600_000,
      handle: async () => ok(),
    });
    const outbox = createOutbox({
      jobs: [job],
      connect: async () => {
        const lane = await connector.connect();
        clock.advance(checkoutMs);
        return lane;
      },
      queue: queue.queue,
      events: events.sink,
      clock,
    });
    const row = await outbox.transaction(driver.db, (_tx, enqueue) =>
      enqueue(job, { payload: 1, dedupeKey: 'export' }),
    );
    if (row.status !== 'created') throw new Error('expected a fresh job');
    async function deliver(deadlineMs: number) {
      const envelope = queue.sent.shift();
      if (!envelope) throw new Error('delivery was never sent');
      let acked = false;
      await createQueueHandler(() => outbox, {
        invocationBudgetMs: deadlineMs,
        nudgeBudget: { maxJobs: 1, deadlineMs },
      })(
        {
          queue: 'default',
          messages: [
            {
              body: envelope.message,
              attempts: 1,
              ack: () => {
                acked = true;
              },
              retry: () => {
                throw new Error('unexpected retry');
              },
            },
          ],
        },
        {},
        {},
      );
      expect(acked).toBe(true);
    }
    // After an unusually slow checkout there really is too little time to settle.
    await deliver(MAX_LEASE_MS);
    expect(events.of('nudge_miss').map((event) => event.result)).toEqual(['over_budget']);
    expect(queue.sent).toMatchObject([{ message: { ids: [row.id] }, delaySeconds: 5 }]);
    expect(await getJob(driver.db, { id: row.id })).toMatchObject({
      status: 'pending',
      startedAttempts: 0,
    });
    clock.advance(5_000);
    checkoutMs = 1;
    await deliver(MAX_LEASE_MS);
    expect(queue.sent).toEqual([]);
    expect(await getJob(driver.db, { id: row.id })).toMatchObject({
      status: 'succeeded',
      startedAttempts: 1,
    });
  });

  it('retention preserves other registries’ dedupe records until their own cutoff', async () => {
    const clock = testClock();
    const connect = laneConnector(driver).connect;
    let invoices = 0;
    const billing = defineJob({
      kind: 'billing.invoice',
      payload: z.number(),
      timeoutMs: 1_000,
      handle: async () => {
        invoices++;
        return ok();
      },
    });
    const mail = defineJob({
      kind: 'mail.send',
      payload: z.number(),
      timeoutMs: 1_000,
      handle: async () => ok(),
    });
    const billingOutbox = createOutbox({ jobs: [billing], clock, connect });
    const mailOutbox = createOutbox({ jobs: [mail], clock, connect });
    const day = 86_400_000;
    const billingTick = createScheduledHandler(() => billingOutbox, {
      retention: { succeededRetentionMs: 7 * day },
    });
    const mailTick = createScheduledHandler(() => mailOutbox, {
      retention: { succeededRetentionMs: day },
    });
    const enqueue = () =>
      billingOutbox.enqueue(driver.db, billing, { dedupeKey: 'invoice-12', payload: 12 });
    const original = await enqueue();
    if (original.status !== 'created') throw new Error('expected a fresh invoice');
    await billingTick({}, {}, {});
    clock.advance(2 * day);
    await billingTick({}, {}, {});
    expect(await enqueue()).toMatchObject({ status: 'exists', id: original.id });
    await mailTick({}, {}, {});
    expect(await enqueue()).toMatchObject({ status: 'exists', id: original.id });
    expect(invoices).toBe(1);
    clock.advance(6 * day);
    await billingTick({}, {}, {});
    expect(await getJob(driver.db, { id: original.id })).toBeNull();
  });
});
