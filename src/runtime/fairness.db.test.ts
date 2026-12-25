import { sql } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';

import { createQueueHandler, createScheduledHandler } from '../cloudflare';
import { defineJob, ok } from '../index';
import { OUTBOX_FAIRNESS_MIGRATION } from '../sql';
import { testDrivers, type TestDriver } from '../test-support/drivers';
import { untilIndexesUsable } from '../test-support/store-fixtures';
import { createOutbox, RUNTIME } from './create-outbox';
import {
  laneConnector,
  recordingEvents,
  recordingQueue,
  SqlFaults,
  testClock,
} from './runtime-harness.test-support';

const FAIR = /WITH RECURSIVE clock/;
const START = /AS index_ready/;
const BUDGET = { maxJobs: 50, deadlineMs: 180_000 };

describe.each(testDrivers())('tenant fairness on $name', ({ create }) => {
  let driver: TestDriver;

  const createIndex = async () => {
    for (const statement of OUTBOX_FAIRNESS_MIGRATION.statements) {
      await driver.db.execute(sql.raw(statement));
    }
    await untilIndexesUsable(driver.db);
  };

  beforeAll(async () => {
    driver = await create();
  });

  beforeEach(async () => {
    await driver.reset();
    await createIndex();
  });

  afterAll(() => driver.close());

  function setup(fairness?: { lanes: string[] }) {
    const ran: string[] = [];
    const define = (kind: string, lane?: string) =>
      defineJob({
        kind,
        payload: z.null(),
        timeoutMs: 1_000,
        ...(lane ? { lane } : {}),
        handle: async (_, ctx) => {
          ran.push(`${lane ? `${lane}:` : ''}${ctx.tenantKey ?? '-'}`);

          return ok();
        },
      });
    const mail = define('mail');
    const bulk = define('bulk', 'bulk');
    const clock = testClock(new Date('2026-01-01T00:00:00.000Z'));
    const recorded = recordingEvents();
    const faults = new SqlFaults();
    const { queue } = recordingQueue();
    const make = () =>
      createOutbox({
        jobs: [mail, bulk],
        connect: laneConnector(driver, faults).connect,
        clock,
        queue: { default: queue, bulk: queue },
        events: recorded.sink,
        ...(fairness ? { fairness } : {}),
      });
    const outbox = make();
    let n = 0;
    const enqueue = async (tenantKey: string | null, count = 1, job = mail, delayMs = 0) => {
      for (let i = 0; i < count; i++) {
        await outbox.enqueue(driver.db, job, {
          payload: null,
          dedupeKey: `k${n++}`,
          tenantKey,
          delayMs,
        });
        clock.advance(1);
      }
    };

    return { ran, mail, bulk, make, enqueue, faults, clock, runtime: outbox[RUNTIME], ...recorded };
  }

  const drainMessage = () => ({
    queue: 'outbox',
    messages: [
      {
        body: { v: 1, type: 'drain', lane: 'default' },
        attempts: 1,
        ack: () => undefined,
        retry: () => undefined,
      },
    ],
  });

  it('changes nothing unless a lane opts in', async () => {
    const t = setup();
    await t.enqueue('noisy', 3);
    await t.enqueue('small');
    await t.runtime.drain(BUDGET, 'sweep');

    expect(t.ran).toEqual(['noisy', 'noisy', 'noisy', 'small']);
    expect(t.faults.statements.filter((s) => FAIR.test(s) || START.test(s))).toEqual([]);
  });

  it('runs a small tenant’s job right after one job of an older backlog', async () => {
    const t = setup({ lanes: ['default'] });
    await t.enqueue('noisy', 5);
    await t.enqueue('small');
    await t.enqueue(null);
    const report = await t.runtime.drain(BUDGET, 'drain', { lane: 'default' });

    expect(t.ran).toEqual(['-', 'noisy', 'small', 'noisy', 'noisy', 'noisy', 'noisy']);
    expect(report).toMatchObject({ claimed: 7, succeeded: 7, errored: 0 });
    expect(t.of('fairness_fallback')).toEqual([]);
  });

  it('resumes the rotation in the next invocation of the same handler', async () => {
    const t = setup({ lanes: ['default'] });
    const consume = createQueueHandler(t.make, { drainBudget: { maxJobs: 1, deadlineMs: 45_000 } });
    const tick = createScheduledHandler(t.make, { budget: { maxJobs: 1, deadlineMs: 45_000 } });
    for (const tenant of ['a', 'b', 'c']) await t.enqueue(tenant, 4);

    for (let i = 0; i < 4; i++) await consume(drainMessage(), {}, {});
    expect(t.ran).toEqual(['a', 'b', 'c', 'a']);
    expect(t.faults.statements.filter((s) => START.test(s))).toHaveLength(1);

    // A new isolate continues after the job that last finished, rather than starting over.
    t.ran.length = 0;
    for (let i = 0; i < 3; i++) await tick({ cron: '* * * * *' }, {}, {});
    expect(t.ran).toEqual(['b', 'c', 'a']);
  });

  it('alternates with an ordinary lane in a shared sweep, across ticks too', async () => {
    const t = setup({ lanes: ['default'] });
    await t.enqueue('x', 3, t.bulk);
    await t.enqueue('a', 2);
    await t.enqueue('b', 2);
    const tick = createScheduledHandler(t.make, { budget: { maxJobs: 1, deadlineMs: 45_000 } });
    for (let i = 0; i < 4; i++) await tick({ cron: '* * * * *' }, {}, {});
    expect(t.ran).toEqual(['a', 'bulk:x', 'b', 'bulk:x']);

    // Whichever side runs dry, the other still finishes.
    await t.runtime.drain(BUDGET, 'sweep');
    expect(t.ran.toSorted()).toEqual(['a', 'a', 'b', 'b', 'bulk:x', 'bulk:x', 'bulk:x']);
  });

  it('falls back to oldest-first without the index, says so once, and recovers', async () => {
    await driver.db.execute(sql`DROP INDEX "outbox"."job_fair_due_idx"`);
    const t = setup({ lanes: ['default'] });
    await t.enqueue('noisy', 3);
    await t.enqueue('small');
    const rotation = [{}];
    await t.runtime.drain({ ...BUDGET, maxJobs: 2 }, 'sweep', {}, { rotation });

    expect(t.ran).toEqual(['noisy', 'noisy']);
    expect(t.of('fairness_fallback')).toEqual([
      { type: 'fairness_fallback', reason: 'index_unusable' },
    ]);
    expect(t.faults.statements.filter((s) => FAIR.test(s))).toEqual([]);

    await createIndex();
    await t.runtime.drain(BUDGET, 'sweep', {}, { rotation });
    expect(t.ran).toEqual(['noisy', 'noisy', 'small', 'noisy']);
    expect(t.of('fairness_fallback')).toHaveLength(1);
  });

  it('still runs a job hidden behind more future-only tenants than a claim looks at', async () => {
    const t = setup({ lanes: ['default'] });
    await driver.db.execute(sql`
      INSERT INTO "outbox"."job" (id, kind, dedupe_key, payload, tenant_key, available_at, created_at)
      SELECT gen_random_uuid(), 'mail', 'f' || g, 'null', 'a' || g, '2027-01-01', '2026-01-01'
      FROM generate_series(1, 400) AS g`);
    await t.enqueue('z');
    await t.runtime.drain({ ...BUDGET, maxJobs: 1 }, 'sweep');

    expect(t.ran).toEqual(['z']);
    expect(t.of('fairness_fallback')).toEqual([
      { type: 'fairness_fallback', reason: 'walk_limit' },
    ]);
  });

  it('leaves a targeted nudge on the job it names', async () => {
    const t = setup({ lanes: ['default'] });
    await t.enqueue('a', 1);
    const named = await t.make().enqueue(driver.db, t.mail, {
      payload: null,
      dedupeKey: 'named',
      tenantKey: 'b',
    });
    if (named.status !== 'created') throw new Error('expected a new job');
    await t.runtime.processNudge([named.id], BUDGET, { lane: 'default' });

    expect(t.ran).toEqual(['b']);
  });

  it('rejects a lane no job uses', () => {
    expect(() => setup({ lanes: ['defualt'] })).toThrow(
      'createOutbox: fairness.lanes names "defualt", but no job uses that lane (lanes: "default", "bulk")',
    );
  });
});
