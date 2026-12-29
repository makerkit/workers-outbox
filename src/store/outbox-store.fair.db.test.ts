import { sql } from 'drizzle-orm';
import { v7 as uuidv7 } from 'uuid';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { OUTBOX_FAIRNESS_MIGRATION } from '../sql';
import { testDrivers, type TestDriver } from '../test-support/drivers';
import { at, CRM, EMAIL, storeHelpers, succeeded, T0 } from '../test-support/store-fixtures';
import { claimByIds, claimFair, readFairStart, settleJob, type KindFilter } from './outbox-store';

describe.each(testDrivers())('fair claims on $name', ({ create }) => {
  let driver: TestDriver;
  const { enqueue, attempts, jobRow } = storeHelpers(() => driver.db);

  beforeAll(async () => {
    driver = await create();
    for (const statement of OUTBOX_FAIRNESS_MIGRATION.statements) {
      await driver.db.execute(sql.raw(statement));
    }
  });

  beforeEach(() => driver.reset());

  afterAll(() => driver.close());

  const claim = (cursor: string | null, overrides: Partial<Parameters<typeof claimFair>[1]> = {}) =>
    claimFair(driver.db, {
      kinds: [EMAIL, CRM],
      cursor,
      maxTenants: 32,
      trigger: 'sweep',
      leaseToken: uuidv7(),
      now: T0,
      ...overrides,
    });

  /** Claims until dry, following the cursor: the tenants in the order they were served. */
  const serve = async (
    cursor: string | null = null,
    overrides: Partial<Parameters<typeof claimFair>[1]> = {},
  ) => {
    const served: (string | null)[] = [];

    for (;;) {
      const next = await claim(cursor, overrides);
      if (next.result !== 'claimed') {
        expect(next.result).toBe('dry');

        return served;
      }
      served.push(next.job.tenantKey);
      cursor = next.cursor;
    }
  };

  it('gives each tenant a turn, however old one tenant’s backlog is', async () => {
    for (let i = 0; i < 4; i++) await enqueue({ tenantKey: 'noisy' }, at(-60_000 + i));
    await enqueue({ tenantKey: 'a' });
    await enqueue({ tenantKey: 'z' });
    await enqueue({ tenantKey: 'z' });

    expect(await serve()).toEqual(['a', 'noisy', 'z', 'noisy', 'z', 'noisy', 'noisy']);
  });

  it('gives untenanted jobs one turn, like a tenant', async () => {
    for (let i = 0; i < 3; i++) await enqueue({ tenantKey: null }, at(-60_000));
    for (let i = 0; i < 2; i++) await enqueue({ tenantKey: 'a' });

    expect(await serve()).toEqual([null, 'a', null, 'a', null]);
    expect(await claim(null)).toEqual({ result: 'dry', cursor: null });
  });

  it('serves a tenant’s own jobs oldest first, across kinds, and opens the attempt', async () => {
    const newer = await enqueue({ tenantKey: 'a' }, at(-1_000));
    const older = await enqueue({ tenantKey: 'a', kind: CRM.kind }, at(-2_000));
    const leaseToken = uuidv7();
    const first = await claim(null, { leaseToken, trigger: 'drain' });

    expect(first).toMatchObject({
      result: 'claimed',
      cursor: 'a',
      job: { id: older.id, kind: CRM.kind, leaseToken, attemptNo: 1, tenantKey: 'a' },
    });
    expect(await jobRow(older.id)).toMatchObject({
      status: 'processing',
      leased_until: at(CRM.leaseMs),
    });
    expect(await attempts(older.id)).toMatchObject([{ attempt_no: 1, trigger: 'drain' }]);
    expect(await claim('a')).toMatchObject({ job: { id: newer.id } });
  });

  // A null cursor has no starting tenant to stop at. It once stopped after the first one.
  it('finds the only due tenant behind future-only ones, from any starting point', async () => {
    for (const tenantKey of ['a', 'b', 'x', 'y']) await enqueue({ tenantKey, delayMs: 60_000 });
    for (const cursor of [null, '', 'a', 'due', 'y', 'zz']) {
      const { id } = await enqueue({ tenantKey: 'due' });
      expect(await claim(cursor)).toMatchObject({
        result: 'claimed',
        cursor: 'due',
        job: { id },
      });
      expect(await claim(cursor)).toEqual({ result: 'dry', cursor });
    }
  });

  it('stops at the tenant limit and resumes from there', async () => {
    for (const tenantKey of ['a', 'b', 'c', 'd']) await enqueue({ tenantKey, delayMs: 60_000 });
    await enqueue({ tenantKey: 'e' });

    expect(await claim(null, { maxTenants: 2 })).toEqual({ result: 'advanced', cursor: 'b' });
    expect(await claim('b', { maxTenants: 2 })).toEqual({ result: 'advanced', cursor: 'd' });
    expect(await claim('d', { maxTenants: 2 })).toMatchObject({ result: 'claimed', cursor: 'e' });
  });

  it('passes over tenants whose kinds do not fit or are not asked for', async () => {
    await enqueue({ tenantKey: 'a', kind: CRM.kind });
    await enqueue({ tenantKey: 'b' });
    const kinds: KindFilter[] = [EMAIL, { ...CRM, fits: false }];

    expect(await serve(null, { kinds })).toEqual(['b']);
    expect(await serve(null, { kinds: [{ ...CRM, fits: false }] })).toEqual([]);
    expect(await serve(null, { kinds: [CRM] })).toEqual(['a']);
  });

  it('passes over jobs a newer deploy enqueued until their gate expires', async () => {
    const version = { mineMs: 1_000, gateMs: 60_000 };
    await enqueue({ tenantKey: 'a', minVersionMs: 2_000 }, at(-2_000));
    const old = await enqueue({ tenantKey: 'a', minVersionMs: 1_000 }, at(-1_000));
    await enqueue({ tenantKey: 'b', minVersionMs: 2_000 });
    await enqueue({ tenantKey: 'c' });

    expect(await claim(null, { version })).toMatchObject({ job: { id: old.id } });
    expect(await serve('a', { version })).toEqual(['c']);
    expect(await serve(null, { version, now: at(60_000) })).toEqual(['a', 'b']);
  });

  it('claims a due retry, and leaves one that is still backing off', async () => {
    const { id } = await enqueue({ tenantKey: 'a' });
    const first = await claim(null);
    if (first.result !== 'claimed') throw new Error('expected a claim');
    await settleJob(driver.db, {
      jobId: id,
      leaseToken: first.job.leaseToken,
      transition: {
        to: 'retrying',
        delayMs: 5_000,
        code: 'x',
        message: '',
        codeStreak: 1,
        attemptOutcome: 'retry',
      },
      now: T0,
    });

    expect(await claim(null, { now: at(4_999) })).toMatchObject({ result: 'dry' });
    expect(await claim(null, { now: at(5_000) })).toMatchObject({
      result: 'claimed',
      job: { id, attemptNo: 2 },
    });
  });

  it('orders tenant keys by bytes, whatever the database collation', async () => {
    const keys = ['a', 'B', 'é', 'Z', '10', '9', 'a b', "o'k\\", '🙂'];
    for (const tenantKey of keys) await enqueue({ tenantKey });

    expect(await serve()).toEqual(
      keys.toSorted((x, y) => Buffer.compare(Buffer.from(x), Buffer.from(y))),
    );
  });

  it('indexes the longest tenant key enqueue accepts, even when it cannot be compressed', async () => {
    const char = () => String.fromCharCode(0x4e00 + Math.floor(Math.random() * 20_000));
    const tenantKey = Array.from({ length: 512 }, char).join('');
    const kind = Array.from({ length: 200 }, char).join('');
    await enqueue({ tenantKey, kind });

    expect(await claim(null, { kinds: [{ ...EMAIL, kind }] })).toMatchObject({
      result: 'claimed',
      cursor: tenantKey,
    });
  });

  describe('readFairStart', () => {
    const start = (now = T0, kinds = [EMAIL.kind]) => readFairStart(driver.db, { kinds, now });
    const run = async (tenantKey: string, now: Date, kind: KindFilter = EMAIL) => {
      const { id } = await enqueue({ tenantKey, kind: kind.kind }, now);
      const leaseToken = uuidv7();
      await claimByIds(driver.db, { ids: [id], kinds: [kind], leaseToken, now });

      return { jobId: id, leaseToken };
    };

    it('has no cursor on an empty table', async () => {
      expect(await start()).toEqual({ indexReady: true, cursor: null });
    });

    it('follows the latest claim of these kinds, not the longest lease', async () => {
      await run('long', at(-3_000), { ...EMAIL, leaseMs: 600_000 });
      await run('latest', at(-2_000));
      await run('other-kind', at(-1_000), CRM);

      expect(await start()).toEqual({ indexReady: true, cursor: 'latest' });
    });

    it('falls back to the latest finish, and ignores a lease that already expired', async () => {
      await run('crashed', at(-120_000));
      for (const [tenantKey, offset] of [
        ['first', -3_000],
        ['last', -2_000],
      ] as const) {
        const lease = await run(tenantKey, at(offset));
        await settleJob(driver.db, { ...lease, transition: succeeded, now: at(offset) });
      }

      expect(await start()).toEqual({ indexReady: true, cursor: 'last' });
    });

    it('reports a missing or invalid index', async () => {
      const broken = async (breakIt: string) => {
        let ready: boolean | undefined;
        await driver.db
          .transaction(async (tx) => {
            await tx.execute(sql.raw(breakIt));
            ready = (await readFairStart(tx, { kinds: [EMAIL.kind], now: T0 })).indexReady;
            throw new Error('rollback');
          })
          .catch(() => undefined);

        return ready;
      };

      expect(await broken('DROP INDEX outbox.job_fair_due_idx')).toBe(false);
      expect(
        await broken(
          `UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'outbox.job_fair_due_idx'::regclass`,
        ),
      ).toBe(false);
      expect((await start()).indexReady).toBe(true);
    });
  });
});
