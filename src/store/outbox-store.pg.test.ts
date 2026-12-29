import { sql } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import { v7 as uuidv7 } from 'uuid';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import type { SqlRunner } from '../drizzle/catalog';

import { OUTBOX_FAIRNESS_MIGRATION, OUTBOX_PERFORMANCE_MIGRATION } from '../sql';
import { pgSuiteDrivers, pgUrls, type PgDriver } from '../test-support/drivers';
import { recordingRunner } from '../test-support/recording-runner';
import { untilIndexesUsable } from '../test-support/store-fixtures';
import {
  cancelJob,
  cancelJobs,
  claimByIds,
  claimDue,
  claimFair,
  deleteFinishedJobs,
  deleteTenantJobs,
  hasDueJobs,
  insertJob,
  insertJobs,
  listDueJobIds,
  listExpiredLeases,
  listJobs,
  markRecoveryAttempt,
  readFairStart,
  replayJob,
  replayJobs,
  rescheduleNow,
  settleJob,
  type KindFilter,
  type NewJob,
} from './outbox-store';

const drivers = pgSuiteDrivers();

const EMAIL: KindFilter = { kind: 'email.welcome', leaseMs: 60_000, fits: true };
const RARE: KindFilter = { kind: 'rare.kind', leaseMs: 60_000, fits: true };

const newJob = (overrides: Partial<NewJob> = {}): NewJob => ({
  id: uuidv7(),
  kind: EMAIL.kind,
  dedupeKey: `key:${uuidv7()}`,
  payload: {},
  tenantKey: null,
  correlationId: null,
  metadata: {},
  delayMs: 0,
  ...overrides,
});

describe.skipIf(pgUrls().length === 0).each(drivers)(
  'outbox store sessions on $name',
  ({ create }) => {
    let driver: PgDriver;

    beforeAll(async () => {
      driver = await create();
    });

    beforeEach(() => driver.reset());

    afterAll(() => driver.close());

    // Verify the competing statement took its snapshot before the first change committed.
    async function waitForLock(pid: number) {
      for (let i = 0; i < 200; i++) {
        const { rows } = await driver.pool.query(
          'SELECT cardinality(pg_blocking_pids($1)) > 0 AS blocked',
          [pid],
        );
        if (rows[0].blocked) return;
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      throw new Error('second operation never waited on the first');
    }

    it('never hands one job to two concurrent claimers', async () => {
      const total = 200;

      for (let i = 0; i < total; i++) {
        await insertJob(driver.db, newJob(), null);
      }

      const lanes = await Promise.all(
        Array.from({ length: 8 }, async () => {
          const client = await driver.pool.connect();
          const db = drizzle({ client });
          const ids: string[] = [];

          try {
            for (;;) {
              const batch = await claimDue(db, {
                kinds: [EMAIL],
                limit: 5,
                trigger: 'drain',
                leaseToken: uuidv7(),
                now: null,
              });

              if (batch.length === 0) {
                return ids;
              }

              ids.push(...batch.map((job) => job.id));
            }
          } finally {
            client.release();
          }
        }),
      );

      const claimed = lanes.flat();

      expect(claimed).toHaveLength(total);
      expect(new Set(claimed).size).toBe(total);
    });

    it('stores immediate and delayed jobs on the correct side of the statement timestamp', async () => {
      const producer = await driver.pool.connect();
      try {
        await producer.query('BEGIN');
        // Compare inside each INSERT, before client round trips can hide sub-millisecond errors.
        await producer.query(`ALTER TABLE outbox.job ADD CONSTRAINT check_due_instant CHECK (
          CASE WHEN kind = 'immediate' THEN available_at <= statement_timestamp()
          ELSE available_at >= statement_timestamp() + interval '100 milliseconds' END
        )`);
        const db = drizzle({ client: producer });
        for (let i = 0; i < 10; i++) {
          await insertJob(db, newJob({ kind: 'immediate' }), null);
          await insertJob(db, newJob({ delayMs: 100 }), null);
        }
      } finally {
        await producer.query('ROLLBACK');
        producer.release();
      }
    });

    it('measures delay from the insert even in a long-running producer transaction', async () => {
      const producer = await driver.pool.connect();
      const job = newJob({ delayMs: 100 });
      try {
        await producer.query('BEGIN');
        await producer.query('SELECT pg_sleep(0.15)');
        const before = await producer.query('SELECT clock_timestamp()::text AS t');
        await insertJob(drizzle({ client: producer }), job, null);
        await producer.query('COMMIT');
        const { rows } = await driver.pool.query(
          `SELECT available_at >= $2::timestamptz + interval '100 milliseconds' AS respected,
                  available_at - interval '1 millisecond' AS early, available_at AS due
           FROM outbox.job WHERE id=$1`,
          [job.id, before.rows[0].t],
        );
        expect(rows[0].respected).toBe(true);
        const claim = (now: Date) =>
          claimDue(driver.db, {
            kinds: [EMAIL],
            limit: 1,
            trigger: 'sweep',
            leaseToken: uuidv7(),
            now,
          });
        expect(await claim(rows[0].early)).toEqual([]);
        expect(await claim(rows[0].due)).toMatchObject([{ id: job.id }]);
      } finally {
        producer.release(true);
      }
    });

    it.each(['single', 'bulk'])(
      'reports an already cancelled row after a competing %s cancellation',
      async (method) => {
        const first = await driver.pool.connect();
        const second = await driver.pool.connect();
        try {
          const { id } = await insertJob(driver.db, newJob(), null);
          await first.query('BEGIN');
          await cancelJob(drizzle({ client: first }), { ref: { id }, reason: 'first', now: null });
          const observer = drizzle({ client: second });
          const pid = (await second.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
          const pending =
            method === 'single'
              ? cancelJob(observer, { ref: { id }, reason: 'second', now: null })
              : cancelJobs(observer, { ids: [id], reason: 'second', now: null }).then(
                  (results) => results[id],
                );
          await waitForLock(pid);
          await first.query('COMMIT');
          expect(await pending).toBe('already_terminal');
          expect(
            (
              await second.query(
                'SELECT terminal_reason, started_attempts FROM outbox.job WHERE id=$1',
                [id],
              )
            ).rows,
          ).toEqual([{ terminal_reason: 'first', started_attempts: 0 }]);
        } finally {
          first.release(true);
          second.release(true);
        }
      },
    );

    it.each([
      ['cancel', 'cancelled', 'cancelled'],
      ['cancelMany', 'cancelled', 'cancelled'],
      ['retryNow', 'rescheduled', 'pending'],
      ['replay', 'replayed', 'pending'],
      ['replayMany', 'replayed', 'pending'],
    ])(
      'decides %s on the locked status after a concurrent change',
      async (operation, result, status) => {
        const first = await driver.pool.connect();
        const second = await driver.pool.connect();
        try {
          const { id } = await insertJob(driver.db, newJob(), null);
          const cancellation = { ref: { id }, reason: 'stop', now: null };
          const replaying = operation.startsWith('replay');
          if (!replaying) await cancelJob(driver.db, cancellation);
          const pid = (await second.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
          const writer = drizzle({ client: first });
          const db = drizzle({ client: second });
          await first.query('BEGIN');
          if (replaying) await cancelJob(writer, cancellation);
          else await replayJob(writer, { id, now: null });
          const run = async () => {
            switch (operation) {
              case 'cancel':
                return cancelJob(db, cancellation);
              case 'cancelMany':
                return (await cancelJobs(db, { ids: [id], reason: 'stop', now: null }))[id];
              case 'retryNow':
                return (await rescheduleNow(db, { id, now: null })).result;
              case 'replay':
                return replayJob(db, { id, now: null });
              case 'replayMany':
                return (await replayJobs(db, { ids: [id], now: null }))[id];
            }
          };
          const pending = run();
          await waitForLock(pid);
          await first.query('COMMIT');
          expect(await pending).toBe(result);
          expect(
            (await second.query('SELECT status, started_attempts FROM outbox.job')).rows,
          ).toEqual([{ status, started_attempts: 0 }]);
        } finally {
          first.release(true);
          second.release(true);
        }
      },
    );

    it('fills the erase batch even when retention removed a selected row while waiting', async () => {
      const tenantKey = 'gone';
      const first = await driver.pool.connect();
      const second = await driver.pool.connect();
      try {
        // Cancelled before the others exist, so the unordered batch meets its row version first.
        const oldest = await insertJob(driver.db, newJob({ tenantKey }), null);
        await cancelJob(driver.db, { ref: oldest, reason: 'stop', now: new Date(0) });
        await insertJob(driver.db, newJob({ tenantKey }), null);
        await insertJob(driver.db, newJob({ tenantKey }), null);
        const pid = (await second.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
        await first.query('BEGIN');
        expect(
          await deleteFinishedJobs(drizzle({ client: first }), {
            batch: 1,
            terminalRetentionMs: 1,
            succeededRetentionMs: 1,
            now: null,
          }),
        ).toBe(1);
        const erasing = deleteTenantJobs(drizzle({ client: second }), { tenantKey, batch: 2 });
        await waitForLock(pid);
        await first.query('COMMIT');
        expect(await erasing).toBe(2);
        expect((await second.query('SELECT id FROM outbox.job')).rows).toEqual([]);
      } finally {
        first.release(true);
        second.release(true);
      }
    });

    it('never deadlocks two bulk inserts of the same keys in opposite orders', async () => {
      const keys = Array.from({ length: 1_200 }, (_, n) => `bulk:${n}`);
      const bulk = async (order: readonly string[]) => {
        const client = await driver.pool.connect();
        try {
          await client.query('BEGIN');
          const inserted = await insertJobs(drizzle({ client }), {
            kind: EMAIL.kind,
            minVersionMs: null,
            now: null,
            jobs: order.map((dedupeKey) => ({
              id: uuidv7(),
              dedupeKey,
              tenantKey: null,
              correlationId: null,
              delayMs: 0,
              wire: { payload: 'null', metadata: '{}' },
            })),
          });
          await client.query('COMMIT');
          return new Map(order.map((key, i) => [key, inserted[i]!]));
        } catch (error) {
          await client.query('ROLLBACK');
          throw error;
        } finally {
          client.release();
        }
      };
      const runs = await Promise.all([
        bulk(keys),
        bulk(keys.toReversed()),
        bulk([...keys.slice(600), ...keys.slice(0, 600)]),
      ]);
      for (const key of keys) {
        const rows = runs.map((run) => run.get(key)!);
        expect(new Set(rows.map((row) => row.id)).size).toBe(1);
        expect(rows.filter((row) => row.created)).toHaveLength(1);
      }
    });

    it('resolves two transactions racing on one dedupe key to one created and one existing', async () => {
      const first = await driver.pool.connect();
      const second = await driver.pool.connect();

      try {
        const a = newJob({ dedupeKey: 'race' });
        const b = newJob({ dedupeKey: 'race' });

        await first.query('BEGIN');
        await second.query('BEGIN');

        const created = await insertJob(drizzle({ client: first }), a, null);
        const pending = insertJob(drizzle({ client: second }), b, null);

        await first.query('COMMIT');
        const existing = await pending;
        await second.query('COMMIT');

        expect(created).toEqual({ id: a.id, kind: a.kind, tenantKey: null, created: true });
        expect(existing).toEqual({ id: a.id, kind: a.kind, tenantKey: null, created: false });
      } finally {
        first.release();
        second.release();
      }
    });

    it('surfaces a serialization failure under REPEATABLE READ when the key holder is invisible', async () => {
      const first = await driver.pool.connect();
      const second = await driver.pool.connect();

      try {
        await second.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
        await second.query('SELECT 1');

        await insertJob(drizzle({ client: first }), newJob({ dedupeKey: 'rr-race' }), null);

        await expect(
          insertJob(drizzle({ client: second }), newJob({ dedupeKey: 'rr-race' }), null),
        ).rejects.toMatchObject({ cause: { code: '40001' } });
      } finally {
        await second.query('ROLLBACK');
        first.release();
        second.release();
      }
    });

    it('does not block an enqueue on a row lock held over the existing job', async () => {
      const { id } = await insertJob(driver.db, newJob({ dedupeKey: 'held' }), null);
      const settle = await driver.pool.connect();

      try {
        await settle.query('BEGIN');
        await settle.query('SELECT 1 FROM "outbox"."job" WHERE id = $1 FOR UPDATE', [id]);

        const result = await Promise.race([
          insertJob(driver.db, newJob({ dedupeKey: 'held' }), null),
          new Promise((resolve) => setTimeout(() => resolve('blocked'), 2_000)),
        ]);

        expect(result).toEqual({ id, kind: 'email.welcome', tenantKey: null, created: false });
        await settle.query('ROLLBACK');
      } finally {
        settle.release();
      }
    });

    it('skips a locked replay and fills the retention batch with another expired job', async () => {
      const { id } = await insertJob(driver.db, newJob({ dedupeKey: 'replayed' }), null);
      const other = await insertJob(driver.db, newJob({ dedupeKey: 'expired' }), null);
      await driver.pool.query(
        `UPDATE "outbox"."job" SET status = 'dead', terminal_reason = 'failed', finished_at = now() - interval '200 days'`,
      );
      const replay = await driver.pool.connect();
      try {
        await replay.query('BEGIN');
        expect(await replayJob(drizzle({ client: replay }), { id, now: null })).toBe('replayed');
        const deleted = await deleteFinishedJobs(driver.db, {
          succeededRetentionMs: 86_400_000,
          terminalRetentionMs: 86_400_000,
          batch: 1,
          now: null,
        });
        expect(deleted).toBe(1);
        expect(
          (await driver.pool.query('SELECT id FROM outbox.job WHERE id = $1', [other.id])).rows,
        ).toEqual([]);
        await replay.query('COMMIT');
        expect((await driver.pool.query('SELECT id, status FROM outbox.job')).rows).toEqual([
          { id, status: 'pending' },
        ]);
      } finally {
        replay.release(true);
      }
    });

    // port: submission-job-transition.service:887
    // port: submission-job-transition.service:1129
    it('lets exactly one of a racing worker settle and recovery settle apply, never both', async () => {
      const rounds = 20;
      const T = new Date('2026-01-01T00:00:00.000Z');
      const afterLease = new Date(T.getTime() + EMAIL.leaseMs + 1);

      for (let i = 0; i < rounds; i++) {
        await insertJob(driver.db, newJob(), T);
      }

      const claimed = await claimDue(driver.db, {
        kinds: [EMAIL],
        limit: rounds,
        trigger: 'sweep',
        leaseToken: uuidv7(),
        now: T,
      });
      const session = async () => drizzle({ client: await driver.pool.connect() });
      const [workerDb, recoveryDb] = await Promise.all([session(), session()]);

      try {
        for (const job of claimed) {
          const results = await Promise.all([
            settleJob(workerDb, {
              jobId: job.id,
              leaseToken: job.leaseToken,
              transition: { to: 'succeeded', attemptOutcome: 'succeeded' },
              now: afterLease,
            }),
            settleJob(recoveryDb, {
              jobId: job.id,
              leaseToken: job.leaseToken,
              transition: {
                to: 'retrying',
                delayMs: 0,
                code: 'lease_expired',
                message: null,
                codeStreak: 1,
                attemptOutcome: 'lease_expired',
              },
              now: afterLease,
              requireExpiredLease: true,
            }),
          ]);

          expect(results.filter((r) => r === 'applied')).toHaveLength(1);
        }

        const { rows } = await driver.pool.query(
          `SELECT count(*)::int AS open FROM "outbox"."attempt" WHERE finished_at IS NULL`,
        );
        const { rows: jobs } = await driver.pool.query(
          `SELECT count(*)::int AS bad FROM "outbox"."job" WHERE finished_attempts <> 1`,
        );

        expect(rows[0].open).toBe(0);
        expect(jobs[0].bad).toBe(0);
      } finally {
        workerDb.$client.release();
        recoveryDb.$client.release();
      }
    });

    describe('query plans', () => {
      // These tests set their own statistics. An autovacuum during a seeding insert records an empty
      // table, and then every statement here plans a scan of it.
      beforeAll(() => driver.pool.query('ALTER TABLE outbox.job SET (autovacuum_enabled = false)'));
      afterAll(() => driver.pool.query('ALTER TABLE outbox.job RESET (autovacuum_enabled)'));

      beforeEach(async () => {
        await driver.pool.query(`
        INSERT INTO "outbox"."job" (id, kind, dedupe_key, payload, available_at)
        SELECT gen_random_uuid(),
               CASE WHEN g % 2000 = 0 THEN 'rare.kind' ELSE 'email.welcome' END,
               'seed:' || g, '{}',
               now() + CASE WHEN g % 2 = 0 THEN interval '1 hour' ELSE interval '0' END
        FROM generate_series(1, 20000) AS g`);
        await driver.pool.query('ANALYZE "outbox"."job"');
      });

      // Exercise the same set of indexes that users get from the optional migration.
      async function withPerformanceIndexes(check: () => Promise<void>) {
        try {
          for (const statement of OUTBOX_PERFORMANCE_MIGRATION.statements) {
            await driver.pool.query(statement);
          }
          await untilIndexesUsable(driver.db);
          await driver.pool.query('ANALYZE outbox.job');
          await check();
        } finally {
          await driver.pool.query(
            'DROP INDEX IF EXISTS outbox.job_created_idx, outbox.job_recovery_idx, outbox.job_kind_due_idx',
          );
        }
      }

      const planOf = async (
        run: (db: ReturnType<typeof recordingRunner>['runner']) => Promise<unknown>,
      ) => {
        const client = await driver.pool.connect();

        try {
          await client.query('BEGIN');
          const { runner, recorded } = recordingRunner(drizzle({ client }));
          await run(runner);
          await client.query('ROLLBACK');

          const statement = recorded.at(-1)!;
          const { rows } = await client.query(
            `EXPLAIN (FORMAT JSON) ${statement.sql}`,
            statement.params,
          );

          if (process.env['PLAN_OUT']) {
            const text = await client.query(`EXPLAIN ${statement.sql}`, statement.params);
            (await import('node:fs')).appendFileSync(
              process.env['PLAN_OUT'],
              text.rows.map((r) => r['QUERY PLAN']).join('\n') + '\n=====\n',
            );
          }

          return JSON.stringify(rows[0]['QUERY PLAN']);
        } finally {
          client.release();
        }
      };

      const seqScansJob = (plan: string) =>
        /"Node Type":"Seq Scan","Parent Relationship":"[^"]*","Parallel Aware":(true|false),"Async Capable":(true|false),"Relation Name":"job"|"Node Type":"Seq Scan"[^}]*"Relation Name":"job"/.test(
          plan,
        );

      it('claims the common kind through an index, never a sequential scan', async () => {
        const plan = await planOf((db) =>
          claimDue(db, {
            kinds: [EMAIL, RARE],
            limit: 10,
            trigger: 'sweep',
            leaseToken: uuidv7(),
            now: null,
          }),
        );

        expect(seqScansJob(plan)).toBe(false);
        expect(plan).toMatch(/job_claim_due_idx|job_pending_kind_idx|job_retrying_kind_idx/);
      });

      it('uses a time upper bound for an entirely future queue', async () => {
        const plan = await planOf((db) =>
          claimDue(db, {
            kinds: [EMAIL],
            limit: 1,
            trigger: 'sweep',
            leaseToken: uuidv7(),
            now: new Date(0),
          }),
        );
        expect(plan).toMatch(/"Index Cond":"[^"]*kind = [^"]*available_at <=/);
        expect(plan).toMatch(/"Index Cond":"[^"]*kind = [^"]*next_attempt_at <=/);
        expect(seqScansJob(plan)).toBe(false);
      });

      it('claims past a deep backlog of kinds it cannot run without reading it', async () => {
        await driver.pool.query(`
          UPDATE outbox.job SET kind = 'removed', status = 'pending', next_attempt_at = NULL,
            available_at = now() - interval '1 hour'`);
        // The update's own dead index entries would dominate the count.
        await driver.pool.query('VACUUM ANALYZE outbox.job');
        const mine = await insertJob(driver.db, newJob(), null);
        const client = await driver.pool.connect();
        try {
          await client.query('BEGIN');
          const { runner, recorded } = recordingRunner(drizzle({ client }));
          const claim = {
            kinds: [EMAIL, RARE],
            limit: 1,
            trigger: 'sweep' as const,
            leaseToken: uuidv7(),
            now: null,
          };
          expect((await claimDue(runner, claim)).map((job) => job.id)).toEqual([mine.id]);
          await client.query('ROLLBACK');
          const { rows } = await client.query(
            `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${recorded[0]!.sql}`,
            recorded[0]!.params,
          );
          const plan = rows[0]['QUERY PLAN'][0].Plan;
          // The backlog alone fills hundreds of pages.
          expect(plan['Shared Hit Blocks'] + plan['Shared Read Blocks']).toBeLessThan(100);
        } finally {
          client.release(true);
        }
      });

      it('reads a few of the jobs that share one timestamp, not all of them', async () => {
        await driver.pool.query(`
          UPDATE outbox.job SET kind = '${EMAIL.kind}', status = 'pending', next_attempt_at = NULL,
            available_at = date_trunc('hour', now()), created_at = date_trunc('hour', now())`);
        await driver.pool.query('VACUUM ANALYZE outbox.job');
        const client = await driver.pool.connect();
        try {
          await client.query('BEGIN');
          const { runner, recorded } = recordingRunner(drizzle({ client }));
          const kinds = [EMAIL, RARE];
          expect(
            await claimDue(runner, {
              kinds,
              limit: 1,
              trigger: 'sweep',
              leaseToken: uuidv7(),
              now: null,
            }),
          ).toHaveLength(1);
          await client.query('ROLLBACK');
          const { rows } = await client.query(
            `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${recorded[0]!.sql}`,
            recorded[0]!.params,
          );
          const plan = rows[0]['QUERY PLAN'][0].Plan;
          expect(plan['Shared Hit Blocks'] + plan['Shared Read Blocks']).toBeLessThan(150);
        } finally {
          client.release(true);
        }
      });

      it.each(['pending', 'retrying'])(
        'reads a few %s jobs of a burst the statistics have not seen',
        async (status) => {
          const client = await driver.pool.connect();
          try {
            await client.query('ALTER TABLE outbox.job SET (autovacuum_enabled = false)');
            await client.query(`
              UPDATE outbox.job SET kind = '${EMAIL.kind}', status = 'succeeded',
                next_attempt_at = NULL, finished_at = now()`);
            await client.query('VACUUM ANALYZE outbox.job');
            await client.query(
              `UPDATE outbox.job SET status = $1, finished_at = NULL,
                 available_at = now() - random() * interval '1 day',
                 next_attempt_at = CASE WHEN $1 = 'retrying' THEN now() - random() * interval '1 day' END`,
              [status],
            );
            await client.query('BEGIN');
            const { runner, recorded } = recordingRunner(drizzle({ client }));
            const claimed = await claimDue(runner, {
              kinds: [EMAIL, RARE],
              limit: 1,
              trigger: 'sweep',
              leaseToken: uuidv7(),
              now: null,
            });
            expect(claimed).toHaveLength(1);
            await client.query('ROLLBACK');
            const { rows } = await client.query(
              `EXPLAIN (ANALYZE, FORMAT JSON) ${recorded[0]!.sql}`,
              recorded[0]!.params,
            );
            type Node = { 'Actual Rows': number; 'Actual Loops': number; Plans?: Node[] };
            const most = (node: Node): number =>
              Math.max(node['Actual Rows'] * node['Actual Loops'], ...(node.Plans ?? []).map(most));
            expect(most(rows[0]['QUERY PLAN'][0].Plan)).toBeLessThan(100);
          } finally {
            await client.query('ROLLBACK');
            await client.query('ALTER TABLE outbox.job RESET (autovacuum_enabled)');
            client.release();
          }
        },
      );

      it('still claims when other claimers hold every job in its window', async () => {
        await driver.pool.query(`
          UPDATE outbox.job SET kind = '${EMAIL.kind}', status = 'pending', next_attempt_at = NULL,
            available_at = now() - random() * interval '1 day'`);
        const client = await driver.pool.connect();
        try {
          const { rows } = await client.query(
            `SELECT id FROM outbox.job WHERE kind = $1 AND status = 'pending' AND available_at <= now()
             ORDER BY available_at, created_at, id LIMIT 41`,
            [EMAIL.kind],
          );
          const ids = rows.map((row) => row.id);
          await client.query('BEGIN');
          await client.query('SELECT 1 FROM outbox.job WHERE id = ANY($1) FOR UPDATE', [
            ids.slice(0, 40),
          ]);
          const claimed = await claimDue(driver.db, {
            kinds: [EMAIL],
            limit: 1,
            trigger: 'sweep',
            leaseToken: uuidv7(),
            now: null,
          });
          expect(claimed.map((job) => job.id)).toEqual([ids[40]]);
        } finally {
          await client.query('ROLLBACK');
          client.release();
        }
      });

      it.each([null, 'tenant-a'])(
        'uses both index keys on a duplicate lookup for %s',
        async (tenantKey) => {
          const job = newJob({ tenantKey });
          await insertJob(driver.db, job, null);
          const plan = await planOf((db) => insertJob(db, { ...job, id: uuidv7() }, null));
          expect(plan).toContain('job_tenant_dedupe_key_unique');
          expect(plan).toMatch(/"Index Cond":"[^"]*COALESCE\(tenant_key[^"]*dedupe_key/);
        },
      );

      it('uses the optional index without changing the newest jobs or their cursor', async () => {
        const page = { order: 'desc', limit: 50 } as const;
        const baseline = await listJobs(driver.db, page);
        await withPerformanceIndexes(async () => {
          const plan = await planOf((db) => listJobs(db, page));
          expect(plan).toContain('job_created_idx');
          expect(seqScansJob(plan)).toBe(false);
          expect(await listJobs(driver.db, page)).toEqual(baseline);
        });
      });

      it('uses expiry order until a recovery hook rotates the head of a large backlog', async () => {
        await driver.pool.query(`
          UPDATE outbox.job SET status = 'processing', lease_token = gen_random_uuid(),
            leased_until = now() - interval '1 hour' + substring(dedupe_key from 6)::int * interval '1 ms',
            updated_at = now() - interval '2 hours'`);
        await driver.pool.query('ANALYZE outbox.job');
        const request = { limit: 50, now: null, rotate: true };
        const normal = await planOf((db) => listExpiredLeases(db, request));
        expect(normal).toContain('job_lease_expiry_idx');
        expect(normal).not.toContain('"Node Type":"Sort"');

        const [first] = await listExpiredLeases(driver.db, request);
        await markRecoveryAttempt(driver.db, first!, null);
        const baseline = await listExpiredLeases(driver.db, request);
        expect(baseline).toHaveLength(50);
        expect(baseline.map((lease) => lease.id)).not.toContain(first!.id);
        await withPerformanceIndexes(async () => {
          const rotated = await planOf((db) => listExpiredLeases(db, request));
          expect(rotated).toContain('job_recovery_idx');
          expect(rotated).not.toContain('"Node Type":"Sort"');
          expect(await listExpiredLeases(driver.db, request)).toEqual(baseline);
        });
      });

      it('bounds a single kind by time and preserves global due order for multiple kinds', async () => {
        await driver.pool
          .query(`UPDATE outbox.job SET kind = 'other', available_at = now() - interval '1 hour'
          WHERE available_at <= now()`);
        const mail = await insertJob(driver.db, newJob(), null);
        await withPerformanceIndexes(async () => {
          const claim = {
            kinds: [EMAIL],
            limit: 1,
            trigger: 'sweep' as const,
            leaseToken: uuidv7(),
            now: null,
          };
          const plan = await planOf((db) => claimDue(db, claim));
          expect(plan).toContain('job_pending_kind_idx');
          expect(plan).toMatch(/"Index Cond":"[^"]*kind = [^"]*available_at <=/);
          const mixed = await claimDue(driver.db, {
            ...claim,
            kinds: [EMAIL, { ...EMAIL, kind: 'other' }],
          });
          expect(mixed[0]?.kind).toBe('other');
          expect((await claimDue(driver.db, claim))[0]?.id).toBe(mail.id);
          expect(await claimDue(driver.db, claim)).toEqual([]);
        });
      });

      describe('tenant fairness index', () => {
        const kinds = ['a', 'b', 'c'].map((kind) => ({ ...EMAIL, kind }));

        beforeEach(async () => {
          await driver.pool.query('TRUNCATE outbox.job CASCADE');
          for (const statement of OUTBOX_FAIRNESS_MIGRATION.statements) {
            await driver.pool.query(statement);
          }
        });

        afterEach(() => driver.pool.query('DROP INDEX IF EXISTS outbox.job_fair_due_idx'));

        const seed = (count: number, tenant: string, availableAt: string) =>
          driver.pool.query(`
            INSERT INTO outbox.job (id, kind, dedupe_key, payload, tenant_key, available_at)
            SELECT gen_random_uuid(), (ARRAY['a', 'b', 'c'])[1 + g % 3], gen_random_uuid()::text, '{}',
                   ${tenant}, ${availableAt} FROM generate_series(1, ${count}) AS g`);

        const buffersOf = async (
          run: (db: ReturnType<typeof recordingRunner>['runner']) => Promise<unknown>,
        ) => {
          const client = await driver.pool.connect();

          try {
            await client.query('BEGIN');
            const { runner, recorded } = recordingRunner(drizzle({ client }));
            const result = await run(runner);
            await client.query('ROLLBACK');
            await client.query('BEGIN');
            const statement = recorded.at(-1)!;
            const { rows } = await client.query(
              `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${statement.sql}`,
              statement.params,
            );
            await client.query('ROLLBACK');
            const root = rows[0]['QUERY PLAN'][0].Plan;

            return {
              result,
              buffers: root['Shared Hit Blocks'] + root['Shared Read Blocks'],
              plan: JSON.stringify(root),
            };
          } finally {
            client.release();
          }
        };

        const fair = (db: SqlRunner, cursor: string) =>
          claimFair(db, {
            kinds,
            cursor,
            maxTenants: 32,
            trigger: 'sweep',
            leaseToken: uuidv7(),
            now: null,
          });

        // Few tenants is the shape that misleads the planner: it expects any probe to hit at once.
        // A scan of the backlog reads thousands of pages, whatever index or join it goes through.
        it.each(['never analyzed', 'analyzed while idle', 'analyzed'])(
          'claims beside a 60k backlog without reading it, on a table %s',
          async (statistics) => {
            if (statistics === 'analyzed while idle') {
              await driver.pool.query('ANALYZE outbox.job');
            }
            await seed(30_000, `'m-whale'`, `now() - interval '1 hour' + g * interval '1 ms'`);
            await seed(30_000, `'n-future'`, `now() + interval '1 day'`);
            await seed(3, `'z-small'`, 'now()');
            if (statistics === 'analyzed') {
              await driver.pool.query('VACUUM ANALYZE outbox.job');
            }

            for (const [cursor, tenantKey] of [
              ['m-whale', 'z-small'], // past the future-only tenant
              ['z-small', 'm-whale'], // wrapping around, into the backlog
            ] as const) {
              const { result, buffers } = await buffersOf((db) => fair(db, cursor));
              expect(result).toMatchObject({ result: 'claimed', job: { tenantKey } });
              expect(buffers).toBeLessThan(200);
            }
          },
        );

        // The dedupe index also starts with the tenant key, and once read a whole tenant's history.
        it('matches no other index, so a misestimate has nothing worse to pick', async () => {
          await seed(3_000, `'t' || (g % 100)`, 'now()');
          await driver.pool.query('DROP INDEX outbox.job_fair_due_idx');
          const { plan } = await buffersOf(async (db) => {
            await db.execute(sql`SET LOCAL enable_seqscan = off`);
            await fair(db, 't5');
          });

          expect(plan).not.toMatch(/"Index Cond":"[^"]*tenant_key/);
        });

        it('takes a tenant’s next job when a peer holds its oldest', async () => {
          await seed(1, `'a'`, `now() - interval '2 minutes'`);
          await seed(1, `'a'`, `now() - interval '1 minute'`);
          const peer = await driver.pool.connect();

          try {
            await peer.query('BEGIN');
            const { rows } = await peer.query(
              'SELECT id FROM outbox.job ORDER BY available_at LIMIT 1 FOR UPDATE',
            );
            const claim = await fair(driver.db, '');
            expect(claim).toMatchObject({ result: 'claimed', cursor: 'a' });
            expect(claim).not.toMatchObject({ job: { id: rows[0].id } });
          } finally {
            await peer.query('ROLLBACK');
            peer.release();
          }
        });

        it('does not count as ready while an older transaction hides it from the planner', async () => {
          const ready = async () =>
            (await readFairStart(driver.db, { kinds: ['a'], now: null })).indexReady;
          await seed(1, `'a'`, 'now()'); // alone on its page, so the update below stays there
          await driver.pool.query('DROP INDEX outbox.job_fair_due_idx');
          const older = await driver.pool.connect();

          try {
            await older.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
            await older.query('SELECT pg_current_xact_id()');
            // Leaves row versions behind that the new index can't show to the older transaction.
            await driver.pool.query('UPDATE outbox.job SET nudge_attempts = nudge_attempts + 1');
            await driver.pool.query(OUTBOX_FAIRNESS_MIGRATION.statements[0]!);
            expect(await ready()).toBe(false);
          } finally {
            await older.query('ROLLBACK');
            older.release();
          }

          await untilIndexesUsable(driver.db);
          expect(await ready()).toBe(true);
        });

        it('is never used by an ordinary statement, even with stale statistics', async () => {
          await driver.pool.query('ANALYZE outbox.job');
          await seed(30_000, `'t' || (g % 100)`, `now() + interval '1 day'`);
          const job = await insertJob(driver.db, newJob({ kind: 'a' }), null);
          const claim = { kinds: [kinds[0]!], leaseToken: uuidv7(), now: null };
          const statements: ((db: SqlRunner) => Promise<unknown>)[] = [
            (db) => claimByIds(db, { ...claim, ids: [job.id] }),
            (db) => claimDue(db, { ...claim, limit: 1, trigger: 'sweep' }),
            (db) => claimDue(db, { ...claim, limit: 1, trigger: 'sweep', tenantKey: 't1' }),
            (db) => hasDueJobs(db, claim),
            (db) => listDueJobIds(db, { kinds: ['a'], limit: 10, now: null, nudgeCooldownMs: 0 }),
            (db) => listJobs(db, { tenantKey: 't1', limit: 10 }),
          ];

          for (const run of statements) {
            const { plan } = await buffersOf(run);
            expect(plan).not.toContain('job_fair_due_idx');
          }
        });

        it('shares claims equally between equal tenants, with no job claimed twice', async () => {
          for (const tenant of ['a', 'b', 'c']) await seed(200, `'${tenant}'`, 'now()');
          const claimed: { id: string; tenant: string | null }[] = [];

          await Promise.all(
            Array.from({ length: 6 }, async () => {
              let cursor: string | null = null;
              while (claimed.length < 300) {
                const claim = await claimFair(driver.db, {
                  kinds,
                  cursor,
                  maxTenants: 32,
                  trigger: 'sweep',
                  leaseToken: uuidv7(),
                  now: null,
                });
                cursor = claim.cursor;
                if (claim.result === 'claimed') {
                  claimed.push({ id: claim.job.id, tenant: claim.job.tenantKey });
                }
              }
            }),
          );

          expect(new Set(claimed.map(({ id }) => id)).size).toBe(claimed.length);
          for (const tenant of ['a', 'b', 'c']) {
            const share = claimed.filter((job) => job.tenant === tenant).length;
            // Six workers: each can be one turn ahead or behind.
            expect(Math.abs(share - claimed.length / 3)).toBeLessThanOrEqual(6);
          }
        });

        it('reports a tenant whose jobs peers hold as locked, then moves past it', async () => {
          await seed(1, `'a'`, `now() - interval '1 minute'`);
          await seed(1, `'b'`, `now() - interval '1 minute'`);
          const peer = await driver.pool.connect();

          try {
            await peer.query('BEGIN');
            await peer.query(`SELECT id FROM outbox.job WHERE tenant_key = 'a' FOR UPDATE`);
            const first = await fair(driver.db, 'b');
            expect(first).toEqual({ result: 'locked', cursor: 'a' });
            expect(await fair(driver.db, first.cursor!)).toMatchObject({
              result: 'claimed',
              cursor: 'b',
            });
          } finally {
            await peer.query('ROLLBACK');
            peer.release();
          }
        });
      });

      it('claims a rare kind through the kind-filtered partial index', async () => {
        const plan = await planOf((db) =>
          claimDue(db, {
            kinds: [RARE],
            limit: 10,
            trigger: 'sweep',
            leaseToken: uuidv7(),
            now: null,
          }),
        );

        expect(seqScansJob(plan)).toBe(false);
        expect(plan).toMatch(/job_pending_kind_idx|job_retrying_kind_idx/);
      });

      // port: job-outbox-claim-indexes.schema.db:62
      it('lists a rare status through the inspection index, never a sequential scan', async () => {
        await driver.pool.query(`
          UPDATE "outbox"."job" SET status = 'dead', terminal_reason = 'failed', finished_at = now()
          WHERE dedupe_key IN ('seed:1', 'seed:3', 'seed:5')`);
        await driver.pool.query('ANALYZE "outbox"."job"');

        const plan = await planOf((db) => listJobs(db, { status: 'dead', limit: 50 }));

        expect(seqScansJob(plan)).toBe(false);
        expect(plan).toContain('job_status_created_idx');
      });

      it('claims by id through the primary key', async () => {
        const plan = await planOf((db) =>
          claimByIds(db, { ids: [uuidv7()], kinds: [EMAIL], leaseToken: uuidv7(), now: null }),
        );

        expect(seqScansJob(plan)).toBe(false);
        expect(plan).toContain('job_pkey');
      });
    });
  },
);
