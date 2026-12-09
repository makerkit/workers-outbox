import { sql } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import { Pool } from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import { queryRows, type SqlRunner } from '../drizzle/catalog';
import { isGuardedPgClient } from '../pg/guard-client';
import {
  pgSuiteDrivers,
  pgUrls,
  testDrivers,
  type TestDriver,
  type PgDriver,
} from '../test-support/drivers';
import { boundedRead } from './bounded';
import { countJobs } from './index';

const timeoutOf = async (db: SqlRunner) =>
  (await queryRows<{ t: string }>(db, sql`SELECT current_setting('statement_timeout') AS t`))[0]?.t;

describe.each(testDrivers())('bounded inspection reads on $name', ({ create }) => {
  let driver: TestDriver;

  beforeAll(async () => {
    driver = await create();
  });

  afterAll(() => driver.close());

  it('applies the bound inside the read only', async () => {
    const seen = await boundedRead(driver.db, { statementTimeoutMs: 1_234 }, timeoutOf);

    expect(seen).toBe('1234ms');
    expect(await timeoutOf(driver.db)).toBe('0');
  });

  it("restores the caller's setting when called inside the caller's transaction", async () => {
    const after = await driver.db.transaction(async (tx) => {
      await tx.execute(sql`SELECT set_config('statement_timeout', '7000', true)`);
      await boundedRead(tx, { statementTimeoutMs: 50 }, timeoutOf);

      return timeoutOf(tx);
    });

    expect(after).toBe('7s');
  });

  it('keeps the public signature: the bound rides in the input', async () => {
    expect(await countJobs(driver.db, { status: 'pending', statementTimeoutMs: 5_000 })).toBe(0);
  });

  it('rejects an out-of-range bound', async () => {
    await expect(boundedRead(driver.db, { statementTimeoutMs: -1 }, timeoutOf)).rejects.toThrow(
      /statementTimeoutMs/,
    );
  });
});

describe.skipIf(pgUrls().length === 0).each(pgSuiteDrivers())(
  'bounded inspection reads on $name',
  ({ create }) => {
    let driver: PgDriver;

    beforeAll(async () => {
      driver = await create();
    });

    afterAll(() => driver.close());

    it('cancels a read that runs past the bound (57014)', async () => {
      const pool = new Pool({ ...driver.pool.options, max: 1, connectionTimeoutMillis: 500 });
      const db = drizzle({ client: pool });

      try {
        const pid = (await pool.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]!
          .pid;

        await expect(
          boundedRead(db, { statementTimeoutMs: 100 }, (tx) =>
            queryRows(tx, sql`SELECT pg_sleep(5)`),
          ),
        ).rejects.toMatchObject({ cause: { code: '57014' } });

        const next = (
          await pool.query<{ pid: number; timeout: string }>(
            "SELECT pg_backend_pid() AS pid, current_setting('statement_timeout') AS timeout",
          )
        ).rows[0]!;
        expect(next).toEqual({ pid, timeout: '0' });
      } finally {
        await pool.end();
      }
    });

    it('discards a checkout after a client read timeout', async () => {
      const pool = new Pool({
        ...driver.pool.options,
        max: 1,
        connectionTimeoutMillis: 500,
        query_timeout: 100,
      });
      const db = drizzle({ client: pool });

      try {
        const pid = (await pool.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]!
          .pid;

        await expect(
          boundedRead(db, { statementTimeoutMs: 5_000 }, (tx) =>
            queryRows(tx, sql`SELECT pg_sleep(5)`),
          ),
        ).rejects.toMatchObject({ cause: { message: 'Query read timeout' } });

        const next = (await pool.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]!;
        expect(next.pid).not.toBe(pid);
      } finally {
        await pool.end();
      }
    });

    it('guards the savepoint on the outer checkout and preserves outer ownership', async () => {
      const db = drizzle({ client: driver.pool });
      await db.transaction(async (outer) => {
        const clientOf = (tx: SqlRunner) =>
          (tx as unknown as { _: { session: { client: object } } })._.session.client;
        const outerClient = clientOf(outer);
        await boundedRead(outer, {}, async (inner) => {
          expect(isGuardedPgClient(clientOf(inner))).toBe(true);
          expect(clientOf(outer)).toBe(outerClient);
          await timeoutOf(inner);
        });
        expect(await timeoutOf(outer)).toBe('0');
      });
    });

    it('keeps a bound savepoint decorator and restores its borrowed session', async () => {
      const db = drizzle({ client: driver.pool });
      await db.transaction(async (outer) => {
        const getClient = (tx: SqlRunner) =>
          (tx as unknown as { _: { session: { client: object } } })._.session.client;
        const client = getClient(outer);
        const original = outer.transaction.bind(outer);
        let calls = 0;
        outer.transaction = (work) => {
          calls++;
          return original(work);
        };
        await boundedRead(outer, {}, async (inner) => {
          expect(isGuardedPgClient(getClient(inner))).toBe(true);
          await timeoutOf(inner);
        });
        expect(calls).toBe(1);
        expect(getClient(outer)).toBe(client);
        expect(await timeoutOf(outer)).toBe('0');
      });
    });

    it('reuses a healthy checkout after a successful bounded read', async () => {
      const pool = new Pool({ ...driver.pool.options, max: 1, connectionTimeoutMillis: 500 });
      const db = drizzle({ client: pool });

      try {
        const pid = await boundedRead(db, { statementTimeoutMs: 5_000 }, async (tx) => {
          const [row] = await queryRows<{ pid: number }>(tx, sql`SELECT pg_backend_pid() AS pid`);

          return Number(row!.pid);
        });
        const next = (await pool.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]!;

        expect(next.pid).toBe(pid);
      } finally {
        await pool.end();
      }
    });
  },
);
