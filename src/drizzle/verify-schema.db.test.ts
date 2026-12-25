import { sql } from 'drizzle-orm';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { OUTBOX_FAIRNESS_MIGRATION, OUTBOX_MIGRATIONS, OUTBOX_PERFORMANCE_MIGRATION } from '../sql';
import {
  createOutboxTestDatabase,
  type OutboxTestDatabase,
} from '../testing/create-outbox-test-database';
import { readOutboxCatalog } from './catalog';
import { verifyOutboxSchema } from './verify-schema';

describe('verifyOutboxSchema', () => {
  // A fresh database per test: these tests mutate the schema.
  let testDb: OutboxTestDatabase;

  beforeEach(async () => {
    testDb = await createOutboxTestDatabase();
  });

  afterEach(() => testDb.close());

  it('reports no drift on a database built from the shipped migrations', async () => {
    expect(await verifyOutboxSchema(testDb.db)).toEqual([]);
  });

  it('keeps performance indexes opt-in and supports partially indexed databases and reruns', async () => {
    expect(OUTBOX_MIGRATIONS.map(({ id }) => id)).toEqual(['0001_init']);
    const initial = await readOutboxCatalog(testDb.db);
    const optional = ['job_created_idx', 'job_recovery_idx', 'job_kind_due_idx'];
    expect(initial.indexes.filter(({ name }) => optional.includes(name))).toEqual([]);
    await testDb.client.exec(
      `INSERT INTO outbox.job(id,kind,dedupe_key,payload) VALUES (gen_random_uuid(),'existing','old','{}')`,
    );
    await testDb.client.exec('CREATE INDEX job_created_idx ON outbox.job (created_at, id)');
    for (let pass = 0; pass < 2; pass++) {
      for (const statement of OUTBOX_PERFORMANCE_MIGRATION.statements) {
        await testDb.client.exec(statement);
      }
    }
    expect(await verifyOutboxSchema(testDb.db)).toEqual([]);
    const { indexes } = await readOutboxCatalog(testDb.db);
    expect(indexes).toHaveLength(initial.indexes.length + optional.length);
    expect(indexes.find((index) => index.name === 'job_created_idx')?.definition).toContain(
      'btree (created_at, id)',
    );
    expect(indexes.find((index) => index.name === 'job_kind_due_idx')?.definition).toContain(
      'btree (kind, COALESCE(next_attempt_at, available_at), created_at, id)',
    );
    expect(indexes.find((index) => index.name === 'job_recovery_idx')?.definition).toContain(
      'btree (GREATEST(leased_until, updated_at), leased_until, id)',
    );
    expect((await testDb.client.query('SELECT dedupe_key FROM outbox.job')).rows).toEqual([
      { dedupe_key: 'old' },
    ]);
  });

  describe('tenant fairness index', () => {
    const migrate = async () => {
      for (const statement of OUTBOX_FAIRNESS_MIGRATION.statements) {
        await testDb.client.exec(statement);
      }
    };

    it('is required only when asked for', async () => {
      expect(await verifyOutboxSchema(testDb.db)).toEqual([]);
      expect(await verifyOutboxSchema(testDb.db, { fairness: false })).toEqual([]);
      expect(await verifyOutboxSchema(testDb.db, { fairness: true })).toEqual([
        { type: 'missing_index', table: 'job', name: 'job_fair_due_idx' },
      ]);
    });

    it('applies on its own after 0001_init, reruns safely and keeps its load-bearing shape', async () => {
      await migrate();
      await migrate();

      expect(await verifyOutboxSchema(testDb.db)).toEqual([]);
      expect(await verifyOutboxSchema(testDb.db, { fairness: true })).toEqual([]);

      const { indexes } = await readOutboxCatalog(testDb.db);
      expect(
        indexes
          .find((index) => index.name === 'job_fair_due_idx')
          ?.definition.replace(/^.* USING /, ''),
      ).toBe(
        `btree (kind, COALESCE(tenant_key, ''::text) COLLATE "C", COALESCE(next_attempt_at, available_at), created_at, id) WHERE ((lease_token IS NULL) AND (finished_at IS NULL))`,
      );
    });

    it('keeps its migration id, which installations record as applied', () => {
      expect(OUTBOX_FAIRNESS_MIGRATION.id).toBe('0003_tenant_fairness');
    });

    it.each([
      ['other columns', 'CREATE INDEX job_fair_due_idx ON outbox.job (kind)'],
      [
        'the raw tenant key',
        `CREATE INDEX job_fair_due_idx ON outbox.job (kind, tenant_key, COALESCE(next_attempt_at, available_at), created_at, id) WHERE lease_token IS NULL AND finished_at IS NULL`,
      ],
      [
        'another condition',
        `CREATE INDEX job_fair_due_idx ON outbox.job (kind, (COALESCE(tenant_key, '') COLLATE "C"), COALESCE(next_attempt_at, available_at), created_at, id) WHERE status = 'pending'`,
      ],
    ])('reports an existing index with %s, which the migration skips by name', async (_, ddl) => {
      await testDb.client.exec(ddl);
      await migrate();

      expect(await verifyOutboxSchema(testDb.db, { fairness: true })).toEqual([
        expect.objectContaining({ type: 'index_mismatch', table: 'job', name: 'job_fair_due_idx' }),
      ]);
      expect(await verifyOutboxSchema(testDb.db)).toEqual([]);
    });

    it('accepts storage options, which do not change what the index can do', async () => {
      await testDb.client.exec(
        OUTBOX_FAIRNESS_MIGRATION.statements[0]!.replace(
          ' WHERE ',
          ' WITH (fillfactor = 70) WHERE ',
        ),
      );

      expect(await verifyOutboxSchema(testDb.db, { fairness: true })).toEqual([]);
    });

    it('reports an INVALID build, which the planner would never use', async () => {
      await migrate();
      await testDb.db.execute(
        sql`UPDATE pg_index SET indisvalid = false WHERE indexrelid = '"outbox"."job_fair_due_idx"'::regclass`,
      );

      expect(await verifyOutboxSchema(testDb.db, { fairness: true })).toEqual([
        { type: 'invalid_index', table: 'job', name: 'job_fair_due_idx' },
      ]);
    });

    it('reports it alongside ordinary drift, and a missing table only once', async () => {
      await testDb.db.execute(sql`DROP INDEX "outbox"."job_claim_due_idx"`);
      expect(await verifyOutboxSchema(testDb.db, { fairness: true })).toEqual([
        { type: 'missing_index', table: 'job', name: 'job_claim_due_idx' },
        { type: 'missing_index', table: 'job', name: 'job_fair_due_idx' },
      ]);

      await testDb.db.execute(sql`DROP SCHEMA "outbox" CASCADE`);
      expect(await verifyOutboxSchema(testDb.db, { fairness: true })).toEqual([
        { type: 'missing_table', table: 'job' },
        { type: 'missing_table', table: 'attempt' },
      ]);
    });
  });

  // port: job-outbox-claim-indexes.schema.db:73
  it('reports a dropped claim index, which would silently degrade every claim', async () => {
    await testDb.db.execute(sql`DROP INDEX "outbox"."job_claim_due_idx"`);

    expect(await verifyOutboxSchema(testDb.db)).toEqual([
      { type: 'missing_index', table: 'job', name: 'job_claim_due_idx' },
    ]);
  });

  it('reports a dropped CHECK constraint', async () => {
    await testDb.db.execute(
      sql`ALTER TABLE "outbox"."job" DROP CONSTRAINT "job_retrying_requires_next_attempt_at"`,
    );

    expect(await verifyOutboxSchema(testDb.db)).toEqual([
      { type: 'missing_constraint', table: 'job', name: 'job_retrying_requires_next_attempt_at' },
    ]);
  });

  it('reports missing and changed columns', async () => {
    await testDb.db.execute(sql`ALTER TABLE "outbox"."attempt" DROP COLUMN "duration_ms"`);
    await testDb.db.execute(sql`ALTER TABLE "outbox"."job" ALTER COLUMN "kind" DROP NOT NULL`);

    expect(await verifyOutboxSchema(testDb.db)).toEqual([
      {
        type: 'column_mismatch',
        table: 'job',
        column: 'kind',
        expected: 'text not null',
        actual: 'text',
      },
      { type: 'missing_column', table: 'attempt', column: 'duration_ms' },
    ]);
  });

  it('reports missing tables when the schema was never migrated', async () => {
    await testDb.db.execute(sql`DROP SCHEMA "outbox" CASCADE`);

    expect(await verifyOutboxSchema(testDb.db)).toEqual([
      { type: 'missing_table', table: 'job' },
      { type: 'missing_table', table: 'attempt' },
    ]);
  });

  // port: job-outbox-claim-indexes.schema.db:44
  // port: job-outbox-claim-indexes.schema.db:54
  // port: job-outbox-claim-indexes.schema.db:73
  // port: job-outbox-claim-indexes.schema.db:118
  it('ships the claim, kind and tenant indexes in their load-bearing shapes', async () => {
    const { indexes } = await readOutboxCatalog(testDb.db);
    const definition = (name: string) =>
      indexes.find((i) => i.name === name)?.definition.replace(/^.* USING /, '');

    expect(definition('job_claim_due_idx')).toBe(
      "btree (COALESCE(next_attempt_at, available_at), created_at, id) WHERE (status = ANY (ARRAY['pending'::text, 'retrying'::text]))",
    );
    expect(definition('job_pending_kind_idx')).toBe(
      "btree (kind, available_at, created_at) WHERE (status = 'pending'::text)",
    );
    expect(definition('job_retrying_kind_idx')).toBe(
      "btree (kind, next_attempt_at, created_at) WHERE (status = 'retrying'::text)",
    );
    expect(definition('job_tenant_key_idx')).toBe(
      'btree (tenant_key) WHERE (tenant_key IS NOT NULL)',
    );
    expect(definition('job_status_created_idx')).toBe('btree (status, created_at, id)');
    expect(definition('job_created_idx')).toBeUndefined();
  });

  it.each(['job_pending_kind_idx', 'job_retrying_kind_idx', 'job_status_created_idx'])(
    'reports a dropped %s',
    async (name) => {
      await testDb.db.execute(sql.raw(`DROP INDEX "outbox"."${name}"`));

      expect(await verifyOutboxSchema(testDb.db)).toEqual([
        { type: 'missing_index', table: 'job', name },
      ]);
    },
  );

  it('reports an index an interrupted concurrent build left INVALID', async () => {
    // What a failed CREATE INDEX CONCURRENTLY leaves: listed by pg_indexes, unused by the planner.
    await testDb.db.execute(
      sql`UPDATE pg_index SET indisvalid = false WHERE indexrelid = '"outbox"."job_claim_due_idx"'::regclass`,
    );

    expect(await verifyOutboxSchema(testDb.db)).toEqual([
      { type: 'invalid_index', table: 'job', name: 'job_claim_due_idx' },
    ]);
  });
});
