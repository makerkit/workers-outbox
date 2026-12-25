import { sql } from 'drizzle-orm';
import { getTableConfig, type PgTable } from 'drizzle-orm/pg-core';

import { MIN_SERVER_VERSION_NUM } from '../sql/migrations';
import { queryRows, readOutboxCatalog, type OutboxCatalog, type SqlRunner } from './catalog';
import { outboxAttempt, outboxJob } from './schema';

export type SchemaDrift =
  | { type: 'missing_table'; table: string }
  | { type: 'missing_column'; table: string; column: string }
  | { type: 'column_mismatch'; table: string; column: string; expected: string; actual: string }
  | { type: 'missing_constraint'; table: string; name: string }
  | { type: 'missing_index'; table: string; name: string }
  /** Left INVALID by an interrupted concurrent build: drop it and rebuild. */
  | { type: 'invalid_index'; table: string; name: string }
  /** Same name, wrong columns or condition: drop it and rebuild. Only checked for `fairness`. */
  | { type: 'index_mismatch'; table: string; name: string; expected: string; actual: string }
  | { type: 'unsupported_version'; minimum: number; actual: number };

export interface VerifyOutboxSchemaOptions {
  /**
   * Set it if you use `createOutbox({ fairness })`: also requires the `OUTBOX_FAIRNESS_MIGRATION`
   * index, with its exact definition. Default `false`: a missing one isn't reported.
   */
  fairness?: boolean;
}

const OUTBOX_TABLES = [outboxJob, outboxAttempt];

// As Postgres prints it. `IF NOT EXISTS` skips any index with this name, so the name proves nothing.
const FAIRNESS_INDEXES: Readonly<Record<string, string>> = {
  job_fair_due_idx: `btree (kind, COALESCE(tenant_key, ''::text) COLLATE "C", COALESCE(next_attempt_at, available_at), created_at, id) WHERE ((lease_token IS NULL) AND (finished_at IS NULL))`,
};

/**
 * Empty = matches. Compares columns and names, not index/CHECK bodies (except the `fairness` index);
 * extra objects aren't drift.
 */
export async function verifyOutboxSchema(
  db: SqlRunner,
  options: VerifyOutboxSchemaOptions = {},
): Promise<SchemaDrift[]> {
  const [version] = await queryRows<{ server_version_num: string | number }>(
    db,
    sql`SELECT current_setting('server_version_num') AS server_version_num, now() AS read_at`,
  );
  const actual = Number(version?.server_version_num);
  const drift: SchemaDrift[] =
    actual < MIN_SERVER_VERSION_NUM
      ? [{ type: 'unsupported_version', minimum: MIN_SERVER_VERSION_NUM, actual }]
      : [];
  const catalog = await readOutboxCatalog(db);

  return [
    ...drift,
    ...OUTBOX_TABLES.flatMap((table) =>
      diffTable(table, catalog, options.fairness && table === outboxJob ? FAIRNESS_INDEXES : {}),
    ),
  ];
}

function diffTable(
  table: PgTable,
  catalog: OutboxCatalog,
  optionalIndexes: Readonly<Record<string, string>>,
): SchemaDrift[] {
  const config = getTableConfig(table);
  const tableName = config.name;
  const liveColumns = catalog.columns.filter((column) => column.table === tableName);

  if (liveColumns.length === 0) {
    return [{ type: 'missing_table', table: tableName }];
  }

  const drift: SchemaDrift[] = [];

  for (const column of config.columns) {
    const live = liveColumns.find((candidate) => candidate.column === column.name);

    if (!live) {
      drift.push({ type: 'missing_column', table: tableName, column: column.name });
      continue;
    }

    const expected = describeColumn(column.getSQLType(), column.notNull);
    const actual = describeColumn(live.type, live.notNull);

    if (expected !== actual) {
      drift.push({
        type: 'column_mismatch',
        table: tableName,
        column: column.name,
        expected,
        actual,
      });
    }
  }

  const liveConstraints = new Set(
    catalog.constraints.filter((c) => c.table === tableName).map((c) => c.name),
  );

  for (const name of expectedConstraintNames(table)) {
    if (!liveConstraints.has(name)) {
      drift.push({ type: 'missing_constraint', table: tableName, name });
    }
  }

  const liveIndexes = new Map(
    catalog.indexes.filter((i) => i.table === tableName).map((i) => [i.name, i]),
  );

  const expectedIndexes = config.indexes.flatMap((index) => index.config.name ?? []);

  for (const name of [...expectedIndexes, ...Object.keys(optionalIndexes)]) {
    const live = liveIndexes.get(name);

    if (!live) {
      drift.push({ type: 'missing_index', table: tableName, name });
    } else if (!live.valid) {
      // pg_indexes lists it, but the planner never uses it: claims silently degrade.
      drift.push({ type: 'invalid_index', table: tableName, name });
    } else if (optionalIndexes[name] !== undefined) {
      const expected = optionalIndexes[name];
      const actual = describeIndex(live.definition);

      if (actual !== expected) {
        drift.push({ type: 'index_mismatch', table: tableName, name, expected, actual });
      }
    }
  }

  return drift;
}

function expectedConstraintNames(table: PgTable) {
  const config = getTableConfig(table);

  const columnPrimaryKey = config.columns.some((column) => column.primary)
    ? [`${config.name}_pkey`]
    : [];

  return [
    ...columnPrimaryKey,
    ...config.primaryKeys.map((pk) => pk.getName()),
    ...config.uniqueConstraints.flatMap((u) => u.getName() ?? []),
    ...config.foreignKeys.map((fk) => fk.getName()),
    ...config.checks.map((c) => c.name),
  ];
}

/** Method, columns and condition. Storage options such as `fillfactor` don't change what it can do. */
function describeIndex(definition: string) {
  return definition.replace(/^.*? USING /, '').replace(/ WITH \([^)]*\)/, '');
}

function describeColumn(type: string, notNull: boolean) {
  const normalized = type.replace(/\s+\(/g, '(').toLowerCase();

  return `${normalized}${notNull ? ' not null' : ''}`;
}
