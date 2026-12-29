import { sql, type SQL } from 'drizzle-orm';

import type { KindBacklog } from '../core/backlog';
import type { ClaimableKind } from '../core/registry';
import type { AttemptOutcome, AttemptTrigger, JobStatus } from '../core/status';
import type { Transition } from '../core/transition';

import { persistableReason } from '../core/outcome';
import { TERMINAL_STATUSES } from '../core/status';
import { isUuid } from '../core/uuid';
import { queryRows, type SqlRunner } from '../drizzle/catalog';

// Every statement is one autocommit-safe statement (Hyperdrive shares a session per connection),
// runs on the DB clock (`now` null -> now()), and embeds now() so Hyperdrive never caches it.
// Lists bind as one typed array literal: Drizzle's tuple expansion breaks `= ANY(...)`.

export interface ClaimedJob {
  id: string;
  kind: string;
  payload: unknown;
  tenantKey: string | null;
  correlationId: string | null;
  metadata: Record<string, unknown>;
  leaseToken: string;
  attemptNo: number;
  spentAttempts: number;
  codeStreak: number;
  lastErrorCode: string | null;
  /** Always set by the store; optional only for hand-built values. */
  stickyCode?: string | null;
}

export type ClaimByIdResult =
  | { id: string; result: 'claimed'; job: ClaimedJob }
  | { id: string; result: 'newer_version'; gateRemainingMs: number }
  | {
      id: string;
      result:
        | 'not_found'
        | 'unregistered_kind'
        | 'over_budget'
        | 'terminal'
        | 'leased'
        | 'not_due'
        | 'locked';
    };

export interface NewJob {
  id: string;
  kind: string;
  dedupeKey: string;
  payload: unknown;
  tenantKey: string | null;
  correlationId: string | null;
  metadata: Record<string, unknown>;
  delayMs: number;
  /** The enqueuing deploy's version (epoch ms); `null`/absent = not gated. */
  minVersionMs?: number | null;
}

/**
 * A worker's own deploy version: it skips jobs a newer deploy enqueued (their payload may
 * be a shape it can't read) until `gateMs` after enqueue, so a rollback never strands them.
 */
export interface VersionGate {
  mineMs: number;
  gateMs: number;
}

const versionClause = (alias: SQL, gate: VersionGate | undefined) =>
  gate === undefined
    ? sql``
    : sql` AND (${alias}.min_version_ms IS NULL OR ${alias}.min_version_ms <= ${gate.mineMs} OR ${alias}.created_at <= (SELECT t FROM clock) - ${ms(gate.gateMs)})`;

export interface KindFilter extends ClaimableKind {
  /** The kind's lease fits the remaining time budget. */
  readonly fits: boolean;
}

/** A claim whose lease ran out: recovery settles it without reading the payload. */
export type ExpiredLease = Omit<ClaimedJob, 'payload' | 'metadata'>;

/** `undefined` = every tenant, `null` = untenanted only; out-of-scope jobs read as `not_found`. */
export type TenantScope = string | null | undefined;

export const DEFAULT_SUCCEEDED_RETENTION_MS = 7 * 86_400_000;
export const DEFAULT_TERMINAL_RETENTION_MS = 90 * 86_400_000;

const MAX_MESSAGE_LENGTH = 2_000;

const MAX_NUDGE_ERROR_LENGTH = 500;

const isTerminal = (status: JobStatus) =>
  (TERMINAL_STATUSES as readonly JobStatus[]).includes(status);

const dbNow = (now: Date | null) =>
  sql`COALESCE(${now?.toISOString() ?? null}::timestamptz, now())`;

const ms = (value: number) => sql`(${Math.round(value)}::bigint * interval '1 millisecond')`;

// timestamp(3) rounds to the nearest millisecond. A fast consumer can arrive before a
// rounded-up immediate job, while a rounded-down delay would make a job eligible early.
const floorMs = (time: SQL) => sql`date_trunc('milliseconds', ${time})`;

function dueAt(time: SQL, delayMs: number) {
  if (delayMs === 0) return floorMs(time);

  // PostgreSQL timestamps have microsecond precision. Round up, preserving exact milliseconds.
  const start = floorMs(sql`${time} + interval '999 microseconds'`);
  return sql`${start} + ${ms(Math.ceil(delayMs))}`;
}

const jsonb = (value: unknown) => sql`${JSON.stringify(value)}::jsonb`;

const arrayLiteral = (values: readonly string[]) =>
  `{${values.map((value) => `"${value.replaceAll('\\', '\\\\').replaceAll('"', '\\"')}"`).join(',')}}`;

const textArray = (values: readonly string[]) => sql`${arrayLiteral(values)}::text[]`;

// Equality lets PostgreSQL use the remaining keys of a kind-leading index for ordering.
// Multiple kinds still compete globally by due time, regardless of their registration order.
const dueKinds = (kinds: readonly string[]) =>
  kinds.length === 1 ? sql`j.kind = ${kinds[0]}` : sql`j.kind = ANY(${textArray(kinds)})`;

const uuidArray = (values: readonly string[]) => sql`${arrayLiteral(values)}::uuid[]`;

// UTF-8 encoders replace unpaired surrogates with U+FFFD. Reject the lossy
// conversion on reads and writes so two distinct identities cannot alias.
function identity<T extends string | null>(field: string, value: T): T {
  if (
    value !== null &&
    (typeof value !== 'string' || value.includes('\0') || /[\ud800-\udfff]/u.test(value))
  ) {
    throw new Error(`outbox: ${field} must be well-formed Unicode without NUL`);
  }
  return value;
}

const tenantClause = (column: SQL, tenantKey: TenantScope) => {
  if (tenantKey === undefined) {
    return sql``;
  }

  return tenantKey === null
    ? sql` AND ${column} IS NULL`
    : sql` AND ${column} = ${identity('tenantKey', tenantKey)}`;
};

/** float8 epoch ms: every driver returns it as a number. */
const epochMs = (column: SQL) => sql`(EXTRACT(EPOCH FROM ${column}) * 1000)::float8`;

const toDate = (value: number | null) => (value === null ? null : new Date(value));

const kindsTable = (kinds: readonly KindFilter[]) =>
  sql`jsonb_to_recordset(${jsonb(kinds.map((k) => ({ kind: k.kind, lease_ms: k.leaseMs, fits: k.fits })))}) AS k(kind text, lease_ms bigint, fits boolean)`;

// The expression bounds job_claim_due_idx even when the whole queue is in the future.
// Keep the status branches for the per-kind indexes. Pending jobs clear next_attempt_at.
const isDue = (alias: SQL) =>
  sql`(COALESCE(${alias}.next_attempt_at, ${alias}.available_at) <= (SELECT t FROM clock)
       AND ((${alias}.status = 'pending' AND ${alias}.available_at <= (SELECT t FROM clock))
         OR (${alias}.status = 'retrying' AND ${alias}.next_attempt_at <= (SELECT t FROM clock))))`;

// Match both keys of the expression index. Keep the null-safe comparison for legacy empty tenants.
const dedupeMatch = (dedupeKey: string, tenantKey: string | null) =>
  sql`COALESCE(tenant_key, '') = COALESCE(${identity('tenantKey', tenantKey)}::text, '')
      AND dedupe_key = ${identity('dedupeKey', dedupeKey)} AND tenant_key IS NOT DISTINCT FROM ${tenantKey}`;

// Cleanup or erasure can delete the conflicting row between the insert and the re-read. The key is
// then free: insert again. Bounded, so a pathological delete loop can't hold the transaction.
const MAX_INSERT_ROUNDS = 3;

const dedupeHolderVanished = (dedupeKey: string) =>
  new Error(`insertJob: dedupe key ${JSON.stringify(dedupeKey)} conflicted but no row holds it`);

// A dedupe-race loser inserts nothing; the follow-up SELECT (fresh READ COMMITTED snapshot) sees
// the winner. Under REPEATABLE READ+ Postgres raises 40001 for the caller's retry instead.
export async function insertJob(
  tx: SqlRunner,
  job:
    | NewJob
    | (Omit<NewJob, 'payload' | 'metadata'> & {
        wire: { payload: string; metadata: string };
      }),
  now: Date | null,
) {
  identity('dedupeKey', job.dedupeKey);
  identity('tenantKey', job.tenantKey);
  identity('correlationId', job.correlationId);
  const wire =
    'wire' in job
      ? job.wire
      : { payload: JSON.stringify(job.payload), metadata: JSON.stringify(job.metadata) };
  // now() can predate this enqueue by the entire business transaction.
  const enqueuedAt = now === null ? sql`statement_timestamp()` : dbNow(now);
  const createdAt = floorMs(enqueuedAt);

  for (let round = 0; round < MAX_INSERT_ROUNDS; round++) {
    const inserted = await queryRows<{ id: string; kind: string; tenant_key: string | null }>(
      tx,
      sql`INSERT INTO "outbox"."job" (id, kind, dedupe_key, payload, tenant_key, correlation_id, metadata, min_version_ms, available_at, created_at, updated_at)
        VALUES (${job.id}, ${job.kind}, ${job.dedupeKey}, ${wire.payload}::jsonb, ${job.tenantKey}, ${job.correlationId},
                ${wire.metadata}::jsonb, ${job.minVersionMs ?? null}::bigint, ${dueAt(enqueuedAt, job.delayMs)}, ${createdAt}, ${createdAt})
        ON CONFLICT ((COALESCE(tenant_key, '')), dedupe_key) DO NOTHING
        RETURNING id, kind, tenant_key, now() AS read_at`,
    );

    const created = inserted[0];

    if (created) {
      return { id: created.id, kind: created.kind, tenantKey: created.tenant_key, created: true };
    }

    const existing = await queryRows<{
      id: string;
      kind: string;
      tenant_key: string | null;
      read_at: unknown;
    }>(
      tx,
      sql`SELECT id, kind, tenant_key, now() AS read_at FROM "outbox"."job" WHERE ${dedupeMatch(job.dedupeKey, job.tenantKey)}`,
    );

    const row = existing[0];

    if (row) {
      return { id: row.id, kind: row.kind, tenantKey: row.tenant_key, created: false };
    }
  }

  throw dedupeHolderVanished(job.dedupeKey);
}

export interface WireJob {
  id: string;
  dedupeKey: string;
  tenantKey: string | null;
  correlationId: string | null;
  delayMs: number;
  wire: { payload: string; metadata: string };
}

export interface InsertedJob {
  id: string;
  kind: string;
  created: boolean;
}

// One statement's share of a bulk insert: bounds its lock time, its parameter and server memory.
const MAX_INSERT_ROWS = 500;
const MAX_INSERT_CHARS = 1_000_000;

/** `insertJob` for many jobs of one kind, in few statements. Results are in the order given. */
export async function insertJobs(
  tx: SqlRunner,
  input: { kind: string; minVersionMs: number | null; jobs: readonly WireJob[]; now: Date | null },
): Promise<InsertedJob[]> {
  const results: InsertedJob[] = [];

  for (const job of input.jobs) {
    identity('dedupeKey', job.dedupeKey);
    identity('tenantKey', job.tenantKey);
    identity('correlationId', job.correlationId);
  }

  // Two bulk inserts wait on each other's uncommitted keys: one order for all can't deadlock.
  // The sort is stable, so the first of two equal keys in one call is the one created.
  const order = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
  const sorted = input.jobs
    .map((job, position) => ({ job, position }))
    .sort(
      (a, b) =>
        order(a.job.tenantKey ?? '', b.job.tenantKey ?? '') ||
        order(a.job.dedupeKey, b.job.dedupeKey),
    );

  for (let start = 0; start < sorted.length;) {
    let end = start;
    let chars = 0;

    while (end < sorted.length && end - start < MAX_INSERT_ROWS) {
      const { wire } = sorted[end]!.job;
      chars += wire.payload.length + wire.metadata.length;
      if (end > start && chars > MAX_INSERT_CHARS) break;
      end++;
    }

    let missing = sorted.slice(start, end);
    start = end;

    for (let round = 0; missing.length > 0; round++) {
      if (round === MAX_INSERT_ROUNDS) throw dedupeHolderVanished(missing[0]!.job.dedupeKey);

      const landed = await insertChunk(tx, input, missing);
      missing = missing.filter(({ position }) => {
        const row = landed.get(position);
        if (row) results[position] = row;

        return !row;
      });
    }
  }

  return results;
}

async function insertChunk(
  tx: SqlRunner,
  input: { kind: string; minVersionMs: number | null; now: Date | null },
  chunk: readonly { job: WireJob; position: number }[],
) {
  // JSON documents travel as text: jsonb_to_recordset would turn a JSON `null` into SQL NULL.
  const requested = sql`jsonb_to_recordset(${jsonb(
    chunk.map(({ job, position }, ord) => ({
      ord,
      position,
      id: job.id,
      dedupe_key: job.dedupeKey,
      tenant_key: job.tenantKey,
      correlation_id: job.correlationId,
      payload: job.wire.payload,
      metadata: job.wire.metadata,
      delay_ms: Math.ceil(job.delayMs),
    })),
  )}) AS r(ord int, position int, id uuid, dedupe_key text, tenant_key text, correlation_id text, payload text, metadata text, delay_ms bigint)`;
  const enqueuedAt = input.now === null ? sql`statement_timestamp()` : dbNow(input.now);
  const createdAt = floorMs(enqueuedAt);

  const inserted = await queryRows<{ id: string }>(
    tx,
    sql`INSERT INTO "outbox"."job" (id, kind, dedupe_key, payload, tenant_key, correlation_id, metadata, min_version_ms, available_at, created_at, updated_at)
        SELECT r.id, ${input.kind}, r.dedupe_key, r.payload::jsonb, r.tenant_key, r.correlation_id, r.metadata::jsonb, ${input.minVersionMs}::bigint,
               CASE WHEN r.delay_ms = 0 THEN ${createdAt}
                    ELSE ${floorMs(sql`${enqueuedAt} + interval '999 microseconds'`)} + r.delay_ms * interval '1 millisecond' END,
               ${createdAt}, ${createdAt}
        FROM ${requested}
        ORDER BY r.ord
        ON CONFLICT ((COALESCE(tenant_key, '')), dedupe_key) DO NOTHING
        RETURNING id::text AS id, now() AS read_at`,
  );
  const createdIds = new Set(inserted.map((row) => row.id));
  const landed = new Map<number, InsertedJob>();

  for (const { job, position } of chunk) {
    // PostgreSQL returns lowercase hex whatever `generateId` minted.
    const id = job.id.toLowerCase();
    if (createdIds.has(id)) landed.set(position, { id, kind: input.kind, created: true });
  }

  if (landed.size === chunk.length) return landed;

  const existing = await queryRows<{ position: number; id: string; kind: string }>(
    tx,
    sql`SELECT r.position, j.id::text AS id, j.kind, now() AS read_at
        FROM ${requested}
        CROSS JOIN LATERAL (
          SELECT id, kind FROM "outbox"."job"
          WHERE COALESCE(tenant_key, '') = COALESCE(r.tenant_key, '') AND dedupe_key = r.dedupe_key
            AND tenant_key IS NOT DISTINCT FROM r.tenant_key
        ) j`,
  );

  for (const row of existing) {
    if (!landed.has(row.position)) {
      landed.set(row.position, { id: row.id, kind: row.kind, created: false });
    }
  }

  return landed;
}

interface ClaimDueInput {
  kinds: readonly KindFilter[];
  limit: number;
  trigger: Exclude<AttemptTrigger, 'nudge'>;
  leaseToken: string;
  now: Date | null;
  tenantKey?: TenantScope;
  version?: VersionGate;
}

/**
 * The oldest `limit` due jobs of every kind in `kinds` (a relation with a `kind` column), as `c`.
 * Each kind reads its own index range, so due jobs of kinds this outbox can't run (another app's, a
 * removed one's) are never scanned. The order stops at the index's last key: also sorting by id
 * would read every job that shares a timestamp, and a bulk insert gives hundreds the same one.
 * Needs a `clock` CTE.
 */
const dueByKind = (kinds: SQL, limit: number, eligible: SQL) =>
  sql`${kinds} CROSS JOIN LATERAL (
        (SELECT j.id, j.available_at AS due_at, j.created_at FROM "outbox"."job" j
         WHERE j.kind = k.kind AND j.status = 'pending' AND j.available_at <= (SELECT t FROM clock)${eligible}
         ORDER BY j.available_at, j.created_at LIMIT ${limit})
        UNION ALL
        (SELECT j.id, j.next_attempt_at AS due_at, j.created_at FROM "outbox"."job" j
         WHERE j.kind = k.kind AND j.status = 'retrying' AND j.next_attempt_at <= (SELECT t FROM clock)${eligible}
         ORDER BY j.next_attempt_at, j.created_at LIMIT ${limit})
      ) c`;

const kindNames = (kinds: readonly string[]) => sql`unnest(${textArray(kinds)}) AS k(kind)`;

// Spare candidates per claim, for the ones concurrent claimers hold. Past it, a claim that finds
// every candidate taken falls back to the unwindowed scan.
const CLAIM_WINDOW = 16;

/** Oldest due job first, across kinds. */
export async function claimDue(db: SqlRunner, input: ClaimDueInput) {
  const claimable = input.kinds.filter((k) => k.fits);

  // An empty filter never widens to a global drain.
  if (claimable.length === 0 || input.limit < 1) {
    return [];
  }

  const window = input.limit + CLAIM_WINDOW;
  const eligible = sql`${tenantClause(sql`j.tenant_key`, input.tenantKey)}${versionClause(sql`j`, input.version)}`;
  // `picked` looks each candidate up by id alone, in order, and stops at `limit`. OFFSET 0 keeps the
  // status and due checks outside: with them inside, and statistics from before a burst, PostgreSQL
  // expects a nearly empty due index and reads all of it. Outside, they also see the locked row
  // version, which another claimer may have settled since. An ORDER BY here would lock every
  // candidate before the first one is taken.
  // The LEFT JOIN keeps one row when nothing was claimed, to tell "none due" from "all taken".
  const rows = await queryRows<Partial<ClaimedRow> & { candidates: number }>(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t),
        k AS (SELECT * FROM ${kindsTable(claimable)}),
        candidates AS MATERIALIZED (
          SELECT c.id, c.due_at, c.created_at FROM ${dueByKind(sql`k`, window, eligible)}
          ORDER BY c.due_at, c.created_at, c.id
          LIMIT ${window}
        ),
        picked AS (
          SELECT locked.id FROM candidates c CROSS JOIN LATERAL (
            SELECT j.id, j.status, COALESCE(j.next_attempt_at, j.available_at) AS due_at
            FROM "outbox"."job" j WHERE j.id = c.id
            OFFSET 0
            FOR UPDATE SKIP LOCKED
          ) locked
          WHERE locked.status IN ('pending', 'retrying') AND locked.due_at <= (SELECT t FROM clock)
          LIMIT ${input.limit}
        ),
        ${claimAndOpenAttempt(input.leaseToken, input.trigger)}
        SELECT seen.candidates, claimed.*
        FROM (SELECT count(*)::int AS candidates FROM candidates) seen LEFT JOIN claimed ON true`,
  );
  const claimed = rows.filter((row): row is ClaimedRow & { candidates: number } => row.id != null);

  if (claimed.length > 0 || !rows.some((row) => row.candidates > 0)) {
    return claimed.map(toClaimedJob);
  }

  return claimDueUnwindowed(db, input, claimable);
}

async function claimDueUnwindowed(
  db: SqlRunner,
  input: ClaimDueInput,
  claimable: readonly KindFilter[],
) {
  const rows = await queryRows<ClaimedRow>(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t),
        k AS (SELECT * FROM ${kindsTable(claimable)}),
        picked AS (
          SELECT j.id FROM "outbox"."job" j
          WHERE ${dueKinds(claimable.map((k) => k.kind))} AND ${isDue(sql`j`)}${tenantClause(sql`j.tenant_key`, input.tenantKey)}${versionClause(sql`j`, input.version)}
          ORDER BY COALESCE(j.next_attempt_at, j.available_at), j.created_at, j.id
          LIMIT ${input.limit}
          FOR UPDATE SKIP LOCKED
        ),
        ${claimAndOpenAttempt(input.leaseToken, input.trigger)}
        SELECT * FROM claimed`,
  );

  return rows.map(toClaimedJob);
}

// Spelled exactly as job_fair_due_idx has them: no other index matches these conditions, so a
// misestimate can't send the planner through a tenant's backlog (see 0003_tenant_fairness).
const fairTenant = sql`COALESCE(j.tenant_key, '') COLLATE "C"`;
const fairDue = sql`COALESCE(j.next_attempt_at, j.available_at)`;
// Pending or retrying.
const isWaiting = sql`j.lease_token IS NULL AND j.finished_at IS NULL`;

const FAIR_HEADS = 16;

export type FairClaimResult =
  | { result: 'claimed'; job: ClaimedJob; cursor: string }
  /**
   * `locked`: peers hold the oldest jobs of the tenant in `cursor`. `advanced`: `maxTenants` had
   * nothing due, so resume after `cursor`. `dry`: no tenant has a due job this worker may claim.
   */
  | { result: 'locked' | 'advanced' | 'dry'; cursor: string | null };

/**
 * Claims the oldest due job of the next tenant after `cursor`, in key order and wrapping around.
 * Untenanted jobs take turns as one tenant, `''`. A null cursor starts at the first tenant.
 * Requires job_fair_due_idx: without it the result is the same, but each claim scans the backlog.
 */
export async function claimFair(
  db: SqlRunner,
  input: {
    kinds: readonly KindFilter[];
    cursor: string | null;
    /** Tenants to look at before giving up with `advanced`. */
    maxTenants: number;
    trigger: AttemptTrigger;
    leaseToken: string;
    now: Date | null;
    version?: VersionGate;
  },
): Promise<FairClaimResult> {
  const claimable = input.kinds.filter((k) => k.fits);

  if (claimable.length === 0) {
    return { result: 'dry', cursor: input.cursor };
  }

  const cursor = sql`${input.cursor}::text COLLATE "C"`;
  const nextTenant = (after: SQL) => sql`(
              SELECT min(p.tenant) FROM k CROSS JOIN LATERAL (
                SELECT ${fairTenant} AS tenant FROM "outbox"."job" j
                WHERE j.kind = k.kind AND ${isWaiting}${after}
                ORDER BY ${fairTenant} LIMIT 1
              ) p
            )`;
  // The version gate filters here, or an old worker would keep stopping at a tenant it can't serve.
  const dueJobs = (tenant: SQL, limit: number) => sql`
                SELECT j.id, ${fairDue} AS due_at, j.created_at FROM "outbox"."job" j
                WHERE j.kind = k.kind AND ${isWaiting} AND ${fairTenant} = ${tenant}
                  AND ${fairDue} <= (SELECT t FROM clock)${versionClause(sql`j`, input.version)}
                ORDER BY ${fairDue}, j.created_at, j.id LIMIT ${sql.raw(String(limit))}`;

  const rows = await queryRows<
    ClaimedRow & { result: FairClaimResult['result']; cursor: string | null }
  >(
    db,
    sql`WITH RECURSIVE clock AS (SELECT ${dbNow(input.now)} AS t),
        -- The limit only tells the planner the row count: its default of 100 can trigger JIT.
        k AS (SELECT * FROM ${kindsTable(claimable)} LIMIT ${sql.raw(String(claimable.length))}),
        walk (tenant, due, visited, wrapped) AS (
          SELECT ${cursor}, false, 0, false
          UNION ALL
          SELECT s.tenant,
                 EXISTS (SELECT 1 FROM k CROSS JOIN LATERAL (${dueJobs(sql`s.tenant`, 1)}) d),
                 w.visited + 1, w.wrapped OR s.wraps
          FROM walk w
          CROSS JOIN LATERAL (
            SELECT COALESCE(a.tenant, CASE WHEN NOT w.wrapped THEN ${nextTenant(sql``)} END) AS tenant,
                   a.tenant IS NULL AS wraps
            FROM (SELECT ${nextTenant(sql` AND ${fairTenant} > w.tenant`)} AS tenant) a
            OFFSET 0 -- a fence: without it the planner repeats both lookups at every use of s
          ) s
          WHERE NOT w.due AND w.visited < ${input.maxTenants}::int AND s.tenant IS NOT NULL
            -- Back at the start. With a null cursor there is no start: go on until the keys run out.
            AND NOT COALESCE(w.wrapped AND w.tenant >= ${cursor}, false)
        ),
        stop AS MATERIALIZED (SELECT * FROM walk ORDER BY visited DESC LIMIT 1),
        -- Several candidates, so workers on the same tenant don't all wait on one row.
        heads AS MATERIALIZED (
          SELECT h.* FROM stop CROSS JOIN k CROSS JOIN LATERAL (${dueJobs(sql`stop.tenant`, FAIR_HEADS)}) h
          WHERE stop.due
          ORDER BY h.due_at, h.created_at, h.id LIMIT ${sql.raw(String(FAIR_HEADS))}
        ),
        picked AS (
          -- LATERAL locks one candidate at a time, in order, each through the primary key.
          SELECT l.id FROM (SELECT * FROM heads ORDER BY due_at, created_at, id) h CROSS JOIN LATERAL (
            SELECT j.id FROM "outbox"."job" j
            -- Rechecked after the lock. CASE hides it from index matching: only the primary key fits.
            WHERE j.id = h.id
              AND CASE WHEN ${isWaiting} AND ${fairDue} <= (SELECT t FROM clock) THEN true ELSE false END
            FOR UPDATE SKIP LOCKED
          ) l
          LIMIT 1
        ),
        ${claimAndOpenAttempt(input.leaseToken, input.trigger)}
        SELECT stop.tenant AS cursor,
          CASE
            WHEN c.id IS NOT NULL THEN 'claimed'
            WHEN stop.due THEN 'locked'
            WHEN stop.visited >= ${input.maxTenants}::int THEN 'advanced'
            ELSE 'dry'
          END AS result,
          c.*
        FROM stop LEFT JOIN claimed c ON true`,
  );
  const row = firstRow(rows, 'claimFair');

  if (row.result === 'claimed') {
    return { result: 'claimed', job: toClaimedJob(row), cursor: row.tenant_key ?? '' };
  }

  return { result: row.result, cursor: row.result === 'dry' ? input.cursor : row.cursor };
}

// Enough to find this lane's latest job past a busy neighbour's, without reading its history.
const FAIR_START_SCAN = 200;

/**
 * Where a worker with no cursor joins the rotation: after the tenant most recently claimed, or else
 * finished. `indexReady` is false while the planner can't use job_fair_due_idx: missing, INVALID or too new.
 */
export async function readFairStart(
  db: SqlRunner,
  input: { kinds: readonly string[]; now: Date | null },
): Promise<{ indexReady: boolean; cursor: string | null }> {
  const kinds = textArray(input.kinds);
  const scan = sql.raw(String(FAIR_START_SCAN));
  const terminal = sql.raw(TERMINAL_STATUSES.map((status) => `'${status}'`).join(', '));
  const rows = await queryRows<{ index_ready: boolean; cursor: string | null }>(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t)
        SELECT EXISTS (
          SELECT 1 FROM pg_index i
          WHERE i.indexrelid = to_regclass('"outbox"."job_fair_due_idx"') AND i.indisvalid
            -- A plain build can stay hidden from the planner until older transactions end.
            AND (NOT i.indcheckxmin OR age(i.xmin) > age(pg_snapshot_xmin(pg_current_snapshot())::xid))
        ) AS index_ready,
        COALESCE(
          -- By claim time, not lease end: one long lease would stay the "latest" for minutes.
          (SELECT r.tenant FROM (
             SELECT ${fairTenant} AS tenant, j.kind, j.updated_at FROM "outbox"."job" j
             WHERE j.status = 'processing' AND j.leased_until > (SELECT t FROM clock)
             ORDER BY j.leased_until DESC LIMIT ${scan}
           ) r WHERE r.kind = ANY(${kinds}) ORDER BY r.updated_at DESC LIMIT 1),
          (SELECT r.tenant FROM unnest(ARRAY[${terminal}]) AS s(status) CROSS JOIN LATERAL (
             SELECT ${fairTenant} AS tenant, j.kind, j.finished_at FROM "outbox"."job" j
             WHERE j.status = s.status AND j.status IN (${terminal})
             ORDER BY j.finished_at DESC LIMIT ${scan}
           ) r WHERE r.kind = ANY(${kinds}) ORDER BY r.finished_at DESC LIMIT 1)
        ) AS cursor`,
  );
  const row = firstRow(rows, 'readFairStart');

  return { indexReady: row.index_ready, cursor: row.cursor };
}

/** Never claims a substitute; each id's diagnosis reads the pre-claim snapshot. */
export async function claimByIds(
  db: SqlRunner,
  input: {
    ids: readonly string[];
    kinds: readonly KindFilter[];
    leaseToken: string;
    now: Date | null;
    tenantKey?: TenantScope;
    version?: VersionGate;
  },
): Promise<ClaimByIdResult[]> {
  const ids = [...new Set(input.ids)];
  const valid = ids.filter((id) => isUuid(id));
  const invalid = ids
    .filter((id) => !isUuid(id))
    .map((id) => ({ id, result: 'not_found' as const }));

  if (valid.length === 0 || input.kinds.length === 0) {
    return [...invalid, ...valid.map((id) => ({ id, result: 'not_found' as const }))];
  }

  // Return the time to expiry on the database clock, so redirect backoff can
  // stop at the gate without relying on the worker and database clocks agreeing.
  const gateRemaining = input.version
    ? epochMs(sql`j.created_at + ${ms(input.version.gateMs)} - (SELECT t FROM clock)`)
    : sql`NULL`;
  const rows = await queryRows<
    ClaimedRow & {
      req_id: string;
      gate_remaining_ms: number;
      result: Exclude<ClaimByIdResult['result'], 'claimed'> | 'claimed';
    }
  >(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t),
        k AS (SELECT * FROM ${kindsTable(input.kinds)}),
        req AS (SELECT DISTINCT unnest(${uuidArray(valid)}) AS id),
        picked AS (
          SELECT j.id FROM "outbox"."job" j
          JOIN req ON req.id = j.id
          WHERE j.kind = ANY(${textArray(input.kinds.filter((k) => k.fits).map((k) => k.kind))}) AND ${isDue(sql`j`)}${tenantClause(sql`j.tenant_key`, input.tenantKey)}${versionClause(sql`j`, input.version)}
          FOR UPDATE OF j SKIP LOCKED
        ),
        ${claimAndOpenAttempt(input.leaseToken, 'nudge')}
        SELECT req.id::text AS req_id, ${gateRemaining} AS gate_remaining_ms,
          CASE
            WHEN c.id IS NOT NULL THEN 'claimed'
            WHEN j.id IS NULL THEN 'not_found'
            WHEN NOT EXISTS (SELECT 1 FROM k WHERE k.kind = j.kind) THEN 'unregistered_kind'
            WHEN j.status IN ('succeeded', 'dead', 'cancelled') THEN 'terminal'
            WHEN j.status = 'processing' THEN 'leased'
            WHEN NOT ${isDue(sql`j`)} THEN 'not_due'
            WHEN ${input.version === undefined ? sql`false` : sql`NOT (TRUE${versionClause(sql`j`, input.version)})`} THEN 'newer_version'
            WHEN NOT (SELECT fits FROM k WHERE k.kind = j.kind) THEN 'over_budget'
            ELSE 'locked'
          END AS result,
          c.*
        FROM req
        LEFT JOIN claimed c ON c.id = req.id
        -- LATERAL forces a primary-key probe per id; a plain join may seq-scan the table.
        LEFT JOIN LATERAL (SELECT * FROM "outbox"."job" WHERE id = req.id${tenantClause(sql`tenant_key`, input.tenantKey)}) j ON true`,
  );

  return [
    ...invalid,
    ...rows.map((row): ClaimByIdResult => {
      if (row.result === 'claimed') {
        return { id: row.req_id, result: row.result, job: toClaimedJob(row) };
      }
      if (row.result === 'newer_version') {
        return { id: row.req_id, result: row.result, gateRemainingMs: row.gate_remaining_ms };
      }
      return { id: row.req_id, result: row.result };
    }),
  ];
}

/** The lease token fences stale workers: they get `lease_lost` and write nothing. */
export async function settleJob(
  db: SqlRunner,
  input: {
    jobId: string;
    leaseToken: string;
    transition: Transition;
    now: Date | null;
    requireExpiredLease?: boolean;
  },
) {
  const t = input.transition;
  const failure = 'code' in t ? t : null;
  const code = failure?.code ?? null;
  const message = failure ? truncate(failure.message) : null;
  const codeStreak = failure?.codeStreak ?? 0;
  // Absent = keep the row's episode: only replay ends one.
  const stickyCode = failure?.stickyCode ?? null;
  const reason = t.to === 'dead' || t.to === 'cancelled' ? t.reason : null;
  const nextAttempt =
    t.to === 'retrying' ? dueAt(sql`(SELECT t FROM clock)`, t.delayMs) : sql`NULL`;
  const finishes = t.to !== 'retrying';
  const expiredClause = input.requireExpiredLease
    ? sql` AND leased_until < (SELECT t FROM clock)`
    : sql``;

  const rows = await queryRows<{ applied: number }>(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t),
        settled AS (
          UPDATE "outbox"."job" SET
            status = ${t.to},
            lease_token = NULL,
            leased_until = NULL,
            finished_attempts = finished_attempts + 1,
            spent_attempts = spent_attempts + ${t.attemptOutcome === 'lease_expired' ? 0 : 1},
            next_attempt_at = ${nextAttempt},
            code_streak = ${codeStreak},
            sticky_code = COALESCE(${stickyCode}, sticky_code),
            last_error_code = COALESCE(${code}, last_error_code),
            last_error_message = ${code === null ? sql`last_error_message` : sql`${message}`},
            terminal_reason = ${reason},
            finished_at = ${finishes ? sql`(SELECT t FROM clock)` : sql`NULL`},
            updated_at = (SELECT t FROM clock)
          WHERE id = ${input.jobId} AND lease_token = ${input.leaseToken} AND status = 'processing'${expiredClause}
          RETURNING id, started_attempts
        ),
        closed AS (
          UPDATE "outbox"."attempt" a SET
            finished_at = (SELECT t FROM clock),
            outcome = ${t.attemptOutcome},
            code = ${code},
            message = ${message},
            duration_ms = LEAST(2147483647, GREATEST(0, EXTRACT(EPOCH FROM ((SELECT t FROM clock) - a.started_at)) * 1000))::int
          FROM settled
          WHERE a.job_id = settled.id AND a.attempt_no = settled.started_attempts AND a.lease_token = ${input.leaseToken}
          RETURNING 1
        )
        SELECT (SELECT count(*) FROM settled)::int AS applied`,
  );

  return firstRow(rows, 'settleJob').applied === 1 ? ('applied' as const) : ('lease_lost' as const);
}

/** Lock-free pre-check before a settle hook; `settleJob` stays the authoritative fence. */
export async function isLeaseHeld(
  db: SqlRunner,
  input: { jobId: string; leaseToken: string; now: Date | null; requireExpiredLease?: boolean },
) {
  if (!isUuid(input.jobId) || !isUuid(input.leaseToken)) {
    return false;
  }

  const expiredClause = input.requireExpiredLease
    ? sql` AND leased_until < ${dbNow(input.now)}`
    : sql``;

  const rows = await queryRows<{ held: boolean }>(
    db,
    sql`SELECT EXISTS (
          SELECT 1 FROM "outbox"."job"
          WHERE id = ${input.jobId} AND lease_token = ${input.leaseToken} AND status = 'processing'${expiredClause}
        ) AS held, now() AS read_at`,
  );

  return firstRow(rows, 'isLeaseHeld').held;
}

/**
 * Native bounds for the rest of the current transaction (PostgreSQL 17+), in one round trip:
 * the whole transaction (FATAL 25P04: the session ends), each statement (57014), each lock wait (55P03).
 */
export async function setSettlementTimeouts(
  tx: SqlRunner,
  input: { transactionMs: number; statementMs: number; lockMs: number },
) {
  const toMs = (value: number) => `'${Math.max(1, Math.ceil(value))}ms'`;

  await tx.execute(
    sql.raw(
      `SELECT set_config('transaction_timeout', ${toMs(input.transactionMs)}, true), set_config('statement_timeout', ${toMs(input.statementMs)}, true), set_config('lock_timeout', ${toMs(input.lockMs)}, true), now() AS read_at`,
    ),
  );
}

/**
 * How the attempt opened under this lease ended, if it did: resolves a settle whose
 * connection dropped after the write may have committed.
 */
export async function readAttemptOutcome(
  db: SqlRunner,
  input: { jobId: string; leaseToken: string },
) {
  const rows = await queryRows<{ outcome: AttemptOutcome | null; read_at: unknown }>(
    db,
    sql`SELECT outcome, now() AS read_at FROM "outbox"."attempt"
        WHERE job_id = ${input.jobId} AND lease_token = ${input.leaseToken}`,
  );

  return rows[0]?.outcome ?? null;
}

export async function listExpiredLeases(
  db: SqlRunner,
  input: {
    limit: number;
    now: Date | null;
    kinds?: readonly string[];
    version?: VersionGate;
    skipIds?: readonly string[];
    rotate?: boolean;
  },
) {
  if (input.kinds?.length === 0 || input.limit < 1) {
    return [];
  }

  const kindClause = input.kinds ? sql` AND kind = ANY(${textArray(input.kinds)})` : sql``;
  const skipped = input.skipIds?.length ? sql` AND id <> ALL(${uuidArray(input.skipIds)})` : sql``;
  const page = (order: SQL) =>
    queryRows<{
      id: string;
      kind: string;
      lease_token: string;
      spent_attempts: number;
      code_streak: number;
      last_error_code: string | null;
      sticky_code: string | null;
      tenant_key: string | null;
      correlation_id: string | null;
      started_attempts: number;
      rotated: boolean;
    }>(
      db,
      sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t)
        SELECT id, kind, lease_token, spent_attempts, code_streak, last_error_code, sticky_code,
               tenant_key, correlation_id, started_attempts, updated_at > leased_until AS rotated
        FROM "outbox"."job" j
        WHERE status = 'processing' AND leased_until < (SELECT t FROM clock)${kindClause}${versionClause(sql`j`, input.version)}${skipped}
        ORDER BY ${order}
        LIMIT ${input.limit}
        FOR UPDATE SKIP LOCKED`,
    );

  // Rotation only moves a lease later. If none of the oldest leases moved, no later
  // lease can displace them. Keep that common path on the standard expiry index.
  let rows = await page(sql`leased_until`);
  if (input.rotate && rows.some((row) => row.rotated)) {
    rows = await page(sql`GREATEST(leased_until, updated_at), leased_until, id`);
  }

  return rows.map((row): ExpiredLease => ({
    id: row.id,
    kind: row.kind,
    leaseToken: row.lease_token,
    spentAttempts: row.spent_attempts,
    codeStreak: row.code_streak,
    lastErrorCode: row.last_error_code,
    stickyCode: row.sticky_code,
    tenantKey: row.tenant_key,
    correlationId: row.correlation_id,
    attemptNo: row.started_attempts,
  }));
}

/**
 * Rotate this expired lease behind its peers before entering a recovery hook that might hang.
 * Autocommit independently of settlement. Neither eligibility nor fencing uses updated_at.
 */
export async function markRecoveryAttempt(db: SqlRunner, lease: ExpiredLease, now: Date | null) {
  // Only the hook needs decoded metadata. Fetch one job on the already-required
  // rotation write so neither listing retains a page of expanded JSON objects.
  const rows = await queryRows<{ metadata: Record<string, unknown> }>(
    db,
    sql`
    UPDATE "outbox"."job" SET updated_at = GREATEST(
      GREATEST(updated_at, leased_until) + interval '1 millisecond', ${dbNow(now)})
    WHERE id IN (
      SELECT id FROM "outbox"."job"
      WHERE id = ${lease.id} AND lease_token = ${lease.leaseToken}
        AND leased_until < ${dbNow(now)} AND status = 'processing'
      FOR UPDATE SKIP LOCKED
    ) RETURNING metadata`,
  );
  return rows[0]?.metadata;
}

/** A job mid-attempt is `in_flight`: its worker owns it until it settles. */
export async function cancelJob(
  db: SqlRunner,
  input: {
    /** A dedupe key is unique per tenant, so it needs its tenant (`null` = none). */
    ref: { id: string } | { dedupeKey: string; tenantKey: string | null };
    reason: string;
    now: Date | null;
    tenantKey?: TenantScope;
  },
) {
  if ('id' in input.ref && !isUuid(input.ref.id)) {
    return 'not_found' as const;
  }

  const match =
    'id' in input.ref
      ? sql`id = ${input.ref.id}`
      : dedupeMatch(input.ref.dedupeKey, input.ref.tenantKey);

  const [row] = await updateMatching(db, {
    match,
    tenantKey: input.tenantKey,
    now: input.now,
    ...cancellation(input.reason),
  });

  return row ? cancelResult(row) : ('not_found' as const);
}

/** Dead or cancelled → pending, with a fresh retry budget. */
export async function replayJob(
  db: SqlRunner,
  input: {
    id: string;
    now: Date | null;
    tenantKey?: TenantScope;
    onReplayed?: (jobs: { id: string; kind: string }[]) => Promise<void> | void;
  },
) {
  if (!isUuid(input.id)) {
    return 'not_found' as const;
  }

  const [row] = await updateMatching(db, {
    match: sql`id = ${input.id}`,
    tenantKey: input.tenantKey,
    now: input.now,
    ...REPLAY,
  });

  if (row?.done) await input.onReplayed?.([{ id: row.id, kind: row.kind }]);

  return row ? replayResult(row) : ('not_found' as const);
}

export async function deleteFinishedJobs(
  db: SqlRunner,
  input: {
    succeededRetentionMs: number;
    terminalRetentionMs: number;
    batch: number;
    kinds?: readonly string[];
    now: Date | null;
  },
) {
  const kindClause = input.kinds ? sql` AND kind = ANY(${textArray(input.kinds)})` : sql``;
  const expired = sql`((status = 'succeeded' AND finished_at < (SELECT t FROM clock) - ${ms(input.succeededRetentionMs)})
             OR (status IN ('dead', 'cancelled') AND finished_at < (SELECT t FROM clock) - ${ms(input.terminalRetentionMs)}))${kindClause}`;
  const rows = await queryRows<{ deleted: number }>(
    db,
    // Skip rows held by replay or tenant erasure before counting the batch. Waiting
    // here could take the same locks as erasure in the opposite order.
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t),
        doomed AS (
          SELECT id FROM "outbox"."job"
          WHERE ${expired}
          LIMIT ${input.batch}
          FOR UPDATE SKIP LOCKED
        ),
        deleted AS (DELETE FROM "outbox"."job" WHERE id IN (SELECT id FROM doomed) AND ${expired} RETURNING 1)
        SELECT count(*)::int AS deleted FROM deleted`,
  );

  return firstRow(rows, 'deleteFinishedJobs').deleted;
}

export async function hasDueJobs(
  db: SqlRunner,
  input: {
    kinds: readonly KindFilter[];
    now: Date | null;
    version?: VersionGate;
    /** Ignore jobs nudged more recently than this: their nudge may still be queued. */
    nudgeCooldownMs?: number;
  },
) {
  const claimable = input.kinds.filter((k) => k.fits);

  if (claimable.length === 0) {
    return false;
  }

  const cooldown =
    input.nudgeCooldownMs === undefined ? sql`` : nudgeCooldownClause(input.nudgeCooldownMs);
  const eligible = sql`${cooldown}${versionClause(sql`j`, input.version)}`;
  const rows = await queryRows<{ due: boolean }>(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t)
        SELECT EXISTS (
          SELECT 1 FROM ${dueByKind(kindNames(claimable.map((k) => k.kind)), 1, eligible)}
        ) AS due`,
  );

  return firstRow(rows, 'hasDueJobs').due;
}

const nudgeCooldownClause = (cooldownMs: number) =>
  sql` AND (j.nudge_sent_at IS NULL OR j.nudge_sent_at <= (SELECT t FROM clock) - ${ms(cooldownMs)})`;

/** A drain message is working on these kinds now, or finished an attempt within `windowMs`. */
export async function hasActiveDrain(
  db: SqlRunner,
  input: { kinds: readonly string[]; windowMs: number; now: Date | null },
) {
  if (input.kinds.length === 0) {
    return false;
  }

  const kinds = textArray(input.kinds);
  const rows = await queryRows<{ active: boolean }>(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t)
        SELECT EXISTS (
          SELECT 1 FROM "outbox"."attempt" a
          WHERE a.finished_at > (SELECT t FROM clock) - ${ms(input.windowMs)}
            AND a.trigger = 'drain' AND a.kind = ANY(${kinds})
        ) OR EXISTS (
          SELECT 1 FROM "outbox"."job" j
          JOIN "outbox"."attempt" a ON a.job_id = j.id AND a.attempt_no = j.started_attempts
          WHERE j.status = 'processing' AND j.leased_until > (SELECT t FROM clock)
            AND j.kind = ANY(${kinds}) AND a.trigger = 'drain'
        ) AS active`,
  );

  return firstRow(rows, 'hasActiveDrain').active;
}

export async function listDueJobIds(
  db: SqlRunner,
  input: {
    kinds: readonly string[];
    limit: number;
    now: Date | null;
    // Jobs nudged more recently than this are skipped: their nudge may still be queued.
    nudgeCooldownMs: number;
    tenantKey?: TenantScope;
    version?: VersionGate;
  },
) {
  if (input.kinds.length === 0 || input.limit < 1) {
    return [];
  }

  const eligible = sql`${nudgeCooldownClause(input.nudgeCooldownMs)}${tenantClause(sql`j.tenant_key`, input.tenantKey)}${versionClause(sql`j`, input.version)}`;
  const rows = await queryRows<{ id: string }>(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t)
        SELECT c.id FROM ${dueByKind(kindNames([...new Set(input.kinds)]), input.limit, eligible)}
        ORDER BY c.due_at, c.created_at, c.id
        LIMIT ${input.limit}`,
  );

  return rows.map((row) => row.id);
}

// "Stuck" reuses recovery's predicate so the monitor and `listExpiredLeases` always agree.
export async function countBacklog(
  db: SqlRunner,
  input: { agedMs: number; now: Date | null; kinds?: readonly string[]; tenantKey?: TenantScope },
): Promise<(KindBacklog & { pending: number; retrying: number })[]> {
  if (input.kinds?.length === 0) {
    return [];
  }

  const kindClause = input.kinds ? sql` AND j.kind = ANY(${textArray(input.kinds)})` : sql``;

  const rows = await queryRows<{
    kind: string;
    pending: number;
    retrying: number;
    due: number;
    aged: number;
    scheduled: number;
    processing: number;
    stuck: number;
    oldest_due_age_ms: number | null;
  }>(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t),
        active AS (
          SELECT j.kind, j.status, j.leased_until,
                 CASE j.status WHEN 'pending' THEN j.available_at WHEN 'retrying' THEN j.next_attempt_at END AS due_at
          FROM "outbox"."job" j
          WHERE j.status IN ('pending', 'retrying', 'processing')${kindClause}${tenantClause(sql`j.tenant_key`, input.tenantKey)}
        )
        SELECT kind,
          count(*) FILTER (WHERE status = 'pending')::int AS pending,
          count(*) FILTER (WHERE status = 'retrying')::int AS retrying,
          count(*) FILTER (WHERE due_at <= (SELECT t FROM clock))::int AS due,
          count(*) FILTER (WHERE due_at < (SELECT t FROM clock) - ${ms(input.agedMs)})::int AS aged,
          count(*) FILTER (WHERE due_at > (SELECT t FROM clock))::int AS scheduled,
          count(*) FILTER (WHERE status = 'processing')::int AS processing,
          count(*) FILTER (WHERE status = 'processing' AND leased_until < (SELECT t FROM clock))::int AS stuck,
          (max(EXTRACT(EPOCH FROM ((SELECT t FROM clock) - due_at))) FILTER (WHERE due_at <= (SELECT t FROM clock)) * 1000)::float8 AS oldest_due_age_ms
        FROM active
        GROUP BY kind
        ORDER BY kind`,
  );

  return rows.map((row) => ({
    kind: row.kind,
    pending: row.pending,
    retrying: row.retrying,
    due: row.due,
    aged: row.aged,
    scheduled: row.scheduled,
    processing: row.processing,
    stuck: row.stuck,
    oldestDueAgeMs: row.oldest_due_age_ms === null ? null : Math.round(row.oldest_due_age_ms),
  }));
}

export interface JobSummary {
  id: string;
  kind: string;
  status: JobStatus;
  dedupeKey: string;
  tenantKey: string | null;
  correlationId: string | null;
  metadata: Record<string, unknown>;
  startedAttempts: number;
  finishedAttempts: number;
  spentAttempts: number;
  codeStreak: number;
  stickyCode: string | null;
  lastErrorCode: string | null;
  lastErrorMessage: string | null;
  terminalReason: string | null;
  availableAt: Date;
  nextAttemptAt: Date | null;
  leasedUntil: Date | null;
  createdAt: Date;
  updatedAt: Date;
  finishedAt: Date | null;
  nudgeSentAt: Date | null;
  nudgeAttempts: number;
  lastNudgeError: string | null;
}

export interface JobFilter {
  status?: JobStatus;
  kind?: string;
  tenantKey?: TenantScope;
  dedupeKey?: string;
  terminalReason?: string;
  createdAfter?: Date;
  createdAtOrAfter?: Date;
  createdBefore?: Date;
  finishedAfter?: Date;
  finishedBefore?: Date;
}

const optional = <T>(value: T | undefined, clause: (value: T) => SQL) =>
  value === undefined ? sql`` : clause(value);

const jobFilter = (filter: JobFilter) => sql`TRUE
  ${optional(filter.status, (value) => sql` AND j.status = ${value}`)}
  ${optional(filter.kind, (value) => sql` AND j.kind = ${value}`)}
  ${tenantClause(sql`j.tenant_key`, filter.tenantKey)}
  ${optional(filter.dedupeKey, (value) => sql` AND j.dedupe_key = ${identity('dedupeKey', value)}`)}
  ${optional(filter.terminalReason, (value) => sql` AND j.terminal_reason = ${value}`)}
  ${optional(filter.createdAtOrAfter, (value) => sql` AND j.created_at >= ${value.toISOString()}::timestamptz`)}
  ${optional(filter.createdAfter, (value) => sql` AND j.created_at > ${value.toISOString()}::timestamptz`)}
  ${optional(filter.createdBefore, (value) => sql` AND j.created_at < ${value.toISOString()}::timestamptz`)}
  ${optional(filter.finishedAfter, (value) => sql` AND j.finished_at > ${value.toISOString()}::timestamptz`)}
  ${optional(filter.finishedBefore, (value) => sql` AND j.finished_at < ${value.toISOString()}::timestamptz`)}
`;

const jobSummaryColumns = sql`j.id, j.kind, j.status, j.dedupe_key, j.tenant_key, j.correlation_id, j.metadata,
  j.started_attempts, j.finished_attempts, j.spent_attempts, j.code_streak, j.sticky_code,
  j.last_error_code, j.last_error_message, j.terminal_reason, j.nudge_attempts, j.last_nudge_error,
  ${epochMs(sql`j.available_at`)} AS available_at, ${epochMs(sql`j.next_attempt_at`)} AS next_attempt_at,
  ${epochMs(sql`j.leased_until`)} AS leased_until, ${epochMs(sql`j.created_at`)} AS created_at,
  ${epochMs(sql`j.updated_at`)} AS updated_at, ${epochMs(sql`j.finished_at`)} AS finished_at,
  ${epochMs(sql`j.nudge_sent_at`)} AS nudge_sent_at, now() AS read_at`;

/** Keyset-paginated, oldest first by default. Reuse cursors with the same filters and order. */
export async function listJobs(
  db: SqlRunner,
  input: JobFilter & { limit: number; cursor?: string | null; order?: 'asc' | 'desc' },
  after = parseCursor(input.cursor),
) {
  const { limit } = input;
  const descending = input.order === 'desc';
  const comparison = descending ? sql`<` : sql`>`;
  const direction = descending ? sql`DESC` : sql`ASC`;
  const afterClause = after
    ? sql` AND (j.created_at, j.id) ${comparison} (${after.createdAt}::timestamptz, ${after.id}::uuid)`
    : sql``;

  const rows = await queryRows<JobSummaryRow>(
    db,
    sql`SELECT ${jobSummaryColumns}
        FROM "outbox"."job" j
        WHERE ${jobFilter(input)}${afterClause}
        ORDER BY j.created_at ${direction}, j.id ${direction}
        LIMIT ${limit + 1}`,
  );

  const page = rows.slice(0, limit).map(toJobSummary);
  const last = page.at(-1);

  return {
    jobs: page,
    nextCursor:
      rows.length > page.length && last ? `${last.createdAt.toISOString()}|${last.id}` : null,
  };
}

export async function countJobs(db: SqlRunner, input: JobFilter) {
  const rows = await queryRows<{ count: number }>(
    db,
    sql`SELECT count(*)::int AS count, now() AS read_at FROM "outbox"."job" j WHERE ${jobFilter(input)}`,
  );

  return firstRow(rows, 'countJobs').count;
}

export interface AttemptOutcomeGroup {
  kind: string;
  tenantKey: string | null;
  outcome: AttemptOutcome;
  code: string | null;
  count: number;
}

export async function aggregateAttemptOutcomes(
  db: SqlRunner,
  input: {
    windowMs: number;
    maxRows: number;
    now: Date | null;
    kinds?: readonly string[];
    tenantKey?: TenantScope;
    outcomes?: readonly AttemptOutcome[];
    code?: string;
  },
) {
  const { windowMs, maxRows } = input;
  const filters = sql.join(
    [
      input.kinds ? sql` AND j.kind = ANY(${textArray(input.kinds)})` : sql``,
      tenantClause(sql`j.tenant_key`, input.tenantKey),
      input.outcomes ? sql` AND a.outcome = ANY(${textArray(input.outcomes)})` : sql``,
      input.code === undefined ? sql`` : sql` AND a.code = ${input.code}`,
    ],
    sql``,
  );

  const rows = await queryRows<{ cutoff_ms: number; groups: AttemptOutcomeGroupRow[] }>(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t),
        w AS (SELECT (SELECT t FROM clock) - ${ms(windowMs)} AS cutoff),
        g AS (
          SELECT j.kind, j.tenant_key, a.outcome, a.code, count(*)::int AS count
          FROM "outbox"."attempt" a
          JOIN "outbox"."job" j ON j.id = a.job_id
          WHERE a.finished_at BETWEEN (SELECT cutoff FROM w) AND (SELECT t FROM clock)${filters}
          GROUP BY j.kind, j.tenant_key, a.outcome, a.code
          ORDER BY count DESC, j.kind, j.tenant_key NULLS FIRST, a.outcome, a.code NULLS FIRST
          LIMIT ${maxRows + 1}
        )
        SELECT ${epochMs(sql`(SELECT cutoff FROM w)`)} AS cutoff_ms,
          COALESCE((SELECT json_agg(g ORDER BY g.count DESC, g.kind, g.tenant_key NULLS FIRST, g.outcome, g.code NULLS FIRST) FROM g), '[]'::json) AS groups`,
  );

  const row = firstRow(rows, 'aggregateAttemptOutcomes');

  return {
    cutoff: new Date(row.cutoff_ms),
    groups: row.groups.slice(0, maxRows).map((g): AttemptOutcomeGroup => ({
      kind: g.kind,
      tenantKey: g.tenant_key,
      outcome: g.outcome,
      code: g.code,
      count: g.count,
    })),
    truncated: row.groups.length > maxRows,
  };
}

/** Stamp only waiting, unlocked jobs. A forwarded batch can contain IDs currently being claimed. */
export async function recordNudgeResult(
  db: SqlRunner,
  input: {
    ids: readonly string[];
    error: string | null;
    now: Date | null;
    kinds?: readonly string[];
  },
) {
  const ids = [...new Set(input.ids)].filter((id) => isUuid(id));

  if (ids.length === 0) {
    return 0;
  }

  const stamp =
    input.error === null
      ? sql`nudge_sent_at = (SELECT t FROM clock), last_nudge_error = NULL`
      : sql`last_nudge_error = ${truncate(input.error, MAX_NUDGE_ERROR_LENGTH)}`;
  const kindClause = input.kinds ? sql` AND kind = ANY(${textArray(input.kinds)})` : sql``;

  const rows = await queryRows<{ stamped: number }>(
    db,
    sql`WITH clock AS (SELECT ${dbNow(input.now)} AS t),
        stamped AS (
          UPDATE "outbox"."job" SET nudge_attempts = nudge_attempts + 1, ${stamp}
          WHERE id IN (
            SELECT id FROM "outbox"."job"
            WHERE id = ANY(${uuidArray(ids)}) AND status IN ('pending', 'retrying')${kindClause}
            FOR UPDATE SKIP LOCKED
          )
          RETURNING 1
        )
        SELECT count(*)::int AS stamped FROM stamped`,
  );

  return firstRow(rows, 'recordNudgeResult').stamped;
}

interface AttemptOutcomeGroupRow {
  kind: string;
  tenant_key: string | null;
  outcome: AttemptOutcome;
  code: string | null;
  count: number;
}

interface JobSummaryRow {
  id: string;
  kind: string;
  status: JobStatus;
  dedupe_key: string;
  tenant_key: string | null;
  correlation_id: string | null;
  metadata: Record<string, unknown>;
  started_attempts: number;
  finished_attempts: number;
  spent_attempts: number;
  code_streak: number;
  sticky_code: string | null;
  last_error_code: string | null;
  last_error_message: string | null;
  terminal_reason: string | null;
  nudge_attempts: number;
  last_nudge_error: string | null;
  available_at: number;
  next_attempt_at: number | null;
  leased_until: number | null;
  created_at: number;
  updated_at: number;
  finished_at: number | null;
  nudge_sent_at: number | null;
}

function toJobSummary(row: JobSummaryRow): JobSummary {
  return {
    id: row.id,
    kind: row.kind,
    status: row.status,
    dedupeKey: row.dedupe_key,
    tenantKey: row.tenant_key,
    correlationId: row.correlation_id,
    metadata: row.metadata,
    startedAttempts: row.started_attempts,
    finishedAttempts: row.finished_attempts,
    spentAttempts: row.spent_attempts,
    codeStreak: row.code_streak,
    stickyCode: row.sticky_code,
    lastErrorCode: row.last_error_code,
    lastErrorMessage: row.last_error_message,
    terminalReason: row.terminal_reason,
    availableAt: new Date(row.available_at),
    nextAttemptAt: toDate(row.next_attempt_at),
    leasedUntil: toDate(row.leased_until),
    createdAt: new Date(row.created_at),
    updatedAt: new Date(row.updated_at),
    finishedAt: toDate(row.finished_at),
    nudgeSentAt: toDate(row.nudge_sent_at),
    nudgeAttempts: row.nudge_attempts,
    lastNudgeError: row.last_nudge_error,
  };
}

export function parseCursor(cursor: string | null | undefined) {
  if (cursor == null) return null;
  // toISOString emits either 24 or 27 characters, followed by a separator and UUID.
  if (typeof cursor !== 'string' || cursor.length > 64) throw new Error('listJobs: invalid cursor');
  const separator = cursor.indexOf('|');
  const createdAt = cursor.slice(0, separator);
  const id = cursor.slice(separator + 1);
  const time = Date.parse(createdAt);
  if (
    separator < 0 ||
    !Number.isFinite(time) ||
    new Date(time).toISOString() !== createdAt ||
    !isUuid(id)
  ) {
    throw new Error('listJobs: invalid cursor');
  }
  return { createdAt, id };
}

interface ClaimedRow {
  id: string;
  kind: string;
  payload: unknown;
  tenant_key: string | null;
  correlation_id: string | null;
  metadata: Record<string, unknown>;
  lease_token: string;
  started_attempts: number;
  spent_attempts: number;
  code_streak: number;
  last_error_code: string | null;
  sticky_code: string | null;
}

/** One statement claims and opens the attempt: a claim never exists without its attempt. */
function claimAndOpenAttempt(leaseToken: string, trigger: AttemptTrigger) {
  return sql`claimed AS (
          UPDATE "outbox"."job" j SET
            status = 'processing',
            started_attempts = j.started_attempts + 1,
            next_attempt_at = NULL,
            lease_token = ${leaseToken},
            leased_until = (SELECT t FROM clock) + k.lease_ms * interval '1 millisecond',
            updated_at = (SELECT t FROM clock)
          FROM picked, k
          WHERE j.id = picked.id AND k.kind = j.kind
          RETURNING j.id, j.kind, j.payload, j.tenant_key, j.correlation_id, j.metadata,
                    j.lease_token, j.started_attempts, j.spent_attempts, j.code_streak, j.last_error_code,
                    j.sticky_code
        ),
        opened AS (
          INSERT INTO "outbox"."attempt" (job_id, attempt_no, kind, lease_token, trigger, started_at)
          SELECT id, started_attempts, kind, lease_token, ${trigger}, (SELECT t FROM clock) FROM claimed
          RETURNING 1
        )`;
}

function toClaimedJob(row: ClaimedRow): ClaimedJob {
  return {
    id: row.id,
    kind: row.kind,
    payload: row.payload,
    tenantKey: row.tenant_key,
    correlationId: row.correlation_id,
    metadata: row.metadata,
    leaseToken: row.lease_token,
    attemptNo: row.started_attempts,
    spentAttempts: row.spent_attempts,
    codeStreak: row.code_streak,
    lastErrorCode: row.last_error_code,
    stickyCode: row.sticky_code,
  };
}

function truncate(message: string, max?: number): string;
function truncate(message: string | null, max?: number): string | null;
function truncate(message: string | null, max = MAX_MESSAGE_LENGTH) {
  if (message === null || message.length <= max) {
    return message;
  }

  return `${message.slice(0, max - 1)}…`;
}

function firstRow<Row>(rows: Row[], statement: string) {
  const row = rows[0];

  if (!row) {
    throw new Error(`${statement}: statement returned no row`);
  }

  return row;
}

/** One job with its attempt ledger, for an operator view. Payload excluded. */
export async function getJob(db: SqlRunner, input: { id: string; tenantKey?: TenantScope }) {
  if (!isUuid(input.id)) {
    return null;
  }

  type AttemptRow = {
    attempt_no: number;
    trigger: AttemptTrigger;
    outcome: AttemptOutcome | null;
    code: string | null;
    message: string | null;
    duration_ms: number | null;
    started_at: number;
    finished_at: number | null;
  };
  // Under READ COMMITTED, two SELECTs can straddle a settlement even in a transaction.
  // Aggregate just the ledger so the job's metadata crosses the wire once.
  const [row] = await queryRows<JobSummaryRow & { attempts: AttemptRow[] }>(
    db,
    sql`SELECT ${jobSummaryColumns},
          COALESCE((
            SELECT json_agg(a ORDER BY a.attempt_no) FROM (
              SELECT attempt_no, trigger, outcome, code, message, duration_ms,
                     ${epochMs(sql`started_at`)} AS started_at,
                     ${epochMs(sql`finished_at`)} AS finished_at
              FROM "outbox"."attempt" WHERE job_id = j.id
            ) a
          ), '[]'::json) AS attempts
        FROM "outbox"."job" j
        WHERE j.id = ${input.id}${tenantClause(sql`j.tenant_key`, input.tenantKey)}`,
  );

  if (!row) return null;

  return {
    ...toJobSummary(row),
    attempts: row.attempts.map((a) => ({
      attemptNo: a.attempt_no,
      trigger: a.trigger,
      outcome: a.outcome,
      code: a.code,
      message: a.message,
      durationMs: a.duration_ms,
      startedAt: new Date(a.started_at),
      finishedAt: toDate(a.finished_at),
    })),
  };
}

/** Every job one request produced, newest first. */
export async function findJobsByCorrelationId(
  db: SqlRunner,
  input: { correlationId: string; limit: number; tenantKey?: TenantScope },
) {
  const { limit } = input;
  const rows = await queryRows<JobSummaryRow>(
    db,
    sql`SELECT ${jobSummaryColumns}
        FROM "outbox"."job" j
        WHERE j.correlation_id = ${identity('correlationId', input.correlationId)}${tenantClause(sql`j.tenant_key`, input.tenantKey)}
        ORDER BY j.created_at DESC, j.id DESC
        LIMIT ${limit}`,
  );

  return rows.map(toJobSummary);
}

/** Makes a pending or retrying job due now ("retry now"). */
export async function rescheduleNow(
  db: SqlRunner,
  input: { id: string; now: Date | null; tenantKey?: TenantScope },
) {
  if (!isUuid(input.id)) {
    return { result: 'not_found' as const, kind: null };
  }

  const [row] = await updateMatching(db, {
    match: sql`id = ${input.id}`,
    tenantKey: input.tenantKey,
    now: input.now,
    set: sql`available_at = CASE WHEN status = 'pending' THEN (SELECT t FROM clock) ELSE available_at END,
        next_attempt_at = CASE WHEN status = 'retrying' THEN (SELECT t FROM clock) ELSE next_attempt_at END,
        updated_at = (SELECT t FROM clock)`,
    allowed: WAITING,
  });

  if (!row) {
    return { result: 'not_found' as const, kind: null };
  }

  return {
    result: row.done ? ('rescheduled' as const) : ('not_waiting' as const),
    kind: row.kind,
  };
}

/**
 * Erasure: deletes one tenant's jobs (attempts cascade), in flight or not. A worker
 * mid-attempt then settles `lease_lost`. One bounded batch per call.
 */
export async function deleteTenantJobs(db: SqlRunner, input: { tenantKey: string; batch: number }) {
  const tenantKey = identity('tenantKey', input.tenantKey);
  let deleted = 0;

  // A concurrent cleanup can remove a selected row before we lock it. Fill the batch, so a
  // short one always means the tenant has no more jobs.
  for (;;) {
    const wanted = input.batch - deleted;
    // Choose the batch without ordering the tenant's whole backlog, then lock it in ID order
    // like every other bulk writer.
    const rows = await queryRows<{ found: number; deleted: number }>(
      db,
      sql`WITH found AS MATERIALIZED (
            SELECT id FROM "outbox"."job" WHERE tenant_key = ${tenantKey} LIMIT ${wanted}
          ),
          doomed AS (
            SELECT id FROM "outbox"."job" WHERE id IN (SELECT id FROM found) ORDER BY id FOR UPDATE
          ),
          deleted AS (DELETE FROM "outbox"."job" WHERE id IN (SELECT id FROM doomed) RETURNING 1)
          SELECT (SELECT count(*) FROM found)::int AS found,
                 (SELECT count(*) FROM deleted)::int AS deleted, now() AS read_at`,
    );
    const row = firstRow(rows, 'deleteTenantJobs');
    deleted += row.deleted;

    if (row.found < wanted || deleted >= input.batch) {
      return deleted;
    }
  }
}

/** Cancels many waiting jobs in one statement; every requested id gets a result. */
export async function cancelJobs(
  db: SqlRunner,
  input: { ids: readonly string[]; reason: string; now: Date | null; tenantKey?: TenantScope },
) {
  const rows = await updateByIds(db, input, cancellation(input.reason));

  return mapBulk(input.ids, rows, cancelResult);
}

/** Replays many dead or cancelled jobs in one statement, each with a fresh budget. */
export async function replayJobs(
  db: SqlRunner,
  input: {
    ids: readonly string[];
    now: Date | null;
    tenantKey?: TenantScope;
    onReplayed?: (jobs: { id: string; kind: string }[]) => Promise<void> | void;
  },
) {
  const rows = await updateByIds(db, input, REPLAY);

  await input.onReplayed?.(rows.filter((row) => row.done).map(({ id, kind }) => ({ id, kind })));

  return mapBulk(input.ids, rows, replayResult);
}

const WAITING = sql`status IN ('pending', 'retrying')`;

/** An operator's state change: what it writes, and the statuses it may write over. */
interface StatusChange {
  set: SQL;
  allowed: SQL;
}

const cancellation = (reason: string): StatusChange => ({
  set: sql`status = 'cancelled', terminal_reason = ${persistableReason(reason)}, next_attempt_at = NULL,
        finished_at = (SELECT t FROM clock), updated_at = (SELECT t FROM clock)`,
  allowed: WAITING,
});

// Fresh retry budget; the attempt ledger keeps its numbering.
const REPLAY: StatusChange = {
  set: sql`status = 'pending', available_at = (SELECT t FROM clock), next_attempt_at = NULL,
        terminal_reason = NULL, finished_at = NULL, spent_attempts = 0, code_streak = 0,
        sticky_code = NULL, updated_at = (SELECT t FROM clock)`,
  allowed: sql`status IN ('dead', 'cancelled')`,
};

interface MatchedRow {
  id: string;
  kind: string;
  status: JobStatus;
  /** The change applied: the row's status allowed it. */
  done: boolean;
}

const cancelResult = (row: MatchedRow) =>
  row.done
    ? ('cancelled' as const)
    : isTerminal(row.status)
      ? ('already_terminal' as const)
      : ('in_flight' as const);

const replayResult = (row: MatchedRow) =>
  row.done ? ('replayed' as const) : ('not_replayable' as const);

/** One statement: every matching job (in the tenant scope) reports its status, and whether it changed. */
function updateMatching(
  db: SqlRunner,
  input: StatusChange & { match: SQL; tenantKey: TenantScope; now: Date | null },
) {
  return queryRows<MatchedRow>(
    db,
    sql`WITH clock AS (SELECT ${floorMs(dbNow(input.now))} AS t),
        target AS (
          SELECT id, kind, status FROM "outbox"."job"
          WHERE ${input.match}${tenantClause(sql`tenant_key`, input.tenantKey)}
          -- Diagnose the locked row even after a concurrent change. Bulk callers lock in ID order.
          ORDER BY id FOR UPDATE
        ),
        updated AS (
          UPDATE "outbox"."job" SET ${input.set}
          -- Eligibility and diagnosis must both use the locked version of the row.
          WHERE id IN (SELECT id FROM target WHERE ${input.allowed})
          RETURNING id
        )
        SELECT target.id::text AS id, target.kind, target.status, (updated.id IS NOT NULL) AS done
        FROM target LEFT JOIN updated USING (id)`,
  );
}

async function updateByIds(
  db: SqlRunner,
  input: { ids: readonly string[]; now: Date | null; tenantKey?: TenantScope },
  change: StatusChange,
) {
  const valid = [...new Set(input.ids)].filter((id) => isUuid(id));

  if (valid.length === 0) {
    return [];
  }

  return updateMatching(db, {
    ...change,
    match: sql`id = ANY(${uuidArray(valid)})`,
    tenantKey: input.tenantKey,
    now: input.now,
  });
}

function mapBulk<R extends string>(
  ids: readonly string[],
  rows: MatchedRow[],
  decide: (row: MatchedRow) => R,
) {
  const byId = new Map(rows.map((row) => [row.id, row]));
  const results = new Map<string, R | 'not_found'>();

  for (const id of new Set(ids)) {
    // PostgreSQL accepts any-case hex and returns it lowercase; keys stay as the caller wrote them.
    const row = byId.get(id.toLowerCase());
    results.set(id, row ? decide(row) : 'not_found');
  }

  return Object.fromEntries(results);
}
