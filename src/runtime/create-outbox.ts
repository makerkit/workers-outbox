import type { StandardSchemaV1 } from '@standard-schema/spec';

import { v7 as uuidv7 } from 'uuid';

import type { SqlRunner } from '../drizzle/catalog';
import type { MessageRedactor } from './sanitize-message';

import { LEASE_MARGIN_MS, type AnyJob, type JobDeps } from '../core/define-job';
import { errorMessage } from '../core/error-message';
import { createJobRegistry } from '../core/registry';
import { isUuid } from '../core/uuid';
import { producerTransaction } from '../pg/producer-transaction';
import {
  cancelJob,
  deleteTenantJobs,
  insertJob,
  insertJobs,
  replayJob,
  rescheduleNow,
  cancelJobs,
  replayJobs,
} from '../store/outbox-store';
import { acquireConnection, closeConnection, discardConnection } from './connection';
import { DeadlineExceededError, remainingBudget, unwrap, untilDeadline } from './deadline';
import { createEmitter, type EventSink } from './events';
import { handlerSession, type HandlerSession } from './execute-handler';
import {
  createRuntime,
  DEFAULT_PHASE_DEADLINE_MS,
  QUEUE_SEND_TIMEOUT_MS,
  type NudgeGroup,
  type Runtime,
  type TransitionHook,
} from './runtime';
import {
  collectEnqueues,
  type Collected,
  type EnqueueMany,
  type PendingNudges,
} from './transaction-scope';
import { systemClock, type Clock, type LaneConnection, type QueueSender } from './types';

// Distribute over jobs, preserving alternatives within each job's own deps. Inferring
// the shared parameter then intersects the requirements of the different jobs.
type AcceptsJobDeps<T extends AnyJob> = T extends AnyJob
  ? unknown extends JobDeps<T>
    ? never
    : (deps: JobDeps<T>) => void
  : never;

/** What `deps` must satisfy: every registered job's needs at once. */
export type DepsOf<J extends readonly AnyJob[]> =
  AcceptsJobDeps<J[number]> extends (deps: infer D) => void ? D : never;

// A conflicting set of requirements (`never`) must remain impossible to supply.
type DepsOption<D> = unknown extends D ? { deps?: unknown } : { deps: D };

export type OutboxOptions<J extends readonly AnyJob[]> = OutboxBaseOptions<J> &
  DepsOption<NoInfer<DepsOf<J>>>;

export interface OutboxBaseOptions<J extends readonly AnyJob[]> {
  jobs: J;
  /** One call per lane per invocation, plus short-lived ones; never at construction. */
  connect: () => Promise<LaneConnection>;
  /** Default 1; one connection per lane. */
  lanes?: number;
  /** One queue or one per lane; a lane without a queue is driven by cron only. */
  queue?: QueueSender | Readonly<Record<string, QueueSender>>;
  /**
   * Tenants take turns on these lanes, so one tenant's backlog can't hold back the rest. A nudge runs
   * the job it names, then one job of the next waiting tenant. Drains and cron sweeps give every job
   * to the next waiting tenant. Untenanted jobs take turns as one tenant. Shares turns, not worker
   * time, and never interrupts a job.
   *
   * Run `OUTBOX_FAIRNESS_MIGRATION` first, and check it with
   * `verifyOutboxSchema(db, { fairness: true })`. Until its index is usable, jobs run as they would
   * without this option, and `fairness_fallback` is emitted.
   */
  fairness?: { lanes: readonly string[] };
  /** Record delivery results. Reuses an active handler or handoff connection when available. */
  recordNudges?: boolean;
  /**
   * Bound for one operator action (cancel, replay, retryNow, eraseTenant, …): acquisition, SQL
   * and close. `eraseTenant` spends it per connection, not in total. A stalled query rejects. A
   * stalled close discards the session but preserves a committed result. Also caps producer
   * notifications. Default 60 s.
   */
  operationTimeoutMs?: number;
  /**
   * Usually `(promise) => ctx.waitUntil(promise)`. Queue notifications after a commit
   * (`transaction`, `nudge`, `replay`, `replayMany`, `retryNow`) then run in the background instead
   * of delaying the caller by up to 10 seconds. Belongs to one invocation, so build the outbox per
   * invocation. A `transaction` on a handler's `ctx.db` still waits: it borrows that session.
   */
  waitUntil?: (promise: Promise<unknown>) => void;
  /**
   * Largest payload `enqueue` accepts, in UTF-8 bytes of its JSON form; a bigger one returns
   * `invalid_payload`. Every claim reads the payload back from the hot table, so put large data in
   * object storage (e.g. R2) and enqueue its key. Default 256 KiB.
   */
  maxPayloadBytes?: number;
  /**
   * Largest metadata `enqueue` accepts, in UTF-8 bytes of its JSON form; a bigger or non-JSON
   * value returns `invalid_payload`. Metadata is durable and read with claims and inspection, so
   * keep it small and put large data in object storage. Default 256 KiB.
   */
  maxMetadataBytes?: number;
  /** Runs in the settle transaction before the job row write; commits only if the transition applies. */
  onTransition?: TransitionHook;
  events?: EventSink;
  redactError?: MessageRedactor;
  warnAtStreak?: number;
  clock?: Clock;
  /**
   * Mints job ids. Default: `uuidv7()`. Must return a UUID string (the `id` column is `uuid`);
   * time-ordered ids keep the primary-key index and `(created_at, id)` pagination well-behaved.
   */
  generateId?: () => string;
  /**
   * Opt-in: `enqueue`, `transaction`'s `enqueue` and a `run` schedule's `enqueue` throw
   * `EnqueueRefusedError` instead of returning `invalid_payload` or `dedupe_conflict`, so a
   * business write can't commit without its job. With `true`, `createOutbox` returns a
   * `StrictOutbox`, accepted wherever an `Outbox` is. Default `false`: refusals are returned.
   */
  strictEnqueue?: boolean;
  /**
   * This deploy's version, e.g. `env.CF_VERSION_METADATA`. Jobs are stamped with it, and an
   * older deploy skips newer jobs for `gateMs` (default 6 h) during a gradual rollout.
   */
  version?: { timestamp: string | number; gateMs?: number };
}

const DEFAULT_VERSION_GATE_MS = 6 * 3_600_000;

function parseVersion(version: OutboxOptions<readonly AnyJob[]>['version']) {
  if (version === undefined) {
    return undefined;
  }

  const mineMs =
    typeof version.timestamp === 'number' ? version.timestamp : Date.parse(version.timestamp);

  if (!Number.isFinite(mineMs)) {
    throw new Error(
      `createOutbox: version.timestamp ${JSON.stringify(version.timestamp)} is not a date`,
    );
  }

  return { mineMs, gateMs: version.gateMs ?? DEFAULT_VERSION_GATE_MS };
}

export type EnqueueRequest<T extends AnyJob> = {
  payload: StandardSchemaV1.InferInput<T['payload']>;
  dedupeKey: string;
  tenantKey?: string | null;
  correlationId?: string | null;
  metadata?: Record<string, unknown>;
  /** Milliseconds; at most 10 years. A negative delay means now. */
  delayMs?: number;
};

export type EnqueueResult =
  | { status: 'created' | 'exists'; id: string; kind: string }
  | { status: 'dedupe_conflict'; reason: 'kind'; id: string; existingKind: string }
  | { status: 'invalid_payload'; issues: readonly StandardSchemaV1.Issue[] };

export type AcceptedEnqueueResult = Extract<EnqueueResult, { status: 'created' | 'exists' }>;

export type RefusedEnqueueResult = Exclude<EnqueueResult, AcceptedEnqueueResult>;

/** Thrown by a strict outbox's enqueue (`strictEnqueue: true`) instead of returning a refusal. */
export class EnqueueRefusedError extends Error {
  readonly kind: string;
  readonly result: RefusedEnqueueResult;

  constructor(kind: string, result: RefusedEnqueueResult) {
    // Kind and status only: schema issues can quote payload values, and errors reach event sinks.
    const detail =
      result.status === 'dedupe_conflict'
        ? `: its dedupeKey belongs to kind ${JSON.stringify(result.existingKind)}`
        : '';

    super(`outbox.enqueue: ${JSON.stringify(kind)} refused (${result.status})${detail}`);
    this.name = 'EnqueueRefusedError';
    this.kind = kind;
    this.result = result;
  }
}

/** Not part of the public API. */
export const RUNTIME = Symbol('workers-outbox.runtime');

const MAX_DEDUPE_KEY_LENGTH = 512;

// Keeps job_fair_due_idx entries, which also hold a kind, under PostgreSQL's 2,704-byte limit.
const MAX_TENANT_KEY_LENGTH = 512;

export const DEFAULT_MAX_PAYLOAD_BYTES = 256 * 1024;

export const DEFAULT_MAX_METADATA_BYTES = 256 * 1024;

const MAX_ERASE_BATCH = 10_000;

const MAX_DELAY_MS = 10 * 365 * 86_400_000;

/** Maximum array entries accepted by one `cancelMany` or `replayMany` call. */
export const MAX_BULK_OPERATION_IDS = 100;

/** Maximum UTF-16 code units accepted as a `cancelMany` reason. */
export const MAX_BULK_CANCEL_REASON_LENGTH = 2_000;

function boundedBulkIds(operation: 'cancelMany' | 'replayMany', ids: readonly string[]) {
  if (!Array.isArray(ids)) {
    throw new Error(`outbox.${operation}: ids must be an array`);
  }
  const count = ids.length;
  if (count > MAX_BULK_OPERATION_IDS) {
    throw new Error(
      `outbox.${operation}: ids must contain at most ${MAX_BULK_OPERATION_IDS} entries, got ${count}`,
    );
  }

  // Snapshot the bounded input before connection acquisition can yield to caller code.
  const snapshot: string[] = [];
  for (let index = 0; index < count; index++) {
    const id: unknown = ids[index];
    if (typeof id !== 'string' || id.length > 36) {
      throw new Error(`outbox.${operation}: each id must be a string of at most 36 characters`);
    }
    snapshot.push(id);
  }
  return snapshot;
}

function assertBulkCancelReason(reason: string) {
  if (typeof reason !== 'string' || reason.length > MAX_BULK_CANCEL_REASON_LENGTH) {
    throw new Error(
      `outbox.cancelMany: reason must be at most ${MAX_BULK_CANCEL_REASON_LENGTH} characters`,
    );
  }
}

export function createOutbox<const J extends readonly AnyJob[]>(
  options: OutboxOptions<J> & { strictEnqueue: true },
): StrictOutbox<J>;
export function createOutbox<const J extends readonly AnyJob[]>(
  options: OutboxOptions<J>,
): Outbox<J>;
export function createOutbox<const J extends readonly AnyJob[]>(
  options: OutboxOptions<J>,
): Outbox<J> {
  const registry = createJobRegistry(options.jobs);
  const emit = createEmitter(options.events);
  const clock = options.clock ?? systemClock;
  const lanes = options.lanes ?? 1;

  if (!Number.isInteger(lanes) || lanes < 1) {
    throw new Error(`createOutbox: lanes must be a positive integer, got ${lanes}`);
  }

  const fairLanes = new Set(options.fairness?.lanes);

  for (const lane of fairLanes) {
    if (!registry.lanes().includes(lane)) {
      throw new Error(
        `createOutbox: fairness.lanes names ${JSON.stringify(lane)}, but no job uses that lane (lanes: ${registry
          .lanes()
          .map((name) => JSON.stringify(name))
          .join(', ')})`,
      );
    }
  }

  const version = parseVersion(options.version);
  const generateId = options.generateId ?? uuidv7;
  const strictEnqueue = options.strictEnqueue ?? false;

  const refused = (kind: string, result: RefusedEnqueueResult): EnqueueResult => {
    if (strictEnqueue) {
      throw new EnqueueRefusedError(kind, result);
    }

    return result;
  };

  const runtime = createRuntime({
    version,
    registry,
    fairLanes,
    deps: options.deps,
    connect: options.connect,
    lanes,
    queues: normalizeQueues(options.queue),
    recordNudges: options.recordNudges ?? false,
    onTransition: options.onTransition,
    emit,
    clock,
    redact: options.redactError,
    warnAtStreak: options.warnAtStreak,
    // Retries outlast a Hyperdrive failover; every wait, sleep and lock shares one 25 s budget
    // inside the 30 s lease margin, so the sum can never overrun it.
    settleRetry: {
      attempts: 6,
      delaysMs: [250, 750, 1_500, 3_000, 5_000, 8_000],
      lockTimeoutMs: 5_000,
      budgetMs: LEASE_MARGIN_MS - 5_000,
    },
  });

  const operationTimeoutMs = options.operationTimeoutMs ?? DEFAULT_PHASE_DEADLINE_MS;

  if (!Number.isInteger(operationTimeoutMs) || operationTimeoutMs < 1) {
    throw new Error(
      `createOutbox: operationTimeoutMs must be a positive integer, got ${operationTimeoutMs}`,
    );
  }

  const maxPayloadBytes = options.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES;

  if (!Number.isInteger(maxPayloadBytes) || maxPayloadBytes < 1) {
    throw new Error(
      `createOutbox: maxPayloadBytes must be a positive integer, got ${maxPayloadBytes}`,
    );
  }

  const maxMetadataBytes = options.maxMetadataBytes ?? DEFAULT_MAX_METADATA_BYTES;

  if (!Number.isInteger(maxMetadataBytes) || maxMetadataBytes < 2) {
    throw new Error(
      `createOutbox: maxMetadataBytes must be an integer of at least 2 bytes, got ${maxMetadataBytes}`,
    );
  }

  // Operator actions run outside any invocation deadline: they get their own, and a session
  // abandoned mid-query is destroyed, never returned to a pool.
  const withConnection = async <T>(
    work: (connection: LaneConnection) => Promise<T>,
    /** An invocation's deadline, when the work runs inside one (a scheduled tick). */
    invocationDeadlineAt = Infinity,
    timeoutMs = operationTimeoutMs,
  ): Promise<T> => {
    const deadlineAt = Math.min(clock.nowMs() + timeoutMs, invocationDeadlineAt);
    const remaining = remainingBudget(clock, deadlineAt);
    const connection = await acquireConnection(() => options.connect(), clock, deadlineAt);
    if (!remaining()) {
      discardConnection(connection);
      throw new DeadlineExceededError('operator action');
    }
    const running = Promise.resolve().then(() => work(connection));
    const result = await untilDeadline(clock, running, clock.nowMs() + remaining());

    if (!result.done) {
      running.catch(() => undefined);
      discardConnection(connection);

      return unwrap(result, 'operator action');
    }

    await closeConnection(connection, result.error, remaining());

    return unwrap(result, 'operator action');
  };

  /**
   * Runs `work` in a transaction and returns what it created, unannounced: the caller nudges once
   * it no longer holds the connection, since recording a nudge may check out another.
   */
  const collectTransaction = async <Tx extends SqlRunner, R>(
    db: { transaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T> },
    work: (tx: Tx, enqueue: ScopedEnqueue<J>, enqueueMany: ScopedEnqueueMany<J>) => Promise<R>,
  ): Promise<Collected<R>> =>
    producerTransaction(db, (tx) =>
      collectEnqueues(tx, work, { enqueue: outbox.enqueue, enqueueMany }, clock),
    );

  const notificationBudgetMs = Math.min(QUEUE_SEND_TIMEOUT_MS, operationTimeoutMs);

  /** Never throws: a nudge is best effort, the cron sweep is the backstop. */
  const nudgePending = async (
    pending: PendingNudges,
    deadlineAt: number,
    remaining: () => number,
    handler?: HandlerSession,
  ) => {
    if (!pending.length || !remaining()) return;
    const now = clock.nowMs();
    const byDelay = new Map<number, PendingNudges>();
    for (const job of pending) {
      // Later schedules and the transaction itself may have consumed the delay.
      const delay = Math.max(0, Math.ceil((job.wakeAt - now) / 1_000));
      const group = byDelay.get(delay) ?? [];
      group.push(job);
      byDelay.set(delay, group);
    }
    const groups: NudgeGroup[] = [...byDelay].map(([delaySeconds, jobs]) => ({
      jobs,
      delaySeconds,
      wakeAt: now + delaySeconds * 1000,
    }));
    await runtime.nudgeGroups(groups, { deadlineAt, remaining, ...(handler ? { handler } : {}) });
  };

  /** The work is committed: its notification need not hold up the caller. */
  const notifyInBackground = async (notification: Promise<void>) => {
    try {
      if (options.waitUntil) {
        options.waitUntil(notification);

        return;
      }
    } catch {
      // The invocation it belongs to is over: nothing else keeps the notification alive.
    }

    await notification;
  };

  const withOperatorNudge = async <T>(
    work: (db: SqlRunner, notify: (jobs: { id: string; kind: string }[]) => void) => Promise<T>,
  ) => {
    const deadlineAt = clock.nowMs() + operationTimeoutMs;
    const remaining = remainingBudget(clock, deadlineAt);
    let jobs: { id: string; kind: string }[] = [];
    const result = await withConnection(
      (connection) =>
        work(connection.db, (changed) => {
          jobs = changed;
        }),
      deadlineAt,
    );
    // The SQL committed and its connection is free. Notification uses the remaining time.
    if (remaining()) {
      await notifyInBackground(runtime.nudge(jobs, 0, { deadlineAt, remaining }));
    }
    return result;
  };

  type Prepared = Parameters<typeof insertJobs>[1]['jobs'][number];

  /** Everything `enqueue` checks before SQL. Throws on misuse, returns a refusal for bad data. */
  const prepare = async (
    method: 'enqueue' | 'enqueueMany',
    job: AnyJob,
    request: EnqueueRequest<AnyJob>,
  ): Promise<{ row: Prepared } | { refusal: RefusedEnqueueResult }> => {
    const {
      tenantKey,
      dedupeKey,
      correlationId,
      delayMs,
      payload,
      metadata: inputMetadata,
    } = request;
    if (tenantKey === '') {
      throw new Error(`outbox.${method}: tenantKey must be non-empty, or null for no tenant`);
    }

    if (tenantKey != null && tenantKey.length > MAX_TENANT_KEY_LENGTH) {
      throw new Error(
        `outbox.${method}: tenantKey must be at most ${MAX_TENANT_KEY_LENGTH} characters`,
      );
    }

    if (dedupeKey.length === 0 || dedupeKey.length > MAX_DEDUPE_KEY_LENGTH) {
      throw new Error(`outbox.${method}: dedupeKey must be 1–${MAX_DEDUPE_KEY_LENGTH} characters`);
    }

    // Caught here, not by PostgreSQL: a failed statement would abort the caller's transaction.
    if (
      delayMs !== undefined &&
      (typeof delayMs !== 'number' || Number.isNaN(delayMs) || delayMs > MAX_DELAY_MS)
    ) {
      throw new Error(
        `outbox.${method}: delayMs must be a number of at most ${MAX_DELAY_MS} (10 years), got ${String(delayMs)}`,
      );
    }

    const invalid = (issues: readonly StandardSchemaV1.Issue[]) => ({
      refusal: { status: 'invalid_payload' as const, issues },
    });

    // Persist canonical JSON snapshots of caller input; execution parses payload once
    // (transforms run once), and later caller mutation cannot change durable metadata.
    const wire = toWire(payload, maxPayloadBytes, 'payload', 'maxPayloadBytes');
    if (!wire.ok) return invalid([{ message: wire.message }]);

    const metadata = toWire(inputMetadata ?? {}, maxMetadataBytes, 'metadata', 'maxMetadataBytes');
    const validated = await job.payload['~standard'].validate(JSON.parse(wire.json) as unknown);
    if (validated.issues) return invalid(validated.issues);
    if (!metadata.ok) return invalid([{ message: metadata.message }]);

    // toWire returns JSON.stringify output, so the first character identifies its root.
    if (!metadata.json.startsWith('{')) {
      return invalid([{ message: 'metadata must serialize to a JSON object' }]);
    }

    const id = generateId();

    if (!isUuid(id)) {
      throw new Error(`outbox.${method}: generateId returned ${JSON.stringify(id)}, not a UUID`);
    }

    return {
      row: {
        id,
        dedupeKey,
        wire: { payload: wire.json, metadata: metadata.json },
        tenantKey: tenantKey ?? null,
        correlationId: correlationId ?? null,
        delayMs: Math.max(0, delayMs ?? 0),
      },
    };
  };

  const assertRegistered = (method: string, job: AnyJob) => {
    if (registry.get(job.kind) !== job) {
      throw new Error(
        `outbox.${method}: job ${JSON.stringify(job.kind)} is not registered with this outbox`,
      );
    }
  };

  const enqueued = (
    job: AnyJob,
    row: { id: string; kind: string; created: boolean },
  ): EnqueueResult => {
    if (row.kind !== job.kind) {
      return {
        status: 'dedupe_conflict',
        reason: 'kind',
        id: row.id,
        existingKind: row.kind,
      };
    }

    emit({ type: 'enqueued', jobId: row.id, kind: row.kind, created: row.created });

    return { status: row.created ? 'created' : 'exists', id: row.id, kind: row.kind };
  };

  const enqueueMany: EnqueueMany = async (tx, job, requests, onInserted) => {
    assertRegistered('enqueueMany', job);
    const results: EnqueueResult[] = [];
    const rows: Prepared[] = [];
    const positions: number[] = [];

    // Every request is checked before the first insert.
    for (const [position, request] of [...requests].entries()) {
      const prepared = await prepare('enqueueMany', job, request as EnqueueRequest<AnyJob>);

      if ('refusal' in prepared) {
        results[position] = refused(job.kind, prepared.refusal);
      } else {
        rows.push(prepared.row);
        positions.push(position);
      }
    }

    const inserted = await insertJobs(tx, {
      kind: job.kind,
      minVersionMs: version?.mineMs ?? null,
      jobs: rows,
      now: clock.dbNow(),
    });
    let conflict: RefusedEnqueueResult | undefined;

    for (const [index, row] of inserted.entries()) {
      const result = enqueued(job, row);
      results[positions[index]!] = result;
      if (result.status === 'dedupe_conflict') conflict ??= result;
    }

    // A strict caller may catch the refusal and still commit the rows that did go in.
    onInserted?.(results);
    if (conflict) refused(job.kind, conflict);

    return results;
  };

  const outbox: Outbox<J> = {
    /** Runs iff the caller's transaction commits; a duplicate `dedupeKey` returns the existing job. */
    async enqueue<T extends J[number]>(
      tx: SqlRunner,
      job: T,
      request: EnqueueRequest<T>,
    ): Promise<EnqueueResult> {
      assertRegistered('enqueue', job);
      const prepared = await prepare('enqueue', job, request as EnqueueRequest<AnyJob>);

      if ('refusal' in prepared) {
        return refused(job.kind, prepared.refusal);
      }

      const result = enqueued(
        job,
        await insertJob(
          tx,
          { ...prepared.row, kind: job.kind, minVersionMs: version?.mineMs ?? null },
          clock.dbNow(),
        ),
      );

      return result.status === 'dedupe_conflict' ? refused(job.kind, result) : result;
    },

    enqueueMany: <T extends J[number]>(
      tx: SqlRunner,
      job: T,
      requests: readonly EnqueueRequest<T>[],
    ): Promise<EnqueueResult[]> => enqueueMany(tx, job, requests),

    // Nudges only after the commit resolves: a rollback must never announce a job.
    async transaction<Tx extends SqlRunner, R>(
      db: { transaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T> },
      work: (tx: Tx, enqueue: ScopedEnqueue<J>, enqueueMany: ScopedEnqueueMany<J>) => Promise<R>,
    ): Promise<R> {
      const handler = handlerSession(db);
      const { result, pending } = await collectTransaction(db, work);
      const deadlineAt = Math.min(
        clock.nowMs() + notificationBudgetMs,
        handler?.deadlineAt ?? Infinity,
      );
      const notification = nudgePending(
        pending,
        deadlineAt,
        remainingBudget(clock, deadlineAt),
        handler,
      );
      // A handler's session is only on loan until the handler returns.
      await (handler ? notification : notifyInBackground(notification));

      return result;
    },

    /** Call after commit; bare ids go to the default lane. Never throws. */
    nudge: (jobs: readonly (string | { id: string; kind: string })[]) => {
      const deadlineAt = clock.nowMs() + notificationBudgetMs;
      return notifyInBackground(
        runtime.nudge(jobs, 0, { deadlineAt, remaining: remainingBudget(clock, deadlineAt) }),
      );
    },

    cancel: async (
      ref: { id: string } | { dedupeKey: string; tenantKey: string | null },
      reason: string,
      scope: TenantScope = {},
    ) => {
      const selected =
        'id' in ref ? { id: ref.id } : { dedupeKey: ref.dedupeKey, tenantKey: ref.tenantKey };
      const tenant = tenantScope(scope);
      return withConnection((c) =>
        cancelJob(c.db, { ref: selected, reason, now: clock.dbNow(), ...tenant }),
      );
    },

    replay: async (id: string, scope: TenantScope = {}) => {
      const tenant = tenantScope(scope);
      return withOperatorNudge((db, onReplayed) =>
        replayJob(db, {
          id,
          now: clock.dbNow(),
          ...tenant,
          onReplayed,
        }),
      );
    },

    /** Makes a pending or retrying job due now. */
    retryNow: async (id: string, scope: TenantScope = {}) => {
      const tenant = tenantScope(scope);
      return withOperatorNudge(async (db, notify) => {
        // The statement returns the kind, so routing the nudge never reads the attempt ledger.
        const { result, kind } = await rescheduleNow(db, {
          id,
          now: clock.dbNow(),
          ...tenant,
        });

        if (result === 'rescheduled' && kind !== null) {
          notify([{ id, kind }]);
        }

        return result;
      });
    },

    /** One statement; accepts at most `MAX_BULK_OPERATION_IDS` entries. */
    cancelMany: async (ids: readonly string[], reason: string, scope: TenantScope = {}) => {
      const tenant = tenantScope(scope);
      const boundedIds = boundedBulkIds('cancelMany', ids);
      assertBulkCancelReason(reason);

      return withConnection((c) =>
        cancelJobs(c.db, {
          ids: boundedIds,
          reason,
          now: clock.dbNow(),
          ...tenant,
        }),
      );
    },

    /** One statement; accepts at most `MAX_BULK_OPERATION_IDS` entries. */
    replayMany: async (ids: readonly string[], scope: TenantScope = {}) => {
      const tenant = tenantScope(scope);
      const boundedIds = boundedBulkIds('replayMany', ids);

      return withOperatorNudge((db, onReplayed) =>
        replayJobs(db, {
          ids: boundedIds,
          now: clock.dbNow(),
          ...tenant,
          onReplayed,
        }),
      );
    },

    /** Erasure: deletes every job of one tenant, including in-flight ones. Returns the count. */
    eraseTenant: async (tenantKey: string, opts: { batch?: number } = {}) => {
      const batch = opts.batch ?? 1_000;

      // `removed < batch` ends the loop; a batch of 0 never could.
      if (!Number.isInteger(batch) || batch < 1 || batch > MAX_ERASE_BATCH) {
        throw new Error(
          `outbox.eraseTenant: batch must be an integer in [1, ${MAX_ERASE_BATCH}], got ${batch}`,
        );
      }

      let deleted = 0;

      // Each batch commits on its own. Renew the operation's time while they succeed, so a large
      // tenant takes as long as it takes and only a stalled batch is an error.
      for (;;) {
        const finished = await withConnection(async (c) => {
          const renewAt = clock.nowMs() + operationTimeoutMs / 2;

          do {
            const removed = await deleteTenantJobs(c.db, { tenantKey, batch });
            deleted += removed;
            if (removed < batch) return true;
          } while (clock.nowMs() < renewAt);

          return false;
        });

        if (finished) return deleted;
      }
    },

    [RUNTIME]: {
      ...runtime,
      withConnection,
      operationTimeoutMs,
      collectTransaction: collectTransaction as OutboxRuntime['collectTransaction'],
      async nudgeSchedules(batches, scheduleDeadline) {
        const deadlineAt = Math.min(scheduleDeadline, clock.nowMs() + notificationBudgetMs);
        const remaining = remainingBudget(clock, deadlineAt);
        for (const pending of batches) {
          if (!remaining()) break;
          await nudgePending(pending, deadlineAt, remaining);
        }
      },
    },
  };

  return outbox;
}

/**
 * Restricts an operator action to one tenant. Out-of-scope jobs report `not_found`.
 * - omitted (or `undefined`): any tenant — the unscoped, admin form;
 * - `null`: only jobs enqueued without a tenant;
 * - a string: only that tenant's jobs.
 */
export interface TenantScope {
  tenantKey?: string | null | undefined;
}

/** `enqueue` bound to one transaction. `R` narrows to `AcceptedEnqueueResult` on a strict outbox. */
export type ScopedEnqueue<J extends readonly AnyJob[], R extends EnqueueResult = EnqueueResult> = <
  T extends J[number],
>(
  job: T,
  request: EnqueueRequest<T>,
) => Promise<R>;

/** `enqueueMany` bound to one transaction. */
export type ScopedEnqueueMany<
  J extends readonly AnyJob[],
  R extends EnqueueResult = EnqueueResult,
> = <T extends J[number]>(job: T, requests: readonly EnqueueRequest<T>[]) => Promise<R[]>;

type StoreResult<F extends (...args: never[]) => Promise<unknown>> = Awaited<ReturnType<F>>;

/**
 * What `createOutbox` returns. Named, so an exported `outboxFor` compiles under `declaration`
 * without reaching the runtime's internal key.
 */
export interface Outbox<
  J extends readonly AnyJob[] = readonly AnyJob[],
  /** What an enqueue resolves to: `AcceptedEnqueueResult` on a `StrictOutbox`, whose refusals throw. */
  R extends EnqueueResult = EnqueueResult,
> {
  /** Runs iff the caller's transaction commits; a duplicate `dedupeKey` returns the existing job. */
  enqueue<T extends J[number]>(tx: SqlRunner, job: T, request: EnqueueRequest<T>): Promise<R>;
  /**
   * `enqueue` for many jobs of one kind, in one statement per 500 or so. Results are in the order
   * of `requests`; of two with the same `dedupeKey`, the first is created. A refused request does
   * not stop the others, except on a strict outbox, where it throws.
   */
  enqueueMany<T extends J[number]>(
    tx: SqlRunner,
    job: T,
    requests: readonly EnqueueRequest<T>[],
  ): Promise<R[]>;
  /**
   * Runs `work` in `db.transaction` and nudges the jobs it created once that commits. A throw
   * rolls back and nudges nothing. Pass the top-level db, not a transaction (drizzle would open a
   * savepoint, and the nudge would precede the outer commit). Use a pool for overlapping calls.
   * With `recordNudges`, a continuation on `ctx.db` uses its handler's session. Other producers
   * need a free checkout from `connect` after commit. Notification time is capped at the lesser
   * of 10 seconds and `operationTimeoutMs` for the whole transaction, and runs in the background
   * when `waitUntil` is configured.
   */
  transaction<Tx extends SqlRunner, Result>(
    db: { transaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T> },
    work: (
      tx: Tx,
      enqueue: ScopedEnqueue<J, R>,
      enqueueMany: ScopedEnqueueMany<J, R>,
    ) => Promise<Result>,
  ): Promise<Result>;
  /**
   * Call after commit; bare ids go to the default lane. Never throws. With `waitUntil` configured,
   * it resolves before the messages are sent.
   */
  nudge(jobs: readonly (string | { id: string; kind: string })[]): Promise<void>;
  cancel(
    ref: { id: string } | { dedupeKey: string; tenantKey: string | null },
    reason: string,
    scope?: TenantScope,
  ): Promise<StoreResult<typeof cancelJob>>;
  /** dead/cancelled → a fresh retry budget. */
  replay(id: string, scope?: TenantScope): Promise<StoreResult<typeof replayJob>>;
  /** Makes a pending or retrying job due now, and nudges it. */
  retryNow(id: string, scope?: TenantScope): Promise<StoreResult<typeof rescheduleNow>['result']>;
  /** One statement; accepts at most `MAX_BULK_OPERATION_IDS` entries. */
  cancelMany(
    ids: readonly string[],
    reason: string,
    scope?: TenantScope,
  ): Promise<StoreResult<typeof cancelJobs>>;
  /** One statement; accepts at most `MAX_BULK_OPERATION_IDS` entries. */
  replayMany(ids: readonly string[], scope?: TenantScope): Promise<StoreResult<typeof replayJobs>>;
  /** Erasure: deletes every job of one tenant, including in-flight ones. Returns the count. */
  eraseTenant(tenantKey: string, opts?: { batch?: number }): Promise<number>;
  /** Not part of the public API. */
  readonly [RUNTIME]: OutboxRuntime;
}

/** `ScopedEnqueue` of a strict outbox: a refusal throws `EnqueueRefusedError`, so it resolves only to an accepted result. */
export type StrictScopedEnqueue<J extends readonly AnyJob[]> = ScopedEnqueue<
  J,
  AcceptedEnqueueResult
>;

/**
 * What `createOutbox({ strictEnqueue: true })` returns: an `Outbox` whose enqueues (`enqueue`,
 * `transaction`'s, a `run` schedule's) throw `EnqueueRefusedError` on a refusal. Assignable to
 * `Outbox`, so every helper taking one accepts it.
 */
export type StrictOutbox<J extends readonly AnyJob[] = readonly AnyJob[]> = Outbox<
  J,
  AcceptedEnqueueResult
>;

/** Not part of the public API: the runtime plus a bounded connection for one-off work. */
export type OutboxRuntime = Runtime & {
  withConnection<T>(
    work: (connection: LaneConnection) => Promise<T>,
    invocationDeadlineAt?: number,
    timeoutMs?: number,
  ): Promise<T>;
  readonly operationTimeoutMs: number;
  /** `outbox.transaction` without its nudges, for a caller that must release its connection first. */
  collectTransaction<Tx extends SqlRunner, R>(
    db: { transaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T> },
    work: (
      tx: Tx,
      enqueue: ScopedEnqueue<readonly AnyJob[]>,
      enqueueMany: ScopedEnqueueMany<readonly AnyJob[]>,
    ) => Promise<R>,
  ): Promise<Collected<R>>;
  nudgeSchedules(batches: PendingNudges[], deadlineAt: number): Promise<void>;
};

const isQueueSender = (value: unknown): value is QueueSender =>
  typeof value === 'object' && value !== null && typeof (value as QueueSender).send === 'function';

function normalizeQueues(
  queue: OutboxOptions<readonly AnyJob[]>['queue'],
): Record<string, QueueSender> {
  if (queue === undefined) {
    return {};
  }

  return isQueueSender(queue) ? { default: queue } : { ...queue };
}

const tenantScope = ({ tenantKey }: TenantScope) => (tenantKey === undefined ? {} : { tenantKey });

const utf8 = new TextEncoder();

function toWire(
  value: unknown,
  maxBytes: number,
  field: 'payload' | 'metadata',
  maxBytesOption: 'maxPayloadBytes' | 'maxMetadataBytes',
): { ok: true; json: string } | { ok: false; message: string } {
  try {
    const json = JSON.stringify(value);

    if (json === undefined) {
      return { ok: false, message: `${field} is not JSON-serializable` };
    }

    // Cheap bound first: a UTF-8 string is at most 3 bytes per UTF-16 code unit.
    const bytes = json.length * 3 <= maxBytes ? json.length : utf8.encode(json).byteLength;

    if (bytes > maxBytes) {
      return {
        ok: false,
        message: `${field} is ${bytes} bytes as JSON, over ${maxBytesOption} (${maxBytes}); store it elsewhere and enqueue a reference`,
      };
    }

    // JSON.stringify escapes lone surrogates and NUL. PostgreSQL JSONB cannot store
    // these escapes. Skip escaped backslashes so literal escape text stays valid.
    if (json.includes('\\u')) {
      for (const match of json.matchAll(/\\(?:\\|u(?:0000|d[89a-f][0-9a-f]{2}))/gi)) {
        if (match[0].length === 6)
          return { ok: false, message: `${field} contains text PostgreSQL JSONB cannot store` };
      }
    }
    return { ok: true, json };
  } catch (error) {
    return {
      ok: false,
      message: `${field} is not JSON-serializable: ${errorMessage(error)}`,
    };
  }
}
