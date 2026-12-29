import { v7 as uuidv7 } from 'uuid';

import type { AnyJob } from '../core/define-job';
import type { JobRegistry } from '../core/registry';
import type { SqlRunner } from '../drizzle/catalog';
import type { Emit, OutboxEvent } from './events';

import { DEFAULT_BACKLOG_AGED_MS, evaluateBacklog, type BacklogThresholds } from '../core/backlog';
import { defaultClassify, LEASE_MARGIN_MS } from '../core/define-job';
import { errorMessage } from '../core/error-message';
import { HOOK_FAILED_CODE, retry, type SettleOutcome } from '../core/outcome';
import {
  attemptCeiling,
  decideTransition,
  type JobBudgetState,
  type Transition,
} from '../core/transition';
import {
  claimByIds,
  claimDue,
  claimFair,
  countBacklog,
  deleteFinishedJobs,
  hasActiveDrain,
  hasDueJobs,
  isLeaseHeld,
  listDueJobIds,
  listExpiredLeases,
  markRecoveryAttempt,
  readAttemptOutcome,
  readFairStart,
  setSettlementTimeouts,
  recordNudgeResult,
  settleJob,
  type ClaimedJob,
  type KindFilter,
  type VersionGate,
} from '../store/outbox-store';
import {
  acquireConnection,
  closeConnection,
  destroyConnection,
  discardConnection,
} from './connection';
import {
  isClientReadTimeout,
  isConnectionError,
  isTimeoutError,
  isTransientDbError,
  sqlstateOf,
} from './db-errors';
import { DeadlineExceededError, remainingBudget, unwrap, untilDeadline } from './deadline';
import {
  classifySafely,
  executeHandler,
  HandlerNotStartedError,
  type ExecutionResult,
  type HandlerSession,
} from './execute-handler';
import { sanitizeErrorMessage, type MessageRedactor } from './sanitize-message';
import { serializeError } from './serialize-error';
import {
  isNudgeId,
  readNudgeIds,
  MAX_IDS_PER_BATCH,
  MAX_IDS_PER_NUDGE,
  MAX_MESSAGES_PER_BATCH,
  MAX_QUEUE_DELAY_SECONDS,
  type Clock,
  type LaneConnection,
  type OutboxDb,
  type OutboxMessage,
  type QueueSender,
} from './types';

export type TransitionHook = (tx: OutboxDb, event: TransitionHookEvent) => Promise<void>;

export interface TransitionHookEvent {
  job: ClaimedJob;
  transition: Transition;
}

export interface RuntimeConfig {
  registry: JobRegistry;
  /** Lanes that take turns between tenants. */
  fairLanes: ReadonlySet<string>;
  deps: unknown;
  connect: () => Promise<LaneConnection>;
  lanes: number;
  queues: Readonly<Record<string, QueueSender>>;
  recordNudges: boolean;
  onTransition: TransitionHook | undefined;
  emit: Emit;
  clock: Clock;
  redact: MessageRedactor | undefined;
  warnAtStreak: number | undefined;
  settleRetry: {
    attempts: number;
    delaysMs: readonly number[];
    lockTimeoutMs: number;
    /** One settlement's whole budget, retries included; inside the lease margin. */
    budgetMs: number;
  };
  /** This deploy's version gate; claims skip jobs a newer deploy enqueued. */
  version: VersionGate | undefined;
}

export interface Budget {
  maxJobs: number;
  deadlineMs: number;
}

export interface OutcomeTally {
  claimed: number;
  succeeded: number;
  retrying: number;
  dead: number;
  cancelled: number;
  leaseLost: number;
  settleFailed: number;
}

export interface RunReport extends OutcomeTally {
  byKind: Record<string, OutcomeTally>;
  /** Runtime faults, not handler failures. */
  errored: number;
  erroredSamples: string[];
  reachedLimit: boolean;
  reachedDeadline: boolean;
}

/**
 * Where each connection's tenant rotation stands, by connection index. Handlers keep one per drain
 * scope for the isolate's lifetime; the runtime itself lives for one invocation. Losing it only
 * affects order.
 */
export type FairRotation = {
  /** The tenant last served, `''` for untenanted. Undefined = not yet read from the database. */
  cursor?: string | null;
  /** In a scope that also covers ordinary lanes: they go first on the next claim. */
  ordinaryNext?: boolean;
}[];

type TurnClaim = { job: ClaimedJob; claimedAtMs: number } | 'dry' | 'deadline';

type TallyKey = keyof OutcomeTally;

const emptyTally = (): OutcomeTally => ({
  claimed: 0,
  succeeded: 0,
  retrying: 0,
  dead: 0,
  cancelled: 0,
  leaseLost: 0,
  settleFailed: 0,
});

export const emptyReport = (): RunReport => ({
  ...emptyTally(),
  byKind: {},
  errored: 0,
  erroredSamples: [],
  reachedLimit: false,
  reachedDeadline: false,
});

const MAX_ERROR_SAMPLES = 5;

function tally(report: RunReport, kind: string, key: TallyKey) {
  report[key]++;
  // Own properties only: a legal kind such as `constructor` must not resolve to `Object`.
  const forKind = Object.hasOwn(report.byKind, kind)
    ? report.byKind[kind]!
    : (report.byKind[kind] = emptyTally());
  forKind[key]++;
}

function recordError(report: RunReport, error: unknown) {
  report.errored++;

  if (report.erroredSamples.length < MAX_ERROR_SAMPLES) {
    report.erroredSamples.push(errorMessage(error));
  }
}

export type Trigger = 'nudge' | 'sweep' | 'drain' | 'recovery';

/** What an event reports about a database fault. */
const dbFault = (error: unknown) => ({
  dbCode: sqlstateOf(error),
  transient: isTransientDbError(error),
  error: serializeError(error),
});

/** A settlement that ran out of time: its outcome is unknown, and left to recovery. */
const settlementExpired = (claimed: ClaimedJob): OutboxEvent => ({
  type: 'settle_failed',
  jobId: claimed.id,
  kind: claimed.kind,
  attemptNo: claimed.attemptNo,
  dbCode: null,
  transient: true,
  error: serializeError(new Error('settlement deadline exceeded; outcome left to recovery')),
});

interface SettleContext {
  thrown: boolean;
  recovered: boolean;
  trigger: Trigger;
}

class HookError extends Error {
  constructor(readonly original: unknown) {
    super('onTransition hook failed', { cause: original });
  }
}

/** The handler's `ok({ commit })` callback threw inside the settle transaction. */
class CommitError extends Error {
  constructor(readonly original: unknown) {
    super('ok({ commit }) failed', { cause: original });
  }
}

class LeaseLostRollback extends Error {}

interface Settlement {
  /** `clock.nowMs()` value after which nothing more is attempted. */
  readonly deadlineAt: number;
  /** Shared by the write, reconnects and any fallback transition. */
  retries: number;
  /** Set by the watchdog: the work may still unwind, but must not act or report. */
  abandoned: boolean;
}

/** One connection at a time, owned by the runtime for an invocation. */
interface Lane {
  readonly db: OutboxDb;
  /** Holds a live connection and was not retired. */
  readonly usable: boolean;
  /** Its connection reports a dead session (`LaneConnection.isBroken`). */
  readonly broken: boolean;
  /** Before each claim: reconnects a lane whose reconnect failed or whose session died; false once retired. */
  ready(deadlineAt: number): Promise<boolean>;
  /** Drop a suspect session immediately, even if there is no time left to retry. */
  discard(): Promise<void>;
  /** Destroys the session, then acquires a replacement. */
  replace(deadlineAt: number): Promise<void>;
  /** Destroys the session; the lane claims nothing more this invocation. */
  retire(): Promise<void>;
  /** `work` on this lane's session, bounded: past the deadline the lane retires and this throws. */
  bounded<T>(work: () => PromiseLike<T>, deadlineAt: number, what: string): Promise<T>;
  close(): Promise<void>;
}

type PersistResult = 'applied' | 'lease_lost' | 'hook_failed' | 'settle_failed' | CommitError;

interface NudgeVia {
  /** The idle lane that just settled: bookkeeping runs on it, bounded, and retires it on expiry. */
  lane?: Lane;
  /** The deadline this nudge (its send and bookkeeping) must not outlive. */
  deadlineAt?: number;
  /** Shared across every producer group, lane, chunk and optional stamp. */
  remaining?: () => number;
  /** A continuation's revocable handle, still owned by the timed handler. */
  handler?: HandlerSession;
  /** Keep the handoff cooldown current even with recordNudges off, only for this route's kinds. */
  recordKinds?: readonly string[];
  /** Count only redirects to another deployment, independent of delivery attempts. */
  versionRedirect?: number;
}

/** Jobs that wake together. */
export interface NudgeGroup {
  jobs: readonly { id: string; kind?: string }[];
  delaySeconds: number;
  /** The delay's absolute end: earlier sends may consume part of it. */
  wakeAt?: number;
}

/** One queue message to be. */
interface Envelope {
  ids: string[];
  delaySeconds: number;
  wakeAt?: number | undefined;
}

// Never settle past the lease: recovery may take the job over from then on.
const SETTLE_SAFETY_MS = 2_000;

// The watchdog fires just after the native timeouts should have.
const WATCHDOG_SLACK_MS = 1_000;

export const QUEUE_SEND_TIMEOUT_MS = 10_000;

// Settling a claim_late attempt: brief, fenced, and independent of the spent lease.
const CLAIM_LATE_SETTLE_MS = 5_000;

/** A claimed job starts only if this much lease and deadline remain after its timeout and grace. */
export const MIN_SETTLE_WINDOW_MS = 10_000;

/** For a phase called without an invocation deadline (direct runtime use, operator paths). */
export const DEFAULT_PHASE_DEADLINE_MS = 60_000;

/** Recovery's share of an invocation when none is given: count-limited *and* time-limited. */
export const DEFAULT_RECOVERY_BUDGET_MS = 120_000;

export interface Scope {
  lane?: string;
  kinds?: readonly string[];
}

const RENUDGE_DELAY_SECONDS = 5;
const MAX_VERSION_REDIRECT_SECONDS = 15 * 60;
const MAX_VERSION_REDIRECT_EXPONENT = Math.ceil(
  Math.log2(MAX_VERSION_REDIRECT_SECONDS / RENUDGE_DELAY_SECONDS),
);

// Tenants one fair claim looks at: about 96 index probes, two per kind and tenant. Then once more, wider.
const FAIR_WALK_PROBES = 96;
const MIN_FAIR_WALK = 4;
const WIDE_FAIR_WALK = 256;
const MAX_FAIR_LOCKED = 2;

// One platform invocation window: a handed-off nudge has run, or been re-sent, by then. Within
// it the cron does not hand the same job off again, so a backlog cannot pile up duplicates.
export const HANDOFF_COOLDOWN_MS = 15 * 60_000;

// Longer than one drain message waits for the next: Cloudflare holds a batch for at most 60 s.
export const DRAIN_ACTIVE_MS = 90_000;

export function createRuntime(config: RuntimeConfig) {
  const { registry, emit, clock } = config;
  const gate = config.version ? { version: config.version } : {};

  // Lane names are caller strings: `constructor` must not resolve to an inherited member.
  const queueFor = (lane: string) =>
    Object.hasOwn(config.queues, lane) ? config.queues[lane] : undefined;

  const phaseDeadline = (options: { deadlineAt?: number | undefined }) =>
    options.deadlineAt ?? clock.nowMs() + DEFAULT_PHASE_DEADLINE_MS;

  const claimableKinds = registry.claimable();
  const registeredKinds = claimableKinds.map((k) => k.kind);
  const cronOnlyKinds = claimableKinds.filter(({ kind }) => !queueFor(registry.laneOf(kind)!));
  const cronOnly = new Set(cronOnlyKinds.map((k) => k.kind));

  const isFair = (k: KindFilter) => config.fairLanes.has(registry.laneOf(k.kind)!);

  const kindFilter = (remainingMs: number, scope: Scope, sweepMs = 0): KindFilter[] => {
    // As for a targeted nudge, checkout may use spare settlement margin. Only extend
    // cron-only claims that fit the configured sweep. runClaimed checks again after SQL.
    const cronWindow = Math.min(sweepMs, remainingMs + LEASE_MARGIN_MS - MIN_SETTLE_WINDOW_MS);
    return claimableKinds
      .filter((k) => scope.lane === undefined || registry.laneOf(k.kind) === scope.lane)
      .filter((k) => scope.kinds === undefined || scope.kinds.includes(k.kind))
      .map((k) => ({
        ...k,
        fits: k.leaseMs <= remainingMs || (k.leaseMs <= cronWindow && cronOnly.has(k.kind)),
      }));
  };

  async function withLanes<T>(
    count: number,
    work: (lane: Lane, index: number) => Promise<T>,
    deadlineAt: number = clock.nowMs() + DEFAULT_PHASE_DEADLINE_MS,
  ) {
    const settled = await Promise.allSettled(
      Array.from({ length: Math.max(1, count) }, async (_, index) => {
        // Release each lane independently so queued checkouts can reuse a smaller pool.
        const lane = await openLane(deadlineAt);
        try {
          return await work(lane, index);
        } finally {
          await lane.close();
        }
      }),
    );
    return settled.map((result) => {
      if (result.status === 'rejected') throw result.reason;
      return result.value;
    });
  }

  /** One bounded statement on a short-lived lane: its session is destroyed if it overruns. */
  async function onOneLane<T>(
    what: string,
    deadlineAt: number,
    read: (db: OutboxDb) => PromiseLike<T>,
  ): Promise<T> {
    const [result] = await withLanes(
      1,
      (lane) => lane.bounded(() => read(lane.db), deadlineAt, what),
      deadlineAt,
    );

    return result as T;
  }

  /** Acquisition bounded by `deadlineAt`; a connection that arrives after it is destroyed. */
  async function acquire(deadlineAt: number, isWanted: () => boolean = () => true) {
    const connection = await acquireConnection(() => config.connect(), clock, deadlineAt);

    if (!isWanted()) {
      discardConnection(connection);

      throw new Error('runtime: lane was retired while reconnecting');
    }

    return connection;
  }

  /**
   * A lane owns one connection at a time. A runaway or timed-out session is destroyed — never
   * returned to a pool — *before* its replacement is acquired, so a one-client pool still works.
   */
  async function openLane(deadlineAt: number): Promise<Lane> {
    const remaining = remainingBudget(clock, deadlineAt);
    let connection: LaneConnection | null = await acquire(deadlineAt);
    let generation = 0;
    let retired = false;

    const discard = async () => {
      const stale = connection;
      connection = null;
      const mine = ++generation;

      if (stale) {
        await destroyConnection(stale, remaining());
      }
      return mine;
    };

    const lane: Lane = {
      get db(): OutboxDb {
        if (!connection) {
          throw new Error('runtime: lane has no connection');
        }

        return connection.db;
      },
      get usable() {
        return connection !== null && !retired;
      },
      get broken() {
        return connection?.isBroken?.() === true;
      },
      ready: async (readyBy) => {
        if (retired) {
          return false;
        }

        // A session that died while idle would fail the claim: replace it first.
        if (connection?.isBroken?.() === true) {
          await discard();
        }

        if (connection) {
          return true;
        }

        const mine = generation;

        try {
          connection = await acquire(readyBy, () => !retired && generation === mine);

          return true;
        } catch (error) {
          emit({ type: 'infra_error', operation: 'run_job', ...dbFault(error) });

          return false;
        }
      },
      discard: async () => {
        await discard();
      },
      replace: async (readyBy) => {
        const mine = await discard();
        // A timed-out clock check may still be unwinding while settlement takes the lane.
        if (retired || generation !== mine) throw new Error('runtime: lane replacement superseded');
        connection = await acquire(readyBy, () => !retired && generation === mine);
      },
      retire: async () => {
        retired = true;
        await discard();
      },
      bounded: async (work, until, what) => {
        const running = Promise.resolve().then(work);
        const result = await untilDeadline(clock, running, until);

        if (!result.done || isConnectionError(result.error)) {
          // Abandoning a query and returning its session to a pool is unsafe: destroy it.
          await lane.retire();
        }

        return unwrap(result, what);
      },
      close: async () => {
        const open = connection;
        connection = null;

        if (open) {
          await closeConnection(open, undefined, remaining());
        }
      },
    };

    return lane;
  }

  /**
   * One absolute deadline for a settlement: shared by its retries, reconnects, fallbacks and
   * read-back, never reset. It never runs past the lease (less a safety margin).
   */
  function startSettlement(leaseEndsAtMs?: number, invocationDeadlineAt?: number): Settlement {
    const deadlineAt = Math.min(
      clock.nowMs() + config.settleRetry.budgetMs,
      leaseEndsAtMs === undefined ? Infinity : leaseEndsAtMs - SETTLE_SAFETY_MS,
      invocationDeadlineAt ?? Infinity,
    );

    return { deadlineAt, retries: 0, abandoned: false };
  }

  const remainingOf = (settlement: Settlement) =>
    settlement.abandoned ? 0 : settlement.deadlineAt - clock.nowMs();

  async function runClaimed(
    lane: Lane,
    claimed: ClaimedJob,
    report: RunReport,
    trigger: Trigger,
    claimedAtMs: number,
    deadlineAt: number,
  ) {
    tally(report, claimed.kind, 'claimed');
    const job = registry.get(claimed.kind);

    if (!job) {
      throw new Error(`runtime: claimed unregistered kind ${claimed.kind}`);
    }

    const leaseEndsAtMs = claimedAtMs + job.leaseMs;
    const startedAtMs = clock.nowMs();
    // Fit was decided before the claim's await: a slow reply can leave too little lease (or
    // invocation) to run and settle. Never start user code then — its side effects could
    // overlap recovery's retry. The attempt closes as claim_late, charging nothing.
    const needMs = job.timeoutMs + job.graceMs + MIN_SETTLE_WINDOW_MS;

    if (leaseEndsAtMs - startedAtMs < needMs || deadlineAt - startedAtMs < needMs) {
      emit({
        type: 'claim_late',
        jobId: claimed.id,
        kind: claimed.kind,
        attemptNo: claimed.attemptNo,
        claimLatencyMs: startedAtMs - claimedAtMs,
      });

      // The lease and the window may both be spent already; the settle is fenced by the lease
      // token (recovery taking over yields lease_lost), so it gets a short window of its own.
      await settle(
        lane,
        job,
        claimed,
        { type: 'claim_late' },
        report,
        { thrown: false, recovered: false, trigger },
        { deadlineAt: clock.nowMs() + CLAIM_LATE_SETTLE_MS, retries: 0, abandoned: false },
      );

      return;
    }

    let handlerDb = lane.db;
    let execution: ExecutionResult;
    try {
      execution = await executeHandler({
        job,
        claimed,
        db: handlerDb,
        discardDb: () => {
          if (lane.usable && lane.db === handlerDb) void lane.discard();
        },
        replaceDb: async (toHandler) => {
          await lane.replace(Math.min(leaseEndsAtMs, deadlineAt));
          if (toHandler) handlerDb = lane.db;
          return lane.db;
        },
        deps: config.deps,
        clock,
      });
    } catch (error) {
      if (!(error instanceof HandlerNotStartedError)) throw error;

      // No application code ran. Give the job back uncharged, rather than let its lease run out
      // and count as a crash. Settlement reconnects, and retries, on its own budget.
      recordError(report, error.original);
      emit({ type: 'infra_error', operation: 'run_job', ...dbFault(error.original) });
      await settle(
        lane,
        job,
        claimed,
        { type: 'claim_late' },
        report,
        { thrown: false, recovered: false, trigger },
        startSettlement(leaseEndsAtMs, deadlineAt),
        // A reconnect may still be in flight: it must not hand its session to this settlement.
        true,
      );

      return;
    }

    if ('thrown' in execution) {
      emit({
        type: 'handler_threw',
        jobId: claimed.id,
        kind: claimed.kind,
        attemptNo: claimed.attemptNo,
        error: serializeError(execution.thrown),
      });
    }

    if (execution.outcome.type === 'timeout') {
      emit({
        type: 'handler_timeout',
        jobId: claimed.id,
        kind: claimed.kind,
        attemptNo: claimed.attemptNo,
        timeoutMs: job.timeoutMs,
      });
    }

    await settle(
      lane,
      job,
      claimed,
      execution.outcome,
      report,
      { thrown: 'thrown' in execution, recovered: false, trigger },
      startSettlement(leaseEndsAtMs, deadlineAt),
      // Socket errors can come from the handler's provider. Trust the connector's health
      // check, except for an abandoned handler or a driver read timeout on this session.
      execution.runaway ||
        (lane.usable && lane.db === handlerDb && isClientReadTimeout(execution.thrown)),
    );
  }

  /**
   * Native timeouts bound SQL; this watchdog bounds everything else a settlement waits on —
   * connection acquisition, hooks and commit callbacks between statements. When it fires the
   * outcome is unknown (a timeout doesn't prove rollback): the lane's session is destroyed, the
   * lane retires, and recovery resolves the job through the fenced settle path.
   */
  async function settle(
    lane: Lane,
    job: AnyJob,
    claimed: ClaimedJob,
    outcome: SettleOutcome,
    report: RunReport,
    context: SettleContext,
    settlement: Settlement,
    discardSession = false,
  ) {
    const work = (async () => {
      if (discardSession) {
        await lane.discard();
      }

      return persistOutcome(lane, job, claimed, outcome, context, settlement);
    })();
    // A late rejection of abandoned work must not surface as unhandled.
    work.catch(() => undefined);

    // A settlement whose deadline already passed still gets the slack to report settle_failed
    // itself; the watchdog is for work that can't return, not for work that's merely late.
    const raced = await untilDeadline(
      clock,
      work,
      Math.max(settlement.deadlineAt, clock.nowMs()) + WATCHDOG_SLACK_MS,
    );

    if (!raced.done) {
      settlement.abandoned = true;
      tally(report, claimed.kind, 'settleFailed');
      emit(settlementExpired(claimed));
      await lane.retire();

      return;
    }

    if (raced.error !== undefined) {
      throw raced.error;
    }

    const settled = raced.value!;

    return afterSettle(
      job,
      claimed,
      settled.transition,
      settled.result,
      report,
      settled.context,
      lane,
      settlement,
    );
  }

  // Settle failures retry the SQL, never the handler; a settle that keeps failing is left to recovery.
  async function persistOutcome(
    lane: Lane,
    job: AnyJob,
    claimed: ClaimedJob,
    outcome: SettleOutcome,
    context: SettleContext,
    settlement: Settlement,
  ): Promise<{ transition: Transition; result: PersistResult; context: SettleContext }> {
    const budget: JobBudgetState = {
      id: claimed.id,
      spentAttempts: claimed.spentAttempts,
      codeStreak: claimed.codeStreak,
      lastErrorCode: claimed.lastErrorCode,
      stickyCode: claimed.stickyCode ?? null,
    };

    const decide = (decided: SettleOutcome) =>
      sanitize(
        decideTransition({
          outcome: decided,
          job: budget,
          policy: job.retry,
          timing: { graceMs: job.graceMs },
        }),
      );
    let current = outcome;
    let classified = context.thrown;
    for (;;) {
      const transition = decide(current);
      const commit = current.type === 'ok' ? current.commit : undefined;
      const result = await persist(lane, claimed, transition, settlement, {
        hooked: true,
        requireExpiredLease: context.recovered,
        ...(commit ? { commit } : {}),
      });

      if (result instanceof CommitError) {
        emitWhileLive(settlement, {
          type: 'handler_threw',
          jobId: claimed.id,
          kind: claimed.kind,
          attemptNo: claimed.attemptNo,
          error: serializeError(result.original),
        });
        // A classifier may supply one compensating commit. If that one fails, still
        // honour a plain outcome, but never enter a chain of replacement callbacks.
        current = classifySafely(job, result.original);
        if (classified && current.type === 'ok' && current.commit) {
          current = defaultClassify(result.original);
        }
        classified = true;
        continue;
      }

      if (result === 'hook_failed') {
        // The fallback spends an attempt without calling a failing hook again.
        const fallback = decide(retry({ code: HOOK_FAILED_CODE }));
        const applied = await persist(lane, claimed, fallback, settlement, {
          hooked: false,
          requireExpiredLease: context.recovered,
        });

        return { transition: fallback, result: applied, context: { ...context, thrown: true } };
      }

      return { transition, result, context: { ...context, thrown: classified } };
    }
  }

  function emitWhileLive(settlement: Settlement, event: OutboxEvent) {
    // Abandoned work may still unwind; the watchdog already reported its settlement.
    if (!settlement.abandoned) {
      emit(event);
    }
  }

  function sanitize(transition: Transition): Transition {
    if ('code' in transition && transition.message !== null) {
      return { ...transition, message: sanitizeErrorMessage(transition.message, config.redact) };
    }

    return transition;
  }

  async function persist(
    lane: Lane,
    claimed: ClaimedJob,
    transition: Transition,
    settlement: Settlement,
    options: {
      hooked: boolean;
      requireExpiredLease: boolean;
      commit?: (tx: OutboxDb) => Promise<void>;
    },
  ): Promise<PersistResult> {
    const hook = options.hooked ? config.onTransition : undefined;
    const { commit } = options;
    const fenced = hook !== undefined || commit !== undefined;
    const settleInput = {
      jobId: claimed.id,
      leaseToken: claimed.leaseToken,
      transition,
      now: clock.dbNow(),
      requireExpiredLease: options.requireExpiredLease,
    };

    const deadlineFailure = () => {
      emitWhileLive(settlement, settlementExpired(claimed));

      return 'settle_failed' as const;
    };

    // A dropped connection or a timeout leaves the write's fate unknown: neither proves rollback,
    // so a later lease_lost may be our own commit.
    let ambiguous = false;
    const resolve = async (result: 'applied' | 'lease_lost') => {
      if (result === 'lease_lost' && ambiguous) {
        if (remainingOf(settlement) <= 0) {
          return deadlineFailure();
        }

        const landed = await readAttemptOutcome(lane.db, settleInput);

        return landed === transition.attemptOutcome ? 'applied' : 'lease_lost';
      }

      return result;
    };

    for (;;) {
      if (remainingOf(settlement) <= 0) {
        return deadlineFailure();
      }

      try {
        // A replacement checkout can itself fail during a failover. Keep it inside
        // this retry loop and subtract its time before setting the native timeouts.
        if (!lane.usable || lane.broken) {
          await lane.replace(settlement.deadlineAt);
        }
        const remaining = remainingOf(settlement);
        if (remaining <= 0) return deadlineFailure();

        // When there is time for backoff and another try, a single lock wait must
        // not run into the transaction timeout and kill the entire session.
        const nextDelay = config.settleRetry.delaysMs[settlement.retries] ?? 8_000;
        const canRetry =
          settlement.retries < config.settleRetry.attempts && remaining > 3 * nextDelay;
        const lockBudget = canRetry ? remaining / 2 : remaining;
        // Every settlement is one transaction under native timeouts derived from what is left of
        // the shared deadline: a stuck lock, statement or idle callback can't outlive it.
        const result = await lane.db
          .transaction(async (tx) => {
            await setSettlementTimeouts(tx, {
              transactionMs: remaining,
              statementMs: remaining,
              lockMs: Math.min(config.settleRetry.lockTimeoutMs, lockBudget),
            });

            // App rows (hook) before the job row (settle), the order business transactions take:
            // settling first deadlocks with an enqueue whose ON CONFLICT waits on the job-row write.
            if (fenced && !(await isLeaseHeld(tx, settleInput))) {
              return 'lease_lost' as const;
            }

            if (commit) {
              try {
                await commit(tx);
              } catch (error) {
                throw new CommitError(error);
              }
            }

            if (hook) {
              try {
                await hook(tx, { job: claimed, transition });
              } catch (error) {
                throw new HookError(error);
              }
            }

            const settled = await settleJob(tx, settleInput);

            if (settled === 'lease_lost' && fenced) {
              // Lost between the check and the write: roll the hook's writes back too.
              throw new LeaseLostRollback();
            }

            return settled;
          })
          .catch((error: unknown) => {
            if (error instanceof LeaseLostRollback) return 'lease_lost' as const;
            throw error;
          });

        return await resolve(result);
      } catch (error) {
        if (settlement.abandoned) return 'settle_failed';
        if (!lane.usable && error instanceof DeadlineExceededError) return deadlineFailure();

        const fault =
          error instanceof HookError || error instanceof CommitError ? error.original : error;
        const transient = isTransientDbError(fault);
        const disconnected = isConnectionError(fault);

        if (transient && settlement.retries < config.settleRetry.attempts) {
          if (
            lane.usable &&
            (disconnected || isTimeoutError(fault) || sqlstateOf(fault) === '40003')
          ) {
            ambiguous = true;
          }

          if (disconnected && lane.usable) {
            await lane.discard();
          }

          if (remainingOf(settlement) <= 0) return deadlineFailure();

          const base = config.settleRetry.delaysMs[settlement.retries] ?? 8_000;
          settlement.retries++;
          emit({
            type: 'settle_retried',
            jobId: claimed.id,
            kind: claimed.kind,
            dbCode: sqlstateOf(fault),
            retry: settlement.retries,
          });
          // Up to +25% jitter so lanes that failed together don't retry together, never past the deadline.
          const delay = Math.round(base * (1 + Math.random() * 0.25));
          await clock.sleep(Math.max(0, Math.min(delay, remainingOf(settlement))));
          continue;
        }

        // No retry left: a connection fault still invalidates the session. In particular a
        // client read timeout does not prove that Drizzle's ROLLBACK reached PostgreSQL.
        if (disconnected) {
          await lane.retire();
          emitWhileLive(settlement, {
            type: 'settle_failed',
            jobId: claimed.id,
            kind: claimed.kind,
            attemptNo: claimed.attemptNo,
            ...dbFault(fault),
          });
          return 'settle_failed';
        }

        // Permanent checkout errors belong to the caller's infrastructure reporting.
        if (!lane.usable && !transient) throw error;

        if (error instanceof CommitError) {
          return error;
        }

        if (error instanceof HookError) {
          emitWhileLive(settlement, {
            type: 'hook_failed',
            jobId: claimed.id,
            kind: claimed.kind,
            to: transition.to,
            error: serializeError(fault),
          });

          return 'hook_failed';
        }

        emitWhileLive(settlement, {
          type: 'settle_failed',
          jobId: claimed.id,
          kind: claimed.kind,
          attemptNo: claimed.attemptNo,
          ...dbFault(fault),
        });

        return 'settle_failed';
      }
    }
  }

  function recordLostLease(report: RunReport, job: Pick<ClaimedJob, 'id' | 'kind' | 'attemptNo'>) {
    tally(report, job.kind, 'leaseLost');
    emit({ type: 'lease_lost', jobId: job.id, kind: job.kind, attemptNo: job.attemptNo });
  }

  async function afterSettle(
    job: AnyJob,
    claimed: ClaimedJob,
    transition: Transition,
    result: PersistResult,
    report: RunReport,
    context: SettleContext,
    lane: Lane,
    settlement: Settlement,
  ) {
    if (result === 'settle_failed' || result === 'hook_failed' || result instanceof CommitError) {
      tally(report, claimed.kind, 'settleFailed');

      return;
    }

    if (result === 'lease_lost') {
      recordLostLease(report, claimed);
      return;
    }

    tally(report, claimed.kind, transition.to);
    emit(transitionEvent(job, claimed, transition, context));

    if (
      (transition.to === 'retrying' || transition.to === 'dead') &&
      config.warnAtStreak !== undefined &&
      transition.codeStreak === config.warnAtStreak
    ) {
      emit({
        type: 'attempt_threshold',
        jobId: claimed.id,
        kind: claimed.kind,
        code: transition.code,
        codeStreak: transition.codeStreak,
        threshold: config.warnAtStreak,
      });
    }

    if (transition.to === 'retrying') {
      // The lane is idle again: its own session records the nudge, and the send shares the deadline.
      await nudgeJobs(
        [{ id: claimed.id, kind: claimed.kind }],
        Math.ceil(transition.delayMs / 1_000),
        {
          ...(lane.usable ? { lane } : {}),
          deadlineAt: settlement.deadlineAt,
        },
      );
    }
  }

  function transitionEvent(
    job: AnyJob,
    claimed: ClaimedJob,
    transition: Transition,
    context: SettleContext,
  ): OutboxEvent {
    const failing = 'code' in transition;
    const charged = transition.attemptOutcome === 'lease_expired' ? 0 : 1;

    return {
      type: 'transition',
      severity:
        transition.to === 'dead'
          ? 'error'
          : transition.to === 'retrying' && context.thrown
            ? 'warn'
            : 'info',
      jobId: claimed.id,
      kind: claimed.kind,
      tenantKey: claimed.tenantKey,
      correlationId: claimed.correlationId,
      attemptNo: claimed.attemptNo,
      to: transition.to,
      reason: transition.to === 'dead' || transition.to === 'cancelled' ? transition.reason : null,
      code: failing ? transition.code : null,
      codeStreak: failing ? transition.codeStreak : 0,
      attemptsUsed: claimed.spentAttempts + charged,
      maxAttempts: attemptCeiling(
        job.retry,
        transition.attemptOutcome === 'retry' || transition.attemptOutcome === 'timeout'
          ? transition.code
          : null,
        (failing ? transition.stickyCode : undefined) ?? claimed.stickyCode ?? null,
      ),
      delayMs: transition.to === 'retrying' ? transition.delayMs : null,
      recovered: context.recovered,
      trigger: context.trigger,
    };
  }

  // Best effort: the cron sweep is the backstop, so a failure is an event, never a throw.
  const nudgeJobs = (jobs: NudgeGroup['jobs'], delaySeconds = 0, via: NudgeVia = {}) =>
    nudgeGroups([{ jobs, delaySeconds }], via);

  async function nudgeGroups(groups: readonly NudgeGroup[], via: NudgeVia = {}) {
    const byLane = new Map<string, Envelope[]>();

    let invalidCount = 0;
    for (const { jobs, delaySeconds, wakeAt } of groups) {
      const laneIds = new Map<string, string[]>();
      for (const job of jobs) {
        if (!isNudgeId(job.id)) {
          invalidCount++;
          continue;
        }
        const lane = job.kind === undefined ? 'default' : (registry.laneOf(job.kind) ?? 'default');
        const ids = laneIds.get(lane) ?? [];
        ids.push(job.id);
        laneIds.set(lane, ids);
      }
      for (const [lane, ids] of laneIds) {
        const envelopes = byLane.get(lane) ?? [];
        envelopes.push(...envelopesOf(ids, delaySeconds, wakeAt));
        byLane.set(lane, envelopes);
      }
    }

    if (invalidCount > 0) emit({ type: 'nudge_invalid_ids', count: invalidCount });

    for (const [lane, envelopes] of byLane) {
      if (via.remaining?.() === 0) break;
      await sendNudges(lane, envelopes, via);
    }
  }

  function envelopesOf(ids: readonly string[], delaySeconds: number, wakeAt?: number) {
    // A non-finite delay sends now rather than dropping the nudge (an early nudge is a harmless miss).
    const delay = Number.isFinite(delaySeconds)
      ? Math.min(MAX_QUEUE_DELAY_SECONDS, Math.max(0, Math.ceil(delaySeconds)))
      : 0;
    const envelopes: Envelope[] = [];

    for (let i = 0; i < ids.length; i += MAX_IDS_PER_NUDGE) {
      envelopes.push({ ids: ids.slice(i, i + MAX_IDS_PER_NUDGE), delaySeconds: delay, wakeAt });
    }

    return envelopes;
  }

  const nudgeLane = (
    lane: string,
    ids: readonly string[],
    delaySeconds: number,
    via: NudgeVia = {},
  ) => sendNudges(lane, envelopesOf(ids, delaySeconds), via);

  /** As many envelopes as one queue call may carry. */
  function takeBatch(envelopes: readonly Envelope[], start: number, batched: boolean) {
    if (!batched) return envelopes.slice(start, start + 1);

    let end = start;
    let ids = 0;
    while (end < envelopes.length && end - start < MAX_MESSAGES_PER_BATCH) {
      ids += envelopes[end]!.ids.length;
      if (end > start && ids > MAX_IDS_PER_BATCH) break;
      end++;
    }

    return envelopes.slice(start, end);
  }

  async function sendNudges(lane: string, envelopes: readonly Envelope[], via: NudgeVia = {}) {
    if (envelopes.length === 0) {
      return;
    }

    const queue = queueFor(lane);

    if (!queue) {
      const ids = envelopes.flatMap((envelope) => envelope.ids);
      emit({ type: 'nudge_skipped', ids, lane, reason: 'no_queue' });
      await stampNudges(ids, `no_queue: lane ${lane} has no queue`, via);

      return;
    }

    const batched = typeof queue.sendBatch === 'function';

    for (let i = 0; i < envelopes.length;) {
      if (via.remaining?.() === 0) break;
      const batch = takeBatch(envelopes, i, batched);
      i += batch.length;
      const batchIds = batch.flatMap((envelope) => envelope.ids);

      try {
        // A queue send is not SQL: no database timeout bounds it, so the runtime does.
        const now = clock.nowMs();
        const messages = batch.map(({ ids, delaySeconds, wakeAt }) => {
          const body: Extract<OutboxMessage, { type: 'nudge' }> = { v: 1, type: 'nudge', ids };
          if (via.versionRedirect) body.versionRedirect = via.versionRedirect;
          const delay =
            wakeAt === undefined
              ? delaySeconds
              : Math.min(delaySeconds, Math.max(0, Math.ceil((wakeAt - now) / 1000)));

          return { body, ...(delay > 0 ? { delaySeconds: delay } : {}) };
        });
        const sendDeadlineAt = Math.min(
          via.deadlineAt ?? Infinity,
          now + QUEUE_SEND_TIMEOUT_MS,
          now + (via.remaining?.() ?? Infinity),
        );
        const limitMs = sendDeadlineAt - now;
        if (limitMs <= 0) {
          throw new DeadlineExceededError('queue send');
        }

        const sent = await untilDeadline(
          clock,
          messages.length > 1
            ? queue.sendBatch!(messages)
            : queue.send(
                messages[0]!.body,
                messages[0]!.delaySeconds ? { delaySeconds: messages[0]!.delaySeconds } : undefined,
              ),
          sendDeadlineAt,
        );

        if (!sent.done) {
          throw new Error(`queue send exceeded its ${limitMs}ms deadline`);
        }

        if (sent.error !== undefined) {
          throw sent.error;
        }

        for (const { body, delaySeconds = 0 } of messages) {
          emit({ type: 'nudge_sent', ids: body.ids, lane, delaySeconds });
        }
        await stampNudges(batchIds, null, via);
      } catch (error) {
        const serialized = serializeError(error);
        for (const { ids } of batch) {
          emit({ type: 'nudge_failed', ids, lane, error: serialized });
        }
        await stampNudges(batchIds, serialized.message, via);
      }
    }
  }

  /** Reuse a settling lane. Operator actions have already released their connection. */
  async function stampNudges(ids: readonly string[], error: string | null, via: NudgeVia = {}) {
    if (
      (!config.recordNudges && !via.recordKinds) ||
      (via.deadlineAt !== undefined && clock.nowMs() >= via.deadlineAt) ||
      via.remaining?.() === 0
    ) {
      return;
    }

    const deadlineAt = Math.min(
      phaseDeadline(via),
      clock.nowMs() + (via.remaining?.() ?? Infinity),
    );

    const record = (runner: SqlRunner) =>
      recordNudgeResult(runner, {
        ids,
        ...(via.recordKinds ? { kinds: via.recordKinds } : {}),
        error: error === null ? null : sanitizeErrorMessage(error, config.redact),
        now: clock.dbNow(),
      });

    try {
      if (via.handler) {
        // The outer handler owns the session and its timeout. Never check out
        // another connection while a one-client pool is serving this handler.
        const result = await untilDeadline(clock, record(via.handler.db), deadlineAt);
        if (!result.done) via.handler.discard();
        unwrap(result, 'nudge bookkeeping');
      } else if (via.lane?.usable) {
        // The settlement's transaction has ended: its timeouts no longer apply, so bound it here.
        await via.lane.bounded(() => record(via.lane!.db), deadlineAt, 'nudge bookkeeping');
      } else {
        await onOneLane('nudge bookkeeping', deadlineAt, record);
      }
    } catch (stampError) {
      emit({ type: 'infra_error', operation: 'record_nudge', ...dbFault(stampError) });
    }
  }

  async function processNudge(
    ids: readonly string[],
    budget: Budget,
    scope: Scope = {},
    options: { deadlineAt?: number; versionRedirect?: number; rotation?: FairRotation } = {},
  ) {
    const { rotation = [], ...via } = options;
    const hasFairKinds = kindFilter(Infinity, scope).some(isFair);
    const report = emptyReport();

    const validatedIds = readNudgeIds(ids);
    if (!validatedIds) {
      throw new Error(
        `processNudge: ids must contain 1–${MAX_IDS_PER_NUDGE} UUIDs of 36 characters each`,
      );
    }

    const unique = [...new Set(validatedIds.map((id) => id.toLowerCase()))];
    const started = clock.nowMs();
    // The budget's own window, and never past the invocation's.
    const deadlineAt = Math.min(started + budget.deadlineMs, options.deadlineAt ?? Infinity);
    const laneCount = Math.min(config.lanes, unique.length);

    const renudge: string[] = [];
    const gated: string[] = [];
    let earliestGateExpiry = Infinity;
    // Reserved before the claim's await, so parallel lanes can't overshoot maxJobs.
    let reserved = 0;

    await withLanes(
      laneCount,
      async (lane, index) => {
        const mine = unique.filter((_, i) => i % laneCount === index);

        const slot = (rotation[index] ??= {});
        const indexUnusable = { reported: false };

        /** False once this connection should stop: the rest of its IDs are handed on. */
        const runNamed = async (id: string, position: number) => {
          if (reserved >= budget.maxJobs) {
            renudge.push(...mine.slice(position));
            return false;
          }

          // Reserved synchronously, before any await, so parallel lanes can't overshoot maxJobs.
          reserved++;

          // A retired lane (settlement watchdog) hands its share to the next invocation.
          if (!(await lane.ready(deadlineAt))) {
            reserved--;
            renudge.push(...mine.slice(position));
            return false;
          }

          const remaining = deadlineAt - clock.nowMs();
          // A lease starts after checkout. Its spare settlement margin can absorb
          // checkout time. runClaimed checks the actual deadline after SQL.
          const kinds = kindFilter(remaining + (LEASE_MARGIN_MS - MIN_SETTLE_WINDOW_MS), scope);
          if (kinds.length > 0 && !kinds.some((kind) => kind.fits)) {
            reserved--;
            // No job on this route can start. Hand the whole tail off without a claim per ID.
            emit({ type: 'nudge_miss', jobId: id, result: 'over_budget' });
            renudge.push(...mine.slice(position));
            return false;
          }
          const claimedAtMs = clock.nowMs();
          const [result] = await lane.bounded(
            () =>
              claimByIds(lane.db, {
                ...gate,
                ids: [id],
                kinds,
                leaseToken: uuidv7(),
                now: clock.dbNow(),
              }),
            deadlineAt,
            'claim',
          );

          if (!result) {
            reserved--;
            return true;
          }

          if (result.result !== 'claimed') {
            reserved--;
            emit({ type: 'nudge_miss', jobId: id, result: result.result });

            if (result.result === 'newer_version') {
              gated.push(id);
              earliestGateExpiry = Math.min(
                earliestGateExpiry,
                claimedAtMs + result.gateRemainingMs,
              );
            } else if (result.result === 'over_budget' || result.result === 'locked') {
              renudge.push(id);
            }

            return true;
          }

          await runClaimed(lane, result.job, report, 'nudge', claimedAtMs, deadlineAt);

          return true;
        };

        const turnKinds = () =>
          kindFilter(
            deadlineAt - clock.nowMs() + (LEASE_MARGIN_MS - MIN_SETTLE_WINDOW_MS),
            scope,
          ).filter(isFair);

        // After each ID, one job of the next waiting tenant. The named job goes first, so no nudge is
        // spent on another job: many due jobs never had a nudge of their own to give back.
        const giveTurn = async () => {
          if (reserved >= budget.maxJobs || !turnKinds().some((k) => k.fits)) return;
          reserved++;
          let claimed: TurnClaim = 'dry';

          try {
            if (await lane.ready(deadlineAt)) {
              // Without a turn to give, stop: each waiting job still has its own nudge, or cron.
              claimed = await claimRotating(lane, slot, turnKinds(), 'nudge', deadlineAt, {
                indexUnusable,
                fallback: async () => 'dry',
              });
            }

            if (claimed === 'dry' || claimed === 'deadline') {
              reserved--;
            } else {
              const { job, claimedAtMs } = claimed;
              await runClaimed(lane, job, report, 'nudge', claimedAtMs, deadlineAt);
            }
          } catch (error) {
            // Not thrown: that would redeliver a message whose own jobs are done.
            recordError(report, error);
            emit({ type: 'infra_error', operation: 'run_job', ...dbFault(error) });
          }
        };

        for (const [position, id] of mine.entries()) {
          if (!(await runNamed(id, position))) break;
          if (hasFairKinds) await giveTurn();
        }
      },
      deadlineAt,
    );

    const route = scope.lane ?? 'default';
    if (renudge.length > 0) {
      if (options.deadlineAt !== undefined && clock.nowMs() >= options.deadlineAt) {
        throw new DeadlineExceededError('queue invocation');
      }
      await nudgeLane(route, renudge, RENUDGE_DELAY_SECONDS, {
        ...via,
        recordKinds: kindFilter(Infinity, scope).map((kind) => kind.kind),
      });
    }
    if (gated.length > 0) {
      // A fresh message resets Cloudflare's attempts. Carry backoff only on the IDs
      // that missed the version gate, leaving ordinary handoffs on their short delay.
      const exponent = Math.min(options.versionRedirect ?? 0, MAX_VERSION_REDIRECT_EXPONENT);
      const untilExpiry = Math.max(1, Math.ceil((earliestGateExpiry - clock.nowMs()) / 1_000));
      const delay = Math.min(
        MAX_VERSION_REDIRECT_SECONDS,
        RENUDGE_DELAY_SECONDS * 2 ** exponent,
        untilExpiry,
      );
      await nudgeLane(route, gated, delay, {
        ...via,
        recordKinds: kindFilter(Infinity, scope).map((kind) => kind.kind),
        versionRedirect: Math.min(exponent + 1, MAX_VERSION_REDIRECT_EXPONENT),
      });
    }

    return report;
  }

  async function drain(
    budget: Budget,
    trigger: 'sweep' | 'drain',
    scope: Scope = {},
    /** `report` keeps its counts even when a lane's failure rejects the drain. */
    options: { deadlineAt?: number; report?: RunReport; rotation?: FairRotation } = {},
  ) {
    const rotation = options.rotation ?? [];
    const report = options.report ?? emptyReport();
    const started = clock.nowMs();
    // The budget's own window, and never past the invocation's.
    const deadlineAt = Math.min(started + budget.deadlineMs, options.deadlineAt ?? Infinity);
    let reserved = 0;

    await withLanes(
      config.lanes,
      async (lane, index) => {
        const slot = (rotation[index] ??= {});
        const indexUnusable = { reported: false };

        for (;;) {
          // Awaited first: from the budget checks to `reserved++` nothing may yield to another lane.
          if (!(await lane.ready(deadlineAt))) {
            return;
          }

          const remaining = deadlineAt - clock.nowMs();

          if (reserved >= budget.maxJobs) {
            report.reachedLimit = true;

            return;
          }

          if (remaining <= 0) {
            report.reachedDeadline = true;

            return;
          }

          const kinds = kindFilter(remaining, scope, trigger === 'sweep' ? budget.deadlineMs : 0);

          if (kinds.length > 0 && !kinds.some((k) => k.fits)) {
            report.reachedDeadline = true;

            return;
          }

          reserved++;
          const fair = kinds.filter(isFair);
          const ordinary = kinds.filter((k) => !isFair(k));
          const rotate = () =>
            claimRotating(lane, slot, fair, trigger, deadlineAt, {
              indexUnusable,
              fallback: () => claimOldest(lane, fair, trigger, deadlineAt),
            });
          const takeOldest = () => claimOldest(lane, ordinary, trigger, deadlineAt);
          // A sweep over both kinds of lane alternates, so neither backlog can starve the other.
          const order = [
            ...(fair.some((k) => k.fits) ? [rotate] : []),
            ...(ordinary.some((k) => k.fits) ? [takeOldest] : []),
          ];

          if (order.length === 2) {
            if (slot.ordinaryNext) order.reverse();
            slot.ordinaryNext = !slot.ordinaryNext;
          }

          let claimed: TurnClaim = 'dry';

          for (const claim of order) {
            claimed = await claim();

            if (claimed !== 'dry') break;
          }

          if (claimed === 'dry' || claimed === 'deadline') {
            reserved--;
            report.reachedDeadline ||= claimed === 'deadline';

            return;
          }

          try {
            await runClaimed(lane, claimed.job, report, trigger, claimed.claimedAtMs, deadlineAt);
          } catch (error) {
            recordError(report, error);
            emit({ type: 'infra_error', operation: 'run_job', ...dbFault(error) });
          }
        }
      },
      deadlineAt,
    );

    return report;
  }

  /**
   * The next tenant's oldest due job, or `fallback` when the rotation can't tell whose turn it is.
   * Each statement is bounded by `deadlineAt`.
   */
  async function claimRotating(
    lane: Lane,
    slot: FairRotation[number],
    kinds: readonly KindFilter[],
    trigger: 'nudge' | 'sweep' | 'drain',
    deadlineAt: number,
    {
      indexUnusable,
      fallback,
    }: {
      indexUnusable: { reported: boolean };
      fallback: () => Promise<TurnClaim>;
    },
  ): Promise<TurnClaim> {
    const giveUp = async (reason: 'index_unusable' | 'locked' | 'walk_limit') => {
      if (reason !== 'index_unusable' || !indexUnusable.reported) {
        emit({ type: 'fairness_fallback', reason });
      }
      if (reason === 'index_unusable') {
        indexUnusable.reported = true;
      }

      return fallback();
    };

    if (indexUnusable.reported) {
      return giveUp('index_unusable');
    }

    if (slot.cursor === undefined) {
      const start = await lane.bounded(
        () => readFairStart(lane.db, { kinds: kinds.map((k) => k.kind), now: clock.dbNow() }),
        deadlineAt,
        'fair start',
      );

      // Without its index a fair claim scans the backlog. Checked again by the next drain.
      if (!start.indexReady) {
        return giveUp('index_unusable');
      }

      slot.cursor = start.cursor;
    }

    const fitting = kinds.filter((k) => k.fits).length;
    let maxTenants = Math.max(MIN_FAIR_WALK, Math.floor(FAIR_WALK_PROBES / (2 * fitting || 1)));
    let locked = 0;

    for (;;) {
      if (clock.nowMs() >= deadlineAt) {
        return 'deadline';
      }

      const claimedAtMs = clock.nowMs();
      const claim = await lane.bounded(
        () =>
          claimFair(lane.db, {
            ...gate,
            kinds,
            cursor: slot.cursor ?? null,
            maxTenants,
            trigger,
            leaseToken: uuidv7(),
            now: clock.dbNow(),
          }),
        deadlineAt,
        'claim',
      );
      slot.cursor = claim.cursor;

      if (claim.result === 'claimed') {
        return { job: claim.job, claimedAtMs };
      }

      if (claim.result === 'dry') {
        return 'dry';
      }

      if (claim.result === 'locked' && ++locked > MAX_FAIR_LOCKED) {
        return giveUp('locked');
      }

      if (claim.result === 'advanced') {
        if (maxTenants >= WIDE_FAIR_WALK) {
          return giveUp('walk_limit');
        }

        maxTenants = WIDE_FAIR_WALK;
      }
    }
  }

  async function claimOldest(
    lane: Lane,
    kinds: readonly KindFilter[],
    trigger: 'sweep' | 'drain',
    deadlineAt: number,
  ): Promise<TurnClaim> {
    if (clock.nowMs() >= deadlineAt) {
      return 'deadline';
    }

    const claimedAtMs = clock.nowMs();
    const [job] = await lane.bounded(
      () =>
        claimDue(lane.db, {
          ...gate,
          kinds,
          limit: 1,
          trigger,
          leaseToken: uuidv7(),
          now: clock.dbNow(),
        }),
      deadlineAt,
      'claim',
    );

    return job ? { job, claimedAtMs } : 'dry';
  }

  // Long kinds get a durable path through the queue (15 min budget) even when every nudge is lost.
  async function handoff(
    budgetMs: number,
    limit = 100,
    options: { deadlineAt?: number; turn?: number } = {},
  ) {
    const deadlineAt = phaseDeadline(options);
    const targets: { lane: string; kinds: string[] }[] = [];
    const failures: unknown[] = [];
    let handed = 0;

    for (const lane of registry.lanes()) {
      if (!queueFor(lane)) continue;
      const kinds = kindFilter(budgetMs, { lane })
        .filter((k) => !k.fits)
        .map((k) => k.kind);
      if (kinds.length > 0) targets.push({ lane, kinds });
    }

    // Pay for one checkout across all routes. Slicing checkout time by route
    // count can leave *every* route too little time to even start a listing.
    let session: Lane | undefined;
    try {
      for (let i = 0; i < targets.length; i++) {
        const { lane, kinds } = targets[((options.turn ?? 0) + i) % targets.length]!;
        const remaining = targets.length - i;
        if (clock.nowMs() >= deadlineAt) {
          failures.push(new DeadlineExceededError('handoff'));
          break;
        }
        try {
          if (!session?.usable) session = await openLane(deadlineAt);
          const active = session;
          // Give the first listing enough time to make progress even with many
          // routes. A stuck queue send still gets only its share of the time left.
          const now = clock.nowMs();
          const listBy = Math.min(
            deadlineAt,
            now + Math.max(10_000, Math.ceil((deadlineAt - now) / remaining)),
          );
          const ids = await active.bounded(
            () =>
              listDueJobIds(active.db, {
                kinds,
                limit,
                now: clock.dbNow(),
                nudgeCooldownMs: HANDOFF_COOLDOWN_MS,
                ...gate,
              }),
            listBy,
            'handoff',
          );
          const readyAt = clock.nowMs();
          const sendBy = readyAt + Math.ceil((deadlineAt - readyAt) / remaining);
          await nudgeLane(lane, ids, 0, { deadlineAt: sendBy, recordKinds: kinds, lane: active });
          handed += ids.length;
        } catch (error) {
          failures.push(error);
        }
      }
    } finally {
      await session?.close();
    }

    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) throw new AggregateError(failures, 'multiple handoff lanes failed');
    return handed;
  }

  // Only this outbox's kinds: another app's jobs are its own sweep's business.
  // Count-limited *and* time-limited: many slow-but-completing settlements can't eat the invocation.
  async function recover(limit: number, options: { deadlineAt?: number; report?: RunReport } = {}) {
    const report = options.report ?? emptyReport();
    const deadlineAt = options.deadlineAt ?? clock.nowMs() + DEFAULT_RECOVERY_BUDGET_MS;

    // Only the lease identifiers and counters are paged. Load hook metadata one job at a time.
    const skipped: string[] = [];
    let attempted = 0;
    let lane = await openLane(deadlineAt);

    const hasTime = () => {
      if (deadlineAt - clock.nowMs() >= MIN_SETTLE_WINDOW_MS) return true;
      report.reachedDeadline = true;
      return false;
    };

    const ready = async () => {
      if (!hasTime()) return false;

      // A watchdog retires its whole lane. Never give an abandoned hook a new session.
      if (!lane.usable) {
        await lane.close();
        lane = await openLane(deadlineAt);
      }

      return (await lane.ready(deadlineAt)) && hasTime();
    };

    try {
      while (attempted < limit && (await ready())) {
        const pageSize = Math.min(50, limit - attempted);
        const expired = await lane.bounded(
          () =>
            listExpiredLeases(lane.db, {
              ...gate,
              limit: pageSize,
              now: clock.dbNow(),
              kinds: registeredKinds,
              rotate: !!config.onTransition,
              skipIds: skipped,
            }),
          deadlineAt,
          'recovery listing',
        );

        for (const lease of expired) {
          if (!(await ready())) return report;
          const job = registry.get(lease.kind)!;
          attempted++;

          const failedBefore = report.settleFailed;
          try {
            let metadata: ClaimedJob['metadata'] = {};
            if (config.onTransition) {
              const rotated = await lane.bounded(
                () => markRecoveryAttempt(lane.db, lease, clock.dbNow()),
                deadlineAt,
                'recovery rotation',
              );
              if (!rotated) {
                // A lock alone does not prove another worker settled this lease.
                const held = await lane.bounded(
                  () =>
                    isLeaseHeld(lane.db, {
                      jobId: lease.id,
                      leaseToken: lease.leaseToken,
                      now: clock.dbNow(),
                      requireExpiredLease: true,
                    }),
                  deadlineAt,
                  'recovery lease check',
                );
                if (!held) recordLostLease(report, lease);
                skipped.push(lease.id);
                continue;
              }
              metadata = rotated;
              if (!hasTime()) return report;
            }

            await settle(
              lane,
              job,
              { ...lease, metadata, payload: null },
              { type: 'lease_expired' },
              report,
              { thrown: false, recovered: true, trigger: 'recovery' },
              startSettlement(undefined, deadlineAt),
            );
          } catch (error) {
            recordError(report, error);
            emit({ type: 'infra_error', operation: 'recover', ...dbFault(error) });
            skipped.push(lease.id);
            continue;
          }

          // Leave an uncertain outcome to the next tick, even when this page was full.
          if (report.settleFailed > failedBefore) skipped.push(lease.id);
        }

        if (expired.length < pageSize) break;
      }
    } finally {
      report.reachedLimit = attempted >= limit;
      if (clock.nowMs() >= deadlineAt) report.reachedDeadline = true;
      await lane.close();
    }

    return report;
  }

  async function cleanup(
    retention: {
      succeededRetentionMs: number;
      terminalRetentionMs: number;
      batch: number;
      maxBatches: number;
      /** Kinds this app no longer registers, but still owns. */
      retiredKinds?: readonly string[];
    },
    options: { deadlineAt?: number } = {},
  ) {
    const deadlineAt = phaseDeadline(options);
    const kinds = [...new Set([...registeredKinds, ...(retention.retiredKinds ?? [])])];
    let deleted = 0;

    await withLanes(
      1,
      async (lane) => {
        for (let i = 0; i < retention.maxBatches; i++) {
          const batch = await lane.bounded(
            () =>
              deleteFinishedJobs(lane.db, {
                ...retention,
                kinds,
                now: clock.dbNow(),
              }),
            deadlineAt,
            'cleanup',
          );
          deleted += batch;

          if (batch < retention.batch) {
            return;
          }
        }
      },
      deadlineAt,
    );

    emit({ type: 'cleanup', deleted });

    return deleted;
  }

  async function monitorBacklog(
    options: {
      agedMs?: number;
      thresholds?: Partial<BacklogThresholds>;
      lanes?: Readonly<Record<string, Partial<BacklogThresholds>>>;
      deadlineAt?: number;
    } = {},
  ) {
    const deadlineAt = phaseDeadline(options);
    const counts = await onOneLane('backlog', deadlineAt, (db) =>
      countBacklog(db, { agedMs: options.agedMs ?? DEFAULT_BACKLOG_AGED_MS, now: clock.dbNow() }),
    );
    const report = evaluateBacklog({
      counts,
      laneOf: (kind) => registry.laneOf(kind),
      ...(options.thresholds ? { thresholds: options.thresholds } : {}),
      ...(options.lanes ? { lanes: options.lanes } : {}),
    });

    emit({ type: 'backlog', report });

    return report;
  }

  async function hasBacklog(scope: Scope = {}, options: { deadlineAt?: number } = {}) {
    const deadlineAt = phaseDeadline(options);
    return onOneLane('backlog check', deadlineAt, (db) =>
      hasDueJobs(db, {
        ...gate,
        kinds: kindFilter(Number.POSITIVE_INFINITY, scope),
        now: clock.dbNow(),
      }),
    );
  }

  /**
   * Starts drain messages from the cron for every lane with a backlog, unless they are already
   * running: each one sends its own successor, so another start per tick would multiply them for as
   * long as work remains. A message still waiting in its queue can't be seen; the consumer merges
   * the chains that causes. `unannounced` counts only jobs with no recent handoff, whose nudge is
   * probably still queued. Returns whether it started any.
   */
  async function startDrains(options: { deadlineAt?: number; unannounced?: boolean } = {}) {
    const deadlineAt = phaseDeadline(options);
    const waiting: string[] = [];
    let failure: { error: unknown } | undefined;

    const check = async (db: OutboxDb, lane: string) => {
      const kinds = kindFilter(Number.POSITIVE_INFINITY, { lane });
      const due = await hasDueJobs(db, {
        ...gate,
        kinds,
        now: clock.dbNow(),
        ...(options.unannounced ? { nudgeCooldownMs: HANDOFF_COOLDOWN_MS } : {}),
      });
      if (!due) return;

      const active =
        queueFor(lane) !== undefined &&
        (await hasActiveDrain(db, {
          kinds: kinds.map((k) => k.kind),
          windowMs: DRAIN_ACTIVE_MS,
          now: clock.dbNow(),
        }));

      if (active) {
        emit({ type: 'continuation_skipped', lane, reason: 'already_draining' });
      } else {
        waiting.push(lane);
      }
    };

    // The lanes share a connection, not each other's failures.
    try {
      await onOneLane('backlog check', deadlineAt, async (db) => {
        for (const lane of registry.lanes()) {
          try {
            await check(db, lane);
          } catch (error) {
            // A dead session can't check the rest, and must be destroyed rather than closed.
            if (isConnectionError(error)) throw error;
            failure ??= { error };
          }
        }
      });
    } catch (error) {
      failure ??= { error };
    }

    let started = false;
    for (const lane of waiting) {
      if (await continueDrain(lane, options)) started = true;
    }

    if (failure) {
      if (!started) throw failure.error;
      emit({ type: 'infra_error', operation: 'backlog_check', ...dbFault(failure.error) });
    }

    return started;
  }

  async function continueDrain(lane = 'default', options: { deadlineAt?: number } = {}) {
    const queue = queueFor(lane);

    if (!queue) {
      emit({ type: 'continuation_skipped', lane, reason: 'no_queue' });

      return false;
    }

    const message: OutboxMessage = { v: 1, type: 'drain', lane };

    try {
      // Bounded like every targeted nudge: a queue send is not SQL, no database timeout applies.
      const deadlineAt = Math.min(
        options.deadlineAt ?? Infinity,
        clock.nowMs() + QUEUE_SEND_TIMEOUT_MS,
      );
      if (clock.nowMs() >= deadlineAt) throw new DeadlineExceededError('continuation send');
      unwrap(await untilDeadline(clock, queue.send(message), deadlineAt), 'continuation send');
      emit({ type: 'continuation_sent', lane });

      return true;
    } catch (error) {
      emit({ type: 'continuation_failed', lane, error: serializeError(error) });

      return false;
    }
  }

  const nudge = (
    jobs: readonly (string | { id: string; kind: string })[],
    delaySeconds = 0,
    via: NudgeVia = {},
  ) =>
    nudgeJobs(
      jobs.map((job) => (typeof job === 'string' ? { id: job } : job)),
      delaySeconds,
      via,
    );

  return {
    emit,
    nudge,
    nudgeGroups,
    processNudge,
    drain,
    handoff,
    recover,
    cleanup,
    hasBacklog,
    monitorBacklog,
    continueDrain,
    startDrains,
    registeredKinds,
    leasesOf: (lane: string) => kindFilter(Infinity, { lane }).map((k) => k.leaseMs),
    version: config.version,
    hasCronOnlyLanes: cronOnlyKinds.length > 0,
    cronOnlyKinds,
    lanes: () => registry.lanes(),
    nowMs: () => clock.nowMs(),
    sleep: (ms: number) => clock.sleep(ms),
  };
}

export type Runtime = ReturnType<typeof createRuntime>;
