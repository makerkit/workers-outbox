import type { Outbox } from '../runtime/create-outbox';
import type { Budget, FairRotation } from '../runtime/runtime';

import { RUNTIME } from '../runtime/create-outbox';
import { DeadlineExceededError } from '../runtime/deadline';
import { DEFAULT_RECOVERY_BUDGET_MS, emptyReport, MIN_SETTLE_WINDOW_MS } from '../runtime/runtime';
import { serializeError } from '../runtime/serialize-error';
import {
  DEFAULT_SUCCEEDED_RETENTION_MS,
  DEFAULT_TERMINAL_RETENTION_MS,
} from '../store/outbox-store';
import { DEFAULT_INVOCATION_BUDGET_MS, MAX_INVOCATION_BUDGET_MS } from './limits';
import { runSchedules, validateSchedules, type Schedule } from './schedules';

export interface ScheduledHandlerOptions {
  /**
   * Wall time shared by every phase of one tick. Default 840 s; at most 870 s, under
   * Cloudflare's 15-minute limit for a scheduled invocation.
   */
  invocationBudgetMs?: number;
  /** Default 50 jobs in 180 s, extended to fit the longest cron-only job. Zero jobs disables the sweep. */
  budget?: Budget;
  /** Maximum leases per tick. Default 5,000, read in pages of 50 within the recovery budget. */
  recoveryLimit?: number;
  /**
   * Recovery's share of the tick, so a crash backlog can't starve fresh work. Default 120 s.
   * What doesn't fit stays expired for the next tick. Counted from when recovery starts, and held
   * back from `schedules`, so schedules can't consume it. Handoff
   * keeps the final 30 s separately (at most a quarter of a small invocation).
   */
  recoveryBudgetMs?: number;
  /** Drained before the catch-all. Allow enough time for the reserved kinds' leases. */
  reserved?: readonly { name: string; kinds: readonly string[]; budget: Budget }[];
  backlog?: Parameters<Outbox[typeof RUNTIME]['monitorBacklog']>[0];
  retention?: {
    /** Nonnegative integer milliseconds. */
    succeededRetentionMs?: number;
    /** Nonnegative integer milliseconds. */
    terminalRetentionMs?: number;
    /** Jobs per delete, from 1 to 10,000. Default 1,000. */
    batch?: number;
    /** Positive number of deletes per tick. Default 10. */
    maxBatches?: number;
    /**
     * Kinds this app used to register. Cleanup covers registered kinds only, because apps can
     * share the schema, so finished jobs of a removed kind stay until it is listed here.
     */
    retiredKinds?: readonly string[];
  };
  /**
   * Recurring jobs. On a tick whose cron matches a schedule's, its jobs are enqueued (keyed by the
   * tick's scheduled time, so a repeated tick enqueues nothing new) before the sweep runs. A tick
   * that never fires is skipped, not caught up.
   */
  schedules?: readonly Schedule[];
}

export const DEFAULT_SWEEP_BUDGET: Budget = { maxJobs: 50, deadlineMs: 180_000 };

// Claims, recovery and schedules stop early enough to hand jobs to a fresh queue invocation.
// Small invocations keep at least three quarters of their time for those phases.
export const HANDOFF_RESERVE_MS = 30_000;
const MIN_SCHEDULE_WINDOW_MS = 1_000;
const MAX_RETENTION_BATCH = 10_000;

export interface ScheduledEventLike {
  readonly cron?: string;
  /** Milliseconds since the epoch; Cloudflare sets it. Default: when the tick runs. */
  readonly scheduledTime?: number;
}

/** Validate configuration first. Once the tick starts, each phase reports failures independently. */
export function createScheduledHandler<Env, Ctx = unknown>(
  outboxFor: (env: Env, ctx: Ctx) => Outbox,
  options: ScheduledHandlerOptions = {},
) {
  const recoveryLimit = options.recoveryLimit ?? 5_000;
  const recoveryBudgetMs = options.recoveryBudgetMs ?? DEFAULT_RECOVERY_BUDGET_MS;
  const invocationBudgetMs = options.invocationBudgetMs ?? DEFAULT_INVOCATION_BUDGET_MS;
  const schedules = options.schedules ?? [];

  validateSchedules(schedules);

  const validateBudget = (name: string, budget: Budget) => {
    if (!Number.isSafeInteger(budget.maxJobs) || budget.maxJobs < 0) {
      throw new Error(`createScheduledHandler: ${name}.maxJobs must be a non-negative integer`);
    }
    if (!Number.isSafeInteger(budget.deadlineMs) || budget.deadlineMs < 1) {
      throw new Error(`createScheduledHandler: ${name}.deadlineMs must be a positive integer`);
    }
  };
  if (options.budget) validateBudget('budget', options.budget);
  for (const slice of options.reserved ?? []) validateBudget(slice.name, slice.budget);

  if (
    !Number.isInteger(invocationBudgetMs) ||
    invocationBudgetMs < 1 ||
    invocationBudgetMs > MAX_INVOCATION_BUDGET_MS
  ) {
    throw new Error(
      `createScheduledHandler: invocationBudgetMs must be an integer in [1, ${MAX_INVOCATION_BUDGET_MS}], got ${invocationBudgetMs}`,
    );
  }
  if (!Number.isSafeInteger(recoveryLimit) || recoveryLimit < 1) {
    throw new Error(
      `createScheduledHandler: recoveryLimit must be a positive integer, got ${recoveryLimit}`,
    );
  }
  // Leave time for checkout and the listing before the first 10 s settlement window.
  const minimumRecoveryMs = MIN_SETTLE_WINDOW_MS + 1_000;
  if (!Number.isSafeInteger(recoveryBudgetMs) || recoveryBudgetMs < minimumRecoveryMs) {
    throw new Error(
      `createScheduledHandler: recoveryBudgetMs must be at least ${minimumRecoveryMs} ms, got ${recoveryBudgetMs}`,
    );
  }

  const handoffReserveMs = Math.min(HANDOFF_RESERVE_MS, Math.floor(invocationBudgetMs / 4));
  const workMs = invocationBudgetMs - handoffReserveMs;
  if (workMs < minimumRecoveryMs) {
    throw new Error(
      'createScheduledHandler: invocationBudgetMs leaves too little time for recovery',
    );
  }
  // Recovery keeps its share of the work window; handoff has a separate reserve after it.
  const recoveryReserveMs = Math.min(
    recoveryBudgetMs,
    Math.max(minimumRecoveryMs, Math.floor(workMs / 2)),
  );
  const scheduleWindowMs = workMs - recoveryReserveMs;
  if (schedules.length > 0 && scheduleWindowMs < MIN_SCHEDULE_WINDOW_MS) {
    throw new Error(
      `createScheduledHandler: invocationBudgetMs=${invocationBudgetMs} leaves ${scheduleWindowMs} ms for schedules after reserving ${recoveryReserveMs} ms for recovery and ${handoffReserveMs} ms for handoff. Schedules need at least ${MIN_SCHEDULE_WINDOW_MS} ms.`,
    );
  }

  const retiredKinds = options.retention?.retiredKinds ?? [];
  if (
    !Array.isArray(retiredKinds) ||
    retiredKinds.some((kind) => typeof kind !== 'string' || kind === '')
  ) {
    throw new Error(
      'createScheduledHandler: retention.retiredKinds must be an array of non-empty strings',
    );
  }
  const retention = {
    succeededRetentionMs: options.retention?.succeededRetentionMs ?? DEFAULT_SUCCEEDED_RETENTION_MS,
    terminalRetentionMs: options.retention?.terminalRetentionMs ?? DEFAULT_TERMINAL_RETENTION_MS,
    batch: options.retention?.batch ?? 1_000,
    maxBatches: options.retention?.maxBatches ?? 10,
    retiredKinds: [...retiredKinds],
  };
  for (const field of ['succeededRetentionMs', 'terminalRetentionMs'] as const) {
    if (!Number.isSafeInteger(retention[field]) || retention[field] < 0) {
      throw new Error(`createScheduledHandler: retention.${field} must be a non-negative integer`);
    }
  }
  if (
    !Number.isSafeInteger(retention.batch) ||
    retention.batch < 1 ||
    retention.batch > MAX_RETENTION_BATCH
  ) {
    throw new Error(
      `createScheduledHandler: retention.batch must be an integer in [1, ${MAX_RETENTION_BATCH}]`,
    );
  }
  if (!Number.isSafeInteger(retention.maxBatches) || retention.maxBatches < 1) {
    throw new Error('createScheduledHandler: retention.maxBatches must be a positive integer');
  }

  // Seed the rotation from the scheduled minute on cold starts. Mixing its
  // bits avoids always choosing the same first route on a fixed cron interval.
  let handoffTurn: number | undefined;
  // Outlive the tick, so the next one resumes each rotation. Slices and the sweep differ in kinds.
  const sweepRotation: FairRotation = [];
  const reservedSlices = (options.reserved ?? []).map((slice) => ({
    slice,
    rotation: [] as FairRotation,
  }));
  return async (event: ScheduledEventLike, env: Env, ctx: Ctx) => {
    const outbox = outboxFor(env, ctx);
    const runtime = outbox[RUNTIME];
    const cron = event.cron ?? null;
    const longest = runtime.cronOnlyKinds.reduce((max, job) => Math.max(max, job.leaseMs), 0);
    const budget = options.budget ?? {
      ...DEFAULT_SWEEP_BUDGET,
      deadlineMs: Math.max(DEFAULT_SWEEP_BUDGET.deadlineMs, longest + 5_000),
    };

    // The registry is only known once the factory has built this invocation's outbox.
    // A monitor-only tick may deliberately disable the general sweep.
    if (budget.maxJobs > 0) {
      for (const { kind, leaseMs } of runtime.cronOnlyKinds) {
        const reserved = options.reserved?.some(
          (slice) =>
            slice.kinds.includes(kind) &&
            slice.budget.maxJobs > 0 &&
            slice.budget.deadlineMs >= leaseMs,
        );
        if (leaseMs > invocationBudgetMs || (!reserved && leaseMs > budget.deadlineMs)) {
          throw new Error(
            `createScheduledHandler: cron-only kind ${kind} needs ${leaseMs} ms. Increase its sweep and invocation budgets or configure a queue.`,
          );
        }
      }
    }

    // Keep committed counts even when a later page fails.
    const recovery = emptyReport();
    const phase = async <T>(
      name: 'recover' | 'reserved' | 'drain' | 'handoff' | 'cleanup' | 'backlog',
      work: () => Promise<T>,
    ) => {
      try {
        return await work();
      } catch (error) {
        // The wall timer can expire before the runtime clock advances.
        if (name === 'recover' && error instanceof DeadlineExceededError) {
          recovery.reachedDeadline = true;
        }
        runtime.emit({ type: 'phase_failed', phase: name, cron, error: serializeError(error) });

        return undefined;
      }
    };

    // One deadline for the whole tick: every phase, and everything each phase awaits, shares it.
    const startedAt = runtime.nowMs();
    if (handoffTurn === undefined) {
      const minute = Math.floor((event.scheduledTime ?? 0) / 60_000);
      handoffTurn = Math.imul(minute, 0x9e3779b1) >>> 8;
    }
    const turn = handoffTurn++;
    const deadlineAt = startedAt + invocationBudgetMs;
    const within = { deadlineAt };
    const workDeadlineAt = deadlineAt - handoffReserveMs;
    // A queue-less lane must be able to spend the final slice on its own job. In
    // mixed registries dispatch due queue-backed jobs before the catch-all drain.
    const drainWithin = runtime.hasCronOnlyLanes ? within : { deadlineAt: workDeadlineAt };

    if (schedules.length > 0) {
      // Never throws: each schedule reports its own failure, and the sweep runs regardless.
      // Recovery's slice is held back, so slow schedules can't strand expired leases tick after tick.
      await runSchedules(
        outbox,
        schedules,
        cron,
        event.scheduledTime ?? startedAt,
        startedAt + scheduleWindowMs,
      );
    }

    // Measured from when recovery starts, not the tick: schedule time is not recovery's.
    await phase('recover', () =>
      runtime.recover(recoveryLimit, {
        report: recovery,
        deadlineAt: Math.min(workDeadlineAt, runtime.nowMs() + recoveryBudgetMs),
      }),
    );

    for (const { slice, rotation } of reservedSlices) {
      await phase('reserved', () =>
        runtime.drain(slice.budget, 'sweep', { kinds: slice.kinds }, { ...drainWithin, rotation }),
      );
    }

    if (runtime.hasCronOnlyLanes) {
      await phase('handoff', () =>
        runtime.handoff(0, 100, {
          deadlineAt: Math.min(deadlineAt, runtime.nowMs() + handoffReserveMs),
          turn,
        }),
      );
    }

    const sweepDeadlineAt = Math.min(drainWithin.deadlineAt, runtime.nowMs() + budget.deadlineMs);
    // As for recovery: jobs that ran still count when another lane's connection failed.
    const report = emptyReport();
    await phase('drain', () =>
      runtime.drain(budget, 'sweep', {}, { ...drainWithin, report, rotation: sweepRotation }),
    );
    // Include jobs that fit the nominal sweep but cannot fit what earlier phases left.
    // This also covers a sweep that claimed nothing, and one that spent its entire window.
    const remainingSweepMs = Math.max(0, sweepDeadlineAt - runtime.nowMs());
    if (!runtime.hasCronOnlyLanes) {
      await phase('handoff', () => runtime.handoff(remainingSweepMs, 100, { ...within, turn }));
    }
    const deleted = await phase('cleanup', () => runtime.cleanup(retention, within));

    let continued = false;
    const progressed = report.claimed > report.errored;

    // A sweep that only hit errors starts nothing. One that had nothing it could run may still
    // leave more long jobs than the handoff announced: a drain message has the time for them.
    if (progressed || (budget.maxJobs > 0 && report.errored === 0)) {
      continued =
        (await phase('drain', () =>
          runtime.startDrains({ ...within, unannounced: !progressed }),
        )) ?? false;
    }

    if (options.backlog) {
      const backlogOptions = options.backlog;
      await phase('backlog', () => runtime.monitorBacklog({ ...backlogOptions, ...within }));
    }

    runtime.emit({
      type: 'sweep_finished',
      cron,
      recovered: recovery.retrying + recovery.dead,
      recoveryReachedDeadline: recovery.reachedDeadline,
      recoveryReachedLimit: recovery.reachedLimit,
      report,
      deleted: deleted ?? 0,
      continued,
    });
  };
}
