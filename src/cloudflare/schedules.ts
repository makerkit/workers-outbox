import type { AnyJob } from '../core/define-job';
import type {
  EnqueueRequest,
  Outbox,
  ScopedEnqueue,
  ScopedEnqueueMany,
} from '../runtime/create-outbox';
import type { PendingNudges } from '../runtime/transaction-scope';
import type { OutboxDb } from '../runtime/types';

import { RUNTIME } from '../runtime/create-outbox';
import { isTransientDbError } from '../runtime/db-errors';
import { DeadlineExceededError } from '../runtime/deadline';
import { serializeError } from '../runtime/serialize-error';

/** One firing of a schedule's cron. */
export interface ScheduleOccurrence {
  /**
   * The time this tick was scheduled for (`event.scheduledTime`), not when it ran: a repeated
   * delivery of the same tick has the same value, so keys derived from it dedupe.
   */
  readonly scheduledAt: Date;
  readonly cron: string;
}

/** Enqueues one job per occurrence. */
export interface JobSchedule<T extends AnyJob = AnyJob> {
  /** Must match one of the Worker's `triggers.crons` exactly, as Cloudflare passes it back. */
  readonly cron: string;
  /** Names the schedule in events and in the default dedupe key. Default: the job's kind. */
  readonly name?: string;
  readonly job: T;
  readonly payload: (occurrence: ScheduleOccurrence) => EnqueueRequest<T>['payload'];
  /** Default `schedule:<name>:<scheduledAt as ISO>`, so a repeated tick finds its job. */
  readonly dedupeKey?: (occurrence: ScheduleOccurrence) => string;
  readonly tenantKey?: string | null;
}

/** Enqueues any number of jobs per occurrence, in one transaction (e.g. one per tenant). */
export interface RunSchedule {
  readonly cron: string;
  readonly name: string;
  /**
   * How long `run` may take, commit included. Past it the transaction rolls back and the occurrence
   * is lost. Default: an equal share of the tick's scheduling window among the schedules still to
   * run, at least `operationTimeoutMs` and otherwise at most 5 minutes. Always ends with the window.
   */
  readonly timeoutMs?: number;
  /**
   * Runs in a transaction on the outbox's connection, so reading app tables needs grants for the
   * outbox role. Derive every dedupe key from `scheduledAt`, so a repeated tick enqueues nothing new.
   */
  readonly run: (
    occurrence: ScheduleOccurrence & {
      readonly tx: OutboxDb;
      readonly enqueue: ScopedEnqueue<readonly AnyJob[]>;
      /** Many jobs of one kind in few statements: use it to fan out. */
      readonly enqueueMany: ScopedEnqueueMany<readonly AnyJob[]>;
    },
  ) => Promise<void>;
}

// oxlint-disable-next-line no-explicit-any -- each entry checks its own job's payload
export type Schedule = JobSchedule<any> | RunSchedule;

/** Type-checks a schedule's payload against its job. A plain object works too, untyped. */
export function defineSchedule<T extends AnyJob>(schedule: JobSchedule<T>): JobSchedule<T>;
export function defineSchedule(schedule: RunSchedule): RunSchedule;
export function defineSchedule(schedule: Schedule): Schedule {
  return schedule;
}

const nameOf = (schedule: Schedule) =>
  'run' in schedule ? schedule.name : (schedule.name ?? schedule.job.kind);

/** Rejects what can't work, at handler creation rather than on the first tick. */
export function validateSchedules(schedules: readonly Schedule[]) {
  const names = new Set<string>();

  for (const schedule of schedules) {
    const name = nameOf(schedule);

    if (typeof schedule.cron !== 'string' || schedule.cron.trim() === '') {
      throw new Error(`createScheduledHandler: schedule ${JSON.stringify(name)} needs a cron`);
    }

    if ('run' in schedule === 'job' in schedule) {
      throw new Error(
        `createScheduledHandler: schedule ${JSON.stringify(name)} needs either job + payload, or run`,
      );
    }

    if (!name) {
      throw new Error('createScheduledHandler: a run schedule needs a name');
    }

    if (names.has(name)) {
      throw new Error(`createScheduledHandler: two schedules are named ${JSON.stringify(name)}`);
    }

    if (
      'run' in schedule &&
      schedule.timeoutMs !== undefined &&
      (!Number.isSafeInteger(schedule.timeoutMs) || schedule.timeoutMs < 1)
    ) {
      throw new Error(
        `createScheduledHandler: schedule ${JSON.stringify(name)} timeoutMs must be a positive integer`,
      );
    }

    names.add(name);
  }
}

// A hung `run` must leave the sweep some of the tick.
const MAX_DEFAULT_RUN_MS = 5 * 60_000;

/** Waits between attempts; a transient failure retries within the tick, as dedupe makes it safe. */
const RETRY_DELAYS_MS = [1_000, 4_000];

/** Runs every schedule whose cron is this tick's, each in its own transaction. Never throws. */
export async function runSchedules(
  outbox: Outbox,
  schedules: readonly Schedule[],
  cron: string | null,
  scheduledAtMs: number,
  deadlineAt: number,
) {
  const runtime = outbox[RUNTIME];
  const instant = new Date(scheduledAtMs);
  const scheduledAt = Number.isFinite(instant.getTime()) ? instant.toISOString() : null;
  const due = schedules.filter((schedule) => schedule.cron === cron);
  const notifications: PendingNudges[] = [];

  // One enqueue is an ordinary operation. A fan-out may legitimately take minutes.
  const timeLimit = (schedule: Schedule, left: number) => {
    if (!('run' in schedule)) return runtime.operationTimeoutMs;

    const share = Math.floor((deadlineAt - runtime.nowMs()) / left);

    return (
      schedule.timeoutMs ??
      Math.max(runtime.operationTimeoutMs, Math.min(MAX_DEFAULT_RUN_MS, share))
    );
  };

  for (const [index, schedule] of due.entries()) {
    const name = nameOf(schedule);
    // Date setters mutate even a readonly property. Give every callback its own copy.
    const occurrence = () => ({ scheduledAt: new Date(scheduledAtMs), cron: schedule.cron });

    for (let attempt = 1; ; attempt++) {
      try {
        if (scheduledAt === null) throw new RangeError('invalid scheduledTime');
        if (runtime.nowMs() >= deadlineAt) throw new DeadlineExceededError('scheduling window');

        const { pending, tally } = await runtime.withConnection(
          (connection) =>
            runtime.collectTransaction(connection.db, async (tx, enqueue, enqueueMany) => {
              if ('run' in schedule) {
                await schedule.run({ ...occurrence(), tx, enqueue, enqueueMany });

                return;
              }

              const result = await enqueue(schedule.job, {
                payload: schedule.payload(occurrence()),
                dedupeKey: schedule.dedupeKey?.(occurrence()) ?? `schedule:${name}:${scheduledAt}`,
                ...(schedule.tenantKey === undefined ? {} : { tenantKey: schedule.tenantKey }),
              });

              // One job is the whole occurrence: a rejected one is a failure, not a partial run.
              if (result.status !== 'created' && result.status !== 'exists') {
                throw new Error(`schedule ${name}: enqueue returned ${result.status}`);
              }
            }),
          deadlineAt,
          timeLimit(schedule, due.length - index),
        );

        if (pending.length > 0) notifications.push(pending);
        runtime.emit({
          type: 'schedule_ran',
          name,
          cron: schedule.cron,
          scheduledAt,
          ...tally,
          attempts: attempt,
        });
        break;
      } catch (error) {
        const delay = RETRY_DELAYS_MS[attempt - 1];
        if (
          isTransientDbError(error) &&
          delay !== undefined &&
          runtime.nowMs() + delay < deadlineAt
        ) {
          await runtime.sleep(delay);
          continue;
        }

        runtime.emit({
          type: 'schedule_failed',
          severity: 'error',
          name,
          cron: schedule.cron,
          scheduledAt: scheduledAt ?? 'Invalid Date',
          attempts: attempt,
          error: serializeError(
            error instanceof DeadlineExceededError && runtime.nowMs() >= deadlineAt
              ? new DeadlineExceededError('scheduling window')
              : error,
          ),
        });
        break;
      }
    }
  }

  // A slow queue must never spend the time another occurrence needs to commit. All
  // transaction connections have also been released before any nudge can need one.
  await runtime.nudgeSchedules(notifications, deadlineAt);
}
