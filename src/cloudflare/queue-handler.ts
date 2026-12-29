import type { Outbox } from '../runtime/create-outbox';
import type { Budget, FairRotation } from '../runtime/runtime';

import { MAX_LEASE_MS } from '../core/define-job';
import { RUNTIME } from '../runtime/create-outbox';
import { isTransientDbError, sqlstateOf } from '../runtime/db-errors';
import { DeadlineExceededError } from '../runtime/deadline';
import { emptyReport } from '../runtime/runtime';
import { serializeError } from '../runtime/serialize-error';
import { DEFAULT_INVOCATION_BUDGET_MS, MAX_INVOCATION_BUDGET_MS } from './limits';
import { decodeMessage } from './message-codec';

export interface QueueMessage {
  readonly body: unknown;
  readonly attempts: number;
  ack(): void;
  retry(options?: { delaySeconds?: number }): void;
}

export interface QueueBatch {
  readonly queue: string;
  readonly messages: readonly QueueMessage[];
}

export interface QueueHandlerOptions {
  /**
   * Wall time shared by every message in one batch. Default 840 s (14 min); at most 870 s,
   * leaving headroom under Cloudflare's 15-minute consumer limit.
   */
  invocationBudgetMs?: number;
  /** Default: 100 jobs within the invocation budget. Its deadline must hold the longest legal lease (635 s). */
  nudgeBudget?: Budget;
  /**
   * Default: 50 jobs, within 45 s plus the longest lease of this lane (its `timeoutMs` + 35 s). A
   * drain claims only jobs whose lease fits the time left, so a budget you set must exceed that
   * lease: drain messages can never run a job that needs longer.
   */
  drainBudget?: Budget;
  /** Default `'default'`; only this lane's kinds are claimed. */
  lane?: string;
}

export { DEFAULT_INVOCATION_BUDGET_MS };

const DEFAULT_DRAIN_JOBS = 50;
/** How long a default drain keeps claiming, whatever its lane's longest lease. */
const DRAIN_CLAIM_WINDOW_MS = 45_000;
const MAX_RECEIVED_ID_SAMPLE = 5;

export const messageRetryDelaySeconds = (attempts: number) =>
  Math.min(300, 5 * 2 ** Math.max(0, attempts - 1));

/** A handler failure is a job outcome; only an infrastructure fault retries the message. */
export function createQueueHandler<Env, Ctx = unknown>(
  outboxFor: (env: Env, ctx: Ctx) => Outbox,
  options: QueueHandlerOptions = {},
) {
  const invocationBudgetMs = options.invocationBudgetMs ?? DEFAULT_INVOCATION_BUDGET_MS;

  if (
    !Number.isInteger(invocationBudgetMs) ||
    invocationBudgetMs < MAX_LEASE_MS ||
    invocationBudgetMs > MAX_INVOCATION_BUDGET_MS
  ) {
    throw new Error(
      `createQueueHandler: invocationBudgetMs must be an integer in [${MAX_LEASE_MS}, ${MAX_INVOCATION_BUDGET_MS}], got ${invocationBudgetMs}`,
    );
  }

  const nudgeBudget = options.nudgeBudget
    ? { ...options.nudgeBudget }
    : { maxJobs: 100, deadlineMs: invocationBudgetMs };
  const givenDrainBudget = options.drainBudget && { ...options.drainBudget };
  const lane = options.lane ?? 'default';

  for (const [name, budget] of Object.entries({ nudgeBudget, drainBudget: givenDrainBudget })) {
    if (budget && (!Number.isSafeInteger(budget.maxJobs) || budget.maxJobs < 1)) {
      throw new Error(
        `createQueueHandler: ${name}.maxJobs must be a positive integer, got ${budget.maxJobs}`,
      );
    }
  }

  // A nudge whose kind can never fit would re-nudge forever (only time-sliced misses are transient).
  if (
    !Number.isSafeInteger(nudgeBudget.deadlineMs) ||
    nudgeBudget.deadlineMs < MAX_LEASE_MS ||
    nudgeBudget.deadlineMs > invocationBudgetMs
  ) {
    throw new Error(
      `createQueueHandler: nudgeBudget.deadlineMs must be in [${MAX_LEASE_MS}, ${invocationBudgetMs}] (the longest legal lease, the invocation budget), got ${nudgeBudget.deadlineMs}`,
    );
  }

  if (
    givenDrainBudget &&
    (!Number.isSafeInteger(givenDrainBudget.deadlineMs) ||
      givenDrainBudget.deadlineMs < 1 ||
      givenDrainBudget.deadlineMs > invocationBudgetMs)
  ) {
    throw new Error(
      `createQueueHandler: drainBudget.deadlineMs must be an integer in [1, ${invocationBudgetMs}], got ${givenDrainBudget.deadlineMs}`,
    );
  }

  // Outlives the invocation, so the next one resumes the rotation.
  const rotation: FairRotation = [];

  return async (batch: QueueBatch, env: Env, ctx: Ctx) => {
    const runtime = outboxFor(env, ctx)[RUNTIME];

    // The registry is only known once the factory has built this invocation's outbox.
    const leases = runtime.leasesOf(lane);
    const drainBudget = givenDrainBudget ?? {
      maxJobs: DEFAULT_DRAIN_JOBS,
      deadlineMs: Math.min(invocationBudgetMs, Math.max(0, ...leases) + DRAIN_CLAIM_WINDOW_MS),
    };
    // A fresh invocation spends a moment before its first claim.
    const freshDrainFits = leases.some((leaseMs) => leaseMs + 1_000 <= drainBudget.deadlineMs);

    // One deadline for the whole batch: the platform's wall-time limit is per invocation.
    const started = runtime.nowMs();
    const deadlineAt = started + invocationBudgetMs;

    const within = (budget: Budget): Budget => ({
      ...budget,
      deadlineMs: Math.max(
        0,
        Math.min(budget.deadlineMs, invocationBudgetMs - (runtime.nowMs() - started)),
      ),
    });

    // Set once this batch has sent its lane's next drain message.
    let successorSent = false;

    for (const message of batch.messages) {
      const decoded = decodeMessage(message.body);

      if (!decoded.ok) {
        runtime.emit({ type: 'message_rejected', reason: decoded.reason, body: decoded.body });
        message.ack();

        continue;
      }

      const { message: body } = decoded;

      runtime.emit({
        type: 'message_received',
        messageType: body.type,
        idCount: body.type === 'nudge' ? body.ids.length : 0,
        ids: body.type === 'nudge' ? body.ids.slice(0, MAX_RECEIVED_ID_SAMPLE) : [],
        attempts: message.attempts,
      });

      try {
        // Once the invocation expires, retry unprocessed messages without starting new I/O.
        if (runtime.nowMs() >= deadlineAt) throw new DeadlineExceededError('queue invocation');
        if (body.type === 'nudge') {
          await runtime.processNudge(
            body.ids,
            within(nudgeBudget),
            { lane },
            {
              deadlineAt,
              versionRedirect: body.versionRedirect ?? 0,
              rotation,
            },
          );
        } else if (successorSent) {
          // Two chains met in one batch: the successor already covers this one's work.
          runtime.emit({ type: 'continuation_skipped', lane, reason: 'already_draining' });
        } else {
          const budget = within(drainBudget);
          const report = emptyReport();

          try {
            await runtime.drain(budget, 'drain', { lane }, { deadlineAt, report, rotation });
          } catch (error) {
            // One connection failed while others worked. Carry on from what was done: retries of
            // this message are limited, and a pool short of one client would use them all up.
            if (report.claimed <= report.errored) throw error;
            runtime.emit({
              type: 'infra_error',
              operation: 'drain',
              dbCode: sqlstateOf(error),
              transient: isTransientDbError(error),
              error: serializeError(error),
            });
          }

          // A drain that only hit errors must not chain itself forever.
          const progressed = report.claimed > report.errored;
          // Cut short by earlier messages: hand the rest to a fresh invocation.
          const starved =
            freshDrainFits && budget.deadlineMs < drainBudget.deadlineMs && report.reachedDeadline;

          if ((progressed || starved) && (await runtime.hasBacklog({ lane }, { deadlineAt }))) {
            successorSent = await runtime.continueDrain(lane, { deadlineAt });
          }
        }

        message.ack();
      } catch (error) {
        const delaySeconds = messageRetryDelaySeconds(message.attempts);

        runtime.emit({
          type: 'message_retried',
          messageType: body.type,
          delaySeconds,
          attempts: message.attempts,
          error: serializeError(error),
        });

        message.retry({ delaySeconds });
      }
    }
  };
}
