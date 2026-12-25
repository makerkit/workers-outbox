import { sql } from 'drizzle-orm';

import type { AnyJob, JobContext } from '../core/define-job';
import type { ClaimedJob } from '../store/outbox-store';
import type { Clock, OutboxDb } from './types';

import { defaultClassify } from '../core/define-job';
import { errorMessage } from '../core/error-message';
import { retry, type HandlerOutcome, type SettleOutcome } from '../core/outcome';
import { isTransientDbError } from './db-errors';

export interface ExecutionResult {
  outcome: SettleOutcome;
  thrown?: unknown;
  /** Ran past its grace period: the lane's connection must not be reused. */
  runaway: boolean;
}

/** A continuation can borrow only the top-level handle of a live handler. */
export interface HandlerSession {
  db: OutboxDb;
  deadlineAt: number;
  discard(): void;
}

/** The database was unreachable before the handler started: the attempt ran no application code. */
export class HandlerNotStartedError extends Error {
  constructor(readonly original: unknown) {
    super('no database session for the handler', { cause: original });
  }
}

const sessions = new WeakMap<object, HandlerSession>();
export const handlerSession = (db: object) => sessions.get(db);

// A timeout is final: a late result is discarded so it can't race the retry.
export async function executeHandler(input: {
  job: AnyJob;
  claimed: ClaimedJob;
  db: OutboxDb;
  /** Retire the previous session and lend the attempt a fresh one; `toHandler` before it starts. */
  replaceDb?: (toHandler: boolean) => Promise<OutboxDb>;
  discardDb?: () => void;
  deps: unknown;
  clock: Clock;
}): Promise<ExecutionResult> {
  const { job, claimed } = input;
  const controller = new AbortController();
  // The same instant the timer below measures from, on the injected clock.
  const deadline = input.clock.nowMs() + job.timeoutMs;
  // Timers cannot interrupt synchronous validation or handler work. Check elapsed time at
  // the boundaries too; an injected/frozen clock must not disable the real attempt timeout.
  const realDeadline = performance.now() + job.timeoutMs;
  let expired = false;
  const hasExpired = () => expired || performance.now() >= realDeadline;
  const lend = (db: OutboxDb) => {
    const lent = closable(db, hasExpired);
    sessions.set(lent.db, {
      db: lent.db,
      deadlineAt: deadline,
      discard() {
        // A late bookkeeping timeout must never discard a subsequent attempt's session.
        if (!sessions.has(lent.db)) return;
        lent.close();
        input.discardDb?.();
      },
    });
    return lent;
  };
  let handlerDb = lend(input.db);
  let ctx: JobContext = {
    jobId: claimed.id,
    kind: claimed.kind,
    attempt: claimed.attemptNo,
    idempotencyKey: claimed.id,
    signal: controller.signal,
    deadline,
    remainingMs: () => Math.max(0, deadline - input.clock.nowMs()),
    deps: input.deps,
    tenantKey: claimed.tenantKey,
    correlationId: claimed.correlationId,
    metadata: claimed.metadata,
    db: handlerDb.db,
  };

  // Validation runs inside the timed attempt: an async validator is part of the lease's work.
  // Set by the timer itself, so a validation that resolves after the timeout can't slip through.
  // Deployed Workers freeze both JavaScript clocks between I/O events. A timer
  // microtask alone cannot measure CPU spent validating or running the handler.
  const workersClock = 'WebSocketPair' in globalThis;
  /** Set while a dead session keeps the handler from starting. */
  let lostSession: { error: unknown } | undefined;
  const refreshClock = (db: OutboxDb) => db.execute(sql`SELECT clock_timestamp()`);
  // A clock check belongs to the timed attempt. When its session is gone, measure on a fresh one
  // under the same timer, with one retry for a transiently unavailable replacement. Returns the
  // replacement, if one was needed.
  const checkClock = async (db: OutboxDb, toHandler: boolean): Promise<OutboxDb | undefined> => {
    try {
      await refreshClock(db);
      return undefined;
    } catch (error) {
      if (hasExpired()) return undefined;
      if (toHandler) lostSession = { error };
      if (!input.replaceDb) throw error;

      for (let attempt = 0; !hasExpired(); attempt++) {
        try {
          const fresh = await input.replaceDb(toHandler);
          if (!hasExpired()) await refreshClock(fresh);
          return fresh;
        } catch (replacementError) {
          if (hasExpired()) return undefined;
          if (attempt > 0 || !isTransientDbError(replacementError)) throw replacementError;
          await input.clock.sleep(Math.min(250, ctx.remainingMs()));
        }
      }
      return undefined;
    }
  };
  // Armed before the attempt starts: a synchronous validator runs before `run`'s first await, and
  // must count against `timeoutMs` (and `ctx.deadline`) like the rest of the attempt.
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<{ settled: 'timeout' }>((resolve) => {
    timer = setTimeout(() => {
      expired = true;
      resolve({ settled: 'timeout' });
    }, job.timeoutMs);
  });

  /** What `ctx.db` runs on. */
  let sessionDb = input.db;
  const run = (async (): Promise<Settled> => {
    const validated = await validatePayload(job, claimed.payload);

    if (workersClock && !hasExpired()) {
      let fresh: OutboxDb | undefined;
      try {
        fresh = await checkClock(input.db, true);
      } catch (error) {
        throw new HandlerNotStartedError(error);
      }
      if (fresh && !hasExpired()) {
        handlerDb.close();
        handlerDb = lend(fresh);
        sessionDb = fresh;
        ctx = { ...ctx, db: handlerDb.db };
        lostSession = undefined;
      }
    }
    if (hasExpired()) {
      // The attempt was already abandoned: starting the handler now would be a new, unfenced run.
      return { settled: 'timeout' };
    }

    if (!validated.ok) {
      return { settled: 'invalid_payload', message: validated.message };
    }

    try {
      const value = await job.handle(validated.value, ctx);
      return hasExpired() ? { settled: 'timeout' } : { settled: 'value', value };
    } catch (error) {
      return hasExpired() ? { settled: 'timeout' } : { settled: 'error', error };
    }
  })().then(async (result): Promise<Settled> => {
    handlerDb.close();
    if (
      workersClock &&
      (result.settled === 'value' || result.settled === 'error') &&
      !hasExpired()
    ) {
      // The handler may have caught the error that discarded its connection: keep its result.
      await checkClock(sessionDb, false);
    }
    return result;
  });

  let first: Settled;
  try {
    first = await Promise.race([run, timeout]);
  } finally {
    clearTimeout(timer);
    handlerDb.close();
  }

  if (first.settled === 'timeout' || hasExpired()) {
    expired = true;
    controller.abort(new Error(`job ${claimed.id} timed out after ${job.timeoutMs}ms`));
    const unwound = await Promise.race([
      run.then(
        () => true,
        () => true,
      ),
      input.clock.sleep(job.graceMs).then(() => false),
    ]);

    // The whole attempt went into reconnecting: that is the database's timeout, not the handler's.
    if (lostSession) throw new HandlerNotStartedError((lostSession as { error: unknown }).error);

    return { outcome: { type: 'timeout' }, runaway: !unwound };
  }

  if (first.settled === 'invalid_payload') {
    return {
      // Not `fail`: a newer deploy may own this shape; the per-code cap ends it.
      outcome: { type: 'retry', code: 'invalid_payload', message: first.message },
      runaway: false,
    };
  }

  if (first.settled === 'error') {
    return { outcome: classifySafely(job, first.error), thrown: first.error, runaway: false };
  }

  if (!isHandlerOutcome(first.value)) {
    return {
      outcome: retry({
        code: 'invalid_outcome',
        message: 'handler returned a value that is not an outcome',
      }),
      runaway: false,
    };
  }

  return { outcome: first.value, runaway: false };
}

type Settled =
  | { settled: 'timeout' }
  | { settled: 'value'; value: unknown }
  | { settled: 'error'; error: unknown }
  | { settled: 'invalid_payload'; message: string };

async function validatePayload(
  job: AnyJob,
  payload: unknown,
): Promise<{ ok: true; value: unknown } | { ok: false; message: string }> {
  try {
    const validated = await job.payload['~standard'].validate(payload);

    if (validated.issues) {
      return { ok: false, message: validated.issues.map((issue) => issue.message).join('; ') };
    }

    return { ok: true, value: validated.value };
  } catch (error) {
    return { ok: false, message: errorMessage(error) };
  }
}

/**
 * Revocation is checked when a method is called, not when it is read, so a captured
 * `ctx.db.execute` or a `tx` handed to `transaction()` stops working too. Query builders
 * created before close and awaited after it are not covered: don't let work outlive the handler.
 */
function closable(db: OutboxDb, hasExpired: () => boolean) {
  let closed = false;
  const revoked = () => new Error('ctx.db used after the handler returned');

  const wrap = (target: OutboxDb): OutboxDb =>
    new Proxy(target, {
      get(inner, prop) {
        const value = Reflect.get(inner, prop, inner) as unknown;

        if (typeof value !== 'function') {
          if (closed || hasExpired()) {
            throw revoked();
          }

          return value;
        }

        if (prop === 'transaction') {
          return (fn: (tx: OutboxDb) => Promise<unknown>, ...rest: unknown[]) =>
            closed || hasExpired()
              ? Promise.reject(revoked())
              : (value as (...args: unknown[]) => unknown).call(
                  inner,
                  async (tx: OutboxDb) => {
                    if (closed || hasExpired()) throw revoked();
                    const result = await fn(wrap(tx));
                    // Give Drizzle a chance to roll back work that was still in
                    // flight when the attempt expired, before it sends COMMIT.
                    if (closed || hasExpired()) throw revoked();
                    return result;
                  },
                  ...rest,
                );
        }

        return (...args: unknown[]) =>
          closed || hasExpired()
            ? Promise.reject(revoked())
            : (value as (...a: unknown[]) => unknown).apply(inner, args);
      },
    });

  const handle = wrap(db);
  return {
    db: handle,
    close: () => {
      closed = true;
      sessions.delete(handle);
    },
  };
}

export function classifySafely(job: AnyJob, error: unknown): HandlerOutcome {
  try {
    const outcome = job.classify(error);

    return isHandlerOutcome(outcome) ? outcome : retry({ code: 'unexpected' });
  } catch {
    return defaultClassify(error);
  }
}

// Nullish is absent: settlement treats a missing optional field and `null` alike.
const isOptional = (value: unknown, type: 'string' | 'function') =>
  value == null || typeof value === type;

/** Checks every field settlement reads, not just the tag: JS or an unsafe cast can return anything. */
function isHandlerOutcome(value: unknown): value is HandlerOutcome {
  if (typeof value !== 'object' || value === null) {
    return false;
  }

  const outcome = value as Record<string, unknown>;

  switch (outcome['type']) {
    case 'ok':
      return isOptional(outcome['commit'], 'function');
    // A non-numeric `afterMs` is not checked: retry scheduling falls back to backoff.
    case 'retry':
    case 'fail':
      return isCode(outcome['code']) && isOptional(outcome['message'], 'string');
    case 'cancel':
      return typeof outcome['reason'] === 'string';
    default:
      return false;
  }
}

const isCode = (value: unknown) => typeof value === 'string' && value !== '';
