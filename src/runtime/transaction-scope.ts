import type { AnyJob } from '../core/define-job';
import type { SqlRunner } from '../drizzle/catalog';
import type {
  EnqueueRequest,
  EnqueueResult,
  Outbox,
  ScopedEnqueue,
  ScopedEnqueueMany,
} from './create-outbox';
import type { Clock } from './types';

import { MAX_QUEUE_DELAY_SECONDS } from './types';

export type PendingNudges = { id: string; kind: string; wakeAt: number }[];

/** `outbox.enqueueMany`; `onInserted` sees the results even when a strict outbox then throws. */
export type EnqueueMany = <T extends AnyJob>(
  tx: SqlRunner,
  job: T,
  requests: readonly EnqueueRequest<T>[],
  onInserted?: (results: EnqueueResult[]) => void,
) => Promise<EnqueueResult[]>;

export interface Collected<R> {
  result: R;
  pending: PendingNudges;
  tally: { created: number; existing: number; rejected: number };
}

// A validator may still be running after a sibling rejects in Promise.all.
// Bind every SQL statement, including the dedupe read, to the original callback.
class EnqueueScope implements SqlRunner {
  private open = true;
  private readonly statements = new Set<Promise<unknown>>();
  enqueuing = 0;
  child?: Promise<unknown>;

  constructor(private readonly tx: SqlRunner) {}

  assertOpen() {
    if (!this.open) throw new Error('outbox.enqueue: transaction callback has finished');
  }

  assertIdle() {
    if (this.child) throw new Error('outbox.transaction: await the current savepoint first');
    if (this.enqueuing) {
      throw new Error(
        'outbox.transaction: await all scoped enqueues before returning or starting a savepoint',
      );
    }
  }

  async execute(query: Parameters<SqlRunner['execute']>[0]) {
    this.assertOpen();
    const statement = Promise.resolve(this.tx.execute(query));
    this.statements.add(statement);
    try {
      return await statement;
    } finally {
      this.statements.delete(statement);
    }
  }

  async close() {
    this.open = false;
    // Let Drizzle finish any open savepoint before the parent rolls back.
    if (this.child) await this.child.catch(() => undefined);
    // Drain issued SQL, never a validator that has not reached the driver.
    if (this.statements.size) await Promise.allSettled(this.statements);
  }
}

type SavepointWork = (inner: SqlRunner) => Promise<unknown>;

// A caller can unwind before a sibling rejects. Observe that rejection without
// changing the promise or the error received by an awaiting caller.
function observe<T>(operation: Promise<T>) {
  void operation.catch(() => undefined);
  return operation;
}

/** Each invocation of a retrying decorator gets its own collector. */
export async function collectEnqueues<J extends readonly AnyJob[], Tx extends SqlRunner, R>(
  tx: Tx,
  work: (tx: Tx, enqueue: ScopedEnqueue<J>, enqueueMany: ScopedEnqueueMany<J>) => Promise<R>,
  outbox: { enqueue: Outbox<J>['enqueue']; enqueueMany: EnqueueMany },
  clock: Clock,
): Promise<Collected<R>> {
  const pending: PendingNudges = [];
  const tally = { created: 0, existing: 0, rejected: 0 };
  let current: EnqueueScope | undefined;
  let cleanupFailure: Error | undefined;

  const count = (row: EnqueueResult, delay: number | undefined) => {
    if (row.status === 'created') {
      tally.created++;
      const delayMs = Number.isFinite(delay) ? Math.max(0, delay!) : 0;
      if (delayMs <= MAX_QUEUE_DELAY_SECONDS * 1_000) {
        pending.push({ id: row.id, kind: row.kind, wakeAt: clock.nowMs() + delayMs });
      }
    } else if (row.status === 'exists') {
      tally.existing++;
    } else {
      tally.rejected++;
    }
  };

  const inScope = async <T>(insert: (scope: EnqueueScope) => Promise<T>) => {
    const scope = current;
    if (!scope) throw new Error('outbox.enqueue: transaction callback has finished');
    scope.assertOpen();
    scope.enqueuing++;
    try {
      return await insert(scope);
    } finally {
      scope.enqueuing--;
    }
  };

  const enqueue: ScopedEnqueue<J> = (job, request) =>
    observe(
      inScope(async (scope) => {
        const delay = request.delayMs;
        const row = await outbox.enqueue(scope, job, request);
        scope.assertOpen();
        count(row, delay);
        return row;
      }),
    );

  const enqueueMany: ScopedEnqueueMany<J> = (job, requests) =>
    observe(
      inScope(async (scope) => {
        const delays = requests.map((request) => request.delayMs);
        return outbox.enqueueMany(scope, job, requests, (results) => {
          scope.assertOpen();
          for (const [index, result] of results.entries()) count(result, delays[index]);
        });
      }),
    );

  async function savepoint(
    scope: EnqueueScope,
    innerWork: SavepointWork,
    invoke: (callback: SavepointWork) => Promise<unknown>,
  ) {
    scope.assertOpen();
    scope.assertIdle();
    const before = pending.length;
    const counts = { ...tally };
    current = undefined;

    let rolledBack: Error | undefined;
    const nested = async (inner: SqlRunner) => {
      try {
        scope.assertOpen();
        return await run(inner, innerWork);
      } catch (cause) {
        // Drizzle rethrows this exact error only after ROLLBACK TO succeeds.
        rolledBack = new Error('outbox: rolling back savepoint', { cause });
        throw rolledBack;
      }
    };

    try {
      scope.child = Promise.resolve(invoke(nested));
      return await scope.child;
    } catch (error) {
      pending.length = before;
      Object.assign(tally, counts);
      if (rolledBack && error === rolledBack) throw rolledBack.cause;
      // Failed cleanup can leave speculative writes in the parent. Even a
      // caller that catches this error must not commit.
      cleanupFailure = new Error('outbox.transaction: savepoint cleanup failed', { cause: error });
      throw error;
    } finally {
      delete scope.child;
      current = scope;
    }
  }

  async function run<T extends SqlRunner, Value>(db: T, callback: (db: T) => Promise<Value>) {
    const scope = new EnqueueScope(db);
    current = scope;
    const tracked = !('transaction' in db)
      ? db
      : new Proxy(db, {
          get(target, key, receiver) {
            const method = Reflect.get(target, key, receiver);
            if (key !== 'transaction' || typeof method !== 'function') return method;
            return (innerWork: SavepointWork, ...rest: unknown[]) =>
              observe(
                savepoint(scope, innerWork, (nested) => method.call(target, nested, ...rest)),
              );
          },
        });

    try {
      const result = await callback(tracked);
      if (cleanupFailure) throw cleanupFailure;
      scope.assertIdle();
      return result;
    } finally {
      current = undefined;
      await scope.close();
    }
  }

  const result = await run(tx, (tracked) => work(tracked, enqueue, enqueueMany));
  return { result, pending, tally };
}
