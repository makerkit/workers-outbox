import type { PgTransactionConfig } from 'drizzle-orm/pg-core';
import type { AsyncLocalStorage } from 'node:async_hooks';
import type { Client, Pool, PoolClient } from 'pg';

import { entityKind } from 'drizzle-orm';

import { guardPgClient, isGuardedPgClient } from './guard-client';

type Work<Tx, R> = (tx: Tx) => Promise<R>;
type Transactional<Tx> = { transaction<R>(work: Work<Tx, R>): Promise<R> };
interface PgSession<Tx> {
  client: Client | Pool;
  transaction<R>(work: Work<Tx, R>, config?: PgTransactionConfig): Promise<R>;
}

function pgSession<Tx>(db: unknown) {
  const session = (db as { _?: { session?: PgSession<Tx> } } | null)?._?.session;
  const kind = (session?.constructor as { [entityKind]?: string } | undefined)?.[entityKind];
  return kind === 'NodePgSession' ? session : undefined;
}

/** Drizzle starts and finishes the transaction. We own its checkout, including a failed BEGIN. */
async function withGuardedSession<Tx, R>(
  session: PgSession<Tx>,
  run: (scoped: PgSession<Tx>) => Promise<R>,
) {
  const driver = session.client;
  const pooled = 'totalCount' in driver;
  const client = pooled ? await driver.connect() : driver;
  let discarded: Promise<void> | undefined;
  const discard = () => {
    if (!discarded) {
      discarded = pooled ? Promise.resolve((client as PoolClient).release(true)) : client.end();
    }
    return discarded;
  };
  const onError = () => {
    void discard().catch(() => undefined);
  };
  client.on('error', onError);
  try {
    const scoped: PgSession<Tx> = Object.create(session, {
      client: { value: guardPgClient(client, discard) },
    });
    return await run(scoped);
  } finally {
    client.off('error', onError);
    if (pooled && !discarded) (client as PoolClient).release();
  }
}

type Route = { callers: Set<symbol | undefined>; restore(): void };
const routes = new WeakMap<object, Route>();
let producerScope: AsyncLocalStorage<symbol | undefined> | undefined;

/**
 * A replica router or bound decorator calls the original database even if given a different
 * receiver. Intercept its session transaction before BEGIN, once the decorator has chosen the
 * callback and config. Concurrent ordinary calls and calls inside the callback use Drizzle as usual.
 */
async function routedTransaction<Tx, R>(
  db: Transactional<Tx>,
  session: PgSession<Tx>,
  work: Work<Tx, R>,
) {
  const { AsyncLocalStorage } = await import('node:async_hooks');
  const scope = (producerScope ??= new AsyncLocalStorage<symbol | undefined>());
  let route = routes.get(session);
  if (!route) {
    const callers = new Set<symbol | undefined>();
    const original = session.transaction;
    const own = Object.getOwnPropertyDescriptor(session, 'transaction');
    const dispatch: PgSession<Tx>['transaction'] = function (this: PgSession<Tx>, fn, config) {
      if (this === session && callers.has(scope.getStore())) {
        return scope.run(undefined, () =>
          withGuardedSession(session, (scoped) => scoped.transaction(fn, config)),
        );
      }
      return original.bind(this)(fn, config);
    };
    session.transaction = dispatch;
    route = {
      callers,
      restore: () => {
        if (session.transaction !== dispatch) return;
        if (own) Object.defineProperty(session, 'transaction', own);
        else Reflect.deleteProperty(session, 'transaction');
      },
    };
    routes.set(session, route);
  }
  const caller = Symbol();
  route.callers.add(caller);
  try {
    return await scope.run(caller, () => db.transaction(work));
  } finally {
    route.callers.delete(caller);
    if (!route.callers.size) {
      route.restore();
      routes.delete(session);
    }
  }
}

// A bound savepoint or an opaque adapter can close over the real session. Its
// checkout already belongs to the caller. Keep the guard installed through cleanup,
// including when two decorators share that session and finish in a different order.
interface BorrowedGuard {
  users: number;
  restore(): void;
}
const borrowedGuards = new WeakMap<object, BorrowedGuard>();

function borrowGuard<Tx>(session: PgSession<Tx>) {
  let guard = borrowedGuards.get(session);
  if (!guard) {
    const client = session.client;
    if ('totalCount' in client || isGuardedPgClient(client)) return;
    let ending: Promise<void> | undefined;
    const discard = () => (ending ??= client.end());
    const onError = () => {
      void discard().catch(() => undefined);
    };
    const guarded = guardPgClient(client, discard);
    session.client = guarded;
    client.on('error', onError);
    guard = {
      users: 0,
      restore() {
        client.off('error', onError);
        if (session.client === guarded) session.client = client;
        borrowedGuards.delete(session);
      },
    };
    borrowedGuards.set(session, guard);
  }
  const active = guard;
  active.users++;
  return () => {
    if (--active.users === 0) active.restore();
  };
}

// Opaque adapters retain responsibility for checkout errors before they expose a session.
async function delegatedTransaction<Tx, R>(
  db: Transactional<Tx>,
  work: Work<Tx, R>,
  known?: PgSession<Tx>,
) {
  const cleanups: Array<() => void> = [];
  const retain = (session?: PgSession<Tx>) => {
    const release = session && borrowGuard(session);
    if (release) cleanups.push(release);
  };
  try {
    retain(known);
    return await db.transaction((tx) => {
      const session = pgSession<Tx>(tx);
      if (session !== known) retain(session);
      return work(tx);
    });
  } finally {
    for (const cleanup of cleanups) cleanup();
  }
}

// Drizzle 1.0 names its base database PgAsyncDatabase, 0.x PgDatabase. Importing either by
// name fails to bundle against the other line, so find the class by its entity kind.
const STOCK_DATABASES = new Set(['PgAsyncDatabase', 'PgDatabase']);

/** True when `db.transaction` is Drizzle's own method: not overridden, bound or proxied. */
export function hasStockTransaction(db: object) {
  for (let proto = Object.getPrototypeOf(db); proto; proto = Object.getPrototypeOf(proto)) {
    const owner = proto.constructor as { [entityKind]?: string } | undefined;
    if (!owner || !Object.hasOwn(owner, entityKind)) continue;
    if (STOCK_DATABASES.has(owner[entityKind] ?? '')) {
      return (db as { transaction?: unknown }).transaction === proto.transaction;
    }
  }
  return false;
}

export function producerTransaction<Tx, R>(db: Transactional<Tx>, work: Work<Tx, R>): Promise<R> {
  const session = pgSession<Tx>(db);
  if (!session) return delegatedTransaction(db, work);
  if (borrowedGuards.has(session)) return delegatedTransaction(db, work, session);
  if (typeof session.client?.query !== 'function' || isGuardedPgClient(session.client))
    return db.transaction(work);
  // A node-pg transaction starts its savepoint through this.session directly.
  // Scope that receiver so the outer transaction keeps ownership of its client.
  const prototype = Object.getPrototypeOf(db);
  if (
    prototype?.constructor?.[entityKind] === 'NodePgTransaction' &&
    db.transaction === prototype.transaction
  ) {
    return withGuardedSession(session, (scoped) => {
      const nested: Transactional<Tx> = Object.create(db, { session: { value: scoped } });
      return nested.transaction(work);
    });
  }

  if (hasStockTransaction(db)) {
    return withGuardedSession(session, (scoped) => scoped.transaction(work));
  }
  if (!('totalCount' in session.client)) return delegatedTransaction(db, work, session);
  return routedTransaction(db, session, work);
}
