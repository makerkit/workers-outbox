import { drizzle } from 'drizzle-orm/node-postgres';
import { Client, type ClientConfig, type Pool, type PoolClient } from 'pg';

import type { LaneConnection, OutboxDb } from '../runtime/types';

import { guardPgClient } from './guard-client';

export interface PgConnectorOptions {
  /**
   * Errors a session raises outside a query, e.g. the FATAL `transaction_timeout` sends when it
   * ends a settlement past its deadline. They are always caught (node-pg would otherwise crash the
   * process); this only observes them. The outbox has already seen the failed query.
   */
  onError?: (error: Error) => void;
}

export interface PgClientConnectorOptions extends PgConnectorOptions {
  /** Bound on opening one session. Default 10 s. */
  connectionTimeoutMs?: number;
}

const DEFAULT_CONNECTION_TIMEOUT_MS = 10_000;

/**
 * A fresh `pg.Client` per lane — the shape Hyperdrive expects, since it pools upstream:
 * `createPgConnector(env.OUTBOX_DB.connectionString)`. `close()` and `destroy()` both end the
 * session (a client is never reused); a query still running server-side runs until it next
 * writes to the closed socket, which the settlement's own `transaction_timeout` bounds.
 */
export function createPgConnector(
  config: string | ClientConfig,
  options: PgClientConnectorOptions = {},
): () => Promise<LaneConnection> {
  const base: ClientConfig = typeof config === 'string' ? { connectionString: config } : config;
  const connectionTimeoutMillis =
    base.connectionTimeoutMillis ?? options.connectionTimeoutMs ?? DEFAULT_CONNECTION_TIMEOUT_MS;

  return async () => {
    const client = new Client({ ...base, connectionTimeoutMillis });
    // node-pg emits 'error' outside a query only when the session is dead; remember it, so the
    // lane is replaced before its next query instead of failing one.
    let broken = false;
    // Before connect(): an error between connect and the first query must not crash the process.
    client.on('error', (error) => {
      broken = true;
      options.onError?.(error);
    });

    try {
      await client.connect();
    } catch (error) {
      await client.end().catch(() => undefined);
      // pg.Client's connection timer has no code. Normalize at checkout only,
      // so a handler throwing this message cannot trigger a database retry.
      if (error instanceof Error && error.message === 'timeout expired') {
        throw Object.assign(new Error(error.message, { cause: error }), { code: 'ETIMEDOUT' });
      }
      throw error;
    }

    const end = once(() => client.end());

    return {
      db: drizzleOf(client, async () => {
        broken = true;
        await end();
      }),
      close: end,
      destroy: end,
      isBroken: () => broken,
    };
  };
}

/**
 * Checks clients out of a pool you own (Node, or a long-lived Worker-side pool). Set the pool's
 * `connectionTimeoutMillis`: the outbox bounds its own wait, but a checkout that never returns
 * still holds a pool slot. Also attach `pool.on('error', …)`: node-pg re-emits a returned
 * client's late errors (a FATAL after release) on the pool, which crashes the process unlistened.
 * `close()` returns the client; `destroy()` discards it
 * (`release(true)`), so a session abandoned mid-query is never reused. A `query_timeout`
 * invalidates and discards the session immediately, even if a callback catches the error.
 */
export function createPgPoolConnector(
  pool: Pool,
  options: PgConnectorOptions = {},
): () => Promise<LaneConnection> {
  return async () => {
    const client = await pool.connect();
    let broken = false;
    const onError = (error: Error) => {
      broken = true;
      options.onError?.(error);
    };
    client.on('error', onError);

    const release = (destroy: boolean) =>
      once(async () => {
        // A pooled client outlives this lane: don't leave a listener per checkout on it.
        client.off('error', onError);
        client.release(destroy);
      });
    // close and destroy share one flag: whichever runs first wins, the other is a no-op.
    let ended: Promise<void> | undefined;
    const close = release(false);
    const destroy = release(true);
    const discard = () => (ended ??= destroy());

    return {
      db: drizzleOf(client, async () => {
        broken = true;
        await discard();
      }),
      // A dead session must not go back to the pool.
      close: () => (ended ??= broken ? destroy() : close()),
      destroy: discard,
      isBroken: () => broken,
    };
  };
}

/**
 * Observe Drizzle's promise-form driver queries, including transaction control and query
 * builders. A client read timeout may be caught by user code; discard the session before
 * that code can continue or Drizzle can COMMIT. The caller's pooled client is not modified.
 */
function drizzleOf(client: Client | PoolClient, discard: () => Promise<void>): OutboxDb {
  return drizzle({ client: guardPgClient(client, discard) }) as unknown as OutboxDb;
}

function once(fn: () => Promise<void>): () => Promise<void> {
  let done: Promise<void> | undefined;

  return () => (done ??= fn().catch(() => undefined));
}
