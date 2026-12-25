import type { SqlRunner } from '../drizzle/catalog';

import { isUuid } from '../core/uuid';

export interface OutboxDb extends SqlRunner {
  transaction<T>(fn: (tx: OutboxDb) => Promise<T>): Promise<T>;
}

/** One client per lane per invocation: lanes never share a Hyperdrive session. */
export interface LaneConnection {
  db: OutboxDb;
  /** Returns a healthy client (e.g. `client.release()`). */
  close(): Promise<void>;
  /**
   * Discards the session: it must never be reused (e.g. `client.release(true)`, `client.end()`).
   * Called for a runaway or timed-out lane, before its replacement is acquired, so a one-client
   * pool can still reconnect. Must be idempotent, and make a later `close()` a no-op.
   */
  destroy(): Promise<void>;
  /**
   * Optional: true once the session is known dead (e.g. its socket errored while idle). The lane
   * is then replaced before its next claim or settlement instead of failing a round trip first.
   */
  isBroken?(): boolean;
}

export interface QueueSender {
  send(body: unknown, options?: { delaySeconds?: number }): Promise<unknown>;
  /** Optional; a Cloudflare `Queue` has it. Without it a large fan-out is sent message by message. */
  sendBatch?(messages: Iterable<{ body: unknown; delaySeconds?: number }>): Promise<unknown>;
}

/** Job ids or a lane, never payloads. */
export type OutboxMessage =
  | { v: 1; type: 'nudge'; ids: string[]; versionRedirect?: number }
  | { v: 1; type: 'drain'; lane: string };

export interface Clock {
  /** `null` = the database's own `now()`. */
  dbNow(): Date | null;
  nowMs(): number;
  sleep(ms: number): Promise<void>;
}

export const systemClock: Clock = {
  dbNow: () => null,
  nowMs: () => Date.now(),
  sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
};

export const MAX_QUEUE_DELAY_SECONDS = 86_400;

export const MAX_IDS_PER_NUDGE = 100;

/** Cloudflare's own limit for one `sendBatch`. */
export const MAX_MESSAGES_PER_BATCH = 100;

/** About 200 KB of nudge messages, under Cloudflare's 256 KB for one `sendBatch`. */
export const MAX_IDS_PER_BATCH = 5_000;

const UUID_TEXT_LENGTH = 36;

export const isNudgeId = (id: unknown): id is string =>
  typeof id === 'string' && id.length === UUID_TEXT_LENGTH && isUuid(id);

/** Copy only the validated, indexed values from the wire array. */
export function readNudgeIds(value: unknown): string[] | undefined {
  if (!Array.isArray(value)) return;
  const count = value.length;
  if (count === 0 || count > MAX_IDS_PER_NUDGE) return;

  const ids: string[] = [];
  for (let index = 0; index < count; index++) {
    const id: unknown = value[index];
    if (!isNudgeId(id)) return;
    ids.push(id);
  }
  return ids;
}
