import type { Clock, LaneConnection } from './types';

import { isConnectionError } from './db-errors';
import { DeadlineExceededError, settledWithin, unwrap, untilDeadline } from './deadline';

// Destroying may wait on a runaway query; past this the session is abandoned (unusable either way).
const DESTROY_WAIT_MS = 5_000;

// A healthy close() that never returns is abandoned, and the session destroyed instead.
const CLOSE_WAIT_MS = 2_000;

/**
 * `connect()` bounded by `deadlineAt`: throws `DeadlineExceededError` past it, and destroys the
 * connection if it arrives later anyway.
 */
export async function acquireConnection(
  connect: () => Promise<LaneConnection>,
  clock: Clock,
  deadlineAt: number,
) {
  if (clock.nowMs() >= deadlineAt || Number.isNaN(deadlineAt)) {
    throw new DeadlineExceededError('connection acquisition');
  }
  const connecting = connect();
  const got = await untilDeadline(clock, connecting, deadlineAt);

  if (!got.done) {
    void connecting.then(discardConnection, () => undefined);
  }

  return unwrap(got, 'connection acquisition');
}

/** Destroys a session nobody will wait on. */
export function discardConnection(connection: LaneConnection) {
  void Promise.resolve()
    .then(() => connection.destroy())
    .catch(() => undefined);
}

/** Destroys a session, waiting a bounded time for it. */
export const destroyConnection = (connection: LaneConnection, remainingMs = Infinity) =>
  settledWithin(
    Promise.resolve().then(() => connection.destroy()),
    Math.min(remainingMs, DESTROY_WAIT_MS),
  );

/** Returns a healthy session; one whose `close()` hangs is destroyed instead. */
export async function closeConnection(
  connection: LaneConnection,
  error?: unknown,
  remainingMs = Infinity,
) {
  if (connection.isBroken?.() || isConnectionError(error)) {
    await destroyConnection(connection, remainingMs);
    return;
  }
  const closed = await settledWithin(
    Promise.resolve().then(() => connection.close()),
    Math.min(remainingMs, CLOSE_WAIT_MS),
  );

  if (!closed.done || closed.error !== undefined) {
    discardConnection(connection);
  }
}
