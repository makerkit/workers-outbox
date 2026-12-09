import type { SqlRunner } from '../drizzle/catalog';

import * as store from '../store/outbox-store';
import { boundedRead, type InspectBound } from './bounded';

/** Hard result and scan bounds for caller-facing inspection APIs. */
export const MAX_INSPECT_PAGE_SIZE = 1_000;
export const MAX_INSPECT_AGGREGATE_ROWS = 1_000;
export const MAX_INSPECT_WINDOW_MS = 90 * 86_400_000;

const inspectInteger = (name: string, value: number, max: number) => {
  if (!Number.isInteger(value) || value < 0 || value > max) {
    throw new Error(`inspect: ${name} must be an integer in [0, ${max}], got ${value}`);
  }
};

/** Each read runs under a transaction-local `statement_timeout` (default 30 s; see `InspectBound`). */
const bounded =
  <I extends object, R>(
    read: (db: SqlRunner, input: I) => Promise<R>,
    validate?: (input: I) => void,
  ) =>
  async (db: SqlRunner, input: I & InspectBound): Promise<R> => {
    const { statementTimeoutMs, ...rest } = input;

    const parameters = rest as unknown as I;
    validate?.(parameters);
    return boundedRead(db, { statementTimeoutMs }, (tx) => read(tx, parameters));
  };

export const aggregateAttemptOutcomes = bounded(store.aggregateAttemptOutcomes, (input) => {
  inspectInteger('aggregateAttemptOutcomes.windowMs', input.windowMs, MAX_INSPECT_WINDOW_MS);
  inspectInteger('aggregateAttemptOutcomes.maxRows', input.maxRows, MAX_INSPECT_AGGREGATE_ROWS);
});
export const countBacklog = bounded(store.countBacklog);
export const countJobs = bounded(store.countJobs);
export const findJobsByCorrelationId = bounded(store.findJobsByCorrelationId, (input) =>
  inspectInteger('findJobsByCorrelationId.limit', input.limit, MAX_INSPECT_PAGE_SIZE),
);
export const getJob = bounded(store.getJob);
export async function listJobs(
  db: SqlRunner,
  input: Parameters<typeof store.listJobs>[1] & InspectBound,
) {
  const { statementTimeoutMs, ...page } = input;
  inspectInteger('listJobs.limit', page.limit, MAX_INSPECT_PAGE_SIZE);
  const after = store.parseCursor(page.cursor);
  return boundedRead(db, { statementTimeoutMs }, (tx) => store.listJobs(tx, page, after));
}

export { DEFAULT_INSPECT_STATEMENT_TIMEOUT_MS, type InspectBound } from './bounded';

export {
  DEFAULT_BACKLOG_AGED_MS,
  DEFAULT_BACKLOG_THRESHOLDS,
  evaluateBacklog,
  type BacklogReport,
  type BacklogSeverity,
  type BacklogThresholds,
  type KindBacklog,
} from '../core/backlog';
