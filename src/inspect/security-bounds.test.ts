import { describe, expect, it } from 'vitest';

import type { SqlRunner } from '../drizzle/catalog';

import { boundedRead } from './bounded';
import { aggregateAttemptOutcomes, findJobsByCorrelationId, listJobs } from './index';
import { MAX_INSPECT_AGGREGATE_ROWS, MAX_INSPECT_PAGE_SIZE, MAX_INSPECT_WINDOW_MS } from './index';

const noQueryRunner = {
  transaction: async () => {
    throw new Error('validation must run before acquiring a checkout');
  },
  execute: async () => {
    throw new Error('validation must run before querying');
  },
};

const invalidValues = (max: number) => [-1, 0.5, Number.NaN, Number.POSITIVE_INFINITY, max + 1];

describe('inspection security bounds', () => {
  it('rejects invalid list and correlation limits before querying', async () => {
    for (const limit of invalidValues(MAX_INSPECT_PAGE_SIZE)) {
      await expect(listJobs(noQueryRunner, { limit })).rejects.toThrow(/listJobs\.limit/);
      await expect(
        findJobsByCorrelationId(noQueryRunner, { correlationId: 'request-1', limit }),
      ).rejects.toThrow(/findJobsByCorrelationId\.limit/);
    }
  });

  it('validates the complete pagination cursor before checkout', async () => {
    const valid = '2026-01-01T00:00:00.000Z|0190b2a0-0000-7000-8000-000000000001';
    for (const cursor of [valid + '|extra', valid.replace('01-01', '02-31'), '']) {
      await expect(listJobs(noQueryRunner, { limit: 1, cursor })).rejects.toThrow(/invalid cursor/);
    }
  });

  it('rejects invalid aggregate row and window bounds before querying', async () => {
    for (const maxRows of invalidValues(MAX_INSPECT_AGGREGATE_ROWS)) {
      await expect(
        aggregateAttemptOutcomes(noQueryRunner, { windowMs: 1, maxRows, now: null }),
      ).rejects.toThrow(/aggregateAttemptOutcomes\.maxRows/);
    }

    for (const windowMs of invalidValues(MAX_INSPECT_WINDOW_MS)) {
      await expect(
        aggregateAttemptOutcomes(noQueryRunner, { windowMs, maxRows: 1, now: null }),
      ).rejects.toThrow(/aggregateAttemptOutcomes\.windowMs/);
    }
  });

  it('accepts maximum result bounds alongside tenant scope', async () => {
    const emptyRows: SqlRunner = { execute: async () => [] };
    const emptyAggregate: SqlRunner = {
      execute: async () => [{ cutoff_ms: 0, groups: [] }],
    };

    await expect(
      listJobs(emptyRows, {
        tenantKey: 'org-1',
        limit: MAX_INSPECT_PAGE_SIZE,
        statementTimeoutMs: 0,
      }),
    ).resolves.toEqual({ jobs: [], nextCursor: null });
    await expect(
      findJobsByCorrelationId(emptyRows, {
        correlationId: 'request-1',
        tenantKey: 'org-1',
        limit: MAX_INSPECT_PAGE_SIZE,
        statementTimeoutMs: 0,
      }),
    ).resolves.toEqual([]);
    await expect(
      aggregateAttemptOutcomes(emptyAggregate, {
        statementTimeoutMs: 0,
        windowMs: MAX_INSPECT_WINDOW_MS,
        maxRows: MAX_INSPECT_AGGREGATE_ROWS,
        now: null,
        tenantKey: 'org-1',
      }),
    ).resolves.toEqual({ cutoff: new Date(0), groups: [], truncated: false });
  });

  it('rejects an execute-only runner when a timeout must be applied', async () => {
    const executeOnly: SqlRunner = { execute: async () => [] };
    let readCalled = false;

    await expect(
      boundedRead(executeOnly, undefined, async () => {
        readCalled = true;
      }),
    ).rejects.toThrow(/requires a runner with transaction\(\) support/);
    expect(readCalled).toBe(false);
  });

  it('preserves the explicit session-timeout opt-out', async () => {
    const executeOnly: SqlRunner = { execute: async () => [] };

    await expect(
      boundedRead(executeOnly, { statementTimeoutMs: 0 }, async (db) => db),
    ).resolves.toBe(executeOnly);
  });
});
