import { afterEach, expect, it, vi } from 'vitest';

import { settledWithin } from './deadline';

afterEach(() => vi.restoreAllMocks());

it('waits its full time on Date.now(), even when timers fire early', async () => {
  const realSetTimeout = setTimeout;
  const early = (fn: () => void, ms = 0) => realSetTimeout(fn, Math.max(0, ms - 3));
  vi.spyOn(globalThis, 'setTimeout').mockImplementation(early as typeof setTimeout);
  const start = Date.now();

  expect(await settledWithin(new Promise(() => undefined), 20)).toEqual({ done: false });
  expect(Date.now() - start).toBeGreaterThanOrEqual(20);
});

it('takes work that is already settled, even with no time left', async () => {
  expect(await settledWithin(Promise.resolve('closed'), 0)).toEqual({
    done: true,
    value: 'closed',
  });
});
