import { afterEach, expect, it, vi } from 'vitest';

import { settledWithin } from './deadline';

afterEach(() => vi.restoreAllMocks());

it('never ends a wait before Date.now() has, even when its timer fires early', async () => {
  const real = globalThis.setTimeout;
  vi.spyOn(globalThis, 'setTimeout').mockImplementation(((run: () => void, ms = 0) =>
    real(run, Math.max(0, ms - 5))) as typeof setTimeout);
  const start = Date.now();

  expect(await settledWithin(new Promise(() => {}), 40)).toEqual({ done: false });
  expect(Date.now() - start).toBeGreaterThanOrEqual(40);
});

it('ends at once without a budget, and still ends when the clock jumps back or stands still', async () => {
  expect(await settledWithin(new Promise(() => {}), -1)).toEqual({ done: false });

  const start = Date.now();
  vi.spyOn(Date, 'now')
    .mockReturnValueOnce(start)
    .mockReturnValue(start - 60_000);
  expect(await settledWithin(new Promise(() => {}), 10)).toEqual({ done: false });

  vi.spyOn(Date, 'now').mockReturnValue(start);
  expect(await settledWithin(new Promise(() => {}), 5)).toEqual({ done: false });
});

it('takes work that is already settled, even with no time left', async () => {
  expect(await settledWithin(Promise.resolve('closed'), 0)).toEqual({
    done: true,
    value: 'closed',
  });
});
