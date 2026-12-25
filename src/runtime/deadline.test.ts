import { afterEach, expect, it, vi } from 'vitest';

import { settledWithin } from './deadline';

afterEach(() => vi.restoreAllMocks());

// Timers run on another clock than Date.now(), whose milliseconds can tick at any point in between.
it('never gives up before its time has passed on Date.now()', async () => {
  for (let offset = 0; offset < 1; offset += 0.05) {
    vi.spyOn(Date, 'now').mockImplementation(() =>
      Math.floor(performance.timeOrigin + performance.now() + offset),
    );
    const waited = await Promise.all(
      Array.from({ length: 50 }, async (_, i) => {
        await new Promise((resolve) => setTimeout(resolve, i / 5));
        const start = Date.now();
        await settledWithin(new Promise(() => undefined), 10);

        return Date.now() - start;
      }),
    );
    expect(Math.min(...waited)).toBeGreaterThanOrEqual(10);
  }
});
