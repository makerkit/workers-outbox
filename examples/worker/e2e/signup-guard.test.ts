import { describe, expect, it, vi } from 'vitest';

import worker from '../src/index';
import { consumeSignupQuota, SIGNUP_QUOTA, type SignupQuotaWindow } from '../src/signup-guard';

const key = (value: number) => value.toString(16).padStart(64, '0');

function admit(
  state: SignupQuotaWindow | undefined,
  source: string,
  recipient: string,
): SignupQuotaWindow {
  const decision = consumeSignupQuota(state, { source, recipient }, 1_000);

  expect(decision.allowed).toBe(true);
  if (!decision.allowed) throw new Error(`unexpected ${decision.reason} quota`);

  return decision.state;
}

describe('signup quota guard', () => {
  it('rejects a source after its hourly allocation', () => {
    let state: SignupQuotaWindow | undefined;

    for (let count = 0; count < SIGNUP_QUOTA.source; count++) {
      state = admit(state, key(1), key(count + 100));
    }

    expect(consumeSignupQuota(state, { source: key(1), recipient: key(999) }, 1_000)).toEqual({
      allowed: false,
      reason: 'source',
      resetAt: 1_000 + SIGNUP_QUOTA.windowMs,
    });
  });

  it('case-normalized recipient keys share one allocation', () => {
    let state: SignupQuotaWindow | undefined;

    for (let count = 0; count < SIGNUP_QUOTA.recipient; count++) {
      state = admit(state, key(count + 1), key(500));
    }

    expect(consumeSignupQuota(state, { source: key(99), recipient: key(500) }, 1_000)).toEqual({
      allowed: false,
      reason: 'recipient',
      resetAt: 1_000 + SIGNUP_QUOTA.windowMs,
    });
  });

  it('the global quota bounds accepted keys and further allocations', () => {
    let state: SignupQuotaWindow | undefined;

    for (let count = 0; count < SIGNUP_QUOTA.global; count++) {
      state = admit(state, key(count + 1), key(count + 1_000));
    }

    expect(state?.sources).toHaveLength(SIGNUP_QUOTA.global);
    expect(state?.recipients).toHaveLength(SIGNUP_QUOTA.global);
    expect(
      consumeSignupQuota(
        state,
        { source: key(SIGNUP_QUOTA.global + 1), recipient: key(2_000) },
        1_000,
      ),
    ).toEqual({
      allowed: false,
      reason: 'global',
      resetAt: 1_000 + SIGNUP_QUOTA.windowMs,
    });
  });
});

it('reports missing verification configuration before contacting Siteverify', async () => {
  const verify = vi.fn();
  vi.stubGlobal('fetch', verify);
  try {
    for (const missing of ['TURNSTILE_SECRET_KEY', 'TURNSTILE_HOSTNAME']) {
      const env: Parameters<typeof worker.fetch>[1] = {
        DB: { connectionString: '' },
        OUTBOX_DB: { connectionString: '' },
        OUTBOX_QUEUE: { send: vi.fn() },
        SIGNUP_GUARD: { idFromName: vi.fn(), get: vi.fn() },
        CF_VERSION_METADATA: { timestamp: '' },
        RESEND_API_KEY: '',
        TURNSTILE_SECRET_KEY: 'secret',
        TURNSTILE_HOSTNAME: 'example.com',
        [missing]: '',
      };
      const request = new Request('https://example.com/signup', {
        method: 'POST',
        body: JSON.stringify({ email: 'user@example.com', turnstileToken: 'token' }),
      });
      expect((await worker.fetch(request, env, { waitUntil() {} })).status).toBe(503);
    }
    expect(verify).not.toHaveBeenCalled();
  } finally {
    vi.unstubAllGlobals();
  }
});
