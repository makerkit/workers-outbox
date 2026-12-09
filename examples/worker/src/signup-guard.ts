export const SIGNUP_QUOTA = {
  windowMs: 60 * 60 * 1_000,
  global: 100,
  source: 5,
  recipient: 2,
} as const;

export interface SignupQuotaWindow {
  resetAt: number;
  total: number;
  sources: [string, number][];
  recipients: [string, number][];
}

export interface SignupQuotaCheck {
  source: string;
  recipient: string;
}

interface SignupGuardTransaction {
  get<T>(key: string): Promise<T | undefined>;
  put<T>(key: string, value: T): Promise<void>;
}

export interface SignupGuardState {
  storage: {
    transaction<T>(callback: (transaction: SignupGuardTransaction) => Promise<T>): Promise<T>;
  };
}

type QuotaDecision =
  | { allowed: true; state: SignupQuotaWindow }
  | { allowed: false; resetAt: number; reason: 'global' | 'source' | 'recipient' };

const QUOTA_KEY = 'signup-quota';
const DIGEST = /^[a-f0-9]{64}$/;

/** Apply all limits to one bounded window. The global cap also bounds both key collections. */
export function consumeSignupQuota(
  saved: SignupQuotaWindow | undefined,
  check: SignupQuotaCheck,
  now: number,
): QuotaDecision {
  const current =
    saved && saved.resetAt > now
      ? saved
      : { resetAt: now + SIGNUP_QUOTA.windowMs, total: 0, sources: [], recipients: [] };
  const sources = new Map(current.sources);
  const recipients = new Map(current.recipients);
  const sourceCount = sources.get(check.source) ?? 0;
  const recipientCount = recipients.get(check.recipient) ?? 0;

  if (current.total >= SIGNUP_QUOTA.global) {
    return { allowed: false, resetAt: current.resetAt, reason: 'global' };
  }

  if (sourceCount >= SIGNUP_QUOTA.source) {
    return { allowed: false, resetAt: current.resetAt, reason: 'source' };
  }

  if (recipientCount >= SIGNUP_QUOTA.recipient) {
    return { allowed: false, resetAt: current.resetAt, reason: 'recipient' };
  }

  sources.set(check.source, sourceCount + 1);
  recipients.set(check.recipient, recipientCount + 1);

  return {
    allowed: true,
    state: {
      resetAt: current.resetAt,
      total: current.total + 1,
      sources: [...sources],
      recipients: [...recipients],
    },
  };
}

/** One globally named instance serializes every admitted signup before durable app work begins. */
export class SignupGuard {
  constructor(private readonly state: SignupGuardState) {}

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    if (request.method !== 'POST' || url.pathname !== '/check') {
      return new Response('not found', { status: 404 });
    }

    const check = (await request.json().catch(() => null)) as Partial<SignupQuotaCheck> | null;

    if (
      !check ||
      typeof check.source !== 'string' ||
      !DIGEST.test(check.source) ||
      typeof check.recipient !== 'string' ||
      !DIGEST.test(check.recipient)
    ) {
      return Response.json({ error: 'invalid quota check' }, { status: 400 });
    }

    const decision = await this.state.storage.transaction(async (transaction) => {
      const saved = await transaction.get<SignupQuotaWindow>(QUOTA_KEY);
      const result = consumeSignupQuota(saved, check as SignupQuotaCheck, Date.now());

      if (result.allowed) {
        await transaction.put(QUOTA_KEY, result.state);
      }

      return result;
    });

    if (decision.allowed) {
      return new Response(null, { status: 204 });
    }

    return Response.json(
      { error: 'signup rate limit exceeded', limit: decision.reason },
      {
        status: 429,
        headers: {
          'retry-after': String(Math.max(1, Math.ceil((decision.resetAt - Date.now()) / 1_000))),
        },
      },
    );
  }
}
