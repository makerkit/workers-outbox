import { createOutbox, type QueueSender } from '@makerkit/workers-outbox';
import {
  createDlqHandler,
  createQueueHandler,
  createScheduledHandler,
  type QueueBatch,
} from '@makerkit/workers-outbox/cloudflare';
import { createPgConnector } from '@makerkit/workers-outbox/pg';
import { drizzle } from 'drizzle-orm/node-postgres';
import { Client } from 'pg';
import { z } from 'zod';

import { createMailer, welcomeEmail } from './jobs';
import { users } from './schema';

export { SignupGuard } from './signup-guard';

interface SignupGuardNamespace {
  idFromName(name: string): unknown;
  get(id: unknown): { fetch(request: Request): Promise<Response> };
}

// Typed structurally, so the example needs no extra packages; `wrangler types` gives the real ones.
interface Env {
  /** The app's Hyperdrive config. */
  DB: { connectionString: string };
  /** A second Hyperdrive config for the outbox, same database, caching disabled. */
  OUTBOX_DB: { connectionString: string };
  OUTBOX_QUEUE: QueueSender;
  SIGNUP_GUARD: SignupGuardNamespace;
  CF_VERSION_METADATA: { timestamp: string };
  RESEND_API_KEY: string;
  TURNSTILE_HOSTNAME: string;
  TURNSTILE_SECRET_KEY: string;
  /** Optional: the mail API's base URL (the e2e test points it at a local stub). */
  MAILER_URL?: string;
  /** Optional: the Turnstile endpoint (the e2e test points it at a local stub). */
  TURNSTILE_URL?: string;
}

interface ExecutionContext {
  waitUntil(promise: Promise<unknown>): void;
}

const log = (event: unknown) => console.log(JSON.stringify(event));
const MAX_SIGNUP_BODY_BYTES = 4_096;
const TURNSTILE_VERIFY_URL = 'https://challenges.cloudflare.com/turnstile/v0/siteverify';
const signupPayload = z.object({
  email: z.email(),
  turnstileToken: z.string().min(1).max(2_048),
});

class BodyTooLargeError extends Error {}

/** Read at most the configured bytes, including when Content-Length is absent or dishonest. */
async function readSignupJson(request: Request): Promise<unknown> {
  const declaredLength = Number(request.headers.get('content-length'));

  if (Number.isFinite(declaredLength) && declaredLength > MAX_SIGNUP_BODY_BYTES) {
    throw new BodyTooLargeError();
  }

  if (!request.body) return null;

  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;

  try {
    while (true) {
      const { done, value } = await reader.read();

      if (done) break;

      size += value.byteLength;

      if (size > MAX_SIGNUP_BODY_BYTES) {
        await reader.cancel().catch(() => undefined);
        throw new BodyTooLargeError();
      }

      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }

  const bytes = new Uint8Array(size);
  let offset = 0;

  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }

  return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
}

async function verifyTurnstile(
  env: Env,
  token: string,
  source: string | undefined,
): Promise<'valid' | 'invalid' | 'unavailable'> {
  if (!env.TURNSTILE_SECRET_KEY?.trim() || !env.TURNSTILE_HOSTNAME?.trim()) return 'unavailable';
  const form = new URLSearchParams({ secret: env.TURNSTILE_SECRET_KEY, response: token });

  if (source) form.set('remoteip', source);

  try {
    const response = await fetch(env.TURNSTILE_URL ?? TURNSTILE_VERIFY_URL, {
      method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body: form,
      redirect: 'manual',
      signal: AbortSignal.timeout(5_000),
    });

    if (!response.ok) return 'unavailable';

    const result = (await response.json()) as {
      action?: unknown;
      hostname?: unknown;
      success?: unknown;
      'error-codes'?: unknown;
    };

    if (typeof result?.success !== 'boolean') return 'unavailable';
    if (!result.success) {
      const codes = result['error-codes'];
      if (
        Array.isArray(codes) &&
        codes.some(
          (code) =>
            code === 'internal-error' ||
            code === 'invalid-input-secret' ||
            code === 'missing-input-secret',
        )
      ) {
        return 'unavailable';
      }
      return 'invalid';
    }

    return result.action === 'signup' && result.hostname === env.TURNSTILE_HOSTNAME
      ? 'valid'
      : 'invalid';
  } catch {
    return 'unavailable';
  }
}

async function quotaKey(value: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(value));

  return [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, '0')).join('');
}

async function checkSignupQuota(env: Env, source: string, recipient: string): Promise<Response> {
  const [sourceKey, recipientKey] = await Promise.all([
    quotaKey(source),
    quotaKey(recipient.toLowerCase()),
  ]);
  const id = env.SIGNUP_GUARD.idFromName('signup');

  return env.SIGNUP_GUARD.get(id).fetch(
    new Request('https://signup-guard/check', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ source: sourceKey, recipient: recipientKey }),
    }),
  );
}

/** Postgres 23505, wherever drizzle nests the driver's error. */
function isUniqueViolation(error: unknown): boolean {
  for (let e = error; e instanceof Error; e = e.cause) {
    if ((e as { code?: unknown }).code === '23505') {
      return true;
    }
  }

  return false;
}

// One outbox per invocation: it opens connections lazily, never at construction.
const outboxFor = (env: Env) =>
  createOutbox({
    jobs: [welcomeEmail],
    deps: { mailer: createMailer(env.RESEND_API_KEY, env.MAILER_URL) },
    connect: createPgConnector(env.OUTBOX_DB.connectionString),
    queue: env.OUTBOX_QUEUE,
    version: env.CF_VERSION_METADATA,
    events: log,
  });

const queue = createQueueHandler(outboxFor);
const dlq = createDlqHandler({ events: log });

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);

    if (request.method !== 'POST' || url.pathname !== '/signup') {
      return new Response('not found', { status: 404 });
    }

    let requestBody: unknown;

    try {
      requestBody = await readSignupJson(request);
    } catch (error) {
      if (error instanceof BodyTooLargeError) {
        return Response.json({ error: 'request body too large' }, { status: 413 });
      }

      return Response.json({ error: 'invalid signup' }, { status: 400 });
    }

    // Invalid input, failed proof and exhausted quotas never open a database transaction.
    const body = signupPayload.safeParse(requestBody);

    if (!body.success) {
      return Response.json({ error: 'invalid signup' }, { status: 400 });
    }

    const { email, turnstileToken } = body.data;
    const source = request.headers.get('CF-Connecting-IP') ?? 'unknown';
    const challenge = await verifyTurnstile(
      env,
      turnstileToken,
      source === 'unknown' ? undefined : source,
    );

    if (challenge === 'invalid') {
      return Response.json({ error: 'invalid challenge' }, { status: 403 });
    }

    if (challenge === 'unavailable') {
      return Response.json({ error: 'challenge verification unavailable' }, { status: 503 });
    }

    let quota: Response;

    try {
      quota = await checkSignupQuota(env, source, email);
    } catch {
      return Response.json({ error: 'signup guard unavailable' }, { status: 503 });
    }

    if (quota.status === 429) return quota;

    if (quota.status !== 204) {
      return Response.json({ error: 'signup guard unavailable' }, { status: 503 });
    }

    const client = new Client({ connectionString: env.DB.connectionString });
    // Before connect(): a session error outside a query would otherwise crash the Worker.
    client.on('error', (error) => log({ type: 'app_db_error', message: error.message }));
    await client.connect();

    try {
      const db = drizzle({ client });

      // The user row and the job commit together, or neither does. The job is nudged after
      // commit, so the email goes out now rather than at the next cron sweep.
      const user = await outboxFor(env).transaction(db, async (tx, enqueue) => {
        const [row] = await tx.insert(users).values({ email }).returning();
        const job = await enqueue(welcomeEmail, {
          payload: { email },
          dedupeKey: `welcome:${row!.id}`,
        });

        // enqueue reports a rejected job instead of throwing: throw, so the user row rolls back
        // with it rather than committing without its email.
        if (job.status !== 'created' && job.status !== 'exists') {
          throw new Error(`welcome email not enqueued: ${job.status}`);
        }

        return row!;
      });

      return Response.json({ id: user.id }, { status: 201 });
    } catch (error) {
      // The unique email rolled the whole transaction back: no user, and no job either.
      if (isUniqueViolation(error)) {
        return Response.json({ error: 'email already registered' }, { status: 409 });
      }

      throw error;
    } finally {
      ctx.waitUntil(client.end());
    }
  },

  // One queue() export serves both consumers: the outbox queue and its dead-letter queue.
  queue: (batch: QueueBatch, env: Env, ctx: ExecutionContext) =>
    batch.queue === 'outbox-dlq' ? dlq(batch) : queue(batch, env, ctx),

  scheduled: createScheduledHandler(outboxFor),
};
