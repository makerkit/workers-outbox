# workers-outbox

A transactional outbox for Postgres on Cloudflare Workers (Hyperdrive + Queues + Cron Triggers).

Enqueue a job **inside your own database transaction**. It runs if and only if the transaction commits, survives isolate death, retries with backoff, and never runs for the wrong job.

> Status: pre-release.

This README explains why the library exists and when to use it, then builds up from a four-step quick start to production patterns:

1. [Quick start](#quick-start): one job, enqueued with your business write.
2. [Outcomes and retries](#outcomes-and-retries), [typed dependencies](#typed-dependencies), [enqueueing in depth](#enqueueing-in-depth).
3. [Completing atomically](#completing-atomically), [fine-grained retry rules](#fine-grained-retry-rules), [scheduled and recurring jobs](#scheduled-and-recurring-jobs), [lanes](#lanes-isolating-slow-jobs).
4. [Testing](#testing), [production setup](#production-setup), [performance](#performance), [operating](#operate), [best practices](#best-practices).

Examples import the outbox from the package and your app's own code from relative modules (`./jobs`, `./mailer`, `./users`, …); `Env` and `ExecutionContext` are the types `wrangler types` generates. Every `ts` block is typechecked against the library (`pnpm check:readme`).

[`examples/worker`](examples/worker) is a complete, typechecked Worker.

## Why

Most side effects of a web request (a welcome email, a CRM sync, a webhook, a search-index update) must happen **if and only if** the request's database write commits. Doing both directly is a _dual write_, and it fails in both orders:

```ts
import { db } from './db';
import { sendWelcomeEmail } from './mailer';
import { insertUser } from './users';

// ✗ Commit, then send: if the isolate dies or the provider times out between the two lines,
// the user exists and never gets the email. Nothing will ever retry it.
const created = await db.transaction((tx) => insertUser(tx, input));

await sendWelcomeEmail(created.id, {
  signal: AbortSignal.timeout(30_000),
  idempotencyKey: created.id,
});
```

Send first and the opposite happens: the email goes out for a signup that then rolls back. The outbox pattern fixes this by writing the side effect as a row in the **same transaction** as the business data, and running it afterwards from that durable row.

On Workers, the usual tools don't do this:

- **Cloudflare Queues and Workflows** can't take part in a Postgres transaction. A `queue.send()` after commit is still a dual write.
- **Postgres job queues** (pg-boss, graphile-worker) assume a long-lived worker process that polls. Workers have no such process, only short invocations.

This library keeps the job in your Postgres and uses Cloudflare only to wake it up. A Queue nudge after commit makes jobs start within seconds. A Cron Trigger sweep is the durable backstop: it recovers jobs whose isolate died and runs anything a lost nudge missed. It was extracted from a production outbox, keeping what survived incidents and fixing what didn't.

## When to use it

**A good fit:**

- You use Cloudflare
- A Worker that writes to **PostgreSQL 17+ through Hyperdrive with Drizzle**, and needs side effects tied to those writes: transactional email, webhooks, syncs to CRMs, billing or search, provisioning, cache invalidation.
- Work that is **idempotent, or can be made so**. Delivery is at-least-once; every handler gets a stable `idempotencyKey` to pass to providers that dedupe.
- Multi-tenant SaaS: jobs carry a `tenantKey` that scopes dedupe, operator actions and erasure.
- Scheduled and recurring work that can run a few minutes late: newsletters, weekly digests, trial-ending reminders. See [scheduled and recurring jobs](#scheduled-and-recurring-jobs).
- Teams that want jobs inspectable with SQL, next to the data they belong to, rather than in another system.

**Not a good fit:**

| If you need…                                                    | Because                                                                                                          | Consider                                                                                           |
| --------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| A side effect with no database write to tie it to               | There is no transaction to join; the outbox only adds a round trip                                               | Cloudflare Queues directly                                                                         |
| D1, Durable Objects or another database                         | Postgres only, and Drizzle only in v1                                                                            | Queues, Durable Object alarms                                                                      |
| Multi-step workflows: durable steps, sleeps, waiting for events | One job is one handler call; there are no checkpoints inside it                                                  | Cloudflare Workflows, DBOS, or a chain of jobs (see below)                                         |
| Jobs longer than 10 minutes                                     | `defineJob` rejects `timeoutMs` over 10 min, so every attempt fits one 15-min invocation                         | Split the work into smaller jobs, or use Workflows                                                 |
| Strict ordering per key                                         | Jobs run in due-time order, not FIFO per entity                                                                  | Make handlers order-independent (versions, last-write-wins)                                        |
| Priority, per-tenant caps, per-kind concurrency/rate limits     | Deferred; not in v1                                                                                              | [Tenant fairness](#tenant-fairness) for turns; lanes for isolation; a rate limiter in your handler |
| Exactly-once side effects with a provider that can't dedupe     | A crash after the call but before settling re-runs the handler                                                   | A provider with idempotency keys, or a dedupe table                                                |
| Large payloads                                                  | Payloads live in the hot job table; 256 KiB cap by default                                                       | Store the data in R2, enqueue its key                                                              |
| Thousands of jobs per second, sustained                         | Throughput grows with Postgres connections, and each job is several writes to one table in your primary database | A dedicated queue or streaming system                                                              |

## Install

```sh
pnpm add @makerkit/workers-outbox drizzle-orm pg
```

Requires **PostgreSQL 17 or newer**. Peer dependencies: `drizzle-orm`; `pg` 8.15+ (and `@types/pg`) for the `./pg` connectors; `@electric-sql/pglite` for `./testing`. Payload schemas can be any Standard Schema validator (zod, valibot, arktype).

## Quick start

Four steps: tables, a job, the outbox, and the Worker's handlers.

**1. Add the tables.** Re-export them from your Drizzle schema, then generate and apply the migration with drizzle-kit as usual:

```ts
// drizzle/schema.ts
export { outboxSchema, outboxJob, outboxAttempt } from '@makerkit/workers-outbox/drizzle';
```

**2. Define a job.** A kind, a payload schema, a timeout, and a handler that returns an outcome:

```ts
// src/jobs.ts
import { defineJob, ok } from '@makerkit/workers-outbox';
import { z } from 'zod';

import { sendWelcomeEmail } from './mailer';

export const welcomeEmail = defineJob({
  kind: 'email.welcome',
  payload: z.object({ userId: z.string() }),
  timeoutMs: 30_000,
  async handle({ userId }, ctx) {
    await sendWelcomeEmail(userId, {
      signal: ctx.signal, // aborts once the attempt has timed out
      idempotencyKey: ctx.idempotencyKey, // stable across retries: delivery is at-least-once
    });

    return ok();
  },
});
```

**3. Create the outbox and enqueue inside your transaction.** The user row and the job commit together, or neither does:

```ts
// src/outbox.ts
import { createOutbox } from '@makerkit/workers-outbox';
import { createPgConnector } from '@makerkit/workers-outbox/pg';

import { welcomeEmail } from './jobs';

// One outbox per invocation; it connects lazily, never at construction.
export const outboxFor = (env: Env) =>
  createOutbox({
    jobs: [welcomeEmail],
    connect: createPgConnector(env.OUTBOX_DB.connectionString),
    queue: env.OUTBOX_QUEUE,
  });
```

```ts
// src/signup.ts, inside your fetch handler (`env` is the handler's)
import { db } from './db';
import { welcomeEmail } from './jobs';
import { outboxFor } from './outbox';
import { insertUser } from './users';

const user = await outboxFor(env).transaction(db, async (tx, enqueue) => {
  const user = await insertUser(tx, input);

  await enqueue(welcomeEmail, { payload: { userId: user.id }, dedupeKey: `welcome:${user.id}` });

  return user;
});
```

`outbox.transaction` nudges the queue once the transaction commits. Reusing a `dedupeKey` for the same tenant and kind returns the existing job while its row is retained. By default, cleanup deletes successful jobs after 7 days and dead or cancelled jobs after 90 days. Cleanup and tenant erasure free the key. Keep a separate business receipt if duplicate effects must be prevented for longer.

**4. Wire the Worker.** The queue consumer runs nudged jobs; the cron trigger recovers crashed ones and catches anything a lost nudge missed:

```ts
// src/index.ts
import { createQueueHandler, createScheduledHandler } from '@makerkit/workers-outbox/cloudflare';

import { app } from './app';
import { outboxFor } from './outbox';

export default {
  fetch: app.fetch,
  queue: createQueueHandler(outboxFor),
  scheduled: createScheduledHandler(outboxFor),
};
```

```jsonc
// wrangler.jsonc
{
  "compatibility_flags": ["nodejs_compat"], // node-postgres
  // Same database as your app, through a Hyperdrive config with caching disabled.
  "hyperdrive": [{ "binding": "OUTBOX_DB", "id": "<outbox hyperdrive id>" }],
  "queues": {
    "producers": [{ "binding": "OUTBOX_QUEUE", "queue": "outbox" }],
    "consumers": [{ "queue": "outbox" }],
  },
  "triggers": { "crons": ["*/5 * * * *"] },
}
```

That's a working outbox. Each section below adds one concern; before going live, go through the [setup checklist](examples/worker/README.md#setup-checklist).

## Outcomes and retries

A handler returns its result rather than throwing it:

| Outcome                   | Effect                                                                                                              |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `ok()`                    | Job succeeded. `ok({ commit: tx => … })` runs your DB writes in the same transaction as the `succeeded` transition. |
| `retry({ code, after? })` | Retry with backoff, or after `after` ms.                                                                            |
| `fail({ code })`          | Dead-letter, no more retries.                                                                                       |
| `cancel({ reason })`      | Cancel the job.                                                                                                     |

A thrown error goes through `classify`, which defaults to `retry({ code: 'unexpected' })`. The retry policy is per job:

```ts
import { defineJob, fail, ok, retry } from '@makerkit/workers-outbox';
import { z } from 'zod';

import { isHttp4xx } from './http';
import { sendWelcomeEmail } from './mailer';

export const welcomeEmail = defineJob({
  kind: 'email.welcome',
  payload: z.object({ userId: z.string() }),
  timeoutMs: 30_000, // the lease is derived from this
  retry: {
    maxAttempts: 20, // default 20
    backoff: { baseMs: 30_000, maxMs: 3_600_000 }, // exponential, jittered
  },
  // Maps a thrown error to an outcome.
  classify: (err) => (isHttp4xx(err) ? fail({ code: 'http_4xx' }) : retry({ code: 'unexpected' })),
  async handle({ userId }, ctx) {
    // ctx: jobId, kind, attempt, idempotencyKey, signal, deadline, remainingMs(), db, deps,
    //      tenantKey, correlationId, metadata
    await sendWelcomeEmail(userId, { signal: ctx.signal, idempotencyKey: ctx.idempotencyKey });

    return ok();
  },
});
```

To special-case one error and keep the default for the rest, return `undefined` from `classify` (or call the exported `defaultClassify` yourself):

```ts
import { defineJob, ok, retry } from '@makerkit/workers-outbox';
import { z } from 'zod';

export const nightlyPurge = defineJob({
  kind: 'retention.nightly',
  payload: z.object({ day: z.string() }),
  timeoutMs: 60_000,
  // 55P03 (lock_not_available): give way and come back; anything else gets the default.
  classify: (err) =>
    (err as { code?: string }).code === '55P03' ? retry({ code: 'yielded' }) : undefined,
  async handle() {
    return ok();
  },
});
```

`retry({ code, after })` overrides the backoff, e.g. with a provider's `Retry-After`. A job dead-letters once its attempts run out; `warnAtStreak` emits an event when one error code keeps repeating. Per-code budgets are in [fine-grained retry rules](#fine-grained-retry-rules).

## Typed dependencies

Handlers get their clients through `ctx.deps` rather than module globals, so each invocation builds them from its own `env`. Bind the deps type once with `defineJobFor`; `createOutbox` then refuses to compile without matching `deps`:

```ts
import { createOutbox, defineJobFor, ok, retry } from '@makerkit/workers-outbox';
import { createPgConnector } from '@makerkit/workers-outbox/pg';
import { z } from 'zod';

import { createMailer, type Mailer } from './mailer';

interface Deps {
  mailer: Mailer;
}

const defineJob = defineJobFor<Deps>();

export const welcomeEmail = defineJob({
  kind: 'email.welcome',
  payload: z.object({ userId: z.string() }),
  timeoutMs: 30_000,
  async handle({ userId }, ctx) {
    const res = await ctx.deps.mailer.send(userId, {
      signal: ctx.signal,
      idempotencyKey: ctx.idempotencyKey,
    });

    if (res.rateLimited) return retry({ code: 'rate_limited', after: res.retryAfterMs });

    return ok();
  },
});

export const outboxFor = (env: Env) =>
  createOutbox({
    jobs: [welcomeEmail],
    deps: { mailer: createMailer(env) }, // a compile error if missing or the wrong shape
    connect: createPgConnector(env.OUTBOX_DB.connectionString),
    queue: env.OUTBOX_QUEUE,
  });
```

With several jobs, `deps` must satisfy all of them at once.

If a job declares alternative dependency types, supply one complete alternative. The same `deps` value must satisfy every registered job. Conflicting requirements fail the type check.

## Enqueueing in depth

Await every scoped `enqueue` inside the transaction callback. You can await several together with `Promise.all`. If one fails, the transaction waits for SQL already in progress before rolling back. A sibling still validating cannot issue SQL after the callback ends. Returning successfully with enqueues still pending also rolls back. This protection covers the scoped helper in `outbox.transaction` and `run` schedules. When calling `outbox.enqueue(tx, …)` directly, you own the transaction and must keep it open until all operations settle.

`enqueue` takes optional fields beside the payload, and returns a result rather than throwing:

```ts
import { db } from './db';
import { welcomeEmail } from './jobs';
import { outboxFor } from './outbox';
import { insertUser } from './users';

// `env` and `requestId` come from your fetch handler.
const outbox = outboxFor(env);

const user = await outbox.transaction(db, async (tx, enqueue) => {
  const user = await insertUser(tx, input);

  const job = await enqueue(welcomeEmail, {
    payload: { userId: user.id },
    dedupeKey: `welcome:${user.id}`, // unique per tenant
    tenantKey: user.orgId, // scopes dedupe and operator actions
    correlationId: requestId, // find related jobs later
    delayMs: 60_000, // run no earlier than a minute from now
    metadata: { source: 'signup' }, // durable, bounded context passed as ctx.metadata
  });

  // A rejected job is a result, not a throw: throw it, or the user commits without its job.
  if (job.status !== 'created' && job.status !== 'exists') throw new Error(job.status);

  return user;
});
```

Or let the outbox throw: with `createOutbox({ …, strictEnqueue: true })`, `enqueue`, `transaction`'s `enqueue` and a `run` schedule's `enqueue` throw `EnqueueRefusedError` (its `result` is the refusal) instead, so the business write rolls back with it. The result is then typed as created or exists, and the `StrictOutbox` it returns is accepted wherever an `Outbox` is (`runUntilIdle`, `createQueueHandler`, `createScheduledHandler`):

```ts
import { createOutbox, EnqueueRefusedError } from '@makerkit/workers-outbox';
import { createPgConnector } from '@makerkit/workers-outbox/pg';

import { db } from './db';
import { welcomeEmail } from './jobs';
import { createMailer } from './mailer';
import { insertUser } from './users';

const strict = createOutbox({
  jobs: [welcomeEmail],
  deps: { mailer: createMailer(env) },
  connect: createPgConnector(env.OUTBOX_DB.connectionString),
  strictEnqueue: true,
});

try {
  await strict.transaction(db, async (tx, enqueue) => {
    const user = await insertUser(tx, input);
    const job = await enqueue(welcomeEmail, {
      payload: { userId: user.id },
      dedupeKey: `welcome:${user.id}`,
    });

    return job.id; // `created` or `exists`: a refusal threw and rolled back the user
  });
} catch (error) {
  if (error instanceof EnqueueRefusedError) console.error(error.result.status);
  throw error;
}
```

In a `run` schedule, a strict refusal fails the whole occurrence (rolled back, `schedule_failed`) where a lenient one counts it as `rejected` and commits the rest.

`enqueue` returns one of:

- `{ status: 'created' | 'exists', id, kind }`. A repeated `dedupeKey` returns the existing job while its row is retained.
- `{ status: 'dedupe_conflict', reason: 'kind', existingKind }`. The key exists for a different job kind.
- `{ status: 'invalid_payload', issues }`. The payload failed its schema, or is over `maxPayloadBytes` (default 256 KiB) as JSON: store large data elsewhere (e.g. R2) and enqueue its key.

Use well-formed Unicode without NUL characters for `tenantKey`, `dedupeKey` and `correlationId`, and at most 512 characters for `tenantKey` and `dedupeKey`. Invalid identifiers throw even in lenient mode. Otherwise two distinct strings could be stored as the same key.

With a node-postgres pool, `outbox.transaction` owns the checkout from `BEGIN` through release, including with Drizzle’s `withReplicas()` router. It discards the checkout after a client read timeout, fatal session error or uncertain rollback. A custom adapter that exposes only `transaction(fn)` owns its checkout and cleanup.

Use a pool for concurrent producers. A checked-out client needs exclusive use until the transaction finishes. Overlapping outbox transactions on the same identifiable node-postgres client are rejected. The library cannot coordinate other code using that client directly.

Pass `outbox.transaction` the top-level `db`. Starting it inside another transaction sends nudges before the outer commit. Within its callback, finish pending enqueues before opening a `tx.transaction` savepoint and await the savepoint before continuing. A rollback prevents late inserts from that scope and drops its notifications. If savepoint cleanup fails, the outer transaction must roll back too. A retrying transaction decorator announces only the committed invocation.

`delayMs` is at most 10 years. A larger, infinite or `NaN` delay throws before any SQL runs, so your transaction stays usable.

After commit, all delay groups, queues and optional recording share one notification budget of 10 seconds, shortened by a smaller `operationTimeoutMs`. The same limit applies to a manual `outbox.nudge` call. Unsent jobs stay durable and cron picks them up. A Cloudflare `Queue` sends up to 5,000 job IDs per call through its `sendBatch`. If you wrap a queue yourself, forward `sendBatch` too, or a large fan-out goes out 100 jobs at a time.

**Don't make the caller wait for the queue.** Pass `waitUntil` and `outbox.transaction` returns as soon as the commit does:

```ts
import { createOutbox } from '@makerkit/workers-outbox';
import { createPgConnector } from '@makerkit/workers-outbox/pg';

import { welcomeEmail } from './jobs';
import { createMailer } from './mailer';

const responsive = createOutbox({
  jobs: [welcomeEmail],
  deps: { mailer: createMailer(env) },
  connect: createPgConnector(env.OUTBOX_DB.connectionString),
  queue: env.OUTBOX_QUEUE,
  waitUntil: (promise) => ctx.waitUntil(promise), // this invocation's own ctx
});
```

`ctx` belongs to one invocation, so build this outbox per invocation too. `nudge`, `replay`, `replayMany` and `retryNow` notify in the background as well, so awaiting `nudge` no longer means its messages were sent.

**Many jobs at once.** `transaction` also passes `enqueueMany`, which inserts about 500 jobs per statement instead of one. Results come back in request order. `outbox.enqueueMany(tx, job, requests)` does the same inside a transaction you own:

```ts
await outbox.transaction(db, async (tx, enqueue, enqueueMany) => {
  const results = await enqueueMany(
    welcomeEmail,
    jobIds.map((userId) => ({ payload: { userId }, dedupeKey: `welcome:${userId}` })),
  );

  if (results.some((r) => r.status !== 'created' && r.status !== 'exists')) {
    throw new Error('a welcome email was refused');
  }
});
```

**Already inside a transaction you don't own?** Call `outbox.enqueue(tx, …)` directly and nudge after commit yourself. If the nudge is forgotten or lost, the job still runs, minutes later, on the cron sweep:

```ts
// `ctx` is the fetch handler's ExecutionContext; `user` is already committed by your code.
const result = await db.transaction((tx) =>
  outbox.enqueue(tx, welcomeEmail, {
    payload: { userId: user.id },
    dedupeKey: `welcome:${user.id}`,
  }),
);

if (result.status === 'created') {
  ctx.waitUntil(outbox.nudge([{ id: result.id, kind: result.kind }])); // never throws
}
```

If you configured `waitUntil` on the outbox, `await outbox.nudge(…)` is enough: it doesn't wait for the queue.

## Completing atomically

A handler's external call and its bookkeeping often belong together: once the email is sent, mark the user as welcomed. Return the write from `ok({ commit })`. It runs in the same transaction that marks the job `succeeded`, so the two commit together or not at all:

```ts
// src/jobs.ts
import { defineJobFor, ok, retry } from '@makerkit/workers-outbox';
import { z } from 'zod';

import type { Mailer } from './mailer';

import { markWelcomed } from './users';

const defineJob = defineJobFor<{ mailer: Mailer }>();

export const welcomeEmail = defineJob({
  kind: 'email.welcome',
  payload: z.object({ userId: z.string() }),
  timeoutMs: 30_000,
  async handle({ userId }, ctx) {
    const res = await ctx.deps.mailer.send(userId, {
      signal: ctx.signal,
      idempotencyKey: ctx.idempotencyKey,
    });

    if (res.rateLimited) return retry({ code: 'rate_limited', after: res.retryAfterMs });

    // Same transaction as the `succeeded` transition. If it throws, both roll back and the
    // error is classified like a handler throw, so the send may repeat: keep it idempotent.
    return ok({ commit: (tx) => markWelcomed(tx, userId) });
  },
});
```

If a commit callback throws, `classify` can supply one compensating commit. If that fails too, return a plain outcome. Another proposed commit falls back to the ordinary `unexpected` retry policy. Transient database failures and reconnection attempts share one settlement deadline and retry count.

For reactions to _any_ transition, such as flagging a user when their job dead-letters, use the outbox-wide `onTransition` hook. It also runs inside the settle transaction:

```ts
// src/outbox.ts
import { createOutbox } from '@makerkit/workers-outbox';
import { createPgConnector } from '@makerkit/workers-outbox/pg';

import { welcomeEmail } from './jobs';
import { createMailer } from './mailer';
import { flagUser } from './users';

export const outboxFor = (env: Env) =>
  createOutbox({
    jobs: [welcomeEmail],
    deps: { mailer: createMailer(env) },
    connect: createPgConnector(env.OUTBOX_DB.connectionString),
    queue: env.OUTBOX_QUEUE,
    onTransition: async (tx, { job, transition }) => {
      if (transition.to === 'dead') {
        await flagUser(tx, job.id);
      }
    },
  });
```

A hook that throws rolls the transition back and retries the job with code `hook_failed`, which spends its retry budget, so a hook that always throws ends the job dead rather than looping. Keep hooks to quick database writes: no external calls inside the transaction.

**Chaining jobs.** For multi-step work, have each step's handler do one thing, and enqueue the next step from the request that starts the chain, or from your own code once a step's result is committed. Each step gets its own retries, timeout and dedupe key.

## Long work: stopping at the deadline

An attempt that is still running at `timeoutMs` is settled as `timeout`, and whatever it returns later is discarded: `ctx.signal` aborts only then, to stop abandoned I/O. To work in slices, stop _before_ the limit and hand the rest to a continuation. `ctx.deadline` is the instant (epoch ms) the attempt times out and `ctx.remainingMs()` the time left, both on the outbox's clock. A test clock moves them only when the test advances it; the timeout itself is real time, so a handler looping on `remainingMs()` under a frozen clock runs until the real `timeoutMs` and times out. Check it before each unit of work, keeping a margin for the slowest unit and the return:

```ts
// src/jobs.ts
import {
  createOutbox,
  defineJobFor,
  ok,
  type HandlerOutcome,
  type Outbox,
} from '@makerkit/workers-outbox';
import { createPgConnector } from '@makerkit/workers-outbox/pg';
import { z } from 'zod';

import { deleteExpiredBatch } from './retention';

// The outbox comes through deps, as a getter: it is created after its jobs.
const defineJob = defineJobFor<{ getOutbox: () => Outbox }>();

const BATCH = 1_000;
const MARGIN_MS = 10_000; // the slowest batch, plus room to return

export const purgeExpired = defineJob({
  kind: 'retention.purge',
  payload: z.object({ day: z.string(), step: z.number().int() }),
  timeoutMs: 60_000,
  async handle({ day, step }, ctx): Promise<HandlerOutcome> {
    let deleted = BATCH;

    // Each batch must be safe to repeat. SQL already sent can finish after timeout.
    while (deleted === BATCH && ctx.remainingMs() > MARGIN_MS) {
      deleted = await deleteExpiredBatch(ctx.db, BATCH);
    }

    if (deleted < BATCH) return ok(); // done

    // Out of time with rows left: the next step commits together with this one's success.
    return ok({
      commit: async (tx) => {
        const next = await ctx.deps.getOutbox().enqueue(tx, purgeExpired, {
          payload: { day, step: step + 1 },
          dedupeKey: `purge:${day}:${step + 1}`,
        });

        if (next.status !== 'created' && next.status !== 'exists') throw new Error(next.status);
      },
    });
  },
});

export const outboxFor = (env: Env) => {
  const outbox: Outbox = createOutbox({
    jobs: [purgeExpired],
    deps: { getOutbox: () => outbox },
    connect: createPgConnector(env.OUTBOX_DB.connectionString),
    queue: env.OUTBOX_QUEUE,
  });

  return outbox;
};
```

After timeout, `ctx.db` rejects new calls. An explicit `ctx.db.transaction` also checks the deadline before its callback returns to Drizzle, allowing a rollback. An autocommit statement or COMMIT already sent can still take effect. Use `ok({ commit })` for writes that must commit together with success.

A job enqueued in `commit` runs on the next cron sweep. To notify the queue immediately, use `ctx.deps.getOutbox().transaction(ctx.db, …)` before returning `ok()`. This commits independently of the parent, so reuse the same dedupe key on retries. Optional nudge recording reuses the handler's session after commit.

`ctx.db` is the lane's own session: the outbox's `connect`, role and Hyperdrive config, not your app's database. It is typed as the minimal `OutboxDb`; the object is your connector's `db` (a drizzle database with the `./pg` connectors). Once the attempt returns or times out, every call on it, on a `tx` from its `transaction()` or on a captured method rejects; a query builder created before then and awaited after it is not covered. Never await an external call inside `ctx.db.transaction()`.

## Fine-grained retry rules

`retry.perCode` tunes the policy per error code. A number caps how many times in a row one code may occur; an object can also widen the attempt budget for that code, cap its delay, or cancel instead of dead-lettering when it runs out:

```ts
import { cancel, defineJobFor, fail, ok, retry } from '@makerkit/workers-outbox';
import { z } from 'zod';

import type { Mailer } from './mailer';

import { isHttp4xx } from './http';

const defineJob = defineJobFor<{ mailer: Mailer }>();

export const welcomeEmail = defineJob({
  kind: 'email.welcome',
  payload: z.object({ userId: z.string(), plan: z.enum(['free', 'pro']) }),
  timeoutMs: 30_000,
  retry: {
    maxAttempts: 10,
    perCode: {
      // Throttling isn't failure: allow up to 50 attempts, at most 10 minutes apart.
      rate_limited: { maxAttempts: 50, maxDelayMs: 600_000 },
      // Three timeouts in a row means the provider is down for this job: dead-letter it.
      timeout: 3,
      // A user who keeps bouncing gets 2 tries, then the job is cancelled, not dead-lettered.
      bounced: { streak: 2, onExhaustion: 'cancel' },
    },
    maxCrashes: 3, // consecutive isolate deaths mid-attempt before `dead(crash_loop)`
  },
  classify: (err) => (isHttp4xx(err) ? fail({ code: 'http_4xx' }) : retry({ code: 'unexpected' })),
  async handle({ userId, plan }, ctx) {
    if (plan === 'free' && ctx.attempt > 5) {
      return cancel({ reason: 'not_worth_retrying' });
    }

    const res = await ctx.deps.mailer.send(userId, {
      signal: ctx.signal,
      idempotencyKey: ctx.idempotencyKey,
    });

    if (res.rateLimited) return retry({ code: 'rate_limited', after: res.retryAfterMs });

    return ok();
  },
});
```

Budgets count attempts since the last [replay](#operate). Only recovery of an expired lease counts toward `maxCrashes`. A handler returning the reserved code `lease_expired` gets the code `handler_lease_expired` and the normal retry rules. The defaults cap `timeout` at 5 and `invalid_payload` at 3 in a row. Your `perCode` merges over them. The library replaces embedded NUL characters in error codes and cancellation reasons with `U+FFFD` so PostgreSQL can store the outcome.

Set `sticky: true` alongside a code's `maxAttempts` to keep that allowance for subsequent errors until replay. The widest sticky allowance wins regardless of error order. Transition events report the effective `maxAttempts`. Consecutive-code caps still apply.

## Scheduled and recurring jobs

**Run once, later.** PostgreSQL measures `delayMs` from the start of the job's `INSERT` statement. Work before enqueue leaves the full delay intact. Work between that statement and commit counts toward the delay. A job becomes claimable once it's both committed and due.

`outbox.transaction` sends a delayed nudge after commit for delays of up to 24 hours. Longer delays rely on the first cron sweep with capacity after the job is due. A manual `outbox.nudge` sends immediately, so an early nudge also leaves delivery to cron.

**Run on a schedule.** List your recurring jobs in `createScheduledHandler({ schedules })` and add their cron expressions to the Worker. When a tick's cron matches a schedule, the handler enqueues that occurrence's job, then runs the usual sweep:

```ts
import { createOutbox, defineJob, ok } from '@makerkit/workers-outbox';
import {
  createQueueHandler,
  createScheduledHandler,
  defineSchedule,
} from '@makerkit/workers-outbox/cloudflare';
import { createPgConnector } from '@makerkit/workers-outbox/pg';
import { z } from 'zod';

import { app } from './app';
import { isoWeek } from './dates';
import { sendNewsletter } from './newsletter';

export const weeklyNewsletter = defineJob({
  kind: 'newsletter.weekly',
  payload: z.object({ week: z.string() }), // e.g. '2026-W45'
  timeoutMs: 120_000,
  async handle({ week }, ctx) {
    await sendNewsletter(week, { signal: ctx.signal, idempotencyKey: ctx.idempotencyKey });

    return ok();
  },
});

export const outboxFor = (env: Env) =>
  createOutbox({
    jobs: [weeklyNewsletter],
    connect: createPgConnector(env.OUTBOX_DB.connectionString),
    queue: env.OUTBOX_QUEUE,
  });

export default {
  fetch: app.fetch,
  queue: createQueueHandler(outboxFor),
  scheduled: createScheduledHandler(outboxFor, {
    schedules: [
      defineSchedule({
        cron: '0 9 * * MON', // must match an entry in triggers.crons exactly
        job: weeklyNewsletter,
        payload: ({ scheduledAt }) => ({ week: isoWeek(scheduledAt) }), // type-checked
      }),
    ],
  }),
};
```

```jsonc
// wrangler.jsonc: cron expressions run in UTC
{ "triggers": { "crons": ["*/5 * * * *", "0 9 * * MON"] } }
```

Each occurrence's job is keyed by the tick's scheduled time (`schedule:<name>:<scheduledAt>`, where `name` defaults to the job's kind). A repeated tick finds the same job. Pass `dedupeKey` to choose your own key. Each callback receives its own copy of `scheduledAt`. The handler attempts all matching transactions before sending any notifications, so a stalled queue cannot prevent the next occurrence from committing. Cron can pick up committed jobs if the notification window expires.

**Fan out** with `run` instead of `job` and `payload`: it gets a transaction and a typed `enqueue` and `enqueueMany`, and everything it enqueues commits together. Derive each dedupe key from `scheduledAt` so a repeated tick finds the jobs it already made:

```ts
import { defineJob, ok } from '@makerkit/workers-outbox';
import { defineSchedule } from '@makerkit/workers-outbox/cloudflare';
import { z } from 'zod';

import { syncInsights } from './insights';
import { listShops } from './shops';

export const insightsSync = defineJob({
  kind: 'insights.sync',
  payload: z.object({ shopId: z.string(), day: z.string() }),
  timeoutMs: 60_000,
  async handle({ shopId, day }, ctx) {
    await syncInsights(shopId, day, { signal: ctx.signal });

    return ok();
  },
});

export const nightlyInsights = defineSchedule({
  cron: '0 2 * * *',
  name: 'insights', // required for run schedules
  async run({ scheduledAt, tx, enqueueMany }) {
    const day = scheduledAt.toISOString().slice(0, 10);
    const shops = await listShops(tx);

    await enqueueMany(
      insightsSync,
      shops.map((shop) => ({
        payload: { shopId: shop.id, day },
        dedupeKey: `insights:${shop.id}:${day}`,
        tenantKey: shop.id,
      })),
    );
  },
});
```

`run` executes on the outbox's connection, so reading app tables (like `listShops` above) needs grants for the outbox role. For a large mailing list, the same pattern enqueues one job per batch of subscribers, so each batch retries on its own and a failure doesn't resend to everyone.

What to expect:

- **A `run` has a time limit.** Past it, the transaction rolls back, the occurrence is lost and `schedule_failed` is emitted. By default the schedules still to run share the tick's scheduling window equally, each getting at least `operationTimeoutMs` (60 s) and at most 5 minutes while the window lasts. Set `timeoutMs` on the schedule to choose. Your role's `idle_in_transaction_session_timeout` still applies between statements.
- **Deferred notifications share a deadline.** After the schedule transactions finish, all their queue sends and optional recording share up to 10 seconds, shortened by `operationTimeoutMs` or the remaining schedule window. The sweep can pick up jobs whose sends were skipped.
- **Minute-level precision**, not second-level: a trigger can fire a little late, and a retry runs after its backoff. Fine for newsletters, digests and nightly syncs; the wrong tool for anything that must happen at an exact second.
- **Transient database errors are retried** within the tick. Anything else, like a throw from `run` or a rejected single-job enqueue, rolls the occurrence back and emits `schedule_failed` (severity `error`); other schedules on the same tick and the sweep still run.
- **A missed tick is skipped, not caught up.** If Cloudflare doesn't fire a trigger, or every retry fails, that occurrence doesn't run. Alert on `schedule_failed`, and re-run by hand with `enqueue` if it matters.
- **Every tick runs the sweep**, including schedule ticks. That's cheap, and it means one `scheduled` export serves both.

## Lanes: isolating slow jobs

By default every job shares one queue and one consumer, so a burst of slow jobs delays fast ones. A **lane** gives a group of kinds its own queue and consumer. Here, five-minute exports run on `bulk` and can't hold up welcome emails:

```ts
import { createOutbox, defineJob, ok } from '@makerkit/workers-outbox';
import {
  createDlqHandler,
  createQueueHandler,
  createScheduledHandler,
  type QueueBatch,
} from '@makerkit/workers-outbox/cloudflare';
import { createPgConnector } from '@makerkit/workers-outbox/pg';
import { z } from 'zod';

import { app } from './app';
import { buildExport } from './exports';
import { welcomeEmail } from './jobs';
import { createMailer } from './mailer';

export const orgExport = defineJob({
  kind: 'org.export',
  lane: 'bulk', // jobs without a lane run on 'default'
  payload: z.object({ orgId: z.string() }),
  timeoutMs: 300_000, // at most 10 minutes
  retry: { maxAttempts: 5 },
  async handle({ orgId }, ctx) {
    await buildExport(orgId, { signal: ctx.signal });

    return ok();
  },
});

export const outboxFor = (env: Env) =>
  createOutbox({
    jobs: [welcomeEmail, orgExport],
    deps: { mailer: createMailer(env) },
    connect: createPgConnector(env.OUTBOX_DB.connectionString),
    queue: { default: env.OUTBOX_QUEUE, bulk: env.OUTBOX_BULK_QUEUE }, // one queue per lane
    events: (e) => console.log(JSON.stringify(e)),
  });

const mail = createQueueHandler(outboxFor); // claims only 'default' kinds
const bulk = createQueueHandler(outboxFor, { lane: 'bulk' }); // claims only 'bulk' kinds
const dlq = createDlqHandler({ events: (e) => console.log(JSON.stringify(e)) });

export default {
  fetch: app.fetch,
  queue: (batch: QueueBatch, env: Env, ctx: ExecutionContext) => {
    if (batch.queue === 'outbox-dlq' || batch.queue === 'outbox-bulk-dlq') return dlq(batch);

    return batch.queue === 'outbox-bulk' ? bulk(batch, env, ctx) : mail(batch, env, ctx);
  },
  scheduled: createScheduledHandler(outboxFor, {
    // Swept before the catch-all, so a backlog of other kinds can't starve signups.
    reserved: [
      { name: 'mail', kinds: ['email.welcome'], budget: { maxJobs: 50, deadlineMs: 45_000 } },
    ],
    retention: {
      succeededRetentionMs: 3 * 86_400_000, // default 7 days; dead/cancelled 90
      retiredKinds: ['org.export-v1'], // kinds you no longer register: clean up what they left
    },
  }),
};
```

```jsonc
// wrangler.jsonc (queues)
{
  "queues": {
    "producers": [
      { "binding": "OUTBOX_QUEUE", "queue": "outbox" },
      { "binding": "OUTBOX_BULK_QUEUE", "queue": "outbox-bulk" },
    ],
    "consumers": [
      { "queue": "outbox", "dead_letter_queue": "outbox-dlq", "max_concurrency": 2 },
      { "queue": "outbox-bulk", "dead_letter_queue": "outbox-bulk-dlq", "max_concurrency": 1 },
      { "queue": "outbox-dlq" },
      { "queue": "outbox-bulk-dlq" },
    ],
  },
}
```

`defineJob({ lane })` names a routing lane. `createOutbox({ lanes })` sets how many Postgres connections one invocation may hold (default 1). Cron covers every lane. For a job like the export above, a sweep with too little time to run it sends a nudge to its lane's queue. The default sweep grows to fit jobs whose lanes have no queue.

Every consumer invocation holds connections, so peak outbox connections are about `lanes × (sum of max_concurrency) + lanes` for cron. Here that's 1 × (2 + 1) + 1 = 4. Keep it under your Hyperdrive origin limit and Postgres `max_connections`, after your app's own traffic.

## Tenant fairness

Jobs normally run oldest first, so one tenant's import of 50,000 jobs delays everyone behind it. On the lanes you list, tenants take turns instead:

```ts
// src/outbox.ts
import { createOutbox } from '@makerkit/workers-outbox';
import { createPgConnector } from '@makerkit/workers-outbox/pg';

import { welcomeEmail } from './jobs';
import { createMailer } from './mailer';

export const outboxFor = (env: Env) =>
  createOutbox({
    jobs: [welcomeEmail],
    connect: createPgConnector(env.OUTBOX_DB.connectionString),
    queue: env.OUTBOX_QUEUE,
    deps: { mailer: createMailer(env) },
    fairness: { lanes: ['default'] },
  });
```

- **Queue nudges** run the job they name, then one job of the next waiting tenant. A small tenant waits for about two jobs per waiting tenant on each connection, not for the whole backlog.
- **Drain messages and cron sweeps** give every job to the next waiting tenant.
- Jobs without a `tenantKey` share one turn, as if they were one tenant.

It shares turns, not time. It never interrupts a job, so a tenant whose slow jobs hold every connection still makes others wait. Put slow kinds in their own [lane](#lanes-isolating-slow-jobs). Every second job still follows the order of the nudges, so a tenant that sends many gets more than an equal share. There is no cap per tenant.

**Set it up in this order:**

1. Apply `OUTBOX_FAIRNESS_MIGRATION` (`0003_tenant_fairness`) from `./sql`. It adds one index and doesn't need `0002_performance_indexes`. The advice on concurrent builds and `drizzle-kit push` under [Production setup](#production-setup) applies to it too.
2. Check it with `verifyOutboxSchema(db, { fairness: true })`.
3. Deploy with `fairness` set. To roll back, remove the option.

While the index is missing or unusable, jobs run as they would without `fairness`, and each invocation emits `fairness_fallback`.

**What it costs.** Each nudge makes a second claim, so expect more database round trips per job. In a local load test with 2 ms jobs, throughput fell by about a third. Longer jobs lose less. The index also slowed bulk inserts by about 29%. Turns count towards `nudgeBudget.maxJobs`, so keep that at 2 or more. More `nudge_miss` events are normal: a job served early leaves its own nudge with nothing to run.

## Testing

`./testing` runs the real outbox against an in-memory database. This example uses the [typed dependencies](#typed-dependencies) version of `welcomeEmail`, which calls `ctx.deps.mailer`.

```ts
import { createOutbox } from '@makerkit/workers-outbox';
import { createOutboxTestDatabase, runUntilIdle } from '@makerkit/workers-outbox/testing';
import { expect, it } from 'vitest';

import { welcomeEmail } from '../src/jobs';
import { fakeMailer } from './mailers'; // records each userId it "sends" to

it('sends the welcome email', async () => {
  const test = await createOutboxTestDatabase(); // pglite with the schema applied
  const sent: string[] = [];
  const outbox = createOutbox({
    jobs: [welcomeEmail],
    deps: { mailer: fakeMailer(sent) },
    connect: test.connect,
  });

  await outbox.transaction(test.db, (tx, enqueue) =>
    enqueue(welcomeEmail, { payload: { userId: 'u1' }, dedupeKey: 'welcome:u1' }),
  );

  expect(await runUntilIdle(outbox)).toMatchObject({ succeeded: 1 });
  expect(sent).toEqual(['u1']);
});
```

Without a clock, `runUntilIdle` runs only what is due now. With a test clock it skips to the next eligible job or expired lease for a registered kind, including any wait for a deployment version gate.

```ts
import { createOutbox } from '@makerkit/workers-outbox';
import {
  createOutboxTestDatabase,
  createTestClock,
  runUntilIdle,
} from '@makerkit/workers-outbox/testing';
import { expect, it } from 'vitest';

import { welcomeEmail } from '../src/jobs';
import { flakyMailer } from './mailers'; // throws on the first `failures` sends

it('retries until the provider recovers', async () => {
  const test = await createOutboxTestDatabase();
  const clock = createTestClock();
  const outbox = createOutbox({
    jobs: [welcomeEmail],
    deps: { mailer: flakyMailer({ failures: 2 }) },
    connect: test.connect,
    clock,
  });

  await outbox.transaction(test.db, (tx, enqueue) =>
    enqueue(welcomeEmail, { payload: { userId: 'u1' }, dedupeKey: 'welcome:u1' }),
  );

  const report = await runUntilIdle(outbox, { clock, db: test.db });

  expect(report).toMatchObject({ retrying: 2, succeeded: 1 });
});
```

`runUntilIdle` throws after `maxRounds` (default 100), so a job that retries forever fails the test instead of hanging it. pglite is a single session, so it can't reproduce multi-connection races; this repo's real-Postgres tests run with `pnpm db:up && pnpm test:pg`.

## Production setup

The quick start runs; these make it resilient. The [setup checklist](examples/worker/README.md#setup-checklist) lists them all, since missing pieces degrade quietly rather than fail.

**A dead-letter queue.** Messages that keep failing land there; the job row stays durable and the next sweep re-drives it. One `queue()` export serves both consumers:

```ts
import {
  createDlqHandler,
  createQueueHandler,
  createScheduledHandler,
  type QueueBatch,
} from '@makerkit/workers-outbox/cloudflare';

import { app } from './app';
import { outboxFor } from './outbox';

const queue = createQueueHandler(outboxFor); // nudge → targeted claim; drain → bounded sweep
const dlq = createDlqHandler({ events: (e) => console.log(JSON.stringify(e)) });

export default {
  fetch: app.fetch,
  queue: (batch: QueueBatch, env: Env, ctx: ExecutionContext) =>
    batch.queue === 'outbox-dlq' ? dlq(batch) : queue(batch, env, ctx),
  scheduled: createScheduledHandler(outboxFor), // recover → drain → cleanup
};
```

```jsonc
// wrangler.jsonc
{
  "compatibility_flags": ["nodejs_compat"],
  "hyperdrive": [{ "binding": "OUTBOX_DB", "id": "<caching-disabled config>" }],
  "queues": {
    "producers": [{ "binding": "OUTBOX_QUEUE", "queue": "outbox" }],
    "consumers": [
      { "queue": "outbox", "dead_letter_queue": "outbox-dlq", "max_concurrency": 2 },
      { "queue": "outbox-dlq" },
    ],
  },
  "triggers": { "crons": ["*/5 * * * *"] },
  "version_metadata": { "binding": "CF_VERSION_METADATA" }, // pass as `version`
}
```

**A dedicated Hyperdrive config** with caching disabled, for the outbox only.

**Roles and session guardrails.** The outbox runs as whatever role `OUTBOX_DB` connects as. **Required:** set `idle_in_transaction_session_timeout` on that role, so a transaction orphaned by a dead isolate can't hold its locks indefinitely. **Recommended:** make it a dedicated `outbox_worker` role, so its timeouts don't apply to your app's queries and it can only touch what it needs. Whichever role it is also runs your handlers, `onTransition` hooks and `ok({ commit })` writes, so it needs grants on the app tables they touch. Put settings on the role, not in a `SET`: under Hyperdrive's transaction pooling a session `SET` leaks to the next client. Run as the schema owner, after the migrations:

```sql
-- No password here, so none lands in logs or history, and the role can't log in until you set one:
-- `\password outbox_worker` in psql, or your provider's console.
CREATE ROLE outbox_worker LOGIN;

-- Replace app_role with the role your app connects as.
GRANT USAGE ON SCHEMA outbox TO outbox_worker, app_role;

-- The worker runs every outbox statement.
GRANT SELECT, INSERT, UPDATE, DELETE ON outbox.job, outbox.attempt TO outbox_worker;

-- The producer only enqueues (insert, then a re-read on a dedupe hit).
GRANT SELECT, INSERT ON outbox.job TO app_role;

-- Whatever your handlers, onTransition hooks and ok({ commit }) touch, for example:
-- GRANT SELECT, UPDATE ON public.users TO outbox_worker;

-- Required: ends a session left inside an open transaction, releasing its locks.
ALTER ROLE outbox_worker SET idle_in_transaction_session_timeout = '60s';

-- Recommended: a statement waiting on a lock fails instead of queueing behind it.
ALTER ROLE outbox_worker SET lock_timeout = '5s';

-- Optional backstop: no transaction on this role outlives a 15-minute invocation.
ALTER ROLE outbox_worker SET transaction_timeout = '15min';
```

Role settings apply to new sessions only; Hyperdrive's existing origin connections keep the old values until they're recycled. A later migration that adds a table needs the grants re-run, or set `ALTER DEFAULT PRIVILEGES FOR ROLE <owner> IN SCHEMA outbox GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO outbox_worker`.

**A schema check at deploy.** `OUTBOX_MIGRATIONS` refuses a server older than PostgreSQL 17, but with drizzle-kit nothing checks the version. Run `verifyOutboxSchema` in CI or a release step and fail on any result:

```ts
import { verifyOutboxSchema } from '@makerkit/workers-outbox/drizzle';

import { db } from './db';

// [] when they match; otherwise missing or changed columns, constraints and indexes,
// invalid indexes (a failed CREATE INDEX CONCURRENTLY), or an unsupported server version.
const drift = await verifyOutboxSchema(db);

if (drift.length > 0) {
  throw new Error(`outbox schema: ${JSON.stringify(drift)}`);
}
```

**Schema upgrades.** Generate migrations from the Drizzle schema or apply pending entries from `OUTBOX_MIGRATIONS` in `./sql`, one statement at a time, in order. Installations with `0001_init` already applied need no migration for this release.

**Optional performance migration.** `@makerkit/workers-outbox/sql` exports `OUTBOX_PERFORMANCE_MIGRATION` (`0002_performance_indexes`). The default `OUTBOX_MIGRATIONS` list and Drizzle schema omit it. Keep the defaults for ordinary queue delivery by ID. Check representative query plans and write costs before enabling an index. Each statement can run independently after `0001_init`. Apply only the ones your workload benefits from.

| Index              | When it helps                                                                                                                                |
| ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `job_created_idx`  | Frequent `listJobs` calls across all statuses                                                                                                |
| `job_recovery_idx` | A stalled transition hook repeatedly moves a lease behind a large expired backlog. Ordinary pages use the existing expiry index.             |
| `job_kind_due_idx` | Rarely: claims use a required index per kind. Only a claim whose 17 oldest jobs are all held by other claimers still scans past other kinds. |

For `job_created_idx`, also check status-filtered lists after a burst of pending work. PostgreSQL can choose the new index and filter many recent rows before finding the requested status. The statements use `IF NOT EXISTS`. PostgreSQL skips matching names without checking their definitions or validity. Check existing indexes separately because `verifyOutboxSchema` only checks required indexes.

The supplied statements block writes during each index build. On a busy table, build with `CREATE INDEX CONCURRENTLY IF NOT EXISTS` instead. It can't run in a transaction, so not through `drizzle-kit migrate`. Run it by hand first, and a migration holding the supplied statement then skips the existing name. If the build is interrupted, the index stays invalid and later runs skip it too. Rebuild it with `REINDEX INDEX CONCURRENTLY outbox.<name>`.

**Don't run `drizzle-kit push` with an optional index.** The Drizzle schema omits these indexes, so `push` drops them without asking. `generate` with `migrate` leaves them alone. Add the statements to a migration made with `drizzle-kit generate --custom`.

**Time limits.** All phases, including connection checkout and queue sends, share `invocationBudgetMs` (default 840 s). A job whose claim arrives too late to run safely closes as `claim_late` and retries in 5 s without spending an attempt or a crash.

- **Sweep.** The default is 50 jobs in 180 s. For lanes without queues the default deadline grows to fit the longest such lease plus 5 s. A lease lasts `timeoutMs + 35_000`. An explicit sweep or matching `reserved` slice and the invocation must each fit the lease. The handler checks this when it sees the registry at the start of a tick. Leave extra time for earlier phases, checkout and SQL. Set `budget.maxJobs` to zero to disable the general sweep.
- **Drain messages.** While a lane has a backlog, cron starts one drain message, and each one sends the next. A drain runs up to 50 jobs, and by default keeps claiming for about 45 s: its deadline is 45 s plus the lane's longest lease, within the invocation. It claims only jobs whose lease fits the time left, so an explicit `drainBudget.deadlineMs` must exceed `timeoutMs + 35_000` of every kind on the lane. Cron starts no second chain while a drain is running a job or finished one in the last 90 s (`continuation_skipped`, `already_draining`). It can't see a message still waiting in the queue, so a consumer that falls behind can collect one per tick. Those that arrive in one batch merge into one. If a drain invocation crashes, cron waits for its job's lease to end before starting another; sweeps and nudges continue. To drain faster, raise `lanes`.
- **Recovery.** The default `recoveryBudgetMs` is 120 s. The handler holds back time from schedules for recovery. Both the configured recovery budget and the invocation time left after setting aside handoff must allow at least 11 s for checkout, listing and settlement. Recovery observes the same version gate as claims. With `onTransition`, recovery updates `updated_at` before each hook so a stalled job moves behind its peers on the next tick. The lease token and expiry stay unchanged until settlement.
- **Capacity.** Recovery reads 50 leases per page and loads metadata for one hook at a time. It attempts up to 5,000 leases per tick within its time budget. Set `recoveryLimit: 50` to keep the previous cap. Monitor `recoveryReachedLimit` and `recoveryReachedDeadline` on `sweep_finished`. If a later page fails, the summary includes completed recoveries and `phase_failed` reports the error. Recovered jobs still need a consumer or a sweep to run again.
- **Schedules.** Allow at least 1 s for schedules after the recovery and handoff reserves. With schedules configured, a 15 s invocation is rejected at construction. A 16 s invocation leaves only 1 s for all occurrences, so budget for the actual number of callbacks and their work.
- **Handoff.** With queues on every lane, cron reserves its final 30 s for targeted nudges, up to a quarter of a small invocation. Routes share a database checkout and divide the remaining send time. In a mixed registry, cron drains reserved slices, nudges due queue-backed jobs, then runs the general sweep with the time left.
- **Retention.** Cleanup covers registered kinds and `retention.retiredKinds`, because apps can share the schema and must not delete each other's rows. It skips locked rows until a later pass. Retention periods are nonnegative integer milliseconds. Use a batch of 1–10,000 jobs and a positive integer for `maxBatches`.
- **Version gate.** Older deployments skip newer jobs for `version.gateMs` (default 6 h). On a version miss the next nudge waits 5 s, doubling on subsequent misses up to 15 minutes. The final delay is capped at the earliest gate expiry in the batch, rounded up to whole seconds. Queue latency still applies. An older deployment still reads past gated jobs to find its own, so its claims slow down behind a large gated backlog (about 30 ms at 200,000 jobs) until the rollout ends. After a rollback every worker is the older one, so this lasts until the gate expires.

## Performance

Each lane runs one job at a time on one Postgres connection: claim, handler, settle, next. A typical successful job uses about five database round trips for its claim and settlement. Cloudflare Workers also read from the lane after validation and after the handler returns so the timeout includes synchronous work. Those reads count toward `timeoutMs` and bring the estimate to seven round trips on Workers. If the handler catches a client read timeout, the final check can reconnect before settlement applies the handler’s outcome.

```
jobs/min ≈ 60 × outbox connections ÷ (handler time + round trips per job × DB round-trip time)
```

Outbox connections are `lanes × (sum of the consumers' max_concurrency) + lanes` for cron: 3 with the defaults (`lanes: 1`, `max_concurrency: 2`).

Measured with `pnpm test:load` on a laptop, against PostgreSQL 17 in local Docker limited to 2 CPUs, one run each. Local round trips are far cheaper than Hyperdrive's, so treat these as upper bounds per connection, not Cloudflare figures:

| Handler | Connections | jobs/s  | Per connection |
| ------- | ----------- | ------- | -------------- |
| 2 ms    | 1           | 113–161 | 113–161        |
| 2 ms    | 8           | 919     | 115            |
| 200 ms  | 32          | 135     | 4.2 (~250/min) |

- **Scaling is near-linear in connections** up to 8 in these runs, with latency flat. Past that, the 2-CPU database was the limit, so higher counts are unmeasured.
- **Slow handlers dominate.** With a 200 ms handler, each connection does about 250 jobs/min whatever the database, so three default connections handle roughly 750 jobs/min, or about a million a day.
- **To go faster,** raise the queue consumers' `max_concurrency` or `lanes`, and split slow kinds onto their own [lane](#lanes-isolating-slow-jobs). Each step spends connections, so stay under your Hyperdrive origin limit and Postgres `max_connections`, after your app's own traffic.
- **Whose limits these are.** The connection budget, round-trip cost and per-job write churn come with any transactional outbox on Postgres over Hyperdrive. Running one job at a time per connection is this library's choice: it gives each lane an exclusive session, so settle transactions can never interleave. That choice is what ties throughput to connections when handlers are slow.
- **Sustained volume** also depends on autovacuum and [retention](#lanes-isolating-slow-jobs) keeping the `outbox` tables small: every job is an insert, a few updates and, after retention, a delete.

To size it for your workload, run the load test against a staging Postgres server with your handlers' typical latency. It creates and drops its own throwaway database, so the role needs `CREATEDB`; never point it at production:

```sh
OUTBOX_LOAD=1 OUTBOX_LOAD_HANDLER_MS=200 OUTBOX_PG_URLS=postgres://… pnpm vitest run src/load --testTimeout=600000
```

In production, `aggregateAttemptOutcomes` from `./inspect` reports grouped attempt counts. For individual durations, read `durationMs` on each attempt returned by `getJob`. The job and its ordered attempts share one database snapshot.

## Operate

```ts
import { outboxFor } from './outbox';

// `env` from your handler; `jobId`, `jobIds` and `user` from the request.
const outbox = outboxFor(env);

await outbox.cancel({ id: jobId }, 'user_deleted');
await outbox.replay(jobId); // dead/cancelled → fresh retry budget
await outbox.retryNow(jobId); // make a pending/retrying job due now, and nudge it
await outbox.cancelMany(jobIds, 'reason'); // also: replayMany
await outbox.replay(jobId, { tenantKey: user.orgId }); // only if it belongs to this tenant
await outbox.eraseTenant(user.orgId); // deletes every job of one tenant
```

`eraseTenant` deletes in committed batches and takes as long as the tenant needs: `operationTimeoutMs` bounds a stalled batch, not the total. For a very large tenant, call it where the invocation has the time. If it's cut short, call it again to continue.

`retryNow`, `replay` and `replayMany` release their database connection before notifying the queue. A slow or failed notification preserves the committed result. Cron can pick up the job if the notification fails.

`cancelMany` and `replayMany` accept at most 100 array entries per call, counting duplicates and
malformed IDs. Each entry must be a string of at most 36 characters. Chunk larger administrative batches. Oversized calls reject before opening a
database connection. A `cancelMany` reason may contain at most 2,000 characters.

The optional `{ tenantKey }` scope reports out-of-scope jobs as `not_found`. Mind the difference: an omitted `tenantKey` means _any_ tenant, `null` means only jobs enqueued without one. Pass the tenant explicitly whenever an action is on a tenant's behalf.

Read-only inspection lives in `./inspect`: `getJob`, `listJobs`, `countJobs`, `findJobsByCorrelationId`, `countBacklog`, `aggregateAttemptOutcomes`, plus `evaluateBacklog` to grade a backlog count against thresholds. Inspection applies `statementTimeoutMs` (default 30 s) to each SQL statement in its transaction. Configure the pool’s checkout timeout separately to bound the wait for a connection. A nonzero timeout requires a runner with `transaction()` support; pass `0` only to rely explicitly on a session-level timeout:

```ts
import { getJob, listJobs } from '@makerkit/workers-outbox/inspect';

import { db } from './db';

const job = await getJob(db, { id: jobId, tenantKey: user.orgId }); // null when not found
const dead = await listJobs(db, { status: 'dead', limit: 50, statementTimeoutMs: 5_000 });
```

Inspection sizes are rejected unless they are finite integers within the library bounds: `listJobs.limit` and `findJobsByCorrelationId.limit` are at most 1,000, `aggregateAttemptOutcomes.maxRows` is at most 1,000, and its `windowMs` is at most 90 days. The corresponding `MAX_INSPECT_*` constants are exported from `./inspect` for endpoint validation.

`listJobs` defaults to oldest first. Set `order: 'desc'` for newest first; both creation time and job ID use that direction. Pass `nextCursor` back as `cursor` with the same filters and order. Drop the cursor when either changes.

Omit `status` in `listJobs` or `countJobs` to include all statuses. Tenant scoping is independent: continue passing `tenantKey` for tenant dashboards. `createdAtOrAfter` includes its boundary; `createdAfter`, `createdBefore`, `finishedAfter` and `finishedBefore` remain exclusive.

```ts
const latest = await listJobs(db, {
  tenantKey: user.orgId,
  createdAtOrAfter: new Date('2026-11-01T00:00:00.000Z'),
  createdBefore: new Date('2026-12-01T00:00:00.000Z'),
  order: 'desc',
  limit: 50,
});
```

`countBacklog` includes `pending` and `retrying` counts for each kind. These count all jobs in those statuses, including future jobs. `due`, `aged`, `scheduled`, `processing`, `stuck` and backlog severity retain their existing meanings.

## Best practices

**Enqueueing**

- **Derive `dedupeKey` from business identity**, such as `welcome:${user.id}` or `invoice.paid:${invoice.id}`. Keys are unique per tenant for the lifetime of the job row. To send something again on purpose, include the occurrence in the key (`reminder:${user.id}:${week}`).
- **Check the `enqueue` result and throw on a rejection,** or use `strictEnqueue: true`. `invalid_payload` and `dedupe_conflict` are returned, not thrown by default; ignore them and the business row commits without its job.
- **Pass the top-level `db` to `outbox.transaction`**, not a `tx`, or the nudge goes out before the real commit.
- **Validate at the edge with the job's own schema** (`welcomeEmail.payload`) so a bad request fails before it opens a transaction, as in [the example Worker](examples/worker/src/index.ts).
- **Enqueue references, not snapshots.** Put ids in the payload and read current state in the handler; store anything large in R2 and enqueue its key.

**Handlers**

- **Make every handler idempotent.** Delivery is at-least-once: pass `ctx.idempotencyKey` to providers that dedupe, or record what you've done and check it first.
- **Pass `ctx.signal` to every I/O call.** It fires once the attempt has been settled as `timeout`; a handler that ignores it keeps running after its attempt is already retried. A result after it is discarded: to stop early and still return `ok()`, watch `ctx.remainingMs()` ([long work](#long-work-stopping-at-the-deadline)).
- **Return outcomes for errors you understand.** `fail` for permanent errors (4xx, validation), `retry({ after })` for `Retry-After`, `cancel` when the work is moot. Leave `classify`'s default `retry` for the unexpected.
- **Set `timeoutMs` close to the real worst case.** An overgenerous timeout delays crash recovery and leaves less room for other work in a sweep.
- **Never await an external call inside a database transaction**, whether yours or the one in `ok({ commit })` and `onTransition`. Do the network call first, then commit the bookkeeping.
- **Build clients per invocation through `deps`**, never at module scope, so each invocation uses its own `env` and connections.

**Deploys**

- **Evolve payload schemas additively.** Jobs already in the table carry the old shape and are validated again when they run. Add optional fields; don't rename or remove required ones.
- **Keep a handler registered until its jobs have drained.** Claims are filtered to registered kinds, so jobs of a kind you removed sit pending forever. Once drained, list the kind in `retention.retiredKinds` so cleanup removes its finished jobs.
- **Pass `version: env.CF_VERSION_METADATA`** so during a gradual rollout an older deploy leaves jobs from a newer one alone.
- **Run `verifyOutboxSchema` in CI** and fail the release on drift.

**Operations**

- **Send `events` somewhere you alert on.** `settle_failed`, `infra_error`, `nudge_skipped`, `schedule_failed` and dead-letters are how a broken setup shows up; nothing else will fail loudly.
- **Budget connections before raising `lanes` or `max_concurrency`.** Peak is about `lanes × (sum of max_concurrency) + lanes`; past the origin limit, both the outbox and your app suffer.
- **Scope operator actions to a tenant.** Pass `{ tenantKey }` whenever an action is on a tenant's behalf, and call `eraseTenant` when a tenant leaves.
- **Use `correlationId`** (a request or trace id) so you can find every job a request produced.

## Configuration

Everything beyond `jobs` and `connect` is optional:

```ts
import { createOutbox } from '@makerkit/workers-outbox';
import { createPgConnector } from '@makerkit/workers-outbox/pg';

import { welcomeEmail } from './jobs';
import { createMailer } from './mailer';
import { flagUser } from './users';

export const outboxFor = (env: Env) =>
  createOutbox({
    jobs: [welcomeEmail],
    deps: { mailer: createMailer(env) },
    connect: createPgConnector(env.OUTBOX_DB.connectionString),
    queue: env.OUTBOX_QUEUE,
    version: env.CF_VERSION_METADATA, // gradual rollouts: older deploys skip newer jobs
    events: (e) => console.log(JSON.stringify(e)), // structured logs and metrics
    onTransition: async (tx, { job, transition }) => {
      // Same transaction as the job row write: both commit, or neither does.
      if (transition.to === 'dead') {
        await flagUser(tx, job.id);
      }
    },
  });
```

| Option               | Purpose                                                                                                                                                                                                                                     |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `jobs`, `connect`    | Required. Registered jobs and a connection factory.                                                                                                                                                                                         |
| `deps`               | Passed to handlers as `ctx.deps`. Required, and type-checked, once any job declares deps.                                                                                                                                                   |
| `queue`              | One Queue, or one per lane. Without it, jobs run on the cron sweep only.                                                                                                                                                                    |
| `fairness`           | `{ lanes }`: tenants take turns on these lanes. Needs an index. See [Tenant fairness](#tenant-fairness).                                                                                                                                    |
| `lanes`              | Connections per invocation. Default 1.                                                                                                                                                                                                      |
| `version`            | e.g. `env.CF_VERSION_METADATA`. Gates newer jobs from older deploys during a rollout.                                                                                                                                                       |
| `events`             | Structured event sink. Dispatch ignores throws and observes rejected promises without waiting. Handle delivery and retries for your own telemetry.                                                                                          |
| `onTransition`       | Hook run inside the settle transaction. A throw rolls back and retries the job.                                                                                                                                                             |
| `redactError`        | Scrub error messages before they are persisted.                                                                                                                                                                                             |
| `warnAtStreak`       | Emit an event when the same error code repeats this many times.                                                                                                                                                                             |
| `recordNudges`       | Record results on the row. Handoffs, forwards and version redirects always track cooldown. Handler continuations reuse `ctx.db`. Other producers need a free connection after commit, until the `waitUntil` promise settles if you set one. |
| `waitUntil`          | e.g. `(p) => ctx.waitUntil(p)`. Queue notifications after a commit run in the background instead of delaying the caller by up to 10 s.                                                                                                      |
| `operationTimeoutMs` | Acquisition, SQL and cleanup budget per operator call. Default 60 s. Timed-out SQL rejects. A stalled close discards the session and preserves completed work. Also caps producer notifications.                                            |
| `maxPayloadBytes`    | Largest payload accepted, as JSON bytes. Default 256 KiB; larger ones return `invalid_payload`.                                                                                                                                             |
| `maxMetadataBytes`   | Largest metadata accepted, as JSON bytes. Minimum 2 bytes for an empty object. Default 256 KiB; non-JSON or larger values return `invalid_payload`. Metadata is durable and read with claims and inspection.                                |
| `strictEnqueue`      | `true`: enqueues throw `EnqueueRefusedError` instead of returning `invalid_payload` / `dedupe_conflict`, and `createOutbox` returns a `StrictOutbox`. Default `false`.                                                                      |
| `generateId`         | Job id generator. Default `uuidv7()`. Must return a UUID; prefer time-ordered ids for index locality.                                                                                                                                       |
| `clock`              | For tests: see [Testing](#testing).                                                                                                                                                                                                         |

### Connections

`./pg` ships two node-postgres connectors:

- `createPgConnector(connectionString, { connectionTimeoutMs?, onError? })`: a fresh `pg.Client` per lane, the shape Hyperdrive expects. Connection timeout defaults to 10 s.
- `createPgPoolConnector(pool, { onError? })`: checks clients out of a pool you own. Set the pool's `connectionTimeoutMillis`, and attach `pool.on('error', …)`: node-pg re-emits a returned client's late errors on the pool, and an unlistened one crashes the process.

Both catch errors a session raises outside a query (such as the FATAL `transaction_timeout` sends) instead of crashing the Worker, report the session as broken so the outbox replaces it, and end a lane idempotently. The pool connector destroys a broken client rather than returning it to the pool. Both connectors discard a session immediately on a client-side `query_timeout`, before application code can catch the error and continue an unfinished transaction; settlement retries on a fresh session within its existing budget.

Writing your own? `connect` returns a `LaneConnection` the outbox owns until it calls exactly one of:

- `close()`: the session is healthy; return it (e.g. `client.release()`).
- `destroy()`: the session must never be reused (a runaway handler, a settlement that hit its deadline); discard it (e.g. `client.release(true)` or `client.end()`). It is called _before_ a replacement is acquired, so a one-client pool can reconnect. It must be idempotent, and make a later `close()` a no-op.

Optionally implement `isBroken()`, true once the session is known dead (e.g. its socket errored while idle): the outbox then replaces the lane before its next claim or settlement instead of failing a round trip first. Listen for the client's `'error'` event before connecting, and bound acquisition. [`src/pg/index.ts`](src/pg/index.ts) is a short reference.

## Entry points

| Entry point    | Contents                                                                                                |
| -------------- | ------------------------------------------------------------------------------------------------------- |
| `.`            | `defineJob`, `defineJobFor`, `createOutbox`, `ok` / `retry` / `fail` / `cancel`                         |
| `./cloudflare` | `createQueueHandler`, `createScheduledHandler` (with `schedules`), `createDlqHandler`, `defineSchedule` |
| `./pg`         | `createPgConnector` (Hyperdrive), `createPgPoolConnector`                                               |
| `./drizzle`    | Drizzle tables, `verifyOutboxSchema`                                                                    |
| `./sql`        | `OUTBOX_MIGRATIONS` and the optional `OUTBOX_PERFORMANCE_MIGRATION` and `OUTBOX_FAIRNESS_MIGRATION`     |
| `./inspect`    | Read-only operator queries, backlog evaluation                                                          |
| `./testing`    | `createOutboxTestDatabase` (pglite), `createTestClock`, `runUntilIdle`                                  |

## Development

```sh
pnpm install
pnpm test          # vitest + pglite
pnpm typecheck
pnpm check:readme  # typechecks every ts block in this README
pnpm db:up         # PostgreSQL 17 in Docker, for the next three
pnpm test:pg       # the suite against real Postgres
pnpm test:load     # concurrency and recovery under load (OUTBOX_LOAD_JOBS, _WORKERS, _LANES, _CRASHED)
pnpm test:example  # examples/worker under wrangler dev (needs wrangler; WRANGLER=/path)
pnpm oxlint
pnpm format
pnpm build         # rolldown → dist/
```

## License

MIT
