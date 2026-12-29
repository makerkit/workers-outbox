# Changelog

## 0.0.8 — 2026-12-29

### Upgrade notes

- **No database migration is required.**
- With `waitUntil` configured, `await outbox.nudge(…)` now resolves before the messages are sent. To know when they are, await the promise your `waitUntil` receives, for example in tests. Without `waitUntil`, nothing changes.
- With `recordNudges` too, a direct nudge records its result in the background. Keep the pool behind `connect` open until that promise settles, or the result isn't recorded (the message is still sent).

### Fixes

- `outbox.nudge` uses the configured `waitUntil`, as `transaction`, `replay`, `replayMany` and `retryNow` already did. It used to hold up the caller for up to 10 seconds when the queue was slow. Wrapping it in your own `ctx.waitUntil` still works.

## 0.0.7 — 2026-12-29

### Upgrade notes

- **No database migration is required.** The optional `job_kind_due_idx` rarely serves claims now, so most installations can drop it.
- The default `drainBudget` deadline is now 45 s plus the lane's longest lease (`timeoutMs + 35_000`), within the invocation, instead of a fixed 45 s. An explicit `drainBudget` is unchanged. Check that its deadline exceeds that lease, or drain messages cannot run the lane's longest jobs.
- `enqueue` throws for a `delayMs` that is `NaN`, infinite or over 10 years. These used to fail in PostgreSQL and abort your transaction.
- A `run` schedule may now take longer than `operationTimeoutMs`: up to its share of the scheduling window, at most 5 minutes. Set the schedule's `timeoutMs` to keep a shorter limit.
- `continuation_skipped` events have a new reason, `already_draining`.
- Error codes are stored up to 200 characters and cancellation reasons up to 2,000.
- If you wrap a Queue in your own `QueueSender`, forward `sendBatch`.
- **`tenantKey` is limited to 512 characters**, like `dedupeKey`. A longer one throws at enqueue. Very long keys could already fail to insert, because PostgreSQL limits the size of an index entry.
- Don't run `drizzle-kit push` if you use an optional index: it drops them without asking. See "Optional performance migration" in the README.

### Tenant fairness

- `createOutbox({ fairness: { lanes: ['default'] } })` makes tenants take turns on those lanes, so one tenant's backlog no longer holds back the rest. A nudge runs the job it names, then one job of the next waiting tenant. Drain messages and cron sweeps give every job to the next waiting tenant. Off by default; without it, claims ignore tenants.
- It needs one index, `OUTBOX_FAIRNESS_MIGRATION` (`0003_tenant_fairness`) from `./sql`. It is not in `OUTBOX_MIGRATIONS` and doesn't need `0002_performance_indexes`. Check it with `verifyOutboxSchema(db, { fairness: true })`, which also reports an index with that name and another definition. Until the index is usable, jobs run as they would without the option, and `fairness_fallback` is emitted.
- Expect more round trips per job and slower inserts. See "Tenant fairness" in the README.

### Features

- `enqueueMany` inserts many jobs of one kind in a few statements: on the outbox, as the third argument of `transaction` callbacks, and for `run` schedules.
- `createOutbox({ waitUntil })` moves queue notifications after a commit to the background.
- `retention.retiredKinds` cleans up finished jobs of kinds the app no longer registers.
- `timeoutMs` on `run` schedules.

### Fixes

- Drain messages run jobs with a `timeoutMs` of 10 seconds or more. Their lease never fit the fixed 45 s budget, so a backlog without nudges moved only 50 jobs per cron tick. Cron also starts a drain for long jobs the sweep has no time for.
- Cron no longer adds another chain of drain messages on every tick while one is active, and chains that meet in one batch merge.
- When one lane's connection fails, the sweep still reports and continues the work of the others, and a drain message continues instead of using up its queue retries.
- Large fan-outs are announced through `sendBatch`, up to 5,000 jobs per call. Sequential sends ran out of the 10-second budget and left the rest to cron.
- Claims, backlog checks and handoffs no longer scan due jobs of other kinds.
- On Workers, a session that dies before the handler starts is replaced. If none is available within the job's timeout, the job is returned without spending an attempt or counting a crash.
- `eraseTenant` no longer re-sorts the tenant's jobs for every batch, or fails when the whole erasure outlasts `operationTimeoutMs`.
- Enqueue inserts again when cleanup deletes the job holding its `dedupeKey` at the same moment.
- Unpaired surrogates in error codes and cancellation reasons are replaced before storage, so error streaks compare correctly.
- A bounded wait could end slightly early, so an operator action that had used up its time could still send a nudge.

## 0.0.6 — 2026-12-14

### Upgrade notes

- **No database migration is required.** `0001_init` is unchanged. For large backlogs, `./sql` exports one optional `OUTBOX_PERFORMANCE_MIGRATION` (`0002_performance_indexes`). It adds indexes for cross-status listings, recovery with stalled hooks and single-kind claims. It skips existing index names and stays outside `OUTBOX_MIGRATIONS`.
- Await every scoped enqueue in transactions and schedules. Returning with enqueues still pending rolls the transaction back.
- Await pending enqueues before opening a savepoint. A failed savepoint cleanup aborts the outer transaction even if the callback catches the error.
- Inspection requires a runner with `transaction()` for the default 30-second statement timeout. Use `statementTimeoutMs: 0` only with a separate session timeout. Inspection pages and aggregates are capped at 1,000 rows and the aggregate window at 90 days.
- Tenant, deduplication and correlation keys reject NUL and unpaired Unicode surrogates. Use a pool for concurrent producers. Overlapping transactions on the same identifiable node-postgres client are rejected.
- Handlers with schedules require at least one second after recovery and handoff reserves. Allow at least 11 seconds for recovery and a full lease for each cron-only kind in the sweep or a reserved slice. Invalid queue deadlines, retention durations and batch bounds are rejected at construction.
- Recovery now attempts up to 5,000 expired leases per tick in pages of 50, within 120 seconds by default. Set `recoveryLimit: 50` to retain the previous cap. Watch `recoveryReachedLimit` and `recoveryReachedDeadline` on `sweep_finished`.
- TypeScript requires the services declared by every typed job, including in registries that also contain jobs without dependencies. A job with alternative dependency types accepts any complete alternative.

### Transactions and operator actions

- Uncertain rollback discards the producer checkout, including on bound Drizzle clients. A rolled-back savepoint blocks delayed inserts and drops its notifications and schedule counts. Retried transaction callbacks announce only the committed attempt.
- Producer and manual notifications share a 10-second budget per call, capped by `operationTimeoutMs`. Handler continuations reuse their own session for optional recording. Operator cleanup respects the remaining deadline and preserves committed results.
- Retention skips locked jobs to avoid deadlocking with tenant erasure or replay.
- A scoped enqueue still validating after a sibling rejects in `Promise.all` can no longer insert a job after rollback.
- Tenant erasure fills batches even when retention cleanup wins a row lock. Concurrent cancel, replay and retry actions use the locked job state. Inspection reads the job and its attempt history in one snapshot.
- Replays and `retryNow` release their connection before notifying the queue. A failed or timed-out notification preserves the committed result.
- Enqueue measures delay from the insert statement. Millisecond rounding keeps immediate jobs due and preserves minimum delays. Future-job claims and duplicate lookups use tighter index bounds.

### Scheduling and delivery

- Each schedule callback receives a separate timestamp. The scheduler attempts every due transaction before sending notifications and subtracts elapsed time from deferred delays. All deferred sends for one tick share a 10-second limit, reduced by `operationTimeoutMs` or an earlier schedule deadline.
- Available consumer lanes start work and release connections independently. Handoff shares time across queues. Expired batches stop opening connections, and long batches forward remaining IDs together once no kind fits.
- The default sweep expands for long jobs without a queue. Recovery replaces retired connections and rotates stalled hooks behind other expired leases across ticks.
- Handoff shares one checkout across queue routes. Recovery loads hook metadata one lease at a time and counts committed transitions even if a later page fails.
- Version redirects refresh the handoff cooldown and back off from 5 seconds to 15 minutes, capped at the earliest version gate expiry in the batch.

### Settlement and retries

- The PostgreSQL connector classifies handshake timeouts as transient. Settlement checks the durable attempt after an unknown `40003` outcome.
- An explicit handler transaction checks for expiry before returning to Drizzle. SQL already sent can still commit after timeout. Use `ok({ commit })` for atomic completion writes.
- Transient checkout failures share the settlement retry budget. Provider socket errors no longer trigger unnecessary database reconnects. A classifier can supply one compensating commit.
- The widest sticky retry allowance persists until replay. Transition events report the effective attempt budget.
- The handler code `lease_expired` maps to `handler_lease_expired` and follows ordinary retry rules. NUL characters in codes or cancellation reasons no longer prevent settlement.
- Rejected event sinks, unprintable errors and failed redaction no longer interrupt processing.

### Types and testing

- Packed operator, schema and testing types work with Drizzle 0.45.0 and 1.0.0-rc.4. The peer range explicitly includes that release candidate. CI installs, compiles and runs a consumer against both versions with normal peer validation.
- `runUntilIdle` supports ten-minute jobs, steps past exact lease expiry and advances the test clock only for registered kinds, respecting version gates.
- The README clarifies when cleanup and tenant erasure release deduplication keys.

## 0.0.5 — 2026-11-19

### Fixes

- The package bundles and runs against Drizzle 0.45 again. 0.0.4 imported `PgAsyncDatabase`, a class only Drizzle 1.0 exports, so an app on Drizzle 0.45 failed to build with a missing-export error. `outbox.transaction()` now recognises Drizzle's own transaction method on both lines without importing either class.
- The `drizzle-orm` peer range is `>=0.45.0`, matching the versions the package works with.

## 0.0.4 — 2026-11-18

### Fixes

- `outbox.transaction()` protects its node-postgres checkout from `BEGIN` through release, including with Drizzle replica routing and decorated transactions. A client read timeout during `BEGIN` or a server-side idle transaction timeout discards the failed connection so the next producer can commit on the same pool. A bound transaction decorator uses a single checkout.
- If PostgreSQL rolls back an aborted producer transaction at commit, the helper rejects and sends no queue nudge. An error recovered inside a savepoint still permits the outer transaction to commit.
- Settlement retries `ok({ commit })` on a fresh PostgreSQL session after a client query timeout, preventing a later job from committing the first attempt’s unfinished writes.
- During a gradual rollout, expired-lease recovery honors the same deployment version gate as job claims. An older worker can no longer dead-letter a newer deployment’s job under its own retry policy while the gate is active.
- Scheduled cleanup applies retention only to registered job kinds. Workers sharing an outbox schema keep their own deduplication records for their configured retention period.
- Cron uses the remaining sweep time to decide which jobs need queue handoff. When some lanes rely on cron alone, it runs explicit reservations first, then hands off queue-backed work before the general sweep.
- A ten-minute job can start at the minimum 635-second queue budget after connection checkout, provided enough time remains for the handler, its grace period, and settlement.
- Cloudflare Workers now count synchronous validation and handler execution toward `timeoutMs`. Two database round trips on a successful attempt refresh the clock before the handler starts and before its result is accepted. Both count toward the timeout. If the handler discarded its connection, the final check can use a fresh session and preserve the handler’s retry and backoff.

## 0.0.3 — 2026-11-14

### Fixes

- Build before packing or publishing so the package includes the inspection APIs added in 0.0.2. The published 0.0.2 tarball contained stale build output.

## 0.0.2 — 2026-11-14

### Features

- `listJobs` supports `order: 'desc'` for newest-first keyset pagination. The default remains oldest first; ties use the job ID in the same direction.
- `listJobs` and `countJobs` accept an omitted `status` to inspect all statuses, and `createdAtOrAfter` for inclusive creation-date bounds. Existing exclusive date filters retain their behavior.
- `countBacklog` returns separate `pending` and `retrying` counts per kind, including scheduled jobs, alongside its existing backlog metrics.

## 0.0.1 — 2026-11-05

Initial release of `@makerkit/workers-outbox`: a transactional outbox for Postgres on Cloudflare Workers (Hyperdrive + Queues + Cron Triggers).

### Features

- **Transactional enqueue.** `outbox.enqueue(tx, …)` writes a job in your business transaction. `outbox.transaction(db, (tx, enqueue) => …)` does the same and nudges every created job once the transaction commits. A job enqueued with `delayMs` is nudged with that delay (up to Queues' 24 h ceiling).
- **Per-tenant dedupe keys**, `maxPayloadBytes` (default 256 KiB, `invalid_payload` above it) and `TenantScope`-scoped enqueues.
- **Typed jobs and `deps`.** `defineJob` and `defineJobFor<Deps>()` type payloads and `ctx.deps`. `createOutbox` infers the required `deps` from its jobs and won't compile without them. `Outbox<J>` is a named, exportable interface.
- **Outcomes and retries.** `ok()`, `retry({ code, after })`, `fail({ message })` and fine-grained retry rules. `ok({ commit })` completes a job atomically with your own writes, behind a fenced commit.
- **Leases and crash recovery.** Claims break ties on `id` and are fenced by an attempt ledger. The cron sweep recovers expired leases, re-drives lost nudges, hands due long jobs to their queue (at most once per 15 min) and cleans up.
- **Lanes** isolate slow jobs on their own connections. Deploy-version gating (`version`) lets an older deploy skip newer jobs during a gradual rollout.
- **Recurring schedules.** `createScheduledHandler(outboxFor, { schedules })` with `defineSchedule({ cron, job, payload })` or `defineSchedule({ cron, name, run })`. Occurrences are keyed by scheduled time, so repeated deliveries enqueue nothing new; missed ticks are skipped.
- **Cloudflare handlers** in `./cloudflare`: `createQueueHandler`, `createDlqHandler`, `createScheduledHandler`.
- **Time limits.** One invocation deadline per queue batch or cron tick (`invocationBudgetMs`, default 840 s), a recovery cap (`recoveryBudgetMs`, default 120 s), a settlement deadline enforced by native Postgres timeouts, `operationTimeoutMs` for operator actions, and `claim_late` for claims that arrive too late to run safely.
- **Operator actions:** `cancel`, `replay`, `retryNow`, `eraseTenant` and bounded bulk operations. **`./inspect`** provides read-only queries under a transaction-local `statement_timeout`.
- **Events** (`OutboxEvent`) for every transition, including `claim_late`, `schedule_ran` and `schedule_failed`, plus `onTransition` hooks.
- **Schema** via drizzle (`./drizzle`) or plain SQL (`OUTBOX_MIGRATIONS` in `./sql`). `verifyOutboxSchema` reports drift, invalid indexes and unsupported server versions. `0001_init` reserves `job.ordering_key`, `job.seq` and `attempt.kind` for future per-key ordering and per-kind rate limits.
- **`./pg` connectors.** `createPgConnector(connectionString)` (a fresh `pg.Client` per lane, as Hyperdrive expects) and `createPgPoolConnector(pool)`. Both detect broken sessions (`LaneConnection.isBroken()`) and treat node-pg's code-less connection errors as retryable.
- **Test harness** in `./testing`: `createOutboxTestDatabase()`, `createTestClock()` and `runUntilIdle(outbox, { clock, db })`.
- **`examples/worker`:** a complete, typechecked Worker with a setup checklist.

### Requirements

- PostgreSQL 17 or newer.
- `pg` 8.15+ (optional peer dependency) for the `./pg` connectors.
- Custom connectors must implement an idempotent `LaneConnection.destroy()`.
