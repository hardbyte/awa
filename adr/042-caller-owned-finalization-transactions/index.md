> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# ADR-042: Caller-owned finalization transactions

## Status

Accepted. Tracked in [#401](https://github.com/hardbyte/awa/issues/401). Acceptance fixes the
contract and validation boundary; it does not claim that the Rust or SQL surfaces have shipped.
The 0.7 implementation scope includes the narrow ADR-043 substrate required by this function: the
bounded execution owner, its exact `complete_job` manifest/ACL entry, ownership transfer, and strict
`awa doctor` checks. The broader ordinary-runtime capability split remains deferred under #452.

Amended for 0.7: a non-terminal attempt guard shares the token and its resolver, and ships first (see [Amendment: attempt guard](#amendment-attempt-guard)).

## Context

Transactional enqueue makes creation of business state and future work atomic, but the consumer
side still has a common crash window:

1. a handler commits business rows or a local outbox;
2. the process crashes before Awa commits the job's completion; and
3. rescue runs the handler again.

Idempotent handlers remain the general answer, especially for external side effects. For effects
contained in the same PostgreSQL database, however, Awa already has the ingredients for a stronger
contract: guarded finalization keyed by `(job_id, run_lease)`, transaction-aware queue-storage
completion helpers, and ADR-029 follow-up enqueues that can join a finalization transaction.

The desired primitive is therefore:

> Let application SQL and completion of this exact Awa attempt commit in one caller-owned
> PostgreSQL transaction.

If the transaction rolls back, neither the application writes nor the completion is visible and
the attempt remains recoverable. If rescue wins first, the stale finalization must abort the
application transaction rather than allowing the business writes to commit without their matching
job acknowledgement.

This is "exactly-once state effects in one Postgres database," not exactly-once execution. Network
calls and effects in another database or provider remain outside the atomic boundary.

## Decision

Expose successful completion as an opt-in transaction-aware operation for Rust and as a versioned
SQL worker contract for Python and other Postgres drivers. The caller owns the transaction and its
business statements; Awa owns the guarded finalization protocol inside it.

### Attempt and finalization receipts

Every dispatched queue-storage attempt exposes an opaque, versioned `FinalizationToken` containing
enough immutable identity to route directly to its claim evidence. Conceptually it includes:

- job id and run lease;
- claim-ring slot;
- receipt id and, for compact claims, batch id/item index; and
- ready-lane identity needed by the terminal transition.

The Rust type is non-constructible outside Awa. The SQL contract takes an explicit portable form of
the same fields rather than requiring another language to decode a Rust blob. Resolution is
representation-aware: it finds either the original receipt claim or the mutable `leases` row
created when an attempt registers or waits for an external callback. Materialization changes the
physical authority, not the token or `run_lease`.

Successful guarded completion returns a `FinalizationReceipt`. The receipt identifies the token,
committed outcome expected by the handler, and enough terminal evidence for the runtime to
reconcile an ambiguous commit. A receipt is produced by the finalization statement before the
outer transaction commits; it becomes authoritative only when matching evidence is visible in the
database.

### Rust surface

Caller-owned completion uses a distinct registration method and handler trait, not a flag on the
ordinary `JobResult` handler. Conceptually, a caller-owned handler receives a
`CallerOwnedJobContext` and returns `Result<FinalizationReceipt, JobError>`. The receipt is
non-constructible outside that context's finalization method, so forgetting to finalize cannot
compile as a successful Rust handler. Ordinary handlers cannot return a finalization receipt and do
not pay the reconciliation query.

The distinct registration also lets startup reject incompatible follow-up specifications and
expose the capability in health/diagnostics. Python mirrors it with a dedicated decorator, type
stubs, and runtime enforcement that a successful handler returns the binding's receipt type; a
plain `Completed` result is rejected immediately as a programming error rather than retried toward
attempt exhaustion.

The ergonomic Rust path operates on the caller's `sqlx::Transaction`:

```rust
async fn perform(
    &self,
    ctx: &CallerOwnedJobContext,
) -> Result<FinalizationReceipt, JobError> {
    let provider_state = fetch_provider_state().await?; // no DB tx held here

    let app_db = ctx.extract::<AppDb>().ok_or(JobError::misconfigured("AppDb"))?;
    let mut tx = app_db.pool.begin().await?;
    sqlx::query("UPDATE billing_operations SET state = $1 WHERE id = $2")
        .bind(provider_state)
        .bind(self.operation_id)
        .execute(&mut *tx)
        .await?;

    let receipt = ctx.complete_in_tx(&mut tx).await?;
    tx.commit().await?;
    Ok(receipt)
}
```

`complete_in_tx` performs the same attempt guard, terminal-history write, receipt closure,
uniqueness transition, progress flush, and exact-key grant closure as normal completion. It is a
single-job slow path and deliberately bypasses the completion batcher: a caller transaction cannot
be merged with unrelated jobs' transactions.

The returned receipt carries the caller's expected outcome, but it is not an unchecked finalized
assertion. For every exit from a caller-owned handler -- success, error, panic, or cancellation --
the executor first reconciles durable evidence for the attempt's
`FinalizationToken`. If the handler returned a receipt, it must match that evidence. Before
releasing the dispatch permit, in-flight state, or ADR-033 execution-grant accounting, the executor
classifies the result:

1. matching terminal evidence visible: accept the outcome and run post-commit observation hooks;
2. matching attempt still open: treat the result as a protocol error and drive the ordinary
   retry/error path;
3. attempt closed by a different or newer outcome: treat it as stale and do not mutate the winner;
4. database result unknown/unavailable: retain the in-flight record and retry reconciliation within
   a bounded budget rather than finalizing again.

This verification covers connection loss after PostgreSQL commits but before the caller receives a
commit acknowledgement: even if `tx.commit().await?` returns an error and the handler never returns
its receipt, the statically selected executor path checks the original attempt token before
applying retry policy. A definitely rolled-back or never-finalized transaction leaves the attempt
open and follows the normal handler result. An ambiguous result that did commit is observed as the
matching terminal outcome.

If matching completion is visible after the handler returned an error or panicked, durable state
wins: the executor accepts completion and emits a warn-level protocol event containing the job,
attempt, and handler exit classification. If PostgreSQL remains unavailable through the configured
reconciliation budget or the attempt's rescue deadline, the executor releases its heavyweight
dispatch permit and leaves a lightweight unresolved-attempt watcher. It does not issue completion
or retry. The durable attempt and any ADR-033 grant remain open until reconciliation or maintenance
rescue closes them, so bounded local resource use does not manufacture database capacity.

### SQL surface for Python and other drivers

A live `sqlx::Transaction` is not passed through PyO3 or bridged into psycopg, asyncpg,
SQLAlchemy, SeaORM, or tokio-postgres. Instead Awa exposes a versioned worker-only SQL function,
conceptually:

```sql
SELECT *
FROM <queue_storage_schema>.complete_job(
    job_id       => $1,
    run_lease    => $2,
    claim_slot   => $3,
    receipt_id   => $4,
    batch_id     => $5,
    batch_index  => $6,
    progress     => $7
);
```

`complete_job` is the canonical public finalization entry point. Its exact signature, portable
`FinalizationReceipt` fields, stale-token SQLSTATE, and schema-version semantics are covered by the
SQL contract work in #342 and ADR-036. Compatible changes retain the name and signature. A breaking
improvement uses ADR-036 deprecation and ADR-041 expand/migrate/contract; a temporary
`complete_job_v2` may provide coexistence, but a declared breaking release may ultimately return
the successor to the clean canonical name after old callers are retired.

The function is a hardened `SECURITY DEFINER` privilege boundary owned by ADR-043's bounded
execution owner. A queue-storage schema owner is only a transitional, non-strict fallback and is
rejected when `awa doctor` validates the strict profile. The function has a fixed `search_path`,
uses fully qualified object names, accepts no caller-controlled identifiers, and uses `pg_temp`
last in the path. Its installation transaction creates or replaces the function and immediately
revokes `EXECUTE` from `PUBLIC`. In a strict deployment the operator pre-provisions the bounded
execution owner and the migrator transfers ownership to it before that transaction commits. A
compatible single-role installation may leave the function under the queue-storage schema owner,
but `awa doctor` labels that profile non-strict and refuses strict enablement.

The application-worker grant is an explicit provisioning action, applied by exact function
signature only after the final owner is set. A replacement reasserts the `PUBLIC` revocation and
preserves or reapplies only the manifest-listed ACL; it must not restore PostgreSQL's default
`PUBLIC EXECUTE`. The function does not commit. Operators grant only schema `USAGE` plus that exact
function `EXECUTE`; they do not grant `awa_runtime` membership or direct Awa-table DML. The Rust
`complete_in_tx` helper calls the same function through the caller's transaction rather than
relying on the application connection to hold runtime-table privileges. `awa doctor` validates the
exact signature, owner, security mode, fixed path, and ACL rather than accepting a same-named
wrapper or overload.

`EXECUTE` authorizes guarded completion of a valid attempt token; it is granted to the trusted
worker application role, not producer-only, browser, or public callback roles. The function routes
through the active queue-storage representation and applies the same guard and writes as normal
completion. Custom queue-storage schema installation creates an equivalently hardened,
schema-qualified function owned by the bounded execution owner.

A stale token raises a dedicated SQLSTATE exception. Returning `false` is insufficient: callers
could accidentally commit their business writes after ignoring the result. The exception aborts
the current transaction unless the caller deliberately contains it with a savepoint; doing so and
committing application writes is outside the supported contract.

Driver documentation must name nested-transaction and savepoint wrappers that can swallow this
exception, including SQLAlchemy `begin_nested()`. Such a transaction is unsupported even if the ORM
later commits successfully, because it has deliberately separated application writes from the
stale finalization failure.

Python bindings construct their receipt object only from the function result. As on the Rust path,
caller-owned registration makes the worker runtime reconcile the dispatched attempt token after
every handler exit, including a driver exception while committing.

### Scope of v1

The first public operation is successful `Completed` finalization. Retry, snooze, terminal failure,
DLQ routing, cancellation, and callback parking continue to be selected by `JobResult`/`JobError`
and committed by the executor. Those transitions combine attempt budgets, DLQ policy, callback
state, and outcome context; exposing them all in the first SQL contract would freeze too much
surface before the completion primitive is proven.

A failure of the caller-owned transaction therefore returns a normal handler error. Once
reconciliation proves that the attempt remains open, Awa applies its existing retry/exhaustion
policy outside the rolled-back transaction.

### Follow-ups, hooks, and metrics

ADR-029's registered `on_completed_enqueue` closure is process-local application code. A generic
SQL function invoked through another driver cannot evaluate that closure inside the caller's
transaction. To avoid silently weakening atomicity, registration rejects a job kind that combines
the caller-owned handler trait/decorator and registered Completed follow-up specs.

Handlers using caller-owned completion enqueue explicit outbox/follow-up jobs inside their
transaction through ADR-006/016/017-compatible insert surfaces. This is the most direct expression
of the atomic business effect. A future database-stored declarative follow-up registry could remove
the restriction without running process-local code from SQL.

Storage-level finalization obligations are different from process-local hooks. If ADR-034 job
dependencies are enabled, successful caller-owned completion must promote or resolve dependants in
the same transaction just like ordinary completion. Dependants are per-job data and cannot be
rejected reliably at registration, so `complete_in_tx` / `complete_job` owns this step.

Best-effort lifecycle hooks, metrics, and terminal tracing run only after the executor verifies the
committed receipt. They retain their existing crash-loss boundary: a process that commits and dies
before observation dispatch has still completed the durable work correctly.

### Interaction with fleet-exact per-key execution

ADR-042 does not depend on ADR-033 and can ship while exact key control remains E5-gated. When
ADR-033 exact per-key control is enabled, the attempt's execution-grant closure is part of
`complete_in_tx`. Therefore one commit makes all three facts visible together:

- the application's billing/inbox/outbox rows;
- the Awa terminal/claim-closure evidence; and
- release of the per-key execution grant.

Until that commit, later work for the same key remains gated. On rollback the grant stays open. If
maintenance rescue wins, both paths serialize on the existing per-attempt advisory lock; the stale
caller finalization raises and aborts its business transaction. If caller finalization wins, rescue
observes closed evidence and skips.

### Transaction discipline

Caller-owned finalization transactions must be short:

- perform provider/network calls before opening the transaction;
- avoid user interaction, sleeps, and unbounded computation while it is open;
- use the same PostgreSQL database as Awa and the application rows;
- prefer a separate application pool for caller transactions, leaving the runtime pool available
  for claim, heartbeat, reconciliation, completion, and maintenance; and
- let serialization/deadlock failures abort and retry through the normal handler policy.

Holding a transaction across the whole handler would pin MVCC horizons and undo the queue-storage
work in ADR-019/023/026. The API documentation and examples always open it only for the final local
state write and acknowledgement. `complete_in_tx` accepts a transaction from any pool connected to
the same database and schema; `ctx.pool()` is not the recommended business-transaction source. If a
deployment deliberately shares the runtime pool, startup validates that configured caller-owned
concurrency leaves a reserved runtime connection budget. Admission must cap caller-owned handlers
below that boundary rather than relying on pool-acquire timeouts during heartbeat or reconciliation.
Deployment guidance also budgets both pools against PostgreSQL's database-wide connection limit.

### Transaction-pooler compatibility

Caller-owned finalization uses one ordinary transaction, transaction-scoped advisory locks, and no
session state, so the Rust and SQL finalization protocol works through transaction-mode pgbouncer,
pgcat, and RDS Proxy. The transaction must remain pinned to one backend for its duration, which is
the pooler's normal transaction contract.

This does not make Awa's queue listener sessionless. ADR-033 grant-close `NOTIFY` calls are safe on
the sending transaction, but receiving `LISTEN` still requires a direct/session-pooled connection;
under the #374 transaction-pooler fallback, dispatchers use the documented gated safety poll.

## Guarantees and non-guarantees

When used as specified, caller-owned completion guarantees:

- application writes and successful completion of the exact run lease commit or roll back together;
- a stale/rescued attempt cannot commit supported application writes without its completion;
- an ambiguous commit is never interpreted as completion or retry without durable reconciliation;
  after the bounded outage path, heavyweight local capacity may be released while the durable
  attempt remains open for rescue; and
- ADR-033 key capacity is released in the same commit.

It does not guarantee:

- exactly-once handler execution;
- exactly-once external API, email, filesystem, or cross-database effects;
- automatic idempotency for SQL written outside the finalization transaction;
- atomic process-local hooks; or
- completion batching performance for opted-in jobs.

The recommended billing-inbox shape is: fetch/reconcile provider state using provider idempotency,
then open one short transaction that updates the local operation/inbox rows, optionally inserts a
local outbox or Awa follow-up job, and completes the Awa attempt.

## Rolling upgrade and compatibility

The SQL function and receipt fields are additive but affect the worker protocol and stored claim
representation. They follow ADR-041:

- old workers ignore the surface while it is disabled;
- caller-owned completion cannot be enabled for a queue until every claiming runtime advertises
  receipt support;
- the SQL contract is versioned against `awa.schema_version` and covered by #342 conformance tests;
- installation revokes `PUBLIC` in the creating transaction; strict deployments transfer the
  function to the pre-provisioned bounded execution owner before commit, while schema-owner or
  `awa_owner` ownership is an explicitly non-strict compatibility fallback;
- the operator applies the application role's exact-signature `EXECUTE` grant only after ownership
  is final, and `awa doctor` verifies owner and ACL state before strict enablement; and
- mixed-version rehearsal proves normal executor completion still works while the new path is
  disabled.

The feature is queue-storage-only. The canonical engine is deprecated by ADR-037 and does not gain
a second public finalization implementation.

## Validation

Acceptance requires:

- Rust integration tests for commit, rollback, stale lease, follow-up insertion, uniqueness, and
  progress/terminal hydration;
- completion through both receipt-claim and materialized-lease authority, including a sequential
  callback wait/resume before caller-owned completion;
- executor tests proving every caller-owned handler exit reconciles before completion/retry,
  including a commit error where the server committed but no receipt was returned, and that permit
  release without a database answer occurs only through the bounded unresolved-attempt path;
- a committed completion followed by handler error/panic is accepted from durable evidence and
  emits the required warn-level protocol event;
- asyncpg, psycopg, SQLAlchemy, and tokio-postgres/SeaORM conformance examples using caller-owned
  transactions;
- negative conformance tests for each driver's savepoint/nested-transaction pattern, proving a stale
  finalization cannot be swallowed and followed by an application commit in supported usage;
- privilege tests on the oldest and newest supported PostgreSQL majors proving an
  application-finalizer role can execute only
  guarded completion, cannot read or mutate Awa tables directly, and cannot exploit `search_path`
  or token fields to reach another schema or statement, including through version-correct transitive
  inherited privileges or `SET ROLE`;
- installation/upgrade tests proving strict ownership transfers before the application grant,
  replacement never restores `PUBLIC EXECUTE`, the exact ACL survives replacement, and the
  schema-owner fallback is reported as non-strict and rejected for strict enablement;
- a crash-after-server-commit/before-client-ack test proving receipt reconciliation;
- a completion-versus-rescue TLA+ model where either completion commits all application/finalization
  facts or rescue wins and the application transaction cannot commit;
- lock-order coverage for application transaction -> per-attempt advisory lock -> claim/lease and
  terminal children;
- conditional ADR-033 integration cells, when Tier 2 is enabled, proving the key grant closes on
  commit and stays open on rollback;
- pool-starvation tests proving caller-owned transactions cannot consume the runtime connection
  reserve needed by heartbeat and reconciliation;
- session-mode and transaction-mode pooler tests; transaction mode uses the #374 polling fallback
  for queue wakeup while preserving finalization atomicity;
- a pinned-MVCC test rejecting transactions held across the handler and measuring the documented
  short-transaction path; and
- performance comparison against batched completion, reported honestly as an opt-in per-job
  slow-path cost.

## Alternatives considered

### Trust `JobResult::AlreadyFinalized`

Rejected. A caller may return it after rollback, before commit, or after an ambiguous failure. The
runtime needs a receipt and durable verification before releasing capacity. A distinct
caller-owned handler return type also prevents an ordinary Rust handler from asserting this state.

### Let Awa own and commit the transaction through a closure

Useful as a convenience API and safer for simple sqlx callers, but insufficient as the only
surface: it cannot join an existing psycopg/SQLAlchemy/SeaORM transaction. It may be added on top of
the caller-owned primitive.

### Pass a live sqlx transaction through Python FFI

Rejected for the same reasons as ADR-006/017 driver bridging. Two drivers cannot safely share one
Postgres protocol session, and the lifetime/commit boundary is not portable through PyO3.

### Return finalization SQL and parameters to each driver

Rejected as the stable contract. It avoids an installed function but makes every binding reproduce
multi-statement ordering, stale-guard interpretation, storage-representation routing, dependency
promotion, and future additive compatibility. A versioned, hardened `SECURITY DEFINER` function
keeps that protocol server-side, matching #342's SQL-contract direction while still running inside
the caller's transaction and without granting the application role direct Awa-table DML.

### Transactional outbox without Awa completion

Still leaves the job acknowledgement crash window. An outbox is complementary when the eventual
effect is external; its insertion should join the caller-owned finalization transaction.

### Distributed transaction across provider and Postgres

Rejected. External providers generally do not participate in PostgreSQL two-phase commit, and Awa
does not introduce a distributed transaction coordinator.

## Relationship to other ADRs

- **ADR-006/016/017:** reuse the caller's Postgres transaction and driver-specific insert adapters;
  do not bridge live connections between drivers.
- **ADR-013:** `(job_id, run_lease)` remains the stale-writer guard. The finalization token adds
  direct receipt routing but does not replace lease identity.
- **ADR-015:** observation remains post-commit and best-effort.
- **ADR-021:** the token resolves both receipt and materialized-lease authority across sequential
  `running` / `waiting_external` transitions without changing the run lease.
- **ADR-023/026:** caller-owned completion writes the same claim-closure and terminal evidence as
  the ordinary single-job slow path and participates in the same prune proof.
- **ADR-029:** explicit follow-up enqueues may join the caller transaction; process-local registered
  completion specs are incompatible with v1 caller-owned completion for the same kind.
- **ADR-033:** exact key-grant closure joins the same atomic commit.
- **ADR-034:** when dependencies ship, their storage-level promotion/resolution is part of the
  caller-owned finalization statement; it is not a process-local follow-up.
- **ADR-036/041:** the Rust and SQL surfaces are versioned public contracts delivered through an
  additive, capability-gated rollout; `docs/security.md` defines the definer-function grant
  boundary and keeps the application role out of `awa_runtime`.

## Amendment: attempt guard

Tracked in [#920](https://github.com/hardbyte/awa/issues/920). A job that holds a resource outside Postgres, such as a sandbox or VM across a parked callback wait, writes application rows about that resource from the handler, from a `Rescued` hook and from a periodic reaper. Those writes need the stale-writer protection of ADR-013 without completing the attempt. Today an application can only read the job and then write, which races with rescue.

The guard covers writes made while the attempt is current: from the handler, and from an observer such as a reaper that acts only if the attempt is still current. A `Rescued` hook runs after rescue has committed and receives the post-rescue row, so its attempt is no longer current and the guard would raise. Its writes need no attempt lock: they compare and set on the rescued attempt's `run_lease`, which every later attempt exceeds, so a hook write that loses the race to a newer attempt matches nothing. An observer needs the attempt's full token, which a `JobRow` does not carry: the handler stores the token from `JobContext` or the Python job object with the resource row it creates, and the observer passes the stored token. A token with only `job_id` and `run_lease` resolves a materialized attempt and raises the stale-token error for a receipt-backed one.

### Decision

Add a non-terminal sibling of `complete_job` to the SQL worker contract:

```sql
SELECT <queue_storage_schema>.assert_attempt(
    job_id      => $1,
    run_lease   => $2,
    claim_slot  => $3,
    receipt_id  => $4,
    batch_id    => $5,
    batch_index => $6,
    callback_id => $7  -- NULL accepts any callback
);
```

It takes the same portable token as `complete_job`, resolves it with the same representation-aware resolver, writes nothing, and returns the attempt's state (`running` or `waiting_external`). A token that no longer names the current attempt, or a non-NULL `callback_id` that is not the attempt's current callback, raises the stale-token SQLSTATE that `complete_job` raises (`WA001`), for the same reason: a boolean result lets a caller commit writes it should have abandoned. The guard requires READ COMMITTED, so that each statement after it sees closures committed while it waited, and raises `0A000` under any other isolation level.

The guard holds the attempt until the caller's transaction ends. It always takes the per-attempt advisory key `awa.receipt.complete:<job_id>:<run_lease>` (ADR-023) with `pg_advisory_xact_lock`, whatever the representation, and for a materialized attempt it also takes the row lock that row-locking rescue skips:

| Authority | Guard takes | Rescue path | Effect while the guard is held |
| --- | --- | --- | --- |
| Receipt claim | The advisory key | `pg_try_advisory_xact_lock` on the same key | Rescue skips the attempt and retries next pass |
| Materialized `leases` row, `running` or `waiting_external` | The advisory key, then `FOR KEY SHARE NOWAIT` on the row, or `FOR SHARE NOWAIT` when `callback_id` is given | `FOR UPDATE OF lease SKIP LOCKED` | Rescue skips the attempt and retries next pass |

Advisory locks and row locks do not conflict, so the advisory key is what lets every runtime path detect a guard with one non-blocking check, and the row lock is what row-locking rescue sees. The heartbeat, deadline and callback rescues of `leases` rows never take the key, so any path that turns a receipt into a `leases` row must take it first. Without that, rescue could end an attempt whose guard holds only the key.

Rolling back to a savepoint set before the guard releases both locks, so the guard no longer holds. Call it again before writing more rows.

Without a `callback_id` the guard takes `FOR KEY SHARE`, so that non-key updates of the `leases` row are not blocked. With one it takes `FOR SHARE`, which also blocks the non-key update that `resume_external` and `cancel_callback` make when they clear `callback_id`, so the callback the guard checked stays current until the guard's transaction ends. The guard takes nothing that blocks enqueue, claim or the hot-path triggers.

The guard waits only for the advisory key and never for a row. The paths that close an attempt do not share one lock order: stale-heartbeat rescue and the slow path of materialized completion lock or delete the `leases` row before they take the advisory key, and `resolve_callback_in_tx` locks the row `FOR UPDATE` before it takes the key. A guard that waited on the row could deadlock with any of them. It takes the row `NOWAIT` instead: if a closer already holds the row, the guard fails with `55P03`, its transaction rolls back and releases the key, and the closer finishes. The caller runs its transaction again, and the guard then raises the stale-token error or, if the closer gave up, succeeds. No closer changes its lock order.

The guard gives up its table locks before it returns, except the one on the lease partition that holds its attempt's row. The application decides how long the transaction stays open. A lock kept on every ring partition would hold up prune for that long, and one on the `leases` parent would stop parking ([ADR-058](../058-parked-slots/index.md)) for every attempt. So the guard looks the attempt up in a subtransaction that always rolls back, and then locks the row in its partition by name. That partition cannot be pruned while the attempt is open anyway, and the attempt's key keeps parking from moving the row.

Heartbeats skip a guarded attempt. Receipt heartbeats take the advisory key with a try-lock and skip on failure, and materialized heartbeats lock the row `FOR UPDATE SKIP LOCKED`. A guard is therefore a short critical section, not a hold for the length of a provider call: see [Liveness](#liveness).

### Waits this adds, and why they cannot cycle

ADR-053 requires an argument for any new wait on a job transition. The guard adds two:

- **The attempt's own completion.** Completion takes the per-attempt advisory lock, or deletes the `leases` row, and both wait for an open guard on that attempt. A single-job completion waiting behind its own attempt's guard is the intended order. A batched completion (ADR-013) must not let one guarded attempt hold back the others, so the batch takes the per-attempt advisory key with `pg_try_advisory_xact_lock` before it touches any attempt, for both representations, completes the attempts it locked, and defers the rest to the next flush with their local capacity still held. Because the guard always holds the advisory key, a materialized attempt is deferred before the batch reaches the blocking `DELETE` of its `leases` row. A deferred completion retries under the executor's existing finalization deadline (`COMPLETION_RECONNECT_WINDOW`, 120 s). A guard that opened before the completion began ends inside that window, because the guard's bound is shorter than it, so the deferred completion is retried after the guard ends. The window is not reset by a guard: a guard that opens after the completion began, or guards opened one after another, can outlast what remains of it. If the deadline passes anyway, the executor behaves as it does today for an unacknowledged finalization: it stops heartbeating the attempt and rescue closes it. Rescue retries the job if attempts remain, and fails it or moves it to the DLQ if the attempt was the last, so a successful handler's result can be lost on its final attempt. The guard does not add this outcome, but an unbounded guard makes it reachable, which is why the helpers enforce the budget by rolling back rather than only documenting it. A direct SQL caller that holds a guard past the deadline accepts this outcome.
- **Callback resolution of a parked attempt.** `resume_external`, `cancel_callback`, `complete_external`, `fail_external` and `retry_external` change the `leases` row. Whichever of them changes a key column or deletes the row waits for an open guard, and `resume_external` and `cancel_callback` wait for a guard that was given a `callback_id`. This is bounded by the guard's time bound. If the resolution locks the row first, the guard fails with `55P03` rather than waiting. The two cannot cycle unless the guarding transaction itself waits on the resolving one. The supported shapes never do that: a caller that resolves the callback in the same transaction already holds both locks.

Neither wait is on the claim or enqueue path, and maintenance never waits.

### Liveness

While a guard is held, the attempt can be neither rescued nor heartbeated. The transaction discipline above applies unchanged: guard, write the application rows, and commit, with provider calls outside the transaction. The guard's budget is `heartbeat_staleness` minus twice `heartbeat_interval`, less a margin, and never more than the finalization deadline. On a healthy worker the last heartbeat is at most one interval old when the guard starts, and the next one comes at most one interval after the guard ends, so the longest gap between heartbeats is the budget plus two intervals, which stays inside `heartbeat_staleness`. With the recommended `heartbeat_staleness` of at least three intervals the budget is about one interval, less the margin. The helpers refuse to open a guard when the configured values leave no budget. The helpers enforce the budget over the whole transaction by setting `transaction_timeout`, which PostgreSQL has from version 17. On 15 and 16 they set `statement_timeout` and `idle_in_transaction_session_timeout` to the budget instead, keeping shorter limits already set. That ends a guard whose statement is stuck or whose client has stalled, but a transaction of many short statements can outlast the budget, so on those versions the caller keeps the whole transaction short. Overrunning costs liveness, as described below: the attempt can be rescued after the guard ends, and its completion can miss the finalization deadline. PostgreSQL does not re-arm a running transaction timer when the setting changes, so the helpers disarm the timer and set it to the smaller of the budget and the time left on any timer the transaction already had. Deployments that call the SQL function directly own that bound.

The budget is per guard and assumes a heartbeat lands between guards. Guards opened one after another with no heartbeat between them share one budget, and the helpers do not check this: a caller that guards repeatedly spaces its guards at least one heartbeat interval apart. The guarantee is therefore conditional: a guard within budget, after a heartbeat, on a worker that is heartbeating on schedule never leads to stale-heartbeat rescue of its attempt. Deadline rescue does not look at heartbeats: an attempt whose `deadline_at` passes during a guard is rescued after the guard ends. A guard over budget, or one that starts after missed heartbeats, costs liveness, not safety. Its attempt missed heartbeats, so rescue may close it after the guard ends, and the attempt's later writes and completion fail as stale. Rescue of an attempt whose guard ended is not bounded by a number of passes: each pass has a time and row budget and takes the stalest leases first, so a backlog of older eligible attempts can delay it.

### Surfaces and order

- The function is a hardened `SECURITY DEFINER` capability with the same ownership, `search_path`, `PUBLIC` revocation, manifest entry and exact grant as `complete_job` (ADR-043). It is installed in every queue-storage schema.
- Rust exposes the attempt token on `JobContext` and an `assert_attempt_in_tx` helper that calls the function; Python exposes the token on the job object and a thin helper over any driver's connection, as for `complete_job`.
- The token resolver, the guard and the batched-completion change ship first. `complete_job` reuses the resolver when #401 lands.
- The suspend-while-waiting transition in #920 follows the same pattern: a SQL capability that compares and sets an epoch on the `leases` row, with no lock held across the provider call.

### Validation

- Interleavings of the guard against heartbeat, deadline and callback-timeout rescue, for both representations: rescue skips while the guard is held and rescues after it ends, and a guard that starts after rescue commits raises.
- A guard held within its bound leaves the attempt live: heartbeats resume after it ends and stale-heartbeat rescue does not close it. A guard held past `heartbeat_staleness` leads to rescue and a stale-token failure, never a duplicate completion.
- A guard that finds a closer holding the attempt's row fails with `55P03` instead of waiting, and a rerun after the closer commits raises the stale-token error. A guard and a concurrent rescue, completion or callback resolution of the same attempt finish in either order without a deadlock.
- A deferred completion that waits on one guard opened before it began is retried and acknowledged within the finalization deadline, including on the attempt's final try: a helper guard that overruns its budget is rolled back before the deadline, and the completion then succeeds rather than the job failing; a completion batch containing a guarded attempt completes the others and defers that attempt, tested separately for a receipt-backed and a materialized attempt.
- Callback resolution waits for the guard and then commits; `resume_external` waits for a guard given that callback, and a guard that finds a resume in flight fails with `55P03` and then raises the stale-token error; a guard and a resolution in the same transaction do not wait.
- Consecutive guards with no heartbeat between them, and a guard during which the attempt's deadline passes, are rescued after the guards end; a guard opened after a completion began can exhaust the finalization deadline.
- The search-path and definer-call coverage that `complete_job` has, and the TLA+ model [`AwaAttemptGuard`](https://github.com/hardbyte/awa/blob/main/correctness/storage/AwaAttemptGuard.tla) of the guard beside completion, rescue, parking, materialization and prune.
- `docs/stability.md` lists the function, its signature and its SQLSTATE.
