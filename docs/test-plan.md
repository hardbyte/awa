# AWA — Validation Test Plan

Tests run against real PostgreSQL (not managed services) using a dedicated test database. The oldest supported version is PostgreSQL 15. CI runs the full suite on 17, 18 and 19 and the queue-storage and claim tests on 16. Most Rust/Python rows below are automated in CI; heavyweight soak, failover, benchmark, TLA+, and managed-service checks are run manually or in scheduled lanes when they need special infrastructure.

## Test Matrix

**Rust** = Rust integration test, **Py** = Python test, **TLA+** = TLC model check, **Both** = cross-language.

### Correctness & Crash Recovery

| # | Test | Rust | Py |
| --- | --- | --- | --- |
| T1 | No duplicate processing (100k jobs) | ✓ |  |
| T4 | `kill -9` crash recovery | ✓ |  |
| T5 | Deadline rescue (hung job) | ✓ |  |
| T5b | Rescue drains a backlog of abandoned claims in bounded passes without rescuing live claims, and the queue and claim rings then rotate past the pinned slots | ✓ |  |
| T6 | Transactional atomicity | ✓ |  |
| T7 | Transactional atomicity (Python) |  | ✓ |
| T8 | Uniqueness under contention | ✓ | ✓ |
| T9 | Hash cross-language consistency | ✓ |  |
| T10 | Priority ordering | ✓ |  |
| T12 | Queue isolation | ✓ |  |
| T18 | Backoff timing | ✓ |  |
| T19 | Snooze semantics | ✓ |  |
| T19a | `RetryAfter` bounded by `max_attempts`: exhausts to failed/DLQ (`max_attempts_exhausted`) on the final attempt, exactly `max_attempts` executions, `Retried` semantics preserved below the bound | ✓ |  |
| T20 | Terminal error semantics | ✓ |  |
| T21 | Deserialization failure | ✓ |  |
| B1 | Late completion after rescue is no-op | ✓ |  |
| B2 | Late completion after cancel is no-op | ✓ |  |
| B3 | Shutdown waits for in-flight jobs | ✓ |  |
| B4 | Heartbeat alive during shutdown drain | ✓ |  |
| B5 | Deadline rescue signals ctx.is_cancelled() | ✓ |  |
| B6 | UniqueConflict.constraint field | ✓ |  |
| B7 | Admin cancel signals in-flight handler cancellation | ✓ | ✓ |
| B8 | Shutdown finalizes attempts whose handler returned during the drain, so a process exit cannot leave them for rescue | ✓ |  |
| T75 | Priority aging maintenance task promotes long-waiting low-priority jobs | ✓ |  |

### Uniqueness (Python)

| #    | Test                                                  | Rust | Py  |
| ---- | ----------------------------------------------------- | ---- | --- |
| T8   | Uniqueness under contention (10 concurrent producers) | ✓    |     |
| PU1  | Unique insert happy path                              |      | ✓   |
| PU2  | Duplicate rejected (UniqueConflict)                   |      | ✓   |
| PU3  | by_queue: different queues allowed                    |      | ✓   |
| PU4  | by_queue: same queue rejected                         |      | ✓   |
| PU5  | by_args: different args allowed                       |      | ✓   |
| PU6  | by_period: same bucket rejected                       |      | ✓   |
| PU7  | by_period: different bucket allowed                   |      | ✓   |
| PU8  | Unicode args hash consistently                        |      | ✓   |
| PU9  | Nested dict args hash consistently                    |      | ✓   |
| PU10 | Empty args hash consistently                          |      | ✓   |
| PU11 | Large args (~100KB) hash consistently                 |      | ✓   |
| PU12 | No unique_opts allows duplicates                      |      | ✓   |
| PU13 | Sync insert with unique_opts                          |      | ✓   |

### Admin & Resilience

| # | Test | Rust | Py |
| --- | --- | --- | --- |
| T13 | Queue pause/resume | ✓ |  |
| T22 | Pool exhaustion resilience | ✓ |  |
| T26 | Migration idempotency | ✓ |  |
| T27 | Admin ops under load | ✓ |  |
| T72 | Runtime recovers after terminating Postgres backends | ✓ |  |
| T71 | Mixed Rust/Python workers share queue | Both | Both |
| T73 | Sustained mixed workload survives node failure (see below) | Both | Both |
| T74 | Hot-standby promotion | ✓ |  |
| HA1 | Postgres failover smoke | ✓ |  |

**T73 ordering invariant:** Jobs are inserted _before_ Rust clients start so that the Python worker exclusively claims `simple_chaos_job` rows. This avoids a race where Rust's instant `CompleteWorker` steals all simple jobs before the slower Python worker (400 ms/job) can claim any. The test confirms Python is mid-execution via its `START` stdout line, then kills it. Heartbeat backdating triggers rescue, and the `max_simple_attempt >= 2` assertion verifies re-processing by a surviving Rust worker.

### External Callbacks

| # | Test | Rust | Py |
| --- | --- | --- | --- |
| E1 | register_callback + WaitForCallback → waiting_external | ✓ | ✓ |
| E2 | complete_external → completed | ✓ | ✓ |
| E3 | fail_external → failed | ✓ | ✓ |
| E4 | retry_external → available | ✓ | ✓ |
| E5/PE1-2 | Callback timeout rescue (retryable + failed) | ✓ | ✓ |
| E6/PE3 | Double completion → CallbackNotFound | ✓ | ✓ |
| E7 | Wrong callback_id → CallbackNotFound | ✓ | ✓ |
| E8/PE4 | Admin cancel while waiting_external | ✓ | ✓ |
| E9/PE5 | Admin retry while waiting_external | ✓ | ✓ |
| E10/PE6 | drain_queue includes waiting_external | ✓ | ✓ |
| E11/PE7 | Race: complete during running (before WaitForCallback) | ✓ | ✓ |
| E12 | Crash clears stale callback | ✓ |  |
| E13 | Uniqueness during waiting_external | ✓ |  |
| E15 | resolve_callback accepts running state | ✓ |  |
| E16/PE8 | Stale callback rejected after rescue | ✓ | ✓ |
| E17 | cancel_callback clears fields | ✓ |  |
| E18 | cancel_callback wrong lease is noop | ✓ |  |
| PE9 | Callback timeout rescued end-to-end by live runtime |  | ✓ |

### CEL Callback Expressions

| #       | Test                                               | Rust | Py  |
| ------- | -------------------------------------------------- | ---- | --- |
| C1-C2   | resolve_callback default actions (complete/ignore) | ✓    | ✓   |
| C3-C4   | Filter expressions (pass/fail)                     | ✓    |     |
| C5-C6   | on_fail takes precedence over on_complete          | ✓    |     |
| C7      | Transform payload                                  | ✓    |     |
| C8-C9   | Invalid CEL fail-open                              | ✓    |     |
| C10     | Fallthrough to default action                      | ✓    |     |
| C11     | Invalid CEL at registration → validation error     | ✓    |     |
| C12     | Double resolve → CallbackNotFound                  | ✓    |     |
| C14-C15 | Deeply nested / missing field (fail-open)          | ✓    |     |
| C16     | resolve_callback accepts running state             | ✓    |     |
| C17     | Concurrent resolve (FOR UPDATE prevents race)      | ✓    |     |
| C18-C19 | CEL disabled: registration + resolution errors     | ✓    |     |

### Sequential Callbacks

| # | Test | Rust | Py |
| --- | --- | --- | --- |
| SC1 | wait_for_callback: suspend + resume | ✓ | ✓ (SC14) |
| SC2 | Two sequential callbacks via admin API | ✓ | ✓ (SC15) |
| SC3 | Timeout during second callback → retryable | ✓ |  |
| SC4/SC16 | Heartbeat extends timeout during wait | ✓ | ✓ |
| SC5 | Concurrent resume: exactly one succeeds | ✓ |  |
| SC6 | Resume with wrong run_lease rejected | ✓ |  |
| SC7 | Crash/rescue after resume | ✓ |  |
| SC8 | Admin cancel after resume | ✓ |  |
| SC9 | Resume preserves metadata | ✓ | ✓ |
| SC10-SC12 | fail/resolve/retry on second callback | ✓ |  |
| SC13 | resume_external transitions to running with payload |  | ✓ |
| SC17 | Double resume fails with CallbackNotFound |  | ✓ |

### HTTP Worker

| #   | Test                               | Rust | Py  |
| --- | ---------------------------------- | ---- | --- |
| HW1 | Sync mode 200 → completed          | ✓    | —   |
| HW2 | Sync mode 500 → retryable          | ✓    | —   |
| HW3 | Sync mode 400 → terminal fail      | ✓    | —   |
| HW4 | Async mode 202 → callback complete | ✓    | —   |
| HW5 | Async mode 503 → retryable         | ✓    | —   |
| HW6 | Async unreachable → retryable      | ✓    | —   |
| HW7 | Custom headers                     | ✓    | —   |
| HW8 | BLAKE3 callback signature          | ✓    | —   |
| HW9 | Callback URL construction          | ✓    | —   |

_HTTPWorker is a Rust-only feature (ADR-018: serverless function dispatch). Not exposed to Python._

### Python SDK

| #       | Test                                                         | Py  |
| ------- | ------------------------------------------------------------ | --- |
| T58-T70 | Sync API variants (insert, cancel, retry, drain, list, etc.) | ✓   |
| P12-P16 | start() config validation (dict, tuple, weighted, errors)    | ✓   |
| P17     | start() accepts all maintenance interval kwargs              | ✓   |
| PP1-PP5 | Progress tracking (set, merge, flush, checkpoint)            | ✓   |
| BR4     | Bridge: asyncpg/psycopg/SQLAlchemy/Django insert             | ✓   |

### Cron / Periodic Jobs

| # | Test | Rust | Py |
| --- | --- | --- | --- |
| T34-T46 | Cron: migration, upsert, atomic CTE, dedup, backfill, DST | ✓ |  |
| T40-T41 | End-to-end periodic + metadata propagation | ✓ |  |
| CRP1-CRP9 | Cron pause / resume: state transitions, CTE guard, upsert preserves pause, manual trigger bypass, queue interaction | ✓ |  |

### COPY Batch Ingestion

| # | Test | Rust | Py |
| --- | --- | --- | --- |
| T47-T57a | COPY: empty, single, 1000, special chars, tags, unique, atomic | ✓ | ✓ |
| QSC1-QSC2 | Queue storage COPY producer: ready/deferred direct COPY, unique-conflict rollback | ✓ | ✓ |
| QSC3 | Batch inserts give way to per-row producers that share their unique keys or lanes, and every producer pair creates a new lane without deadlock | ✓ |  |

### Rate Limiting & Weighted Concurrency

| # | Test | Rust | Py |
| --- | --- | --- | --- |
| RL1-RL6 | Rate limit: fast, throttle, burst, bottleneck, invalid | ✓ |  |
| W5-W13 | Weighted: backward compat, overflow, floor, cap, proportionality | ✓ |  |

### Observability

| #       | Test                         | Rust |
| ------- | ---------------------------- | ---- |
| T28-T30 | Tracing spans + OTel metrics | ✓    |
| OT1-OT4 | OTLP export end-to-end       | ✓    |

### Bridge Adapters

| # | Test | Rust | Py |
| --- | --- | --- | --- |
| BR1-BR3 | tokio-postgres bridge: atomicity, lease guard, unique conflict | ✓ |  |
| BR4 | Python bridge: asyncpg/psycopg/SQLAlchemy/Django |  | ✓ |

### UI (Admin)

| # | Test | Rust |
| --- | --- | --- |
| RO1-RO3 | Read-only serve: capabilities, mutations blocked, UI disables | ✓ |
| UIB1-UIB3 | Batch operations page: set-priority preview/submit, move-queue payload, cancellation request | ✓ |
| UII1 | Instance identity: `--instance-name`/`--instance-color`/`--peer` parse and validate (hex color, http(s) peers only), surfaced via `/api/capabilities` (#437) | ✓ |
| UII2 | Frontend identity helpers: tab title, hex-color normalization (style-injection rejected), tinted favicon data URI (vitest) | ✓ |

### Admin Metadata Guardrails

| #   | Test                                                         | Rust |
| --- | ------------------------------------------------------------ | ---- |
| AM1 | Heartbeat/progress-only UPDATEs do not dirty queues or kinds | ✓    |
| AM2 | flush_dirty_admin_metadata() drains backlog > 100 keys       | ✓    |
| AM3 | Enqueues inside application transactions never deadlock through dirty marks; ADR-053 rule 1 lock contract over every trigger on `jobs_hot`/`scheduled_jobs`: allowlisted write targets only, no `ON CONFLICT`/`LOCK`/row locks, mark tables unconstrained, maintenance never `TRUNCATE`s | ✓    |
| AM4 | Drain leaves marks of uncommitted transitions for the next pass (exact counts); concurrent re-schedules with drain + refresh never fail | ✓    |

### Benchmarks

| # | Test | Rust | Py |
| --- | --- | --- | --- |
| T31-T33 | Throughput + latency + insert speed | ✓ |  |
| CL1-CL2 | Concurrent multi-queue lifecycle | ✓ |  |
| SP1-SP2 | Scheduled promotion at scale | ✓ |  |
| FB1-FB7 | Failure modes: terminal, retryable, callback, deadline, mixed | ✓ |  |
| FB8 | Failure modes (Python) |  | ✓ |
| PB1 | Portable cross-system enqueue throughput (Awa vs River vs Oban, 10k and 50k jobs) |  |  |
| PB2 | Portable cross-system worker throughput (50/100/200 workers, no-op jobs) |  |  |
| PB3 | Portable cross-system pickup latency (single job to idle queue) |  |  |

### Dirty-key trigger overhead (measured v0.5.1, debug build, Docker PG 17)

Concurrent lifecycle benchmark (1 queue × 128 workers, 20K jobs):

| Config                  | Throughput | Overhead |
| ----------------------- | ---------- | -------- |
| No triggers (baseline)  | 1963/s     | —        |
| Noop PL/pgSQL trigger   | 1855/s     | 5.5%     |
| Full dirty-key triggers | 1832/s     | **~7%**  |

### Formal Models (TLA+)

| # | Model | Invariants |
| --- | --- | --- |
| TLA1 | AwaCore | Lease-guarded finalization, stale completion rejected |
| TLA2 | AwaExtended | Shutdown/rescue/permit/fairness protocol |
| TLA3 | AwaCbk | At-most-once callback resolution, sequential resume |
| TLA4 | AwaCron | No duplicate fire under leader failover; paused schedules block enqueue across a snapshot-pause-CAS race; liveness preserved under fair Resume |
| TLA5 | AwaBatcher | At-most-once completion, DirectCompleteFail recovery |
| TLA6 | AwaDispatchClaim with NewClaim config | Dispatch claim safety |
| TLA7 | AwaSegmentedStorage | Segmented storage safety, waiting flow, optional attempt-state, prune safety |
| TLA8 | AwaSegmentedStorageInterleavings | Two-worker segmented-storage interleavings |
| TLA9 | AwaShardedPrune | Cross-shard ready/terminal prune matching by `enqueue_shard` |
| TLA10 | AwaSegmentedStorageRaces | Claim-vs-rotate/prune race exposure and checked-commit safety |
| TLA11 | AwaSegmentedStorageTrace | Runtime trace acceptance for snooze, receipt rescue, cancel, callback wait, DLQ retry, and DLQ purge paths |
| TLA12 | AwaStorageLockOrder | Postgres lock ordering across enqueue, new-lane provisioning, claim, complete, cancel, rescue, rotate, and prune |
| TLA13 | AwaStorageTransition | Storage-transition prepare, mixed-entry, finalize, and abort gates |
| TLA14 | AwaDeadTupleContract | Hot-table reclaim-kind and partition-truncate contract |
| TLA15 | AwaCanonicalDirtyMarks | Canonical dirty-key triggers never block a job transition and cannot close a waits-for cycle; `OnConflict` and `Incident` configs keep the v006 deadlock (including the 2026-09-12 production re-schedule pair) as expected counterexamples |

The formal suite includes passing configs and expected-counterexample configs. The expected-counterexample configs keep historical bugs executable: old dispatch claim, old view trigger, naive segment race, old storage-transition gate, shard-ignorant prune, and deliberate lock-order cycles. Trace configs use a `TraceIncomplete` invariant as a positive witness: a valid trace violates that invariant after TLC consumes every event.

## 0.7 Planned Validation

Planned test matrix for the 0.7 cycle, mapped to the [0.7 roadmap](0.7-roadmap.md) and the release gates on the [#383 tracker](https://github.com/hardbyte/awa/issues/383). Rows move into the matrix above as they are implemented.

Rows V10 and V20–V25 are not 0.7 gates: their issues (#118, #14, #340, #341 and #342) moved to 0.8 in the [scope revision](0.7-roadmap.md#scope-revision-2026-11-03).

V25 adds a focused `AwaKeyedExecution` model for grant safety, partial-legacy coverage scope, and the drain/epoch/verify/resume/activate-or-cancel lowering protocol; it also extends `AwaStorageLockOrder` for the short policy transition windows. V26 adds `AwaCallerOwnedCompletion` for completion-versus-rescue atomicity. These names are planned deliverables, not claims that model files already exist.

### Harness & compatibility

| # | Test | Rust | Py | Ref |
| --- | --- | --- | --- | --- |
| V1 | Broad integration suite green under `AWA_TEST_ENGINE=queue_storage` | ✓ | ✓ | #360 |
| V2 | Engine guard rejects canonical-only raw-SQL helpers under queue_storage | ✓ |  | #360 |
| V3 | Pinned 0.6.2, 0.6.20 and 0.6.23 binaries: enqueue→claim→complete→cancel against the 0.7 schema in columns authority; 0.6.2 then fails after the flip | | ✓ | #367/#427 — nightly `scripts/compat-matrix.sh` |
| V3a | Released 0.6.23 plus current under live traffic: migrate v040→v043, mixed completions, old-only final rotation, guarded flip/reconciliation, returning-old fence, exact drain, and hard-killed old-leader deadline rescue | ✓ | ✓ | #427 — nightly `rolling_upgrade_rehearsal_test` |
| V3b | Live v043 migration deadlock rolls back and retries the complete atomic transaction | ✓ | | #427 — `migration_test::test_live_migration_retries_hot_table_deadlock` |
| V3c | Binary-first order: current runtime refuses the v040 schema loudly (naming `awa migrate`), released fleet keeps draining through the refusal, the roll completes unaided after migration, and a hard-killed released worker's in-flight work is rescued | ✓ | ✓ | #427 — nightly `rolling_upgrade_rehearsal_test` binary-first cell |
| V3d | Overlapped order: a crash-looping current deployment races the live v041→v043 migration, comes up unaided at commit, and both versions complete concurrently before the flip | ✓ | ✓ | #427 — nightly `rolling_upgrade_rehearsal_test` overlap cell |
| V3e | Designed-outcome workload across migrate-first: v040-banked backlog of retries, terminal/exhausted failures with exact DLQ depth, snoozes, handler and admin cancellations, callback waits, scheduled/deadline/multi-second jobs, and cron fires on both sides of the flip, each reconciled to its exact terminal state and attempt | ✓ | ✓ | #427 — nightly `rolling_upgrade_rehearsal_test` workload cell |
| V4 | Newest binary against a pre-migrate old schema fails loudly (message + exit code asserted) | ✓ |  | #367 — asserted against a 0.5.7 schema and an unfinalized 0.6.23 schema, each with canonical work |
| V5 | `awa migrate` refuses non-`active` storage state, names finalize steps | ✓ |  | #370 — `migration_test` gate tests + the nightly backward-guard leg |

### Deployment & operations

| # | Test | Rust | Py | Ref |
| --- | --- | --- | --- | --- |
| V6 | `/readyz` flips 503 on DB-down / schema-mismatch / stalled claim loop | ✓ |  | #368 |
| V7 | Maintenance-only role: promotes/rescues/rotates, never claims or dispatches | ✓ | ✓ | #282 |
| V8 | Chaos topology with zero general workers (maintenance-only + callback ingress + HttpWorker) | ✓ |  | #282, #372 |
| V9 | Callback contract parity: embedded router vs `awa callbacks serve` (shared contract tests) | ✓ | ✓ | #372 |
| V10 | `tick()` bounded steps; scheduler-driven demo promotes/rescues with no resident worker | ✓ | ✓ | #118 |
| V11 | Unauthenticated non-loopback serve → read-only + banner; token auth constant-time; mutation audit line | ✓ |  | #343 |
| V12 | `awa doctor` checks cover every troubleshooting.md scenario; `--json` schema asserted | ✓ |  | #373 |
| V13 | Integration suite through pgbouncer session mode; transaction mode engages NOTIFY fallback + warning | ✓ | ✓ | #374 |
| V14 | Helm chart kind smoke: four-surface topology installs, probes pass, migration hook runs | ✓ |  | #344 |

### CLI contexts

| # | Test | Rust | Py | Ref |
| --- | --- | --- | --- | --- |
| CTX1 | Config parsing: exactly one of `url`/`url_env` per context, unknown keys and unknown `default_context` rejected loudly | ✓ |  | #437 |
| CTX2 | Resolution order: `--database-url` > `--context` > `DATABASE_URL` env > `default_context`; no config file → pre-context behaviour unchanged | ✓ |  | #437 |
| CTX3 | Read/write asymmetry: with >1 contexts, mutating commands refuse `DATABASE_URL`/`default_context` fallback; read-only commands and single-context configs are unaffected | ✓ |  | #437 |
| CTX4 | Access classification matrix: the #437 destructive set (migrate apply, storage transitions/flip, dlq retry/purge/move, queue drain/pause, batch-ops submit, cron remove) and all other writes classify as mutating; status/list/`--check` variants as read-only | ✓ |  | #437 |
| CTX5 | Target echo redaction: userinfo password and `password=` query param stripped; unparseable URLs never echoed | ✓ |  | #437 |
| CTX6 | Production gate: `production = true` + mutation prompts y/N; `--yes` skips; non-interactive stdin without `--yes` refuses | ✓ |  | #437 |
| CTX7 | Plaintext-password `url` in a non-0600 config file warns (secret not echoed); `url_env` indirection never warns | ✓ |  | #437 |

### Observability

| # | Test | Rust | Py | Ref |
| --- | --- | --- | --- | --- |
| V15 | Trace context: enqueue→claim→finalize one connected trace; retries/callbacks/cron linked | ✓ |  | #110 |
| V16 | Trace propagation across the PyO3 boundary (Python handler is a child span) |  | ✓ | #110 |
| V17 | Tracing overhead A/B within the E8 gate (<2% sampled enqueue cost) | ✓ |  | #110 |
| V18 | Attempt-timeline API assembles ordered events across retries incl. callback park/resume | ✓ |  | #375 |
| V19 | Alert pack rules lint/import clean | ✓ |  | #376 |

### Flow & tenancy

| # | Test | Rust | Py | Ref |
| --- | --- | --- | --- | --- |
| V20 | Per-key Tier 1: worker-local cap holds exactly; fleet approximation matches documented formula | ✓ | ✓ | #340 |
| V21 | Per-key fairness under Zipf-skewed tenants (Jain index bound, no starvation) | ✓ |  | #340 |
| V22 | A→B promotion is transactional with parent finalize; `on_parent_failure` policies (TLA+ witness + integration) | ✓ | ✓ | #14 |
| V23 | Backpressure: `Signal` surfaces pressure, `Reject` returns typed error, transactional enqueue unaffected by default | ✓ | ✓ | #341 |
| V24 | SQL contract conformance script green; cross-language vectors cover BLAKE3 unique-key derivation, the domain-separated SHA-256 concurrency-key digest (two algorithms by design — see ADR-033), concurrency-key-to-enqueue-shard mapping at every test width, and explicit ordering-key-over-concurrency-key precedence for SQL, direct binary, and bulk producers; PostgreSQL computes public-SQL routing authoritatively and rejects any supplied expectation that disagrees | ✓ | ✓ | #342 |
| V25 | Per-key Tier 2: `AwaKeyedExecution` and concurrent claimers never exceed the grant limit; limit lowering uses short epoch fences plus bounded out-of-lock verification, refuses incomplete/invariant-breaking updates without stalling claimers, cancellation restores the prior limit only for the matching epoch while admission stays closed until commit, and resume revalidates the pending epoch/target, keeps admission closed, and reruns verification without creating a second pending transition; every exit closes only its exact grant, with callback park/resume retaining it; gated heads never advance and cannot report false idle while an admissible lane is inside the configured probe set; capped rotating probes provide bounded eventual pickup; keyed-only routing stays shard-local; complete coverage rejects legacy rows until drained/backfilled while explicit partial mode admits them ungoverned with non-green diagnostics/metrics; grant closure wakes session listeners while poll-only pickup is bounded; E5 compares row-local, separate-ledger, and proved parking shapes | ✓ | ✓ | #340, ADR-033 |
| V26 | Caller-owned completion: `AwaCallerOwnedCompletion` proves completion-versus-rescue atomicity; distinct handler return type; app rows + terminal/conditional grant closure commit or roll back together; receipt/lease tokens reconcile; bounded ambiguity preserves durable authority and pool reserve; the 0.7 bounded-owner/manifest slice leaves the finalizer role only hardened function execution with no inherited or transitive `SET ROLE` path to protected owners on the oldest and newest supported PostgreSQL majors (straddling PG16's membership-option change); transaction-pooler conformance | ✓ | ✓ | #401, ADR-042 |

### Storage & performance (gate evidence, benchmark harness)

| # | Test | Ref |
| --- | --- | --- |
| V27 | 0.6 pinned-MVCC long-horizon shape still passes on 0.7 main (798/s through 60-min pin, bounded depth, full reclaim) | #383 Gate 2 |
| V28 | #246 shape: ≤5% rescue-ON overhead at 1×256, or named mechanism + mitigation | #246 / E2 |
| V29 | Ring-state dead tuples reduced to noise on the long-horizon idle phase | #371 |
| V30 | Partitioned-queue preset ≥9k jobs/s e2e on the reference 24-CPU harness | Not a 0.7 gate (moved to 0.8) |
| V31 | Gate A evidence: allocator bake-off (E1) + WAL/job decomposition (E3) run ids recorded on #295 | #295 |

## Persona soak

Durable loss detection covers every lifecycle-observed job and a deterministic `job_id % 64 = 0` sample of `NO_EVENTS` workloads. The other 63/64 returned `NO_EVENTS` jobs remain in enqueue/execution accounting, but their terminal commits are not proven. A bulk observer polls sampled terminal rows and eventful attempts whose handlers returned without terminal proof once per second (2 s query timeout, 100,000-row cap) and keeps the run lease in the client ledger, so captured proof survives pruning. A handler return is never terminal proof. Missing sampled proof after pruning or a failed invariant query makes the report `INCONCLUSIVE` and fails the test; it does not assert job loss or establish a pass. Reports include sampled, confirmed and excluded counts.

On CI, assertion waits and heartbeat staleness use `ci_timing.rs` scaling; load durations, kill schedules and measurement windows retain their configured values.

`awa/tests/persona_soak_test.rs` (harness in `awa/tests/persona_soak/`, Python side in `awa/tests/persona_soak/python/`) runs several application-shaped workloads concurrently against one database, the way different applications share an `awa` schema, and fails the run on any invariant violation.

| Persona | Workload | Stresses |
| --- | --- | --- |
| Mia, ML pipeline | jobs of 0.1-60 s with per-job deadlines, progress updates, retries into the DLQ, handler cancels, latency spikes | deadline and stale-heartbeat rescues racing heartbeats and completions, DLQ |
| Tom, multi-tenant | 100 queues at a low rate each, unique jobs, scheduled jobs, cron every 10 s on two runtimes, mixed priorities with aging | lane and queue cardinality, per-queue maintenance, cron fencing |
| Priya, firehose | one hot queue, 100k-row `insert_many` bursts, COPY batches, steady small batches, tiny jobs, three runtimes | bind-parameter limit, ring rotation and prune, claim contention |
| Sam, ordered streams | a queue with 4 enqueue shards and 64 ordering keys, a 4-stripe queue (`queue_stripe_count`), scheduled jobs, a rate-limited queue | routing, promotion, fairness |
| Alex, operator | pause/resume, drain, cancel and bulk cancel, move and reprioritise batch operations, DLQ retry and purge, the admin read queries, rolling restarts of other personas' runtimes | admin paths under live load |
| Chaos | kills a runtime or the Python process without a shutdown handshake, terminates the maintenance leader's connection and random runtime connections, exhausts a runtime's pool, holds an idle-in-transaction session | recovery paths |
| Watchers | six dashboard tabs polling overview, queues, counts, timeseries, runtime and storage at the UI's refresh interval, some also the kinds, queue-runtime and cron pages | admin read queries under load, through the real `awa serve` HTTP server |
| Support engineer | searches jobs by kind, queue, state and tag, pages through large result sets with `before_id`, opens job detail and follows a job at the detail page's poll rate, pages the DLQ, opens runtime, cron and kind pages | search and paging cost against retained history and backlog |
| UI operator | the UI's mutations over HTTP: pause and resume queues and cron schedules, cancel and bulk-cancel, DLQ retry and purge (single and by filter), batch operation preview and submit | mutation endpoints racing live work |
| Impatient user | requests abandoned after a few milliseconds, bursts of refreshes, while sampling the server's database sessions | an abandoned request must not keep a pool connection past the statement timeout |
| Fanout, replay fan-out | parent jobs whose handlers batch-insert 100-185 unique child jobs (`insert_many`, unique by queue and args) into their own queue from many concurrent handlers; some parents replay a batch with an already-claimed key, hit the unique violation and fall back to row-by-row inserts | concurrent batch enqueue into one lane, unique claims, inserting from inside a handler |
| Shard operator | an operator changes `enqueue_shards` on two hot queues while producers, promotion and claimers run: 1 → 4 → 8, down to 2 and back to 1, sometimes after `prepare_queue` and sometimes not, restarting some runtimes and producer `QueueStorage` handles before others so cached shard counts disagree. Producers use `insert_many`, `insert_many_copy` and `QueueStorage::enqueue_params_batch`, with scheduled jobs, retries (promotion into shards) and `ordering_key` jobs. The actors run as non-superuser roles: a schema owner that migrates and runs `prepare_queue`, a migrator role with default privileges, and two application roles in a runtime group role with no default privileges, granted as in [Database roles](security/database-roles.md). For some raises the producers are held until the maintenance leader's runtime has created the new lanes, so a different role is the next to use them | live shard-count changes (ADR-025), lane provisioning by different roles, stale per-process shard counts, promotion into new shards |
| Claim and abandon | a separate process (the harness binary started again with one test selected) that claims as much as it can: `max_workers` equal to the target on two queues, one with zero deadlines (compact claim batches) and one with a deadline, jobs held until the process dies, heartbeats running. It is killed with SIGKILL, repeatedly, and replaced after a few seconds by a process that claims the rescued jobs again; some jobs have `max_attempts` 2 so repeated kills dead-letter them. A surviving in-process runtime leads maintenance and serves a canary queue of short jobs, and the other personas keep working; after the last kill an in-process runtime finishes the rescued jobs | rescue of a large abandoned-claim backlog, claim-ring rotation while slots hold abandoned claims, false rescues of live owners, `max_attempts` and the DLQ under repeated rescue |
| Txn, transactional producers | 16 producers that each open a `REPEATABLE READ` or `SERIALIZABLE` transaction, read (which fixes the snapshot), pause for up to 40 ms, enqueue one to four jobs on the transaction with `insert_with`, `insert_many` or `insert_many_copy`, pause again while holding the lane lock, and commit; most transactions share one lane, the rest go to a second queue and a queue with 2 enqueue shards. Serialization failures (40001) are retried in a fresh transaction. Each producer checks its committed rows right after the commit, and a sampler counts ready rows placed in an older ring generation than a row at an earlier position of the same lane | ring-generation placement of enqueues whose snapshot predates a ring rotation and a lane-lock wait; claims passing such a row, and prune deleting it |
| Small pool | one runtime with 6 connections that waits one heartbeat interval (at least 5 s) for a connection; each round starts 8 jobs, half of them reporting progress, and then takes every free connection for one and a half times that wait. The runtime never leads maintenance, so a hold disturbs no other persona and is not a declared disruption; a second runtime, with an ordinary pool, can lead when the persona runs alone | heartbeats that fail for want of a connection; a job started again while its handler still holds it is a violation (`live_job_rescued`). At the default timings of the library (`AWA_SOAK_HEARTBEAT_SECONDS=30`, `AWA_SOAK_STALENESS_SECONDS=90`) one failed heartbeat uses up most of the staleness |
| Python users | a separate process using `awa-python`: single inserts, a 6,500-row `insert_many` in one transaction and a COPY batch, enqueues in transactions that sometimes roll back; async workers that complete, raise, `RetryAfter`, `Snooze`, report progress, overrun a queue deadline and ignore their deadline; a queue shared with a Rust runtime; a periodic migrate-then-query probe | Python bindings against live load, mixed Rust and Python runtimes on one lane, the documented slot behaviour of an ignored deadline, connections stranded after `migrate()` |

The oracle checks, while the load runs and again after it stops:

- a job attempt with more than one terminal row (`done_entries`, `dlq_entries`, compact receipt completions), a job reported completed twice, and a job that is terminal and still available, deferred or leased
- a cancelled job nobody asked to cancel, an operator cancel that overwrote a completion, and a handler that started after its operator cancel committed
- at the library's heartbeat timings, a live job started a second time while its first handler still runs; an attempt past its deadline, or whose job an operator cancelled or retried, may overlap. At the soak's default timings an exhausted pool outlasts the staleness, so such starts are only counted (`overlapping_live`). The Python and claim-and-abandon processes aren't covered
- a queue with claimable jobs and idle workers whose claim cursor stops advancing (stall), and scheduled jobs overdue beyond a threshold (promotion stall)
- a lost job: enqueued, never terminal after the system quiesces, and not removed by an operator action; a cron fire that produced more than one job
- transactional producers: a ready row of the txn persona's queues in an older ring generation than a row at an earlier position of the same lane (`lane_generation_order`), checked for every committed row against its neighbours in the lane within about 250 ms (rows already pruned are counted as not checked) and for the whole lanes every 5 s while the load runs
- resident memory of the soak process that keeps growing with executions after the warm-up (`memory_growth`; see `AWA_SOAK_MEMORY_SLOPE_MIB_PER_100K`)
- resident memory of the `awa serve` process above a fixed ceiling at any time (`admin_server_memory`; see `AWA_SOAK_SERVER_MEMORY_MIB`)
- shard operations: every job enqueued before, during and after a shard-count change runs and completes exactly once (a repeat is allowed only after a stale-heartbeat rescue and is reported as a finding), every shard drains including those above a lowered count, claim cursors keep advancing on every shard that has backlog while workers are idle (the per-shard lag query from ADR-025), `ordering_key` jobs start in order per key within a window in which every runtime had observed the shard count, and no role raises a permission-denied or missing-lane error (found in the server log, with the role, lane, sequence owner and statement; needs `AWA_SOAK_PG_CONTAINER` or `AWA_SOAK_PG_LOG`, and `log_line_prefix` containing `%u@%a`, as `scripts/persona-soak.sh` sets)
- claim and abandon: after each SIGKILL the rescue backlog (open claims whose last heartbeat or claim time is older than the staleness window, or whose deadline passed, counted every few seconds from the claim tables and leases) clears within `AWA_SOAK_ABANDON_BOUND_SECONDS`, with the age and count of the oldest unrescued expired claim sampled into `abandon-backlog.csv` and the time to clear reported per kill; the claim ring does not stay still for longer than the bound once the slot it must enter next holds no claim whose owner is alive (a ring pinned by a live process is expected); no job is run again while the process that held it is alive (every start is recorded with the process that ran it, and a repeat is allowed only after that process was killed); no attempt exceeds `max_attempts`, no job is dead-lettered early, and a job abandoned on its last attempt ends in the DLQ
- a transaction the Python application rolled back that left a job in the store, and database sessions left stranded by the Python `migrate()` path
- an admin-server query that outlives its statement timeout, and sessions still running a query after every UI client has stopped
- a server crash: `pg_postmaster_start_time()` changing, or `terminated by signal`, `TRAP:`, `server process (PID` and similar lines in the Postgres log
- Postgres resources, sampled every `AWA_SOAK_RESOURCE_SAMPLE_SECONDS` through the load and the idle phase: a pooled runtime backend whose private memory (`RssAnon`) keeps growing after the warm-up (`pg_backend_memory_growth`, `pg_backend_memory_growth_total`), a runtime fleet holding more backends than its pools, plus the three that the maintenance leader may open outside its pool to prune while it holds long reads back, in two consecutive samples outside a disruption, or for `AWA_SOAK_CONNECTIONS_OVERRUN_SECONDS` at any time (`connection_budget_exceeded`), more named prepared statements on a runtime connection than the bound (`prepared_statements_unbounded`), and transactions or WAL per second over a ceiling while the workload is idle (`idle_transactions`, `idle_wal`)
- maintenance progress, from the captured maintenance metrics and samples of the queue ring's pin and the maintenance lock's holder: a ring whose generation stands still while rotation is skipped busy and nothing explains it, or while the leader records no rotation outcome (`ring_generation_stalled`), prune `blocked` rising with nothing `pruned` (`prune_starved`, the #721 signature), a ready lane pinning the queue ring past a bound with no declared intent and no claims moving through that lane (`unexplained_ring_pin`), and a pin that outlives an operator cancel, move, reprioritise or drain on its lane by more than a bound (`pin_not_released`)
- admin read latency: p99 of `get_job`, `find_jobs`, `queue_overview` and the state counts, through the library (the operator persona) and over HTTP (the UI personas), above its budget (`admin_latency_budget`)
- drain semantics, on the operator's drained queue: a job committed before a drain started that had not begun to run and is still available or deferred once it returns, including a scheduled job promoted while it ran (`drain_left_job`), and a job whose insert began after the drain started that it cancelled (`drain_cancelled_new_job`)

Slow or failing admin endpoints, latency that grows with retained history or backlog, and admin queries cancelled by the statement timeout are reported as non-fatal findings in the report, next to the violations.

Terminal rows are pruned by ring rotation within seconds, so the oracle keeps a client-side ledger (job ids per persona, executions per job, lifecycle events, operator actions) and reconciles it with the database. Time-based checks are widened while a chaos action is recovering.

### Declared intent

A persona that puts the system in a state on purpose declares it, and the checks allow it. `Shared::declare(queue, intent, detail)` returns a guard; the state holds until the guard drops, or for the rest of the run after `guard.keep()`. `queue` is a logical queue name and covers its stripes; `None` covers every queue and ring. `Shared::chaos_window` records a run-wide `Disruption` the same way.

| `Intent` | Declare it when | The checks allow |
| --- | --- | --- |
| `Paused` | a queue is paused on purpose, or held so a backlog builds | the stall check skips the queue, a ready lane of the queue pinning the queue ring, the queue ring's generation standing still |
| `Unserved` | no runtime serves a queue on purpose | as for `Paused` |
| `OperatorOp("cancel" \| "move_queue" \| "set_priority" \| "drain" \| ...)` | an operator operation runs on a queue's lanes | as for `Paused` while it runs; `pin_not_released` measures from its end, or from the end of a pause overlapping it |
| `HoldsLocks` | a session holds locks on awa's tables on purpose (the completion stall declares it) | every ring standing still, and prune `blocked` with nothing pruned |
| `Disruption` | a kill, restart, terminated connection or completion stall (`Shared::chaos_window` records it) | a fleet over its connection budget for less than `AWA_SOAK_CONNECTIONS_OVERRUN_SECONDS` while runtimes restart; admin latency samples taken during it are judged and counted apart. It does not excuse the maintenance-progress checks: chaos runs through most of a default soak, and a kill should not keep a ring from moving for minutes |

Each allowance lasts `AWA_SOAK_PIN_RELEASE_SECONDS` past the end of the state. A lane that pins the queue ring while its own claim cursor keeps moving counts as progressing, not stuck; claims on the queue's other priorities or shards do not explain it. The report's Declared intent section counts the spans by kind and `report.json` lists them.

### Resource and maintenance checks: minimum run length

| Check | Judged from | Minimum run |
| --- | --- | --- |
| private memory per pooled backend | samples taken `AWA_SOAK_PG_MEMORY_WARMUP_SECONDS` (300) after both the start of the load and the backend's first sample, so a restarted runtime's backends get their own warm-up, for backends observed over at least `AWA_SOAK_PG_MEMORY_MIN_WINDOW_SECONDS` (600); growth is the median of a backend's last three samples less the median of its first three | load plus idle phase of 900 s; shorter runs report it as not evaluated |
| backends per fleet | every pair of samples outside a disruption and the `AWA_SOAK_PIN_RELEASE_SECONDS` after it, whose number the report gives; at any other time, stretches of `AWA_SOAK_CONNECTIONS_OVERRUN_SECONDS` (120) and at least three samples | none; 120 s where disruptions follow one another |
| prepared statements per runtime connection | every sample | none |
| idle transactions and WAL | the idle phase after `AWA_SOAK_IDLE_WARMUP_SECONDS` (30), leaving out intervals with an autovacuum worker running; at least 30 s must remain | `AWA_SOAK_IDLE_SECONDS` of at least 60 (default 90); skipped when the run did not quiesce |
| ring generation | stretches of `AWA_SOAK_RING_STALL_SECONDS` (180) | 180 s |
| prune starvation | windows of `AWA_SOAK_PRUNE_BLOCKED_SECONDS` (120) | 120 s |
| ring pin age | exports with a pin older than `AWA_SOAK_PINNED_AGE_SECONDS` (120) | 120 s |
| pin release after an operator operation | `AWA_SOAK_PIN_RELEASE_SECONDS` (60) after the operation and any pause around it | an operation on a pinning lane; the operator holds every third batch operation's queue for `AWA_SOAK_PIN_HOLD_SECONDS` (50) so its lane can reach the oldest slot |
| admin latency | samples after `AWA_SOAK_ADMIN_WARMUP_SECONDS` (60), from `AWA_SOAK_ADMIN_MIN_SAMPLES` (20) per read and source | about 120 s with the operator persona |

Backend memory is read from `/proc/<pid>/status` inside the container named by `AWA_SOAK_PG_CONTAINER`, which `scripts/persona-soak.sh` sets, or on this host for a server on `localhost`; otherwise it is reported as not measured, since `pg_backend_memory_contexts` only reports the calling session and `pg_log_backend_memory_contexts` only writes to the server log. `pg-backends.csv` holds every backend sample with its `application_name`, and the maintenance leader's dedicated idle-check connection (`awa-maintenance-idle-check`), where a runtime has one, is reported on its own line. Prepared statements are counted on one idle connection of each runtime's own pool per sample (`pg_prepared_statements` is per session), with a one-second acquire bound so a busy pool skips the sample. The maintenance checks read the in-process capture, so they are not evaluated when OTLP capture is on, and a pin is judged only at exports where an in-process runtime led maintenance.

Every oracle and sampler pool sets `statement_timeout` and `lock_timeout` on its sessions, so a measurement cannot hold a lock that prune waits for beyond the statement bound, and the report's Sampler hygiene section lists each pool's settings. A periodic sample cut short by those bounds, or by a busy pool, is counted as skipped and reported, with the first few on the timeline. When every sample of a periodic check was skipped for longer than the stall window plus the chaos slack, or none was ever answered, the oracle is incomplete and the run fails, since a stall could have come and gone unseen; the final reconciliation runs with a longer statement bound and treats any failed query as incomplete evidence, as before.

Environment:

| Variable | Meaning |
| --- | --- |
| `AWA_SOAK_DATABASE_URL` | required; database name must match `awa_soak[A-Za-z0-9_]*` and is dropped and recreated |
| `AWA_SOAK_PERSONAS` | comma list of `mia,tom,priya,sam,alex,chaos,watchers,support,uiops,impatient,python,fanout,shardops,abandon,txn,smallpool,deadletters`, default all |
| `AWA_SOAK_ABANDON_CLAIMS`, `AWA_SOAK_ABANDON_KILL_SECONDS`, `AWA_SOAK_ABANDON_KILLS` | the claim-and-abandon persona's scale, independent of `AWA_SOAK_SCALE`: claims each killed process holds (default 4000; 25,000 to 70,000 reproduces a large backlog), seconds between kills (default 180, long enough for the process to claim everything and heartbeat for a while) and how many processes are killed (default 4; the last kill is the end of the load phase if that comes first) |
| `AWA_SOAK_ABANDON_BOUND_SECONDS`, `AWA_SOAK_ABANDON_RESTART_SECONDS` | the bound after a kill within which the rescue backlog must clear and the claim ring must be free to rotate (default 120), and the pause before the replacement process starts (default 3) |
| `AWA_SOAK_DEAD_LETTERS`, `AWA_SOAK_DEAD_LETTERS_EVERY_SECONDS` | the jobs the deadletters persona dead-letters in each round, independent of `AWA_SOAK_SCALE` (default 10000), and the seconds between the starts of two rounds (default 300). An operator then handles all of a round's rows with one batch operation: two rounds in three retry them and the third purges them. The report gives the time each operation took and its rows a second. An operation that fails, handles another number of rows, or takes longer than 20 minutes is a violation, and so is a retried job that does not complete |
| `AWA_SOAK_HEARTBEAT_SECONDS`, `AWA_SOAK_STALENESS_SECONDS` | heartbeat interval (default 2) and heartbeat staleness after which a claim may be rescued (default 12) of every runtime, including the claim-and-abandon process; the library's own defaults are 30 and 90. The claim-and-abandon persona also records the duration of each heartbeat pass of its process against the number of handlers running, read from the timestamps the heartbeats write (`abandon-heartbeat-passes.csv`, and percentiles by handler count in the report) |
| `AWA_SOAK_MEMORY_SLOPE_MIB_PER_100K`, `AWA_SOAK_MEMORY_WARMUP_SECONDS`, `AWA_SOAK_MEMORY_MIN_EXECUTIONS`, `AWA_SOAK_MEMORY_SAMPLE_SECONDS` | the memory growth gate. The resident memory of the soak process, which hosts every Rust runtime, is sampled every `AWA_SOAK_MEMORY_SAMPLE_SECONDS` (default 5, at least 1) into `memory.csv` with the executions so far. After `AWA_SOAK_MEMORY_WARMUP_SECONDS` of load (default 120), the least-squares slope of resident memory over executions must stay below `AWA_SOAK_MEMORY_SLOPE_MIB_PER_100K` (default 64 MiB per 100k executions), or the run fails with `memory_growth`; with fewer than `AWA_SOAK_MEMORY_MIN_EXECUTIONS` executions after the warm-up (default 20000), or more than 1.25 jobs enqueued per execution over that window, the gate is reported as not evaluated, since the harness's own ledger grows with every enqueued job and a host that cannot keep up would read that as a leak |
| `AWA_SOAK_SERVER_MEMORY_MIB` | resident memory the `awa serve` process may reach, in MiB (default 512). It is sampled with the soak process's into `awa-serve-memory.csv`, and its high-water mark is judged at each sample and once more before the server is stopped. `awa-serve-memory.csv`, `memory.csv` and `pg-backends.csv` are written during the run, so a run that is stopped keeps them |
| `AWA_SOAK_COMPLETION_STALL_SECONDS` | halfway through the load, holds the queue-storage completion tables (`lease_claim_closures`, `receipt_completion_batches`) in `SHARE` mode for this many seconds, so completions cannot commit while claims and handlers carry on; resident memory may rise by at most `AWA_SOAK_COMPLETION_STALL_MEMORY_MIB` (default 128) from the stall until as long again after it (`memory_growth_under_stall`), and that window is left out of the growth slope. The stall must be shorter than half of `AWA_SOAK_SECONDS`. It gives up if it cannot connect and take its locks within 30 s, and a stall that could not start, was cut short by the end of the load, or has no memory samples over its window fails `memory_growth_under_stall`. Stalls over about 45 s also trip the promotion-overdue check, since promotion waits on the same tables. Default 0, off |
| `AWA_SOAK_RESCUE_INTERVAL_SECONDS` | heartbeat and deadline rescue interval of every runtime; unset keeps the harness's 3 s and 2 s, the library default for heartbeat rescue is 30 s |
| `AWA_SOAK_QUEUE_ROTATE_MS`, `AWA_SOAK_CLAIM_ROTATE_MS`, `AWA_SOAK_PRUNE_LOCK_TIMEOUT_MS` | queue and claim ring rotation intervals and the prune lock timeout of every in-process runtime; an unset interval takes the base rotation interval of `AWA_PRESSURE_ROTATE_MULTIPLIER` (1000 ms by default), and an unset timeout keeps the library's 10 ms. The python and claim-and-abandon processes do not read these and keep the base interval, so leave those personas out when comparing cadences |
| `AWA_SOAK_TXN_PRODUCERS`, `AWA_SOAK_TXN_SERIALIZABLE_PERCENT`, `AWA_SOAK_TXN_HOLD_MS` | the transactional producers' concurrency (default 16), the share of their transactions that are `SERIALIZABLE` rather than `REPEATABLE READ` (default 50) and the longest pause between a transaction's first read and its enqueue (default 40); the report gives enqueues, commits, serialization retries, misplaced rows and jobs that never started, by isolation level. A shorter `AWA_SOAK_QUEUE_ROTATE_MS` rotates the ring more often inside that pause |
| `AWA_SOAK_DIAG_STATEMENT_TIMEOUT_MS`, `AWA_SOAK_DIAG_LOCK_TIMEOUT_MS` | statement and lock timeouts of the diagnostic reads that can hold partitions prune needs: the txn persona's placement checks and sampler, and the open-claims capture at claim-ring stalls (default 2000 and 100) |
| `AWA_SOAK_SHARDOPS_SCALE`, `AWA_SOAK_SHARDOPS_SCHEMA_CREATE` | the shard operator's rate multiplier, independent of `AWA_SOAK_SCALE` (default 1), and whether its application roles may create objects in the schema (default 1: lanes are created on the fly; 0 withholds schema `CREATE` and the operator provisions every lane before raising a count) |
| `AWA_SOAK_RING_PARKING`, `AWA_SOAK_CLAIM_ROUTES` | `0` turns off parked slots (ADR-058) or compact claim routing before the first runtime starts; default `1`, as in a new database. The abandon persona holds thousands of attempts open for minutes, so without parked slots the rings stop until those attempts are rescued |
| `AWA_SOAK_UPGRADE_FROM_BIN`, `AWA_SOAK_RING_SWITCH_SECONDS` | starts the soak as after an upgrade: the named `awa` binary of an earlier release creates the schema and this build migrates it, so the rings start on the cursors shared with 0.6 workers, with parked slots and compact claim routing off unless set to `1`. The maintenance leader moves the rings to the ledger after 10 minutes. The second setting does it sooner, by running `awa storage flip-ring-authority` that far into the load: rings that moved before that are a `ring_authority` violation and a switch that fails is a `ring_switch` violation |
| `AWA_SOAK_SHARED_CREATOR_GRANTS` | default `0`; `1` shares application-created objects for comparisons with older binaries and requires schema `CREATE`. Keep it off when checking application-role privileges. |
| `AWA_SOAK_UI_POOL_MAX`, `AWA_SOAK_ADMIN_READ_SECONDS` | the admin server's database pool size (default 10) and the seconds between the operator persona's admin read queries (default 2); lower the load on a slow server by shrinking the pool and stretching the interval |
| `AWA_SOAK_AWA_BIN` | the `awa` binary for the UI personas (`cargo build --release -p awa-cli`); defaults to the one next to the test binary |
| `AWA_SOAK_PYTHON` | interpreter of a virtualenv with `awa-python` installed (`uv venv awa-python/.venv`, `uv pip install maturin`, `maturin develop --release` in `awa-python/`); required by the `python` persona |
| `AWA_SOAK_UI_STATEMENT_TIMEOUT_SECONDS`, `AWA_SOAK_UI_CLIENT_TIMEOUT_SECONDS` | the admin server's statement timeout (default 30) and the UI personas' request timeout (default 45); a request that hits either is reported as a finding |
| `AWA_SOAK_SECONDS` | load phase length, default 900 |
| `AWA_SOAK_SEED` | fixes the workload mix and chaos schedule; printed at start |
| `AWA_SOAK_SCALE` | multiplies rates, burst sizes and queue counts, default 1 |
| `AWA_SOAK_DRAIN_GRACE_SECONDS` | how long to wait for the system to quiesce after load stops, default 120 plus the heartbeat staleness, so that claims of a process killed at the end are rescued in time |
| `AWA_SOAK_PG_LOG` / `AWA_SOAK_PG_CONTAINER` / `AWA_SOAK_PG_CONTAINER_LOG` | where to read the server log for the crash scan: a file on this host, or a Docker container (with an optional log path inside it, otherwise `docker logs`) |
| `AWA_SOAK_REPORT_DIR` | where `report.md`, `report.json` and, for a failed run, `reproducer.md` are written; `claim-ring-locks.jsonl` holds, for each suspected or reported claim-ring stall, the locks on the slot the ring has to enter and its open claims by queue and kind; `pg-stat-statements.tsv` (from `scripts/persona-soak.sh`) holds the database's top statements every 60 s; `maintenance-metrics.jsonl` holds the `awa.maintenance.*` and `awa.queue.due.*` metrics and `awa.ring.generation` of the in-process runtimes and the Python process as cumulative data points, appended as each export arrives every 10 s, with the Python process's name in `process` (prune and rotate attempts by ring and outcome, branch durations and overruns, promotion lane contention, the age of each ready lane pinning the queue ring), and the report's Maintenance section summarises the prune and rotate attempts by ring and outcome, each ring's lowest and highest generation, how many lanes pinned the queue ring and the oldest pinned age, how many lanes still pin it once the runtimes have stopped (read from storage, since a leader zeroes the gauge as it steps down), and prune's claim-cursor advances by outcome when a runtime records them |
| `AWA_SOAK_STALL_SECONDS`, `AWA_SOAK_PROMOTION_OVERDUE_SECONDS`, `AWA_SOAK_CHAOS_SLACK_SECONDS` | oracle thresholds |
| `AWA_SOAK_CHAOS_POOL_LEADER` | `1` aims every pool exhaustion at the runtime that leads maintenance and runs the step every 90 s instead of every 240 s (default 0: a random runtime). The run log says when leadership moved, who took it and whether the starved runtime led again within 60 s of getting its connections back; the report counts the handovers during the steps and the returns |
| `AWA_SOAK_RESOURCE_SAMPLE_SECONDS` | how often backends, their memory, connections, prepared statements and the idle counters are sampled (default 15) |
| `AWA_SOAK_PG_MEMORY_WARMUP_SECONDS`, `AWA_SOAK_PG_MEMORY_MIN_WINDOW_SECONDS`, `AWA_SOAK_PG_MEMORY_GROWTH_MIB`, `AWA_SOAK_PG_MEMORY_TOTAL_GROWTH_MIB` | per-backend memory check: warm-up after the load starts and after each backend is first seen (default 300), shortest observed span after it (default 600), largest growth of one pooled backend (default 24 MiB, plus 1 MiB for each hour it is watched, and 32 MiB if its runtime led maintenance meanwhile, which fills its catalog cache once, and 12 MiB for the deadletters fleet, whose first round fills its caches) and of the memory all pooled backends hold at the same time (default 160 MiB, or a tenth of the starting total if that is more) |
| `AWA_SOAK_CONNECTIONS_EXTRA_PER_RUNTIME` | backends a runtime may hold beyond its pool size (default 0: `LISTEN` connections come out of the pool, and the leader's detached idle-check connection has its own `application_name` and is counted apart) |
| `AWA_SOAK_CONNECTIONS_OVERRUN_SECONDS` | how long a fleet may stay over its connection budget during a disruption (default 120). A killed runtime's backends stay until their statement ends, which took up to 30 s on an overloaded server. The count starts again after a completion stall, whose locks those statements can wait for |
| `AWA_SOAK_PREPARED_STATEMENTS_MAX` | named prepared statements allowed on one runtime connection (default 110: sqlx's 100-statement cache and some slack) |
| `AWA_SOAK_IDLE_SECONDS`, `AWA_SOAK_IDLE_WARMUP_SECONDS`, `AWA_SOAK_IDLE_XACTS_PER_SECOND`, `AWA_SOAK_IDLE_WAL_BYTES_PER_SECOND` | the idle phase after the run quiesced, with the runtimes up and no load (default 90 s, 0 skips it), the part left out while the rings empty (default 30), and the ceilings on the soak database's transactions per second (default 400) and the server's WAL bytes per second (default 65536) during it; Tom's cron schedules keep firing in it |
| `AWA_SOAK_RING_STALL_SECONDS`, `AWA_SOAK_PRUNE_BLOCKED_SECONDS`, `AWA_SOAK_PRUNE_BLOCKED_MIN` | ring generation standing still while rotation is skipped busy, or records no outcome while a runtime leads (default 180), and the window (default 120) and count (default 10) of prune `blocked` outcomes with nothing pruned |
| `AWA_SOAK_PINNED_AGE_SECONDS`, `AWA_SOAK_PIN_RELEASE_SECONDS`, `AWA_SOAK_PIN_HOLD_SECONDS` | oldest accepted unexplained pin of the queue ring (default 120), time allowed for a pin to clear after an operator operation or a declared state ends (default 60), and how long the operator holds a queue before every third batch operation (default 50) |
| `AWA_SOAK_ADMIN_P99_MS`, `AWA_SOAK_ADMIN_HTTP_P99_MS`, `AWA_SOAK_ADMIN_WARMUP_SECONDS`, `AWA_SOAK_ADMIN_MIN_SAMPLES` | p99 budgets as `read=ms` lists over `get_job`, `find_jobs`, `queue_overview` and `counts`, through the library (defaults 2000, 5000, 5000, 5000) and over HTTP (defaults 5000, 15000, 15000, 15000), the warm-up (default 60) and the fewest samples judged (default 20); an HTTP read that hits the client timeout counts as over the budget |
| `AWA_SOAK_DRAIN_MARGIN_MS` | a job counts as enqueued after a drain when its insert began this long after the drain call (default 250) |
| `AWA_SOAK_SAMPLER_STATEMENT_TIMEOUT_MS`, `AWA_SOAK_SAMPLER_LOCK_TIMEOUT_MS`, `AWA_SOAK_FINAL_STATEMENT_TIMEOUT_SECONDS` | session timeouts of the oracle and sampler pools (defaults 10000 and 1000) and the statement timeout of the final reconciliation (default 300) |
| `AWA_SOAK_GATE_PROOF` | default `0`; `1` adds logged handler-return and committed-completion witnesses that survive terminal pruning, and fails the run when an attempt commits its completion twice (`duplicate_completed_inserts`) or a job commits completions under more than one run lease (`duplicate_completed_jobs`). The python persona writes its witnesses with `asyncpg`; `scripts/persona-soak.sh` installs it into `awa-python/.venv`, otherwise install it into `AWA_SOAK_PYTHON` |
| `AWA_SOAK_METRICS_ENDPOINT`, `AWA_SOAK_METRICS_DIR` | optional OTLP gRPC endpoint and absolute output directory for per-process metric receipts |
| `AWA_PRESSURE_ROTATE_MULTIPLIER` | pressure comparison setting: `1` (default) or `4`; sets the base queue, lease and claim rotation interval of every runtime, in process or not, to 1000 ms or 4000 ms; `AWA_SOAK_QUEUE_ROTATE_MS` and `AWA_SOAK_CLAIM_ROTATE_MS` override it for their ring in the in-process runtimes; keeps configured generation rates unchanged |

The report records the engine, server version, `max_connections`, connections at start and the per-persona connection budget. A failed run leaves `reproducer.md` with the seed, personas and duration, the violating rows, the timeline around each violation and the relevant server log excerpt. `scripts/persona-soak.sh` runs the engine matrix (`postgres:17`, `postgres:18`, and an assert-enabled PostgreSQL 18 image) in private containers on separate ports and removes them afterwards.

After-exit retained-session findings require a successful `CLOSED` acknowledgement and a valid final session observation. Forced or unproven exits remain incomplete evidence. Pool-budget and idle-transaction checks after readiness remain independent.

### Investigating a memory growth failure

The gate measures the resident set of the whole Rust process. That includes
the producers, the oracle's job ledger, pooled connection buffers and pages
that the allocator can reuse. A rising slope warrants investigation even
when all jobs drain.

Compare `memory.csv` with the burst times in the run log. Priya starts a
large `insert_many` about 10 seconds in and repeats it every 180 seconds.
With the default warm-up, the second burst falls inside the measurement
window. Compare the levels between successive bursts of similar size.

Priya runs its producer on the test thread using a Tokio local task. This
lets successive bursts reuse the same allocator arena on glibc. The worker
runtimes still process jobs concurrently. Record the seed, scale, build
profile and allocator settings when replaying a run. A fixed seed reproduces
the workload mix, but thread scheduling and allocator behavior can vary.

If RSS rises in steps, compare it with live heap allocations after each
batch drops. On glibc, a separate replay with `MALLOC_ARENA_MAX=2` can help
isolate arena retention. Keep the original run and thresholds. Changing the
allocator can change contention, and a passing replay alone cannot rule out
a leak.

### Optional completion proof and metric capture

`AWA_SOAK_GATE_PROOF=1` installs audit triggers in the disposable soak database. The logged audit heaps retain handler returns and committed completion inserts independently of terminal pruning. The oracle checks duplicate completion and materialized lease identities. A handler return alone does not prove completion; a stale attempt may return without committing. Witness failures make the oracle incomplete. The probes add SQL, WAL, locks and up to 18 parent connections plus one connection per Rust or Python child. Python proof capture also needs `asyncpg` and a binding exposing the read-only `Job.run_lease` property.

Metric capture uses a five-second cumulative OTLP export interval and emits process/runtime identity receipts. It does not wait for a final export when a runtime exits or is killed. Validate transport delivery and missing tails against the collector output before comparing metric totals. The collector wrapper in `awa/tests/persona_soak/metrics_capture/run_collector.py` requires Docker Compose, a locally available `otel/opentelemetry-collector-contrib:0.115.1` image, and these variables in addition to `AWA_SOAK_METRICS_DIR`:

- `AWA_SOAK_METRICS_PROJECT`: a unique `awa-gate-*` project name.
- `AWA_SOAK_METRICS_GRPC_PORT`: an available localhost OTLP port matching `AWA_SOAK_METRICS_ENDPOINT`.
- `AWA_SOAK_METRICS_PROM_PORT`: an available localhost Prometheus port.

Record the collector image digest separately. The wrapper writes raw metric JSON, a collector log and a coverage receipt. Its size caps stop capture; they do not rotate or discard evidence, and the receipt requires delivery validation.

## Running Tests

CI runs the Rust suite as a sharded matrix (`scripts/ci-test-shard.sh`): the
migration replay binary is partitioned per-test with `cargo-nextest`, the
other slow binaries form a `heavy` shard, and every remaining test target —
including newly added files, automatically — runs in `rest`. Locally,
`cargo test --workspace` remains the equivalent single command; individual
shards can be reproduced with e.g. `./scripts/ci-test-shard.sh heavy`.


```bash
# Start Postgres
docker run -d --name awa-pg -e POSTGRES_PASSWORD=test -e POSTGRES_DB=awa_test -p 15432:5432 postgres:18-alpine

# Rust tests (unit + integration + scale + validation)
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --workspace

# Python tests
cd awa-python && .venv/bin/pytest tests/ -v

# Chaos recovery only (same test CI runs as a dedicated step)
cd awa-python && .venv/bin/pytest tests/test_chaos_recovery.py -v -m chaos

# Nightly chaos + benchmark lane
# GitHub Actions: .github/workflows/nightly-chaos.yml

# Rust chaos suite (mixed workload soak, sustained node-failure soak, leader failover, leader connection loss, mixed Rust/Python fleet, transient DB disconnect recovery)
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test \
  AWA_PYTHON_BIN="$PWD/awa-python/.venv/bin/python" \
  cargo test --package awa --test chaos_suite_test \
  -- --ignored --test-threads=1 --nocapture

# Postgres hot-standby promotion smoke (boots primary + replica + stable proxy endpoint via Docker Compose)
cargo test --package awa --test postgres_failover_smoke_test -- --ignored --nocapture

# COPY integration tests
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa --test copy_test -- --nocapture

# Queue-storage COPY producer tests
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa-model --test queue_storage_copy_test -- --nocapture

# Python sync tests
cd awa-python && DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test .venv/bin/pytest tests/test_sync.py -v

# Benchmark tests (throughput + latency, requires Postgres)
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa --test benchmark_test -- --ignored --nocapture

# COPY benchmark
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa --test benchmark_test test_throughput_copy_insert -- --ignored --nocapture

# Failure-mode benchmark matrix (Rust)
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa --test failure_benchmark_test test_failure_bench_full_matrix -- --exact --ignored --nocapture

# Stale-heartbeat rescue benchmark
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa --test failure_benchmark_test test_failure_bench_stale_heartbeat_rescue -- --exact --ignored --nocapture

# MVCC horizon overlap benchmark
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --release --package awa --test scheduling_benchmark_test test_mvcc_horizon_overlap_benchmark -- --exact --ignored --nocapture

# Python failure-mode benchmarks
cd awa-python && PYTHONPATH=scripts DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test uv run python scripts/benchmark_runtime.py --scenario failures

# Sequential callback tests (Rust)
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa --test external_wait_test -- --test-threads=1 --nocapture

# Sequential callback tests (Python)
cd awa-python && DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test uv run pytest tests/test_sequential_callbacks.py -v

# TLA+ correctness models (requires Docker)
./correctness/run-tlc.sh core/AwaCore.tla
./correctness/run-tlc.sh storage/AwaSegmentedStorage.tla
./correctness/run-tlc.sh storage/AwaSegmentedStorage.tla storage/AwaSegmentedStorageInterleavings.cfg
./correctness/run-tlc.sh protocol/AwaExtended.tla
./correctness/run-tlc.sh core/AwaBatcher.tla
./correctness/run-tlc.sh core/AwaBatcher.tla core/AwaBatcherLiveness.cfg
./correctness/run-tlc.sh races/AwaCbk.tla
./correctness/run-tlc.sh races/AwaCbk.tla races/AwaCbkLiveness.cfg
./correctness/run-tlc.sh races/AwaCron.tla races/AwaCronLiveness.cfg
./correctness/run-tlc.sh races/AwaDispatchClaim.tla races/AwaDispatchClaimOld.cfg
./correctness/run-tlc.sh races/AwaDispatchClaim.tla races/AwaDispatchClaimNew.cfg
./correctness/run-tlc.sh races/AwaViewTrigger.tla
./correctness/run-tlc.sh races/AwaViewTrigger.tla races/AwaViewTriggerOld.cfg

# Concurrent multi-queue lifecycle benchmarks
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --release --package awa --test concurrent_lifecycle_test -- --ignored --nocapture

# tokio-postgres bridge tests
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa-model --test bridge_tokio_pg_test -- --ignored --nocapture

# Bug fix tests (state guard, unique conflict field)
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa --test executor_guard_test -- --nocapture

# Rate limiting tests
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa --test rate_limit_test -- --nocapture

# Weighted concurrency tests
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa --test weighted_test -- --nocapture

# Python start() config validation tests
cd awa-python && DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test uv run pytest tests/test_start_config.py -v

# Progress tests (Rust)
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test cargo test --package awa --test progress_test -- --test-threads=1 --nocapture

# Progress tests (Python)
cd awa-python && DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test uv run pytest tests/test_progress.py -v

# Telemetry e2e — metrics AND traces AND the published Grafana dashboards,
# same assertions as the CI telemetry-validation job (starts grafana/otel-lgtm
# itself and leaves it running for eyeballing; see the script header):
scripts/telemetry-e2e-local.sh

# Or piecewise against an already-running otel-lgtm
# (docker run -d --name awa-otel-lgtm -p 4317:4317 -p 9090:9090 -p 3000:3000 -p 3200:3200 grafana/otel-lgtm:0.22.0):
DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test \
  OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
  TEMPO_URL=http://localhost:3200 \
  cargo test -p awa --test telemetry_test -- --ignored --nocapture
scripts/validate-grafana.sh                # dashboards/alerts vs live stack
# Cross-language trace leg (needs the awa-python dev venv + built wheel):
cd awa-python && uv run --with opentelemetry-exporter-otlp-proto-grpc \
  python ../scripts/trace-e2e-python.py
# Cleanup:
docker rm -f awa-otel-lgtm

# Repeat 20 times to detect flakes
for i in $(seq 1 20); do echo "=== Run $i ===" && cargo test --workspace 2>&1 | tail -1; done
```
