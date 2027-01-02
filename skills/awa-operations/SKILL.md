---
name: awa-operations
description: Deploy, upgrade, and operate the Awa Postgres-native job queue and its worker fleet. Use when running database migrations, planning a rolling upgrade, sizing connection pools on managed Postgres, operating the dead-letter queue or cron schedules, driving a storage-engine transition, configuring the awa CLI, or serving the web admin UI.
license: MIT
compatibility: Requires an awa CLI matching the deployed runtime version and PostgreSQL access. Written for awa 0.7; pin to the release tag matching your deployment. The CLI, `awa health`, and `awa storage status` work against the database alone; the runtime `/readyz` probe and the fleet-liveness fields require a live worker fleet.
---

# Awa Operations

Use the awa CLI version that matches the deployed runtime and schema. A binary
refuses a database schema newer than it understands, so operate every database
from a CLI at least as new as the fleet. Read the upgrade note for the exact
version pair before changing anything (`docs/upgrade-0.6-to-0.7.md`,
`docs/upgrade-0.5-to-0.6.md`).

## Connect Safely

`awa` resolves a target in this order: `--database-url` > `--context`
(`AWA_CONTEXT`) > `DATABASE_URL` env > `default_context` in
`~/.config/awa/config.toml`. Every command echoes the resolved target with the
password stripped before acting; confirm it.

Read-only commands may fall back to `DATABASE_URL` or the default context.
Mutating commands refuse to run against an implicit target whenever more than
one context is defined — pass an explicit `--context` or `--database-url`. A
context marked `production = true` prompts for confirmation on a mutating
command; `--yes` skips the prompt, and a non-interactive shell without `--yes`
refuses rather than hanging. An explicit `--database-url` is never treated as
production.

Prefer `url_env` over an inline `url` in config so credentials never sit in the
file. Never print database URLs or passwords in logs or issues.

## Migrations

Migrations are forward-only; there are no down migrations. Roll back with a
database snapshot or reverse SQL, not with the CLI.

Use an updated binary to generate pending upgrade SQL. The runner records
versions, not checksums; applied steps are not rerun. Preserve already-applied
files in checksum-based external runners rather than replacing their history.

Migration discovery skips unregistered custom schemas with foreign-owned objects,
untrusted `CREATE`/`TRIGGER` grants, or any trigger awa did not install. Unsafe
registered/prepared substrates block the bundle before version advancement.
The error names up to five offending objects; the upgrade guide gives fixes for
`GRANT ALL` table grants, a 0.6 runtime's schema `CREATE` grant, and schemas
prepared by another role. Sequences owned by another role are accepted. The same condition in `awa` aborts before
installation, including for superuser migrators. Use a consistent dedicated owner
role and review ownership and grants before retrying; see the upgrade guide.

One `awa migrate` applies the whole pending range in a single transaction under
an advisory lock, so a failed or interrupted run commits nothing and concurrent
runners converge on one application. Every migration is re-runnable, so a retry
after any failure is safe.

```bash
awa migrate --pending                 # apply from current DB version to latest
awa migrate --sql --pending           # print the SQL instead of applying
awa migrate --extract-to ./out        # write SQL files for an external runner
```

`--sql` output is wrapped in one transaction taking the runner's advisory lock,
so `awa migrate --sql | psql -v ON_ERROR_STOP=1 "$DATABASE_URL"` is atomic.
`ON_ERROR_STOP=1` is what makes a failure *detectable*: plain psql rolls the
transaction back but still exits 0. Pass `--no-transaction`
when the consuming runner opens its own transaction per migration (Flyway,
Liquibase, dbmate); `--extract-to` files are never wrapped, for that reason.
`--from` / `--to` / `--version` select a range to render and are rejected on the
apply path — applying always targets the current version.

The migrator runs pre-flight gates before touching the schema: it refuses a
schema newer than the binary understands, refuses to apply while the storage
transition is unfinalized where a gate requires it, enforces per-migration
minimum runtime versions, and enforces exclusive (no-live-runtime) windows for
non-rolling migrations. `--allow-live-runtimes` overrides the live-runtime
checks — use it only after independently verifying compatibility.

Extracted or printed SQL does **not** run the Rust pre-flights. An external
runner must enforce version floors and exclusive windows itself. Do not append
`storage prepare`/`enter-mixed-transition`/`finalize` to extracted migration
files; those are not migration DDL.

For a pending range crossing v045, acquire `LOCK TABLE awa.cron_jobs IN ACCESS
EXCLUSIVE MODE` before the first pending DDL in that transaction if the table
already exists. The Rust migrator does this automatically. Cron evaluation
pauses until commit; the lock prevents a released enqueue from deadlocking with
earlier storage DDL. See the [0.7 migration notes](../../docs/migration-notes-0.7.md#external-migration-tools).

Leave v066 compact claim routing off during rolling upgrades. Activation
is a separate owner operation for receipt-mode schemas. Check the fleet
gate and grants in [compact claim routing](../../docs/parked-slots-and-claim-routing.md#compact-claim-routing). Run guard installation and
summary refresh in separate transactions after activation. Watch uncovered
slots, rotation latency and vacuum progress on `route_ends`. Switching
readers back leaves maintenance active for in-flight claims.

From v067 a runtime role that cannot read `awa.runtime_controls` stops pruning.
If the deployment has no default privileges for new `awa` tables, apply the
[runtime control grants](../../docs/security/database-roles.md#runtime-control-privileges)
with the migration, then check `awa control status`.

Do not skip a major version. 0.5 → 0.7 is unsupported; step through 0.6.

## Restricted Database Roles

From v053 any runtime role creates lanes through the schema owner's
`SECURITY DEFINER` provisioning functions, so runtimes need neither schema
CREATE nor sequence default privileges, and `awa storage prepare-queue` is
optional. Run migrations with the schema owner as the effective role. Check
lane ownership with `awa storage lane-sequences` (exits 2 while lanes need
repair) and fix it with `--repair`, connected as the migration role itself
rather than as the schema owner, or with the statements it prints; see
[Database roles](../../docs/security/database-roles.md#check-and-repair-lane-ownership).

## Rolling Upgrades

Awa runs mixed-version fleets during a rollout; the constraints are version
specific, so follow the matching upgrade doc. The 0.6 → 0.7 upgrade is the
current worked example and its shape generalizes:

1. **Stepping stone first.** Roll the entire fleet to 0.6.2 or later before
   applying the 0.7 (v043) ring-rotation migration; go to 0.6.23.
   0.6.0/0.6.1 misclassify a newer schema destructively (#392).
2. **Finalize storage.** A 0.7 binary refuses `awa migrate` unless the storage
   transition is finalized (`storage status` shows `state=active`,
   `current_engine=queue_storage`) or the install is fresh.
3. **Set default privileges.** With a separate runtime role, running 0.6 workers
   stop claiming when the migration commits (`permission denied for function`)
   unless default privileges cover the new tables and functions.
4. **Migrate, then roll binaries.** Mixed 0.6/0.7 is safe in compatibility mode.
   A 0.7 worker refuses to start on the old schema. A 0.6 process that calls
   `migrate()` at startup fails on the new one, so move that call to a deploy
   step first.
5. **Promote ring authority only after the fleet is fully 0.7.** Use
   `awa storage flip-ring-authority`, or let maintenance auto-flip once every
   worker has been 0.7 for 10 minutes. A live 0.6 worker holds the auto-flip
   back. To keep a rollback to 0.6 possible for longer, build every 0.7 worker
   with `ring_authority_auto_flip(false)` (Python:
   `client.start(ring_authority_auto_flip=False)`) and flip by hand later.

Crash-safety facts to respect:

- After the flip, roll back only to another 0.7 build. The flip poisons the
  compatibility cursor fields and a database trigger rejects old-style cursor
  advances, so 0.6.18 and older fail loudly. 0.6.19 and later 0.6 workers start and
  process jobs, but cannot rotate the rings: storage grows while one leads.
- While a v043 fleet is still all-0.6 on 0.6.12 or older, deadline-based
  rescue resumes only once a 0.7 runtime takes maintenance leadership. From
  0.6.13 the released fleet drops the overdue handler and its heartbeat rescue
  retries the job. Roll the maintenance leader promptly.

The `flip-ring-authority` step itself has a hard guard — see Storage
Transitions below.

## Health And The Fleet

Workers are stateless; all state is in Postgres, and scaling means running more
processes. Exactly one worker per database is the elected maintenance leader
(session-scoped advisory lock — if it dies, another is elected on the next
tick). The leader alone runs cluster-wide scans: deferred→ready promotion, the
three rescue paths (stale-heartbeat, hard-deadline, callback-timeout), ring
rotation and prune, DLQ and descriptor cleanup, and cron evaluation. During an
unfinalized transition it promotes both planes' deferred backlogs, so drain and
post-flip execution do not depend on which runtime holds leadership.
Promotion gives each queue lane its own short transaction and hands a lane
whose enqueue lock stays busy to a dedicated waiter, so a hot queue delays
neither other queues' promotion nor rescue
(`awa_maintenance_promote_lane_contention_total` counts the hand-offs). Every
worker dispatches and heartbeats its own attempts. There is no `pg_cron` or
external scheduler.

To contain lock pressure or an incident in reclamation without stopping the
fleet, `awa control halt --reason '..'` stops rotation, prune, rollups and
cleanup while dispatch, promotion and rescue continue. Check `awa control
status`: only `halted` means every live runtime has observed it and drained;
`unconfirmed` or `degraded` names the runtimes that have not. Storage grows
during a halt, so lift it soon with `awa control resume --halt <halt_id>`.
Halt and resume need the operator grants in
[runtime controls](../../docs/runtime-controls.md).

`maintenance_leader(false)` (Python `maintenance_leader=False`) keeps a runtime
out of leader election. Keep at least one live runtime without it, or
promotion, rescue and prune stop: `leader_eligible_runtimes` in `awa control
status` must be above 0. Use it for runtimes whose handlers can hold the whole
pool: maintenance shares the leader's pool, and a leader without a connection
for 10 seconds hands over only if another live runtime may lead.

Late completions from a rescued attempt lose against the newer attempt via the
`run_lease` guard, so rescue never double-commits. Set `heartbeat_staleness`
(default 90s) to at least 3× the heartbeat interval; detection latency is
roughly `heartbeat_staleness + heartbeat_rescue_interval`.

On queue storage a killed runtime's open claims stop the claim ring rotating
until rescue closes them. Rescue drains such a backlog in passes of 500-attempt
batches, bounded by `rescue_pass_budget` (1s) and `rescue_pass_max_rows`
(5000), with the next pass a second later while a backlog remains.
Stale-heartbeat rescue runs extra batches and early passes only after runtime
snapshots support a full settled staleness window. Steady evidence may predate a
stall; it is a sampled heuristic, not proof that an owner has exited. An
unconfirmed phase requires
`3 × max(runtime_snapshot_interval, 1s) < heartbeat_staleness`; 5-second
snapshots with 12-second staleness skip that phase and can accelerate rescue of
stale live claims. See
[rescue backlog](../../docs/configuration.md#rescue-backlog) for cutoff and
sampling limits. The ordinary first batch keeps its configured interval. This
evidence needs `heartbeat_rescue_interval` below half of `heartbeat_staleness`;
at the defaults acceleration usually starts 3–3.5 minutes after a runtime's
last snapshot. Leadership changes reset the evidence window. Zero for either
rescue pass control keeps one batch per ordinary interval. Retried jobs retain
their backoff, and due times can cluster; the pass row cap does not cap
promotion throughput. Watch `awa.maintenance.rescue.pass_size` (by
`awa.rescue.pass_end`) and `awa.maintenance.rescue.oldest_attempt_age`,
filtering to the current leader.

Finished handlers retry durable finalization for up to 120s from the first
finalize attempt when database writes are unavailable, including connection,
pool-acquire and read-only-session errors. Recovery requires a writable endpoint
and usable pooled connections; a DNS change alone does not redirect existing
read-only sessions. Monitor
`awa.completion.reconnect_retry` for outages or pool pressure. Pending durable
finalizers are bounded by the larger of worker capacity and twice the configured
completion batch size times completion shards (one flushing and one queued batch
per shard). A full budget backpressures returning handlers, retaining at most one
additional saved result per worker. Shutdown drains finalizers with handlers until the drain
deadline. Rescue can still win first, and expired/cancelled finalization falls
back to rescue, so keep handlers idempotent. A stale reply after an availability
error may mean the first finalize committed or another actor closed the lease;
completion metrics and lifecycle hooks are best effort in that case.

Health signals:

- Runtime listener (opt in via `AWA_HEALTH_ADDR`): `GET /healthz` liveness (200
  even while draining) and `GET /readyz` (503 with failing checks:
  postgres_connected, schema_version, schema_compatible, poll/heartbeat/
  maintenance loops, shutting_down). `leader` is informational and never gates.
  The listener has no TLS or auth — keep it off public ingress.
- `awa health [--json]`: database-only readiness (reachable, schema migrated for
  this binary, fleet heartbeat counts). Exit 0 ready, 1 unreachable or
  unmigrated.
- Worker utilization (0.7+): `sum by (awa_job_queue) (awa_queue_worker_in_use)
  / sum by (awa_job_queue) (awa_queue_worker_capacity)`. Waits climb steeply
  once a queue stays above about 0.8; add `max_workers`, and put job kinds with
  very different service times on separate queues. Weighted-mode capacity counts
  the whole overflow pool, so a queue can be saturated at a low ratio while
  other queues hold overflow permits; check its backlog too. See
  [sizing workers from utilization](../../docs/configuration.md#sizing-workers-from-utilization).
  For a queue short of lanes rather than workers, follow
  [scaling a hot queue](../../docs/concepts/scaling-a-hot-queue.md); do not
  raise `queue_stripe_count` above 1, which is deprecated (#752).

On Kubernetes, set `terminationGracePeriodSeconds` above the shutdown drain
timeout (e.g. 40s for a 30s drain) so a leader finishes draining before SIGKILL.

## Dead-Letter Queue

The DLQ is a separate physical table, not a job state; a DLQ'd job cannot be
claimed until retried out. It is per-queue opt-in, set on the workers that serve
the queue (Rust `dlq_enabled_by_default` / `queue_dlq_enabled`, Python
`start(dlq_enabled_by_default=...)` or `dlq_enabled` in a queue dict), with a
default 30-day retention pruned by the maintenance leader. `dlq_reason` is
`max_attempts_exhausted`, `terminal_error`, `heartbeat_stale`,
`deadline_exceeded`, `callback_timeout`, or the reason passed to `awa dlq move`.

A poison job (one that crashes, hangs or panics on every attempt) stops after
`max_attempts`: crash and deadline rescues spend attempts like handler errors.
To contain one, `awa job cancel <id>` it or `awa queue pause` its queue, ship
the fix, then `awa dlq retry-bulk --queue <q> --kind <kind>`.

To wait for running jobs before a deploy or upgrade window, pause the queues and
run `awa queue await-drain --timeout <seconds>`: it exits 0 once nothing runs
and 2 on timeout. It watches every queue unless `--queue` names some, and each
partition of a `PartitionedQueue` needs naming.

```bash
awa dlq depth --queue emails
awa dlq list --queue emails --limit 20
awa dlq list --queue emails --reason heartbeat_stale   # exact dlq_reason
awa dlq retry <id>                       # resets attempt/lease, re-runs
awa dlq retry-bulk --queue emails        # bulk; --all required with no filter
awa dlq purge --kind SendEmail           # destructive; --all required if unfiltered
awa dlq purge --kind SendEmail --wait    # wait for the batch operation to finish
```

- Retry resets the job to `attempt=0`, `run_lease=0` on the runnable path with
  its stored queue/priority and immediate `run_at`. Use the programmatic retry
  APIs to override those.
- `retry-bulk` and `purge` submit a `retry_from_dlq` / `purge_dlq` batch
  operation (`submitted_by: "cli"`) and print its id; nothing changes until a
  worker's maintenance leader applies it. Follow it with
  `awa batch-ops get <id>`, or pass `--wait` to poll until it finishes and
  print processed/skipped/errored (non-zero exit if it fails).
- Python's `bulk_retry_from_dlq` and `purge_dlq` submit the same operations
  (`submitted_by: "python"`) and return them. `purge_dlq_before` purges in one
  transaction up to a `before_id` / `before_dlq_at` cursor (one is required)
  and returns a count.
- `retry-bulk`, `purge`, and `move` require `--all` when no filter is given —
  the guard against reviving or wiping the whole DLQ. Purge is unrecoverable;
  prefer `retry-bulk` if you might want the data back.
- A DLQ row whose unique key's states include `failed` holds that key, so a new
  job with the same key is refused as a duplicate while the row exists. Purging
  the row, by `purge`, by ID or through DLQ retention, releases the key in the
  same transaction. 0.6 before 0.6.19 and 0.7 before 0.7.0-alpha.2 left the key
  claimed after a purge.
- Enabling `dlq_enabled` does not retroactively move existing `failed` rows.
  Move them explicitly with `awa dlq move --reason ... [--all]`.
- `awa dlq list`, `retry-bulk` and `purge` take `--reason` (exact `dlq_reason`)
  and `--cron` (the schedule that enqueued the job) beside the other filter
  flags; either alone scopes a bulk action without `--all`. In JSON filters
  they are `dlq_reason` and `cron_name`; over HTTP, `reason=` and `cron=`.
- `GET /api/dlq/reasons?queue=&kind=&limit=` groups the DLQ by reason, queue
  and kind (`count`, `oldest`, `newest`), largest first, to triage which
  failure to retry or purge.

For large sets, run bulk actions as durable batch operations, which the
maintenance leader applies a chunk per transaction with progress, cancellation
and retention:

```bash
awa batch-ops preview --op-kind retry_from_dlq --filter '{"queue":"emails"}'
awa batch-ops submit  --op-kind retry_from_dlq --filter '{"queue":"emails"}'
awa batch-ops submit  --op-kind purge_dlq --filter '{"kind":"SendEmail"}'
awa batch-ops get <id>                    # state, processed/skipped/errored
awa batch-ops cancel <id>
```

- Kinds: `retry`, `cancel`, `discard`, `move_to_dlq` (spec `{"reason":...}`),
  `retry_from_dlq`, `purge_dlq`, plus `set_priority` and `move_queue`. Each
  accepts only the states it can act on; `retry_from_dlq` and `purge_dlq` act
  on DLQ rows only.
- The admin UI's Dead letters "retry/purge all matching" buttons and
  `POST /api/dlq/retry-matching` / `/purge-matching` submit a `retry_from_dlq`
  / `purge_dlq` operation and answer `202` with it; follow it on its operation
  page (`/batch-ops/<id>`) or with `awa batch-ops get`. Nothing changes until a worker's
  maintenance leader runs it. `awa dlq retry-bulk` and `purge` submit the same
  operations.
- A `dlq_reason` filter is refused by every kind but `retry_from_dlq` and
  `purge_dlq`, since the others act on no dead-lettered job. A filter with
  several tags or states, `dead_lettered`, `cron_name` or `dlq_reason` is
  refused while a live runtime is older than 0.7.0-alpha.2, which would ignore
  them and act on more jobs.
- `GET /api/batch-ops` returns the newest 50; page back with the last row's
  `before_submitted_at` and `before_id`. `GET /api/batch-ops/<id>` answers 404
  for an unknown or malformed id.
- An item whose row another transaction holds stays pending and is retried on
  a later chunk; one whose retry hits a unique key held by a newer job is
  recorded `errored` and the rest proceed.
- An older maintenance leader marks an operation of a kind it doesn't know as
  failed, so submitting `retry`, `cancel`, `discard`, `move_to_dlq`,
  `retry_from_dlq` or `purge_dlq` is refused, naming the runtimes, while a live
  runtime reports a version older than 0.7.0-alpha.2. Finish the rollout and
  submit again once stopped runtimes are no longer live: their `last_seen_at`
  is older than three snapshot intervals (at least 30 seconds). Their rows stay
  in `awa.runtime_instances` for a day, so don't wait for them to disappear.

## Cron

The default CLI cron surface includes `list` and `remove <name>`. Pause, resume, and
trigger are admin operations (the web UI and admin API, and the Python client),
not the CLI. Only the maintenance leader evaluates due schedules; enqueue is
atomic and re-checks `paused_at` inside the same statement, so a pause races
cleanly against a fire — a pause takes effect even if it lands between the
evaluator's read and the enqueue. Schedules are declared in application code;
for timezone and missed-fire (`coalesce`/`catch_up`) semantics, see the
`awa-jobs` skill.

### Owned schedules (v045+)

Use current operator clients. `awa cron plan OWNER` explains fleet capability,
manifest disagreement, zero-live refusal, conflicts, grace, and retirement
candidates. `--manifest PATH` previews a JSON array of proposed definitions
without publishing it; an invalid schedule in it is an error. `cron adopt NAME OWNER` (optionally
`--expected-owner OLD` for transfer), `cron retire NAME`,
`cron retire-owner OWNER`, `cron restore NAME`, and `cron restore-owner OWNER`
default to dry-run; `--apply`
commits and `--actor LABEL` identifies the operator. The web UI provides previews
and Apply too. Restore-owner restores only retired rows, preserving pause and
starting their evaluation from now. Owned/retired rows cannot be physically removed.
Reintroducing a retired desired name does not fail startup, but it remains inert
until restoration. Plan/preview reads do not hold the evidence writer lock;
apply rechecks the decision. Actions reset only affected owners, including both
sides of an ownership transfer.

A retired schedule differs from pause: no current automatic/manual firing,
no resurrection by registration, and explicit restore starts from now without
replaying retired time. Legacy automatic enqueue and UPSERT honor the database
fence; legacy manual-trigger clients are outside this operator contract. Zero
live declarations never auto-retire an owner. Use retire-owner explicitly to
decommission a fleet. Keep the v045 snapshot trigger installed; it serializes
legacy evidence publication with retirement without locking job heartbeats.

## Storage Transitions

`awa storage status` is the source of truth: it reports the transition state
(`canonical` → `prepared` → `mixed_transition` → `active`), current/active/
prepared engine, backlog, blockers, and `can_finalize`. Drive transitions with
the storage commands so routing, drain, readiness, and interlocks move
together — never by swapping which workers you run.

```bash
awa storage status
awa storage prepare --engine queue_storage
awa storage enter-mixed-transition        # needs a live queue_storage_target runtime
awa storage finalize --check              # dry run: exit 0 ready, exit 2 blocked
awa storage finalize --wait               # poll until gates stay clear
```

On builds carrying #457, `storage enter-mixed-transition --quiesced` permits a
stopped fleet to flip without a target runtime. Stop all workers and keep them
stopped until it returns; any fresh heartbeat refuses the command. A stale
heartbeat is not a fence against a paused worker returning. Canonical backlog
is preserved and still blocks finalize: drain it before stopping for a role-free
cutover, or retain explicit canonical drain workers afterward. Follow the
[quiesced upgrade procedure](../../docs/upgrade-0.5-to-0.6.md#quiesced-alternative-to-the-witness-runtime).
On builds carrying #462, callback resolution falls back to canonical jobs only
during mixed transition, preserving lease fencing and transaction atomicity.
Both fixes need a 0.6 backport for unfinalized clusters; installing 0.7 first is
not a supported workaround.

Dangerous operations:

- `prepare-queue-storage-schema --reset --schema awa` is refused — it would drop
  the migration-owned `awa` schema (schema_version, runtime_instances, …) and
  leave the database unrecoverable. `DROP SCHEMA awa CASCADE` is not a supported
  operator action.
- The transition is a one-way door once queue-storage work is accepted:
  `storage abort` is rejected once rows exist in the new tables. Recovery is
  `finalize` or database restore.
- `flip-ring-authority` is one-way; it refuses without `--force` while any
  fresh-heartbeat runtime is not known to be flip-aware (an unknown or
  unparseable runtime version counts as not flip-aware).
- `rebuild-terminal-counters` is for counter-drift incidents and is best run on
  a quiesced fleet.

While the transition is unfinalized, a canonical attempt that re-schedules itself (snooze, retry backoff, `RetryAfter`) leaves the canonical plane rather than returning to canonical `scheduled_jobs`, so the drain converges even for handlers that snooze on every run instead of completing (#456). The ordinary outcome is a fresh-id row in the prepared queue-storage schema's `deferred_jobs`. If a newer duplicate owns a unique claim required by the destination state, the old attempt instead becomes cancelled terminal evidence with `rescheduled as duplicate`; it is not executable and the newer holder wins. If `finalize --wait` sits at a flat non-zero backlog while jobs are executing, you are on a build without that fix.

Rings rotate only when active — a frozen generation on an idle queue is healthy.
The condition to alert on is a frozen generation *with* accumulating rows
(`skipped_busy`): a pinned ring, almost always caused by a long-held snapshot.

A lane nobody claims also pins the queue ring: queue prune skips the oldest sealed slot with reason `queue.pending_ready` while any lane has ready rows there past its claim cursor, so a paused queue, a queue with no workers, or a lower priority starved under strict priority (`priority_aging_interval` of zero) stops reclamation for every queue. `awa.maintenance.prune.pinned_ready_age` (by `awa.job.queue`, `awa.job.priority`, `awa.queue.enqueue_shard`) and a leader warning name the lane and the age of its oldest pending row; alert when it stays above an hour. Without parked slots (below), only a claim on that lane releases it: turn priority aging on, resume the queue, or run workers for it. Moving or reprioritising the jobs leaves them pinning the slot, and so does cancelling them out of lane order; `drain_queue` or one `bulk_cancel` of the lane releases it. See [queue ring stops wrapping behind an unclaimed lane](../../docs/troubleshooting.md#queue-ring-stops-wrapping-behind-an-unclaimed-lane).

An attempt that runs, or waits on a callback, for longer than a trip round a ring (about 80 seconds under load) pins it too: prune reports `queue.active_leases`, `queue.unclosed_claim_refs` or `claim.open`. Without parked slots, only its end releases the ring. See [ring stops wrapping behind a long-running attempt](../../docs/troubleshooting.md#ring-stops-wrapping-behind-a-long-running-attempt).

From v071, parked slots contain both. A new database has them on (v079); a database used before, or a custom schema, has them off. Once every live runtime is on 0.7.0 or later (prereleases are refused), the schema owner enables them in a `READ COMMITTED` transaction with `SELECT awa.configure_ring_parking('awa', true)`; pass `false` to stop further moves. They need receipt mode, and from v076 work with v066 compact claim routing on or off. When a ring is full, the leader moves a lane that has stood still for a minute, and attempts older than a minute, out of it. Jobs keep their order and attempts go on running. `awa.maintenance.prune.parked_rows` and `awa.maintenance.prune.parked_attempts` count the moves. Halting `maintenance.prune` stops them. Roles granted access after enabling also need it on the `_1000` and `_1001` partitions, `parked_slots` and `ring_parking_state`. See [parked slots](../../docs/parked-slots-and-claim-routing.md#parked-slots).

## Prune Lock Timeout

Compare `awa_maintenance_prune_attempts_total` by ring and outcome with
`awa.ring.generation`. A `blocked` prune rolls back and retries on a later
tick. `already_pruned` is healthy: this leader has pruned the oldest slot and the ring has
not rotated since, because it is idle or its current slot is still filling. If `pruned` and generation stop advancing, [sample lock holders](../../docs/troubleshooting.md#ring-prune-stays-blocked-under-claim-load).
Check long transactions and overlapping claimers. Bound or move reporting
queries and check claim p99 before adjusting the timeout. Lengthening the
rotation interval does not resolve lock contention. The pinned-ready gauge
can be stale while prune is blocked. Repeated `skipped_active` outcomes can
cause `backed_off`.

`ClientBuilder::prune_lock_timeout` (Python `queue_storage_prune_lock_timeout_ms`)
sets the first wait (10 ms by default). Queue prune doubles the exclusive
wait up to 310 ms and claim prune up to 320 ms. A longer base takes
precedence. If the base is below 310 ms, queue prune can retry twice at
the ceiling with reader gaps of 310 and 450 ms. Queue prune waits on
`ready_segments` and takes the other partitions with `NOWAIT`. A busy
child during the writer freeze ends the prune. During the exclusive
upgrade a segment timeout or busy child releases all exclusive locks
before retrying from the segment. The writer freeze stays in place.
Keep the longest wait below `deadlock_timeout`. Allow for four waits in a
claim prune statement (1,280 ms by default) under any enabled
`statement_timeout`. Startup warns if either budget reaches its limit.
Neither bounds the whole prune.

Every queue in a database shares one queue ring, one claim ring and one
maintenance leader, so one stuck lane or a claim-heavy workload stalls
reclamation for all of them. The isolation boundary is a separate database,
not a separate queue-storage schema (a database has one active schema); see
[storage isolation](../../docs/deployment.md#storage-isolation).

## Ring Rotation Cadence

For queue storage, `ClientBuilder::ring_rotation_cadence` seals a slot after a
five-second observed fill window once it holds 256 rows, at a 2 MiB total
physical-size target, or after 60 seconds regardless of rows, by default. Python
exposes `queue_storage_rotate_min_slot_age_ms` and
`queue_storage_rotate_target_slot_bytes`, plus `queue_storage_rotate_min_slot_rows`
and `queue_storage_rotate_max_slot_age_ms` (row floor before the age window seals,
and the ceiling that seals regardless). A zero byte target disables the size
trigger, a zero row floor disables the floor, and a zero maximum age disables the
ceiling. A row floor needs a size target or a ceiling, and a queue-storage client
refuses to build without one: lease rows are deleted as attempts finish, so a lease slot may
never reach the floor. A zero minimum age, or Rust `RingRotationCadence::EAGER`,
permits sealing each tick whatever the other settings.
Rust cadence and claim-interval overrides survive `queue_storage` calls in either order.
Empty slots bypass the fill window so reclamation can continue after drain.
Leader changes reset the local monotonic fill timers; the 60-second ceiling counts from when the slot opened on the database clock, so it still applies. The size is sampled and
can be exceeded by bursts or blocked reuse; use actual retained storage and
blocked-prune metrics for capacity planning. It is not a retention policy or
storage limit. Queue prune lock contention retries on the next decision tick;
active-data gates retain exponential backoff. Persistent contention can still
stall reclamation. See `docs/configuration.md` for the scheduling contract.

## Managed Postgres

Prefer PostgreSQL 18 where available; PG17 on some managed platforms caps
throughput because readers queue behind the ring-rotation `ACCESS EXCLUSIVE`
lock. Size for steady-state completion rate, not burst.
PostgreSQL 19 passes the full test suite but has not been measured on a
managed platform. It holds about half as many locks per unit of
`max_locks_per_transaction` as earlier releases, so double a value carried
over from 18; migrations across many queue-storage schemas need the room.

- **MVCC discipline is the biggest footgun.** Any long-held snapshot — `idle in
  transaction`, a BI tool, `pg_dump`, a stuck migration — pins the database-wide
  horizon and blocks vacuum *and* Awa ring prune across every table. Keep
  analytical readers on a replica; bound roles with
  `idle_in_transaction_session_timeout` and `statement_timeout`; alert on
  `pg_stat_activity.xact_start` age.
- **Pool sizing.** `max_connections >= sum(queue claimers) + 5`, plus headroom
  for handler SQL, producers, and admin. Each runtime (client) holds one LISTEN
  connection for enqueue wakeups and one for admin cancels; the leader holds
  one advisory-lock connection. Every pooled connection is a backend holding
  tens of MB of caches once warm. sqlx reuses the longest-idle connection
  first, and an awa runtime uses its pool several times a second, so every
  connection stays busy enough that `idle_timeout` rarely fires. Set
  `max_lifetime` (for example 5 minutes) to recycle connections: the pool can
  then shrink toward what concurrent demand needs, never below
  `min_connections`, and ongoing queries open replacements. In Python pass
  `max_lifetime_seconds=300` to `awa.Client` or `awa.AsyncClient` (default
  1800; `None` disables it). Never set
  `statement_cache_capacity(0)`: every query is then parsed again, and sqlx
  0.9.0 also leaks a prepared statement per query.
- **DDL creds.** Migrations and custom-schema prep need DDL-capable credentials.
  Cloud SQL IAM service accounts need a one-shot manual `cloudsqlsuperuser`
  grant; AlloyDB grants `alloydbsuperuser` automatically.
- **Role model.** `awa_owner` owns the schema (NOLOGIN); `awa_migrator` runs
  `awa migrate`; `awa_runtime` (least privilege, cannot alter schema) runs
  workers, producers, `awa serve`, and CLI admin.
- **v047+ migration bundles.** Use `awa migrate` or its generated `--sql`
  bundle rather than an isolated migration tail. Installer replay replaces
  triggers on ring state and queue heads and takes table locks through commit;
  schedule a quiet window, bound `lock_timeout`, and retry the whole transaction
  after a timeout. DDL credentials need ownership of all installed substrates.
- **CDC / logical replication.** Keep the awa schema (and any custom
  queue-storage schema) out of publications: list application tables, or with
  Debezium use `publication.autocreate.mode=filtered` plus
  `schema.exclude.list=awa,custom_queue_schema`, adding every installed custom
  queue-storage schema (replace the example name). Debezium matches each schema
  regex against the complete name; escape regex metacharacters in literal names.
  Alternatively, use `schema.include.list` for application schemas instead of an
  exclusion list; do not set both. See the [Debezium PostgreSQL filter reference](https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-property-schema-exclude-list).
  If Awa is published anyway, schema v047+ works (every table has a replica
  identity); older schemas fail maintenance with
  `cannot delete from table ... does not have a replica identity`. Ring prune
  is a `TRUNCATE`, which publications publish by default. Slot lag can retain
  required WAL; lag alone does not establish an ordinary-table MVCC horizon pin.
  Inspect [`pg_replication_slots`](https://www.postgresql.org/docs/17/view-pg-replication-slots.html):
  `xmin` prevents vacuum from removing affected ordinary-table tuples, while
  `catalog_xmin` protects catalog tuples. Diagnose those horizons separately
  from WAL retention (`restart_lsn`) and consumer progress (`confirmed_flush_lsn`).

## Web Admin UI

`awa serve` is a read/write admin console, not the worker runtime. It has **no
built-in authentication** — treat it like a database admin console and restrict
access with ingress policy, firewall, or private networking. It binds
`127.0.0.1:3000` by default; set `--host 0.0.0.0` in containers, but keep the
default when a login proxy runs in the same pod. `docs/deployment.md` has a worked
`oauth2-proxy` example.

Serve the UI and its API from one address. The API sends no CORS headers and
answers 403 to a change that a browser requests from another origin. Scripts
and other clients that send neither `Origin` nor `Sec-Fetch-Site` are unaffected.
If a proxy rewrites `Host` and the page is on plain HTTP, have the proxy send
`X-Forwarded-Host`.

Run one `awa serve` per database (single-backend by design; `--peer` links are
navigation only, no shared data plane). Use `--read-only` / `AWA_READ_ONLY=1`
for incident read-outs or against a replica — mutation endpoints return 503 and
the UI disables admin actions and says why; read-only is auto-detected against
a read-only connection. Set `--callback-hmac-secret` to verify callback
signatures; for externally reachable callbacks with a private admin surface,
run `awa callbacks serve` instead, whose router has no admin routes.

Managed dashboard views share a per-tab polling scheduler: at most 16 exact
queries and two reads at once. The UI shows retained data as stale on read
failure; authentication failures stop retries until an explicit refresh. Hidden
tabs pause reads and resume with one paced refresh. Selecting jobs pauses that
list; filtered counts refresh on filter change or explicit refresh, not every
poll. The search bar takes `cron:<schedule>` and, on dead-letter views,
`reason:<dlq_reason>` (quote a value with spaces); a schedule's page links to
its jobs, and the Dead letters page lists the commonest reasons, each linking
to its filter, when the server has `/api/dlq/reasons`. A pill in the header says how old the page's data is and turns amber
while some reads fail and red when every read does; the reconciliation interval
is a scheduling policy, not a data-age SLO. Other processes and workers are observed through ordinary timed reads.
A paused queue shows when and by whom it was paused (`paused_at`, `paused_by`
on `/api/queues`). Failed counts differ by view: a queue's `failed` includes
its dead letters, so the UI subtracts the DLQ depth and shows "—" while that
depth is unknown; a kind's `failed` on `/api/kinds` already excludes them and
`dead_lettered` is reported beside it.

Available counts are exact up to 5,000 unclaimed jobs per lane (queue, priority
and enqueue shard). A deeper lane reports its head-sequence depth, which also
counts jobs cancelled or moved out of it. `available_is_estimate` is then true
on `/api/queues`, the UI shows `≈N` and `awa queue stats` shows `~N`;
`total_queued` includes the estimate, and `lag_seconds` is a lower bound.
`GET /api/stats` returns `{"counts": {<state>: n}, "available_is_estimate":
bool}`; 0.6.16 and earlier, and 0.7.0-alpha.2, return the bare state map, so
scripts must read `.counts`. Don't alert on small changes in an estimated count.

See [admin observation](../../docs/admin-observation.md) for cache metadata and
the remaining strict-read/server-deadline validation requirements.

`awa serve` caps every admin query at 60 seconds (`--statement-timeout` /
`AWA_STATEMENT_TIMEOUT`, in seconds; `0` keeps the server's setting). Postgres
keeps running a query after its HTTP request is abandoned, so this cap is what
stops repeated dashboard polls from piling up slow queries. When embedding
`awa_ui::router` in another service, build its pool with
`awa_ui::admin_pool_options(PgPoolOptions::new())` and
`connect_with(awa_ui::admin_connect_options(url.parse()?, Some(timeout)))`.
The release hook recovers connections whose request was dropped mid-query;
without it, a cancelled query can leak the pool slot over TLS.

`GET /api/stats/outcomes?minutes=&bucket=[&queue=][&kind=]` counts the dead letters still in the DLQ per bucket of their `dlq_at`, from the window start (`dead_lettered_covered_since`); retrying or purging a dead letter deletes its row, so past buckets go down and the series is not an arrival count. It assumes DLQ retention (30 days by default, configurable per queue, not recorded in the database) is longer than the window, at most 24 hours. Its completed, failed and cancelled series and `covered_since` are reserved and null on both engines: queue-ring prune and canonical cleanup record no time at which terminal rows leave, so no retained count can be told complete. `GET /api/stats/timeseries` is deprecated; the UI no longer reads it.

`GET /api/stats/attention[?callback_minutes=]` counts running jobs past their deadline (`past_deadline`), running jobs whose last heartbeat, or claim before the first heartbeat, is older than three heartbeat intervals (`stale_heartbeat`, threshold in `stale_after_ms`), both as `stuck`, and jobs waiting for a callback whose timeout falls within `callback_minutes` (default 10) or has passed (`callback_timeouts`, with `callbacks_overdue`), each with up to five example job ids, on both engines. The interval is the longest a live runtime reports (`heartbeat_interval_source: "runtime"`), else the 30-second default. A lasting `past_deadline`, `stale_heartbeat` or `callbacks_overdue` count means rescue is not reaching those jobs: check the maintenance leader. Per-schedule last-fire outcomes are not reported. The Overview's Stuck running tile and its callback item read it and link to the example jobs.

## Before You Finish A Change

1. Confirm the resolved target and that you are on the intended context.
2. For a schema change, run `awa migrate --sql --pending` and read the plan.
3. For a storage or upgrade step, run `awa storage status` (and `finalize
   --check`) before and after.
4. Verify `awa health` and `/readyz` across the fleet, not just one worker.
5. Read the matching-version upgrade doc for gates, rollback limits, and
   ordering specific to the pair you are moving between.
