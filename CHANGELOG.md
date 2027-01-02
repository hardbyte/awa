# Changelog

Notable changes between releases. Detailed migration notes for storage transitions live in [`docs/upgrade-0.5-to-0.6.md`](docs/upgrade-0.5-to-0.6.md).

## [Unreleased]

## [0.6.24] — 2027-01-02

Recommended for everyone on 0.6, and most of all before you upgrade to 0.7. About 10 minutes after the last 0.6 worker stops, 0.7 moves the storage rings to its own bookkeeping, and no 0.6 worker can clean up storage after that. Earlier 0.6 workers ran on regardless. If one of them led maintenance, storage grew, and 0.7 workers couldn't take over.

### Upgrading

**From 0.6.23,** there is nothing to migrate. From an earlier release, follow the notes of [0.6.23](https://github.com/hardbyte/awa/blob/v0.6.24/CHANGELOG.md#0623--2026-12-29).

- **Old and new versions run together, in any order.** To go back, start the earlier version again and leave the database as it is.
- **If you plan to move to 0.7, put every 0.6 worker on 0.6.24 first.** The check is in the worker, so an earlier 0.6 worker still doesn't notice the change.
- **Watch `health_check()`.** A worker that stopped by itself is unhealthy, and the log says why. Restarting 0.6.24 doesn't help, because it then refuses to start: replace it with a 0.7 worker.

### Added

- **A 0.6 worker no longer runs on storage that 0.7 has taken over.** This needs no migration. A database that 0.7 has migrated but not switched yet still takes 0.6 workers, so you can go back to 0.6 until then.
  - `start()` fails with an error that says to use 0.7, in Rust and as `awa.ValidationError` in Python.
  - A worker that is already running looks every 10 seconds by default. This matters for one that was suspended or cut off from the database while 0.7 made the change, or if an operator forced it. It logs an error, takes no more jobs and hands maintenance over. Its running jobs get the same cancellation signal as on a shutdown, and can finish. The process stays up, and `health_check()` reports it unhealthy.
  - Python logs that error to the `awa` logger, which prints to stderr if you have no logging set up.

### Fixed

- **A maintenance leader without free connections hands over.** Jobs that held every connection of the leader's pool stopped promotion, rescue and ring rotation for every queue. After 10 seconds without a connection, the leader now lets another live runtime take over. This needs the table that `awa migrate` adds since 0.6.17; without it the leader stays, as before.
- **Draining a queue no longer cancels a job that its callback has just resumed.** Such a job is running, and the drain now leaves it alone. This covers `awa queue drain`, `awa serve`, Python and Rust, on queue storage. No migration.
- **`admin::drain_queue` in Rust no longer leaves behind a job that is coming due at that moment.** It skipped a scheduled or retryable job while it was being promoted, and the job ran later. It now waits for a job that another transaction has locked, and fails after 10 seconds. It also stops waiting after 10 seconds for a job whose callback is being handled, where it used to wait without a limit. The batched drain behind the CLI, `awa serve` and Python already waited for scheduled jobs. No migration.

## [0.6.23] — 2026-12-29

Recommended for everyone on 0.6, and most of all if you cancel or move scheduled jobs, or if your jobs collect long error histories. A cancelled job could still run, and `awa serve` could grow past 1 GB while it listed or retried jobs that had failed many times.

0.6.22 reached crates.io but not PyPI, and it has no Docker image. If you use Awa from Python, the CLI or Docker, this release also brings you everything in [0.6.22](https://github.com/hardbyte/awa/blob/v0.6.23/CHANGELOG.md#0622--2026-12-25), so follow the notes for 0.6.21 below.

### Upgrading

**From 0.6.22,** there is nothing to migrate.

**From 0.6.21 or earlier:**

- **Run `awa migrate`.** The schema version does not change. It replaces the function behind the `awa.jobs` view with a faster one, and earlier 0.6 workers run the same before and after it.
- **Inserts from Rust and Python now refuse `args` and `metadata` nested more than 100 levels deep.** Workers can't read a job back from about 128 levels.
- **A unique job can now end as cancelled with `claimed as duplicate`.** This happens only when its `states` name `running` but leave out `available`, and an identical job holds the key. Before, it stopped the queue.
- **Coming from a release before 0.6.21, also read the notes of each release in between.**

**From any 0.6 release:**

- **If a script reads errors from the HTTP job lists, change it before you upgrade `awa serve`.** `GET /api/jobs` and `GET /api/dlq` now return at most 5 errors for each job, the latest ones. Read `GET /api/jobs/{id}` or `GET /api/dlq/{id}` for all of them. The CLI, Python and Rust still return every error.
- **Upgrade everything that cancels jobs or changes their queue or priority, not only the workers.** The bug affects queue storage, and the fix is in the process that sends the cancel or the change: your application, the CLI, `awa serve`, or a worker that runs batch operations. One on an earlier release keeps the bug until you upgrade it.
- **Old and new versions run together, in any order.** To go back, start the earlier version again and leave the database as it is.

### Changed

- **`awa serve`'s job lists send only each job's latest 5 errors** (#1071). `GET /api/jobs` and `GET /api/dlq` sent whole error histories, which have no limit: ten clients that listed 100 jobs with 1,000 errors each took `awa serve` to about 1 GB, now under 30 MB. PostgreSQL drops the older entries. `GET /api/jobs/{id}` and `GET /api/dlq/{id}` still return them all, and so do the CLI, Python and Rust. An API client that reads `errors` from a list sees at most 5 entries. No migration.

### Fixed

- **A job cancelled at the moment it comes due no longer runs as well.** A cancel that met the promotion of a scheduled or retried job, a move of the job to another queue or priority, or priority aging could report success while a worker ran the job, which was then recorded as both cancelled and completed. If a worker takes the job first, the cancel now stops that attempt, as it does for any running job. In the same moment, changing a job's queue or priority could run it twice, and cancelling one could report it as not found. No migration.
- **Retrying dead letters in bulk no longer makes `awa serve` grow with their error histories.** Each batch of up to 1,000 jobs was read whole, and an error history has no limit. With 1,000 errors a job, 16 bulk retries of 300 jobs took `awa serve` to 1.8 GB, most of it freed memory that the process kept; 3,500 jobs with 25 errors each took it to 180 MB. PostgreSQL now moves the jobs itself, and in the same tests the server stays under 60 MB and 20 MB. This covers `POST /api/dlq/bulk-retry`, `awa dlq retry-bulk`, Python's `bulk_retry_from_dlq` and the Rust functions behind them. A dead letter whose arguments or metadata a worker can't read, such as a number `1e400` from SQL, also keeps them, where a retry used to replace them by a note. No migration.
- **`awa.queue.lag` falls back to 0 when a queue drains** (#1074). The maintenance leader recorded no value for a queue without available jobs, so the gauge kept exporting the last age it saw: the dashboards showed a waiting job that was gone, and the queue lag alert could keep firing. No migration.

## [0.6.22] — 2026-12-25

Recommended for everyone on 0.6. It fixes three ways one job could stop its whole queue, and jobs that ran again or lost their outcome although their handler had finished.

### Upgrading

- **Run `awa migrate`.** The schema version does not change. It replaces the `awa.jobs` view's function with a faster one, and earlier 0.6 workers run the same before and after it. The other fixes are in the package.
- **Upgrade workers in any order, with old and new ones running together.** A queue that one of these bugs stopped runs again as soon as an upgraded worker serves it. To go back, start the earlier workers again and leave the database as it is.
- **Inserts from Rust and Python now refuse `args` and `metadata` nested more than 100 levels deep.** Workers cannot read a job back from about 128 levels, and the limit leaves a margin.
- **A unique job can now end as cancelled with `claimed as duplicate`.** This happens only when its `states` name `running` but leave out `available`, and an identical job holds the key. Before, it stopped the queue.

### Fixed

- **Reads of jobs no longer slow down sharply as finished jobs pile up.** A slow read also holds back storage cleanup until it ends. Run `awa migrate` for the first fix; the schema version does not change, and earlier 0.6 workers run the same before and after it.
  - A read of the `awa.jobs` view could compare every retained job with every batch of completions. With 200,000 retained jobs, a count that ran for over 45 seconds takes about 2.5. The view returns the same rows. It still reads every retained job, whatever the `WHERE` clause, so prefer the admin API or `awa job` on a busy database.
  - `QueueStorage::queue_counts` looked each claim up in the closure ledger: 24 s for the same 200,000 jobs, now about 1 s. Cancelling by unique key without a queue made the same lookups.
  - Looking up one job, which the job list does for each row, read every retained completion batch. It now reads only those in the ring slots that hold the job.
- **Completions no longer slow down as their claim slot fills** ([#721](https://github.com/hardbyte/awa/issues/721)). The check that an attempt had not been closed already could read every closed batch in the claim slot, once per job. It applied to completions that don't take the compact path, such as those of jobs with tags. In a local test, a tagged job completed on its own after 2,000 others took 19 ms instead of 48 ms. No schema change.
- **Queue prune releases unique keys faster** ([#721](https://github.com/hardbyte/awa/issues/721)). Prune looked up a ready row for every finished job in the slot, even without unique jobs, and PostgreSQL compiled the statement first, while the slot's writers waited. It now reads the slot once, and skips this step for a slot without unique jobs. No schema change.
- **A queue no longer stops when its oldest job has waited more than 22 days.** Every claim failed with `smallint out of range` once a waiting job was older than 32,767 priority aging intervals: 22.75 days at the default of 60 seconds. A long pause, a queue without workers or a `run_at` far in the past was enough. The worker now claims such a queue with a longer aging interval. No schema change.
- **One unreadable job no longer stops its queue.** PostgreSQL stores JSON that a worker can't read back, such as 128 levels of nesting or the number `1e400`, and every claim and job list that included such a job failed. No schema change.
  - Such a job now fails on its own, with an error that says which part can't be read. If one of its tags is null, the others are kept, and an infinite `run_at` no longer panics the worker.
  - Inserting `args` or `metadata` nested more than 100 levels deep from Rust or Python now returns a validation error. Null metadata counts as `{}`.
- **What a handler returns or records always settles its job.** These used to fail the final write, so the job stayed `running` until rescue took it, and ran again.
  - A null byte in an error, a cancel reason, a panic message or a progress message is stored as U+FFFD, because PostgreSQL can't store it.
  - `Duration::MAX` works as "never" in `Snooze`, `RetryAfter`, callback timeouts and the times set on `Client::builder`, such as a retention or a deadline. Times are held to 1,000 years. In Python, `Snooze(float("inf"))` works too.
  - Progress metadata and callback payloads with a null byte or more than 100 levels of nesting are refused when they are set, with an error to the caller. A null byte in one job's progress metadata made the heartbeats of the other jobs that were reporting progress on the same worker fail, so they were rescued and ran twice.
- **`insert_many_copy` no longer loses the batch on a connection with no transaction open.** It returned an empty list and stored nothing. It now opens a transaction for the batch. It also accepts a `run_at` past the year 9999, and keeps tabs and newlines at the ends of tags in batches of 2,048 jobs or more.
- **A unique job whose key was taken while it ran keeps its own outcome** (#809, queue storage). If a job's `states` leave out `running`, an identical job can be enqueued and take the key. When the first job then finished in a state that its `states` name, the write failed, and rescue later recorded the job as cancelled ("rescued as duplicate"), even if it had completed. It never reached the DLQ, and an operator could not cancel it. The job now ends as completed, failed or cancelled, or in the DLQ, and the newer job keeps the key. A retry checks the key again. The default states include `running` and were not affected. No migration.
- **Unique jobs that hold their key only while running no longer stop their queue** (#1019, queue storage). If a job's `states` name `running` but leave out `available`, identical jobs can wait together. When a worker claimed a second one, the whole claim failed with `unique conflict`, on every attempt, so no job in that queue ran. The job that loses the key is now cancelled with `claimed as duplicate`, as promotion does, and the rest run. The worker logs it, but no `Cancelled` hook runs. A retry works once the key is free. `QueueStorage::claim_batch` now also moves unique claims (#827). No migration.
- **On the canonical engine, a completed job is no longer left running.** This affects databases that have not finished the move to queue storage. When a completion had to wait for a heartbeat of the same job, it changed nothing. The job stayed `running` until rescue took it, and ran again.
- **On the canonical engine, a `deadline_duration` of zero means no deadline**, as on queue storage. It set the deadline to the moment of the claim, so deadline rescue took every job that was still running at its next pass, and the job ran again or failed.
- **Retrying a cancelled job no longer brings back an old priority.** This could happen to a job that had run, was waiting to run again, got a new priority and was then cancelled. The retry could take the priority of its first run. No schema change.

## [0.6.21] — 2026-12-24

Recommended for everyone on 0.6.19 or 0.6.20 using queue storage, and most of all on PostgreSQL 15 or 16, or if you insert jobs in long transactions, run bulk operations or keep the admin UI open. Those could stop storage cleanup for minutes at a time.

**Check this before you upgrade: a unique key is now released when its job is pruned.** Queue storage used to keep the key for ever, so a job inserted with the default unique options could never be inserted again once it had run. Duplicates that only this refused are now accepted, on a busy queue within seconds of the first job finishing. `by_period` alone does not block them: it puts the period in the key and holds nothing after the prune. If you use `by_period`, or the old behaviour, to stop a job running twice in a period, switch to `InsertOpts::unique_for_period` (Rust) or `unique_opts={"period": ...}` (Python) as you upgrade. The period is held reliably once every worker runs this release.

### Upgrading

- **Run `awa migrate`, on every PostgreSQL version.** The schema version does not change, and 0.6.19 and 0.6.20 workers keep running against the migrated database. It replaces two functions:
  - the one that finds the current queue ring slot during an insert, which held back storage cleanup until the insert's transaction ended;
  - on PostgreSQL 15 and 16, the claim query, which fails there when the job at the head of a lane was cancelled, deleted, moved or reprioritised. Upgrading the package alone fixes neither.
- **Upgrade workers in any order, with old and new ones running together.** Start to rely on `unique_for_period` only once every worker runs this release. To go back, start 0.6.20 workers again and leave the database as it is. They no longer release unique keys at prune or keep `unique_for_period` holds.
- **Allow two more pool connections on the maintenance leader.** Any worker can become the leader.
- **Keys that earlier releases left behind clean themselves up.** The maintenance leader deletes them in the background once it runs this release. To do it at once, run `awa storage release-unique-claims`; add `--dry-run` to count them first.
- **If you plan to move to 0.7, run this release on every worker first.** Earlier 0.6 workers fire cron schedules late once the database has the 0.7 schema.

### Changed

- **A unique key is released when its job is pruned** ([#577](https://github.com/hardbyte/awa/issues/577), ADR-057). Queue prune left the key claimed for ever, so with the default options, which count `completed`, a job could never be inserted again once it had run. Now the key is free as soon as the completed job is pruned, which on a busy queue can be seconds after it finished. If you relied on the old behaviour to refuse duplicates for a while, including with `by_period`, switch to `InsertOpts::unique_for_period` or `unique_opts={"period": ...}` when you upgrade. Holds are reliable once every worker runs this release. No migration.
- **A cancelled or moved lane releases the queue ring in seconds, not minutes (#800).** The maintenance leader stepped a pinning lane's claim cursor over at most 4,000 positions per read, and reads ran when queue prune was skipped or at least every 15 seconds while prune backed off, so a large lane was released at about 500 rows per second. Each read now advances every pinning lane whose first pending row is spent, however many lanes with a live row have waited longer, 1,000 positions per short transaction as before. The lanes take those windows in turn: each gets one per read, unless that round takes more than two seconds, and then they keep taking turns until 400 ms, or half the queue rotation interval if that is shorter, has passed, checked between windows. A lane stops at the first window that reaches a row that can still be claimed. When it used the whole budget and moved a cursor the next read runs on the next queue rotation tick. Reads run only on rotation ticks, so the advance gets one read's budget per rotation interval: at a 60 s interval, about 400 ms per minute. Queue prune keeps its own backoff, so it does not retry its `ACCESS EXCLUSIVE` request more often. In a 200,000-job lane cancelled newest first, with a 1 s queue rotation interval, the ring was released 530 s after the cancel finished, and now 10 to 25 s after it. `QueueStorage::advance_spent_claim_heads_within` is the time-budgeted call; `advance_spent_claim_heads` is unchanged.
- **A queue whose own lane is starved and keeps queue prune from reclaiming the queue ring is claimed oldest-first across priorities until the lane is released** ([#886](https://github.com/hardbyte/awa/issues/886), [#779](https://github.com/hardbyte/awa/issues/779)). On queue storage, a lower-priority lane of a queue with `priority_aging_interval` zero (strict priority) that stays starved by higher-priority lanes of the same queue pins the oldest ring slot, so storage is not reclaimed for any queue. The maintenance leader has reported such a lane since 0.6.18. Now every runtime that serves a queue reads the lanes pinning the ring every 10 seconds, and escalates a lane above priority 1 once it reads it as `starved` on two consecutive reads: the queue is not paused, a live runtime on queue storage lists it, and the lane's claim cursor did not move between two reads of the same slot at least five seconds apart. That is about 10 to 20 seconds after the pin is first seen. A lane that is being claimed (`advancing`), however slowly, is never escalated, so the ordinary backlog of a healthy queue is unaffected. While a lane is escalated the queue claims with an aging interval of the time since the lane's last ready segment in the pinned slot was written, divided by its priority minus one, at least one second, so every row of the lane in the slot, whatever its `run_at`, reaches effective priority 1 and the slot drains in consecutive claims. The interval is raised, when the queue has a pending lane older than about 4.5 hours, to the age of the queue's oldest pending ready segment divided by 16,384, rounded up to a second: the claim fails once a row's age is more than 32,767 intervals, and the floor keeps the first pending segment of every lane at half that. It cannot see an old row behind younger ones in a lane, such as a retry promoted after a long outage, so a claim that fails with `numeric_value_out_of_range` under an escalated interval is made again at once with the configured interval and the queue is not escalated until the pin is next read, then escalated no shorter than twice the interval that overflowed, doubling on each further overflow while the pin stays in the slot. A queue that is rate limited or out of workers is `starved` too, and is then served oldest-first across priorities as capacity frees. The shorter interval is used only when it is shorter than the configured one, or the configured one is zero. A lane stays escalated until it no longer pins the slot, whatever its cursor does meanwhile, and the configured interval applies again when the queue is paused or unserved, the pin moves to another slot or clears, or the runtime cannot read the pin for 45 seconds. Until then the queue is served oldest-first across priorities for rows older than the lane's last write in the slot. It helps only when the starved rows are older than the heads of the lanes above them, and it changes nothing for a paused queue or one no runtime serves, or for rate limits, permits and `max_workers`. Each runtime pays one pin read every 10 seconds, and while a lane pins the ring two more small indexed queries. Call `ClientBuilder::queue_ring_pin_aging_escalation(queue, false)` (Rust), or set `ring_pin_aging_escalation=False` in a Python queue dict or `PartitionedQueue.queue_configs`, to keep claiming a queue with `priority_aging_interval` alone. No schema change; runtimes before 0.6.21 do not escalate. See [priority aging](docs/configuration.md#escalation-while-a-lane-pins-the-queue-ring).

### Added

- `InsertOpts::unique_for_period` (Rust) and `unique_opts={"period": ...}` (Python) keep a unique key claimed until a fixed window ends, even after the job is pruned (#577).
- The maintenance leader deletes the unique claims that earlier releases left behind for pruned jobs. `awa storage release-unique-claims` does it at once, and `--dry-run` counts them (#577).
- `awa.dispatch.ring_pin_escalated_claims` counts the claims that returned jobs with a shortened aging interval, by `awa_job_queue`.
- `awa.dispatch.ring_pin_escalation_overflows` counts the claims with an escalated aging interval that overflowed on an old row and were made again with the configured interval, by `awa_job_queue`.
- The warning `Queue ring prune is pinned by unclaimed ready rows` carries a `cause` field for its oldest lane: `paused`, `no_runtime` (no live runtime on queue storage lists the queue), `advancing` (the lane's claim cursor moved between two reads), `starved` (it did not), or `unknown` (fewer than two reads in the slot yet, which is what the first warning for a lane says unless the queue is paused or unserved). No metric name or attribute changes.
- `QueueStorage::queue_serving_states` reads whether queues are paused and whether a live runtime on queue storage serves them, `QueueStorage::oldest_pending_ready_ages` how long each queue's oldest pending ready segment has been ready, and `PendingReadyLane::last_write_age` how long ago a pinning lane's last ready segment in the slot was written.

### Fixed

- **The Postgres Grafana dashboard shows the backlog on queue storage.** The backlog tile and the queue depth table read `awa.queue_state_counts`, which only the canonical engine maintains, so they showed 0. They now read the live storage tables.
- **The Postgres dashboard and its queue lag and error rate alerts no longer read `awa.jobs`**, which can take minutes on a busy database and holds back storage cleanup while it runs. The dashboard ran four such reads every 30 seconds. Import both files again. Their datasource role now needs `SELECT` on sequences as well as tables, and the two alert rules name the storage schema: see [`docs/grafana`](docs/grafana/README.md#postgres-read-access).
- **A job claimed at an aged priority no longer runs again after completing** ([#969](https://github.com/hardbyte/awa/issues/969)). A job that waited past `priority_aging_interval` below priority 1 is claimed at a better priority than its lane's. If the attempt had a lease, because it registered a callback or `lease_claim_receipts` was off, its completion looked for the lease under the lane's priority, found none and was dropped as stale. The job was then rescued and ran again. Completion now finds the lease by job and attempt. No schema change.
- A Python handler abandoned by the runtime now stops when it is inside an `asyncio.timeout` that has just expired or a `TaskGroup` that is aborting. Awa skipped its one cancellation request when the task was already being cancelled. The timeout or group then absorbed its own cancellation, so a handler that caught the resulting error carried on and could overlap the job's next attempt (#962). Before Python 3.13, `TaskGroup` itself drops a cancellation that arrives while it aborts.
- Admin available counts no longer read a whole bulk insert. The per-queue `available` count is meant to read at most about 5,000 unclaimed rows per lane, but when one bulk insert put a lane's backlog in a single ready segment, Postgres read and sorted all of it. Rows tombstoned by a cancel, move or priority change are still passed over at one index probe each. No schema change.
- **Queue ring cleanup no longer stops under a large insert, a bulk operation or a busy admin UI** ([#721](https://github.com/hardbyte/awa/issues/721)). A ring that stops turning puts all new work in one partition, which slows claims, completions and the admin UI. Run `awa migrate` to install the first fix. The fixes for bulk operations and admin reads need only the new binaries.
  - Since 0.6.19, an enqueue held a lock on the queue ring's state row until its transaction ended. If a rotation committed during a large `insert_many`, no further rotation could run until that insert finished. The enqueue now releases the row at once. A long open insert still keeps the partitions it wrote to from being pruned.
  - Rotation and prune shared one maintenance loop with cleanup, cron sync and bulk cancel, retry, move and reprioritise scans, and waited for whichever was running. They now have a loop of their own (ADR-051). With the waiting prune described below, a leader can hold two more pool connections.
  - Those scans read a lane's claim cursor again for every ready row. They read it once per lane, which took a scan of 200,000 ready rows from 2 s to 50 ms.
  - Overlapping admin reads could keep a partition locked for as long as a dashboard was open. When prune is blocked, new admin scans and bulk-operation scans wait while those in progress finish and prune runs. If a scan runs for more than 30 seconds, prune gives up and tries again later. Claims, completions, heartbeats and single-job reads never wait for this.
  - The admin read of running receipt claims looked each claim up in the closure ledger. It now collects a slot's closed receipts once, which took a slot of 200,000 claims from 6.3 s to 0.2 s.
  - Prune's backoff counted maintenance ticks, which stretch on a busy database, so a blocked ring could go minutes between tries. It now tries again at the first tick after 32 seconds.
  - Not fixed here: the claim ring, a separate one, can still go minutes without cleanup when many workers are busy, as in 0.6.20.
- **Claims on PostgreSQL 15 and 16 no longer fail when the job at the head of a lane was cancelled, deleted, moved or reprioritised.** Since 0.6.19, on queue storage, every claim on such a queue failed with `WindowFunc not found in subplan target lists`, across all its priorities, until the maintenance leader moved the lane's claim cursor (about 15 seconds with default settings, and longer while pruning is halted). PostgreSQL 14, 17 and 18 were not affected. The `spent_claim_prefix_gaps` schema patch now installs a query those versions can plan and replaces the one 0.6.19 and 0.6.20 installed: run `awa migrate`.
- **A worker that resolves to the canonical engine heartbeats its running jobs** ([#935](https://github.com/hardbyte/awa/issues/935)). The heartbeat service was handed the builder's configured storage instead of the engine `start()` resolved. A default, queue-storage-capable worker that resolved to canonical (the `Auto` role on a database holding a canonical job before its first runtime, or a `canonical_drain` worker during the staged transition) wrote its heartbeats to the queue-storage plane, where they matched nothing. `awa.jobs_hot.heartbeat_at` stayed at the claim time, so maintenance rescued and re-ran every attempt that outlived `heartbeat_staleness`. Workers built with `canonical_storage()` and workers on queue storage were not affected. No migration is required.
- **Cron keeps firing on a 0.6 runtime that is still running when the database is upgraded to 0.7** ([#939](https://github.com/hardbyte/awa/issues/939)). 0.7 adds columns to `awa.cron_jobs`. The maintenance leader listed schedules with a prepared `SELECT *`, so after the migration PostgreSQL rejected it with `cached plan must not change result type` on every connection that had used it, and schedules fired late until the pool replaced those connections. The listing now names its columns. Take this release before migrating to 0.7; the 0.7 upgrade guide has a workaround for earlier 0.6 releases.
- **Ring prune under overlapping claims** ([#721](https://github.com/hardbyte/awa/issues/721)). After a lock timeout, queue prune can give readers two more opportunities to run between capped requests without raising the maximum single wait. Stale receipt rescue now locks row claims before compact batches, matching claim prune. No migration is required.

## [0.6.20] — 2026-12-08

Recommended for everyone on 0.6.19 using queue storage. Rescue no longer cancels a healthy attempt that heartbeated while its rescue was resolving a unique-key conflict, and it no longer skips a dead worker's claim for up to 30 seconds after the claim ring rotates through its slot. The maintenance alerts and gauges added in 0.6.19 now report correctly when no runtime leads, when a queue drops out and when a runtime stops leading. awa now accepts OpenTelemetry 0.33, and `ClientBuilder::meter_provider` lets an application hand awa its meter provider, so an OpenTelemetry version mismatch fails to compile instead of silently losing awa's metrics. The admin UI gets a round of fixes for phone widths, contrast, failed reads, missing pages and batch operation counts. `awa migrate` now restores the prune control row if it has been deleted; a missing row halts pruning across the fleet. There is no schema change: a rolling upgrade from 0.6.19 replaces binaries only, and `awa migrate` applies nothing on a database that still has the row.

### Added

- **`ClientBuilder::meter_provider`** (#912). The client records awa's metrics with the provider the application passes, under the meter name `awa`, instead of the global provider. An application whose `opentelemetry` is a different 0.x version from awa's no longer loses awa's metrics silently: passing its provider fails to compile, and rustc names the two `opentelemetry` versions. The global provider stays the default when none is passed; the admin UI server and the CLI still read it. `scripts/check-otel-range.sh` type-checks the call at both ends of the supported range.

### Fixed

- **`awa migrate` restores a deleted prune control row.** Since 0.6.16 the `maintenance.prune` row in `awa.runtime_controls` gates pruning, and a runtime that cannot read it keeps pruning halted. `awa migrate` only checked that the control tables and functions existed, so it never re-seeded a deleted row, and every runtime logged a warning on each control read: every snapshot interval for a non-leader and about once a second for the leader. The `prune_controls` patch now counts as missing until the row exists, so `awa migrate` restores it, and a `--pending` export includes the patch for external runners. A runtime that finds the row missing now logs one error saying pruning is halted, and one info line once the row is back. To check a database, `SELECT * FROM awa.runtime_controls;` should return the `maintenance.prune` row.
- **awa accepts OpenTelemetry 0.33.** The `opentelemetry` and `opentelemetry_sdk` range is now `>=0.30, <0.34`. Each 0.x version is a separate crate with its own global meter provider, so an application whose `opentelemetry` differs from awa's records awa's metrics to a provider with no exporter. Before, an application on 0.33 could not share a copy with awa at all. Adding awa to an application whose lock file already holds 0.30 to 0.33 reuses that version, so they share one copy. A fresh lock file, or a plain `cargo update`, resolves awa's requirement to the newest version the range allows, so an application on 0.30 to 0.32 then needs one `cargo update --precise` to share it again; [the dashboard guide](docs/grafana/README.md#3-verify-metrics-are-flowing) gives the commands. awa's own lock file, which applications do not use, stays on 0.31.
- **Canonical rescue no longer cancels an attempt that recovered after its rescue conflicted on a unique key.** When a stale-heartbeat, deadline or callback-timeout rescue of one row failed on a unique claim, the fallback cancelled the job by id and state alone, after the failed statement had released its row lock. A worker that heartbeated in between, or a job rescued and claimed anew, could be cancelled and its handler told to stop. The cancellation now rechecks the rescue's own condition and leaves such an attempt running.
- **Canonical promotion's row-by-row fallback passes over due rows another transaction holds,** as the batched promotion does, so a locked prefix no longer fills its batch and ends the pass.
- **A duplicate cancellation of a migrated snooze records the attempt that ran,** not the snooze successor's decremented attempt, and canonical duplicate cancellations mark their error entry `terminal`, as queue storage's do.
- **`awa_maintenance_leader_count` fires when no runtime reports `awa_maintenance_leader`.** The rule summed the metric, so a fleet with no runtime reporting it had no data, and `noDataState: OK` hid it. It now reads `sum(awa_maintenance_leader) or vector(0)`, so a silent fleet counts as 0 leaders.
- **The due gauges of a queue that drops out fall back to 0.** `awa.queue.due.depth` and `awa.queue.due.lag` were recorded for the queues listed and the queues with due work, so a queue that dropped out of both, such as a canonical queue once a storage transition drained it, kept its last depth and lag. The leader now records 0 once for each key the previous pass recorded and this one leaves out.
- **`QueueStorage::reset` clears rescue's claim-slot proofs.** Ring generations restart at zero after a reset, so a kept proof could match a slot's new generation and let rescue skip it.
- **A runtime that stops leading zeroes its due and leader gauges.** Only the leader records `awa.queue.due.depth` and `awa.queue.due.lag`, so an ex-leader kept exporting its last values, and the due-lag alert could fire after a new leader had drained the backlog. The ex-leader now records 0 for each due gauge it recorded. `awa.maintenance.leader` also drops to 0 as soon as the runtime gives up leadership, not after the maintenance branch in flight drains.
- **Rescue proves a sealed claim slot again after the ring has rotated through it.** 0.6.19 began skipping sealed claim slots whose claims are all closed, and kept each proof for 30 seconds keyed on the slot's generation. It read that generation from `claim_ring_slots`, which claim rotation never advances, so a proof outlived the ring rotating into the slot and out again, and rescue could skip a dead claim taken in the slot meanwhile until the proof expired. Each slot's generation now comes from the claim ring cursor, read once at the start of the pass, so a slot the ring rotates into, even while it is being proven, is proven again once sealed.
- **Admin UI: the phone navigation drawer opens.** Below 768px, which includes a desktop browser at 200% zoom, the drawer closed in the same moment it opened, so no page could be reached from the navigation. It now opens, and closes once a page is chosen. At that width wide tables scroll inside their own frame instead of widening the page.
- **Admin UI: error text is readable in light mode, and warnings in dark mode.** List errors and the label of an unhealthy runtime loop used the near-white colour meant for text on a red background, and the read-only banner, the storage-transition warning and the queues page's "Mismatch" warnings used a near-black one in dark mode. They now pass WCAG AA contrast in both themes, as do job ids and the default priority in the jobs list, and `waiting_external` badges have dark-mode colours.
- **Admin UI: a failed read no longer shows as zero or as an empty list.** When job counts fail to load, the dashboard's state tiles show "—" and the error instead of 0. Batch operations and Cron show loading, an error with Try again, or their empty state, where they showed "No data found" or "No cron schedules found".
- **Admin UI: the DLQ page of a never-used install shows an empty DLQ** instead of "DLQ APIs currently require an active queue_storage backend". Until a queue_storage backend is active, `GET /api/dlq`, `/api/dlq/depth` and `/api/dlq/{id}` answer `[]`, a zero depth and `null` instead of a 400; DLQ writes and `GET /api/dlq/count` still refuse.
- **Admin UI: job, queue, DLQ-row and runtime-instance pages for an id or name that doesn't exist say so and link back to their list,** instead of printing `Error: Error: …` after retrying the request three times. Reads that answer 404 are no longer retried.
- **Admin UI: the dashboard's state sparklines are removed.** They plotted jobs by the minute they were created, split by their current state and each scaled to its own range, so they showed no trend. `GET /api/stats/timeseries` is unchanged.
- **Admin UI: batch operations show processed, skipped and errored rows separately,** and a completed operation that changed no job says "No jobs changed" instead of reading as 3,000/3,000 done. A failed operation shows its last error.
- **Admin UI: restarting a job that is waiting for a callback asks first.** Its Retry button is now "Restart…", whose confirmation says that work the handler already started may happen twice; bulk Retry asks the same when the selection includes waiting jobs. A retryable job's page and the bulk toolbar say that retryable jobs retry automatically, which is why Retry doesn't apply to them.
- **Admin UI: Dead letters is in the sidebar.** Each page sets its own browser tab title, and queue lag reads as a duration ("25m 24s", "—" when there is none) instead of decimal seconds.

## [0.6.19] — 2026-11-26

Recommended for everyone on 0.6.18 using queue storage, and especially if producers enqueue inside `REPEATABLE READ` or `SERIALIZABLE` transactions, you use unique jobs, or operators run bulk actions on large queues. A job enqueued in a transaction above `READ COMMITTED` could be skipped by claims and then deleted by queue prune; that is fixed, and awa's own write transactions now run at `READ COMMITTED` whatever the session default. Several deadlocks and stalls between unique jobs and inserts of the same keys are fixed, and a retry, snooze, promotion or rescue that meets a newer duplicate cancels the attempt instead of failing. Operator bulk actions run in bounded batches. Admin reads no longer keep the claim ring from rotating, rescue finds a dead worker's claims promptly after the ring rotates, and new metrics make a failing maintenance branch, stalled promotion and the maintenance leader visible. Applications on sqlx 0.9 can run awa 0.6 through the new `sqlx09` feature. In a pre-release soak against 0.6.18 on PostgreSQL 18 with one-hour persona runs, the claim ring recovered after each stall instead of stalling for the rest of the run; the claims of killed workers were rescued in 486 s in total across four kills, against 556 s; and the overview and stats reads were about five times faster at the median, 3.8 s and 3.4 s against 17.7 s and 21.0 s. A million abandoned jobs were all rescued in 676 s, against 730 s, and no job was lost under `REPEATABLE READ` or `SERIALIZABLE` producers. Saturation throughput was slightly higher, and idle transactions, idle WAL and idle memory stayed within 0.6.18's bounds. At a steady load, claims wait longer for a wake-up; see Upgrading.

### Upgrading

See the [0.6.18 to 0.6.19 upgrade guide](docs/upgrade-0.6.18-to-0.6.19.md) for the order of steps during a rolling upgrade.

- **Until every process that retries jobs runs 0.6.19, retry jobs cancelled as duplicates only from 0.6.19 processes.** This is an exception to the [rolling-upgrade policy](docs/adr/041-rolling-upgrade-policy.md). 0.6.19 cancels an attempt as a duplicate when a newer job holds its unique key, and a due scheduled or retryable job when another job holds it at promotion. When the job's `unique_states` claim `cancelled`, 0.6.19 clears that state from the stored mask, so the cancelled row does not contend for the key, and records the original mask in the cancellation's error entry. A 0.6.18 process that retries such a job, singly or in bulk, through the Rust or Python API, the CLI or the web UI, still takes the job's unique claim and fails while the newer job holds it. But it keeps the cleared mask, so if the job is later cancelled again it does not hold its key while cancelled. No stored form avoids this for 0.6.18: its retry takes a claim only when the job's previous state did not claim, so keeping `cancelled` in the mask would revive the job with no claim at all. During the roll, don't retry jobs whose last error ends in `unique claim held by a newer job` (a snooze, retry or rescue cancelled as a duplicate) or `unique claim held by another job` (a job cancelled at promotion) from a 0.6.18 process; retry them from a 0.6.19 process, or wait until no 0.6.18 process that retries jobs is left. Only jobs whose `unique_states` include `cancelled` are affected.

- `awa migrate` also applies `sequence_lock_cancel_release`, which replaces `awa.refresh_lane_sequence_helpers`, adds `awa.refresh_lane_sequence_helpers_as_migrator` and refreshes the lane helpers in every queue-storage schema, taking no table lock. External migration runners apply `R__sequence_lock_cancel_release.sql` after every `R__` script that embeds the installer (its name sorts after them), and with Flyway re-run it whenever such a script re-runs, as for `R__spent_claim_prefix_gaps.sql`. A migration role that may only `SET ROLE` to a schema's owner (PostgreSQL 16+ `INHERIT FALSE`) refreshes that schema's helpers as the owner; a role that can do neither leaves the old helpers with a warning, and the patch stays pending for that schema until the owner of its lane functions runs `SELECT awa.refresh_lane_sequence_helpers('<schema>')`, which needs `USAGE` on `awa` and `EXECUTE` on that function.

- `awa migrate` also applies `ring_generation_floor` (#847), which adds `awa.refresh_ring_generation_floor_helper`, rewrites `awa.install_queue_storage_substrate`, `awa.insert_job_compat` and `awa.insert_jobs_compat_batch` in place, and adds a sequence, `queue_ring_generation_floor`, and a `SECURITY DEFINER` function, `enqueue_ring_cursor()`, to every queue-storage schema. Its only table lock is `ACCESS SHARE` on each schema's `queue_ring_state`, to seed the floor, which blocks no claim, enqueue or rotation. External migration runners apply `R__ring_generation_floor.sql` after every `R__` script that embeds the installer and after `R__insert_jobs_compat_batch.sql` (its name sorts after them), and with Flyway re-run it whenever one of those re-runs, as for `R__spent_claim_prefix_gaps.sql`. Run it as the owner of the queue-storage tables, or as a migrator that may `SET ROLE` to that owner; a role that can do neither leaves that schema without the floor, with a warning, and the patch stays pending for it. Runtime roles need no new grant: `PUBLIC` may execute `enqueue_ring_cursor()`. 0.6.18 binaries run unchanged on the patched schema, but while any 0.6.18 process still enqueues or rotates the queue ring, a `REPEATABLE READ` or `SERIALIZABLE` producer on 0.6.19 can still land a job behind one of theirs in an older ring generation. Keep such producers on `READ COMMITTED` until every process runs 0.6.19.

- `awa migrate` applies the repeatable patch, `spent_claim_prefix_gaps`, which replaces `awa.install_queue_storage_substrate` and `claim_ready_runtime` in every queue-storage schema and takes no table lock. Versioned migration files are byte-for-byte those of 0.6.18. External migration runners apply `R__spent_claim_prefix_gaps.sql` after `V40` and after every other `R__` script (its name sorts last but for `R__wait_free_dirty_marks.sql`, which it does not depend on), as the owner of the installer and claim functions. A runner that re-runs only changed repeatables, such as Flyway, must re-run it whenever it re-runs a patch that embeds the installer; with Flyway, also install it as an `afterMigrate` callback. 0.6.18 binaries run unchanged on the patched schema.

- **At a steady load, a claimer can wait up to 50 ms longer for work.** Wake-ups from enqueues and retries that commit their own transaction are sent after `COMMIT`, at most one per queue per 50 ms from each pool (see Changed). A claimer that goes idle between jobs at a steady rate is woken at the end of the window rather than at the next commit: in the pre-release benchmark at 800 jobs a second, claim latency rose from 7 to 20 ms at the median and from 18 to 51 ms at p99. Saturation throughput is unchanged or higher, and the window is what keeps producers from queueing on PostgreSQL's notify lock. The window is fixed in 0.6.19; making it configurable is planned for 0.6.20.

### Added

- **Applications on sqlx 0.9 can run awa 0.6.** They give awa a sqlx 0.8 pool of its own and enqueue in their own sqlx 0.9 transactions through the new `sqlx09` feature: `awa::bridge::sqlx09::{insert_job, insert_job_with, insert_job_raw, insert_many}` take any sqlx 0.9 `PgExecutor` and run the same preparation and SQL as `awa::insert_with` and `awa::insert_many`, unique jobs included. Errors from sqlx 0.9 arrive as `AwaError::Sqlx09`, and `is_deadlock()` recognises them. [Getting started](docs/getting-started-rust.md#applications-on-sqlx-09) shows the setup; CI builds and runs [`examples/sqlx-0-9-app`](examples/sqlx-0-9-app/src/main.rs) against the newest sqlx 0.9 release. awa itself stays on sqlx 0.8 in 0.6 and moves to sqlx 0.9 in 0.7.

- **`awa::flush_wakeups(&pool, timeout)`** sends a pool's pending wake-ups without waiting for the 50 ms window and waits until they have been sent, for at most `timeout`. A Rust producer that enqueues or retries and then exits or closes its pool calls it first; it returns `false` if the timeout ran out, leaving the jobs to polling. `Client::shutdown` (after the drain, for at most one more second), the Python client's `close()` and the CLI call it. Closing a pool fails any wake-up still waiting to be sent, so before this a Python script that enqueued and then called `close()` never woke its claimers.

- **Maintenance failures and stalled promotion are visible in metrics** ([#709](https://github.com/hardbyte/awa/issues/709)). Until now a maintenance branch that failed on every tick logged an error and recorded a normal duration, so a promotion failure looked like a quiet scheduled backlog. All additions; no existing metric name or attribute changes:
  - `awa.maintenance.branch.duration` carries `error.type` on a run that hit an error, so `rate(awa_maintenance_branch_duration_seconds_count{error_type!=""}[5m]) > 0` finds a failing branch whichever runtime leads.
  - `awa.maintenance.promote_duration` records failed promotion batches too, with `error.type`.
  - `awa.queue.due.depth` and `awa.queue.due.lag`, per queue and `scheduled` or `retryable`: due jobs not yet promoted, and the age of the oldest. Unlike `awa.queue.depth{state="scheduled"}`, they ignore work scheduled for later.
  - `awa.maintenance.leader`: `1` on the runtime holding the leader lock, `0` elsewhere, by `awa.runtime.instance_id`, so `sum(awa_maintenance_leader)` counts leaders even with several clients in one process.

  `error.type` is a fixed class (`bind_limit`, `timeout`, `lock_not_available`, `deadlock`, `serialization_failure`, `connection`, `database`, or the `AwaError` variant), never a message; `AwaError::error_type()` and `awa_model::sqlx_error_type()` give it. The [example alert rules](docs/grafana/alerts/README.md) gain `awa_maintenance_branch_failing`, `awa_promotion_due_lag_high` and `awa_maintenance_leader_count`.

### Changed

- **On queue storage, enqueues and retries that commit their own transaction no longer notify inside it.** A transaction that calls `NOTIFY` takes PostgreSQL's cluster-wide notify lock at `COMMIT` and holds it until its commit is flushed, so every notifying commit in the cluster waits its turn; with a 10 ms commit flush, 32 producers that each notify inside their insert transaction commit about 93 jobs a second in total, against about 2,600 without. `QueueStorage::enqueue_params_batch` and `enqueue_params_copy` (used by the Python client's bulk copy inserts), `enqueue_batch`, `retry_job`, `retry_jobs_by_ids`, `retry_failed_batch`, `retry_jobs_in_batches`, `dlq::retry_from_dlq`, `bulk_retry_from_dlq` and `bulk_retry_from_dlq_batch`, priority aging and promotion now send their wake-ups after `COMMIT`, coalesced to at most one `NOTIFY` per queue per 50 ms from each pool: the first at once, later ones at the end of the window. A listener receives fewer notifications. An idle claimer wakes within a few milliseconds of the first commit in a window; a commit within 50 ms of the last notification waits for the window to end. Inserts through `insert`, `insert_with`, `insert_many` and the other SQL-function paths (including cron and completions that enqueue follow-up jobs), the public `*_tx` methods and the wrappers that share their code (`set_priority`, `move_queue`, `retry_external`), and the canonical engine still notify inside the transaction. A wake-up is a hint: one lost because the process exits between `COMMIT` and the notification, or because the notification fails, delays the claim until the claimer's next poll, at most the idle poll backoff (2 s, or `poll_interval` when larger). `Client::shutdown`, the Python client's `close()` and every CLI command send pending wake-ups before they return, waiting at most a second (see `awa::flush_wakeups` below), so a short-lived producer that ends with one of them normally wakes claimers at once. A process that exits without them, such as a serverless function frozen after it returns, leaves its jobs to polling. No configuration or schema change.
- **Operator bulk actions run in bounded batches (#798).** `awa job retry-failed`, `awa job discard`, `awa queue drain`, `awa dlq retry-bulk`, `awa dlq move` and `awa dlq purge` now change at most `--batch-size` rows (default 1,000) per transaction, in job ID order, until none match, and take `--limit` to cap the total; they are no longer atomic. A run covers the jobs that existed when it started: jobs enqueued during it are left alone, so a run against a busy producer still finishes. A row with an explicit job ID above the ID sequence, such as one migrated from canonical storage, is included: the run's first batch advances the job ID sequence past the highest existing job ID, which leaves a gap in job IDs, and covers the IDs below it. That needs `UPDATE` on the sequence; a role without it leaves those rows, and the run reports how many in `left_above_sequence` (the CLI prints it, the web UI names it, and Python issues a `RuntimeWarning`). `--batch-size` and the HTTP and Python `batch_size` are at most 10,000; a larger value is rejected (HTTP 400). On queue storage a run pauses 100 ms between batches so ring prune gets its lock, and cancel by ID works in transactions of at most 250 jobs. A run that stops on an error still accounts for the batches it committed: metrics and the UI's caches are updated per batch, the CLI prints the rows changed and the jobs skipped, Python exceptions carry `count`, `skipped` and `conflicts`, and an HTTP response for an error after committed batches carries `changed`, `skipped` and `conflicts`; the 409 for rows held past the busy timeout carries `count` (rows changed), `skipped`, `conflicts` and `left_above_sequence`. On queue storage a drain batch reports its committed cancellations even when moving the lanes' claim cursors over them afterwards fails; that failure is logged, and the next batch moves the cursors. `POST /api/jobs/bulk-retry` still returns the array of retried jobs; a request with `"report_skipped": true` gets `{jobs, skipped, conflicts}` instead. The web UI asks for it and also reads the array an older server returns, so either side can be upgraded first. A job whose retry would violate a unique claim is skipped, the run carries on, and the command exits 2 naming the first 10 skipped jobs; it exits 1 when every remaining row stays held by another transaction for 60 seconds. The web UI's DLQ retry and purge and its queue drain actions run the same batches with progress and a Stop button, and the DLQ actions show the matching count, capped at 10,000. The HTTP bulk routes (`/api/dlq/bulk-retry`, `/bulk-purge`, `/bulk-move`, `/api/queues/{queue}/drain`) run in batches, report `skipped` and `conflicts`, and take an optional `batch_size` and cursor to run one batch; `/api/jobs/bulk-retry` and `/bulk-cancel` work in chunks of 1,000 IDs, and a job missing from their response was not changed. `GET /api/dlq/count` is new. Python `discard_failed`, `drain_queue`, `bulk_retry_from_dlq`, `bulk_move_failed_to_dlq` and `purge_dlq` take `batch_size=` and run in batches by default; skipped jobs raise `UniqueConflict` after the run. Python `retry_failed` keeps its single transaction unless `batch_size` is set, because its result lists every retried job. `awa batch-ops purge` gains `--batch-size`; `--limit` keeps its meaning and is hidden. The Rust library functions (`admin::retry_failed_by_kind`, `retry_failed_by_queue`, `discard_failed`, `drain_queue`, `bulk_retry`, `bulk_cancel`, `dlq::bulk_retry_from_dlq`, `bulk_move_failed_to_dlq`, `purge_dlq`) keep their signatures and transactions in 0.6 and gain batched counterparts (`*_batch`, `bulk_retry_in_batches`, `bulk_cancel_in_batches`) with `awa::model::bulk::run_batches` to drive them; in 0.7 the library functions run in batches too. A batch skips rows another transaction holds without passing them, so two concurrent runs never change the same row twice. See [bulk admin operations](docs/bulk-admin.md) and [draining a large DLQ](docs/dead-letter-queue.md#draining-a-large-dlq).

### Fixed

- **Rescue no longer walks claim slots whose claims have all closed.** Each claim ring rotation leaves a sealed slot of every claim taken in it until prune reclaims the slot. Stale-heartbeat and deadline rescue walked each slot's claims a window at a time, so with several large sealed slots every batch spent most of its time on closed claims, and a dead worker's claims were found minutes after its heartbeat went stale rather than within a pass or two. Rescue now skips a sealed slot whose claims the closure ledgers all close, by the count claim prune proves before it truncates a slot, and re-counts each sealed slot at most every 30 seconds. A claim that commits into a slot just after it was sealed is therefore rescued at most 30 seconds later than before; prune still counts under its exclusive lock.
- **Admin reads no longer keep the claim ring from rotating.** On queue storage, the dashboard counts (`admin::state_counts`), queue overviews (`admin::queue_overviews`), the state timeseries (`admin::state_timeseries`) and the kind and queue lists (`admin::distinct_kinds`, `admin::distinct_queues`) counted running jobs in one statement over the claim-ring tables. That holds a read lock on every claim partition until the read ends, and claim prune needs an exclusive lock on the oldest slot's partitions to recycle it. Admin reads polled back to back left prune no moment to take it, so once something else had stalled the ring, such as an abandoned claim, it stayed stalled after the claim was rescued: the current slot kept growing, which made each read slower. These reads now read open claims one claim slot at a time, releasing each slot's locks before the next, in one repeatable-read snapshot. A slot whose claims the closure ledgers all close, as a sealed slot waiting for prune usually is, costs a reader a count, the proof prune itself makes, rather than a scan of every claim in it. Results are unchanged.
- **A job enqueued in a `REPEATABLE READ` or `SERIALIZABLE` transaction can no longer be skipped by claims and deleted by queue prune (#847)** (schema patch `ring_generation_floor`). On queue storage an enqueue reserves its lane position under the lane's lock and then reads the queue ring's cursor to choose the ring generation its rows go into. Under `REPEATABLE READ` or `SERIALIZABLE` that read used a snapshot taken before the lock wait, so a job could take a later lane position than a job already committed into a newer generation and still land in the older one. Claims then moved the lane's claim cursor past it, and queue prune deleted it with its slot; a snapshot older than a whole ring cycle wrote into a slot the ring had reused, which prune also deleted. `insert_job_compat`, `insert_jobs_compat_batch` and the Rust enqueue paths now read the cursor through `<schema>.enqueue_ring_cursor()`, which keeps a generation floor in a sequence that snapshots do not hide, and the rotator raises the floor after each rotation commits. Queue prune and `QueueStorage::queue_ring_pin` count an unclaimed ready row, a lease or an open claim of any generation in a slot as pending, and the terminal-count rollup folds every delta in a slot before truncating it, so a job written into a reused slot before the upgrade holds that slot, can still be claimed, and stays counted. A job an inversion already left behind its lane's claim cursor is not recovered. `QueueStorage::reset` restarts the floor with the ring. `READ COMMITTED` producers and canonical storage were not affected.
- **The transactions awa opens to write run at `READ COMMITTED` whatever the session's default isolation level (#847).** They opened with a plain `BEGIN`, so a role or database `default_transaction_isolation` of `repeatable read` or `serializable` applied to them, and queue storage's take-a-lock-then-read steps could miss rows committed while they waited. Queue prune, for one, checks a sealed ring slot for pending jobs again once it holds the slot's lock; on a pool defaulting to `repeatable read` that check still used the snapshot taken before the wait, so prune returned `Pruned` and deleted a job a producer had committed into the slot while prune waited. Every transaction awa opens to write now begins with `BEGIN ISOLATION LEVEL READ COMMITTED`, at no extra cost. That includes claims, drains and receipt rescue, which begin with their own `SET LOCAL` settings, and `migrations::run` runs the migration and schema-patch SQL at `READ COMMITTED`. The read-only reads that want one consistent snapshot, such as loading jobs, keep naming `REPEATABLE READ, READ ONLY`. Single statements a worker runs outside a transaction, such as heartbeats, still use the session default, and the worker logs a warning at start when that default is above `READ COMMITTED`. Transactions a caller passes in, and those the Python client's `transaction()` and `transaction_sync()` hand to the application, keep the caller's level. An enqueue inside an application's own `REPEATABLE READ` or `SERIALIZABLE` transaction is kept in order by the generation floor of schema patch `ring_generation_floor`, not by this change; see the [0.6.18 to 0.6.19 upgrade guide](docs/upgrade-0.6.18-to-0.6.19.md#producers-above-read-committed). `scripts/check-transaction-isolation.py`, run in CI, rejects a transaction awa opens for its own work without naming its level. No configuration or schema change.
- **A cancelled claim or enqueue can no longer leave a queue-storage lane stalled until its connection closes** (schema patch `sequence_lock_cancel_release`). `set_sequence_next`, which moves a lane's claim or enqueue cursor, and the enqueue-head trigger's block allocation hold a session advisory lock on the lane's sequence for a moment, and released it in a `WHEN OTHERS` handler, which does not catch a cancel or statement timeout. A cancel that landed just after the lock was granted left it held on the pooled connection, and every later claim cursor move or reservation on that lane waited for it. Both now release the lock on any error once the patch is applied.
- **The maintenance leader lock, the batch-operation runner lock and the migration lock can no longer be left held on a pooled connection.** Each is a session advisory lock taken on a connection checked out of a pool. The batch-operation runner and `migrations::run` returned that connection to the pool still holding the lock if their future was dropped or the unlock failed: batch operations then stopped on every instance, and a later migration in the same process waited, until the connection closed. The leader election returned its connection the same way if its future was dropped just after the lock was granted, before the leader observer took it. All three now close the connection unless the unlock succeeds, and `scripts/check-advisory-locks.py`, run in CI, checks that every session advisory lock in Rust and in the schema patches is released on every path. No configuration or schema change.
- **Claimers no longer queue on a lock to refresh an unchanged claimer target.** Every dispatcher refreshed its queue's `queue_claimer_state` row with `INSERT ... ON CONFLICT DO UPDATE` once the row was older than the 500 ms control interval. That statement locks the existing row even when its `WHERE` clause skips the update, so the refreshes from every instance waited on one row lock per queue and each wrote a new row version, even when the target had not changed. The target is now written only when it changes, with an `UPDATE` that takes no lock on a row it skips. An unchanged target costs two reads and no write; `updated_at` records the last change.
- **Admin calls no longer provision a lane that already exists (#798).** Module-level admin functions build a new `QueueStorage` per call, so every call that revived a job onto a lane wrote the lane's rows again under the lane's provisioning lock and called `provision_lane`: `dlq::retry_from_dlq` and `bulk_retry_from_dlq`, `admin::retry`, `bulk_retry`, `retry_failed_by_kind`, `retry_failed_by_queue`, `retry_external` and `cancel` of a deferred job, a rescheduled duplicate, and batch set-priority and move-queue once per job. Parallel calls queued on that lock, each holding it while it waited for the lane's in-flight enqueues to commit; one deployment's DLQ drain of 766,000 single-job retries spent about 90% of its database time there. A lane is now provisioned only when its head row is not visible, in every store, which also drops the provisioning a runtime did for each lane after it started. In-lane enqueue order is unchanged. No configuration or schema change.
- **A due job that duplicates another job's unique key no longer stops promotion.** A scheduled or retryable job whose `unique_states` include `available` but not the state it waits in holds no unique claim, so another job can take its key. When it fell due, promotion failed on it every tick with a unique conflict: on queue storage no due job in its lane, or in the lanes after it in the same batch, was promoted; on canonical storage no due job of that state was promoted at all. Promotion now cancels the duplicate, as rescue does, with the error `promoted as duplicate: unique claim held by another job`, and promotes the other due jobs in the same pass. The job holding the key keeps it. The cancellation emits the `Cancelled` lifecycle event and counts in `awa.maintenance.rescues` with `awa.rescue.kind` `promotion_duplicate_cancelled`. The cancelled duplicate keeps its unique key with `cancelled` cleared from its `unique_states`, so it never holds the claim; retrying it restores its original `unique_states` and fails with a unique conflict while the other job still holds the key. No configuration or schema change. See [rescue fails with `idx_awa_jobs_unique`](docs/troubleshooting.md#rescue-fails-with-idx_awa_jobs_unique).
- **Retrying a job no longer deadlocks with an insert of the same unique key (#799).** Every insert claims a job's unique key and then reserves its lane, but a re-enqueue reserved the lane first and claimed the key afterwards. Retrying a failed, cancelled or dead-lettered job with a unique key, or promoting or resuming one whose `unique_states` leave out the state it was in, while a producer inserted a job with the same key into the same lane could make each wait for the other, and PostgreSQL aborted one with `deadlock detected` (`40P01`). Promotion, callback resume, `admin::retry` and the bulk admin retries, `dlq::retry_from_dlq`, `bulk_retry_from_dlq` and `bulk_retry_from_dlq_batch`, and priority aging now claim every unique key first, in key order, then reserve lanes; cancelling a scheduled job and rescheduling a duplicate change the claim before they provision a lane. `insert_many_copy` and `insert_many_skip_unique_conflicts` also claim keys in key order, so two batches that share keys no longer wait on each other in opposite orders. `QueueStorage::enqueue_params_batch` and `enqueue_params_copy`, which the Python client's bulk copy inserts use, now claim every key of a batch, for scheduled and available jobs alike, in one key-ordered statement before reserving any lane. A row that `bulk_retry_from_dlq_batch` skips for a unique conflict no longer reserves a lane position. Bulk admin retries by ID re-enqueue their jobs in one step, and a re-enqueue claims its keys in one statement instead of one per job. Inserts run the same statements as before. No configuration or schema change. While a rolling upgrade runs, 0.6.18 processes still re-enqueue lane first, so a retry on one of them can still meet an insert of the same key with `40P01`, as it could before; this ends once every process that retries, promotes or resumes jobs runs 0.6.19. The aborted transaction changes nothing and can be retried.
- **Cancelling, completing, failing or rescuing several unique jobs at once no longer deadlocks with an insert of their keys.** An insert of several unique jobs claims their keys in key order, but transactions that changed several jobs' claims released them in the order they reached the jobs. Such a transaction could release one key, then wait for an insert holding a second key while the insert waited for the released first one, and PostgreSQL aborted one with `deadlock detected` (`40P01`). On queue storage `admin::bulk_cancel` and `cancel`, `drain_queue`, batch completion, the claim of jobs whose `unique_states` leave out `running`, heartbeat, deadline and callback-timeout rescue (including rescue into the DLQ), `discard_failed`, `bulk_move_failed_to_dlq` and every single-job transition now change all of a transaction's claims in one pass in key order, before any lane lock; a run of releases or of claims is one statement, so a batch takes fewer statements than before. Retrying a dead-lettered job into the future now checks that it still owns its unique key, as an immediate retry already did, and fails with a unique conflict when a newer job holds it. A rescued attempt whose unique key a newer job holds is still cancelled as a duplicate, now in the same pass as the rest of the rescue rather than through a savepoint per row. When its mask claims `cancelled`, the cancelled row now keeps its unique key, has `cancelled` cleared from its mask, and records the original mask in its error entry, as a rescheduled duplicate does; `admin::retry` restores that mask and re-checks ownership, failing with a unique conflict while the newer job holds the key. No configuration or schema change. While a rolling upgrade runs, 0.6.18 processes still change claims in row order and can meet a 0.6.19 insert with `40P01`; this ends once every process runs 0.6.19, and the aborted transaction changes nothing and can be retried. The key-order guarantee covers one claim-change pass on queue storage. A completion, cancel, retry or callback wait that also enqueues uniquely keyed follow-ups (`ClientBuilder::on_completed_enqueue` and its siblings) takes two passes, the parent's and then the follow-ups', so two such jobs whose follow-ups take each other's keys, with masks that release the parent's key on that outcome, can still deadlock with `40P01`. The canonical engine's per-row `awa.sync_job_unique_claims` trigger, and multi-row writes through the `awa.jobs` compatibility view, which change claims one row at a time, still change claims in the order PostgreSQL visits rows, so they can still meet an insert with `40P01`; ordering them would need a schema change.
- **A rolled-back insert followed by a cancelled or deleted job no longer stops a queue-storage queue from claiming (#813).** When a lane's next position belonged to an insert that rolled back and the job after it had been cancelled, deleted, moved or reprioritised before anything claimed it, every claim on that queue returned no jobs, on every priority and enqueue shard. On 0.6.18 the maintenance leader released the queue after about 15 s with default settings (`queue_slot_count` × `queue_rotate_interval`), and not at all while `maintenance.prune` was halted; on earlier 0.6 releases the queue stayed stuck until something else moved the lane's cursor. Claims now step over the rolled-back positions once the schema patch is applied. Canonical storage was not affected.
- `PeriodicJob::latest_fire_time` no longer panics on a schedule whose cron expression or timezone does not parse. `PeriodicJob::builder(...).build()` validates both, but a `PeriodicJob` built from its public fields or deserialized skipped that check and panicked when evaluated; it now logs a warning naming the schedule and returns `None`, so the schedule does not fire.
- **A snooze or retry no longer leaves a unique job running when a duplicate holds its unique claim (#807).** With a `UniqueOpts.states` mask that leaves out `running`, an identical job can be enqueued while the first one runs. If the first job then returned `Snooze` or `RetryAfter`, or failed with a retryable error, the worker logged `Failed to complete job` with `unique conflict` and the attempt stayed `running` until rescue, which then cancelled it or ran it again. The attempt is now finalized at once as `cancelled`, with an error entry `snoozed as duplicate` or `retried as duplicate` (`rescheduled as duplicate` while a storage transition routes the attempt to queue storage); the worker logs a warning, dispatches the `Cancelled` lifecycle event and counts the job in `awa.job.cancelled`, emits no `Retried` event or follow-up job, and the newer job keeps the claim. This applies to queue storage and canonical storage, in Rust and Python workers, and also when the mask claims `cancelled`.
- **Retrying a job cancelled as a duplicate re-checks its unique claim.** A job that rescue, or now a snooze or retry, cancelled because a newer duplicate held its claim could be retried with the admin API, the CLI or a bulk retry while the newer job still held the key, when the mask claims both `cancelled` and `available`; the two jobs then ran side by side. The retry now fails with a unique conflict until the newer job has left a claiming state. This also covers a snooze or retry cancelled during a storage transition, whose cancelled queue-storage copy had been stored without its unique key and could be retried without any uniqueness check; it now keeps its key, and its `Cancelled` event carries the stored copy. While cancelled as a duplicate, a job whose mask claims `cancelled` has that bit cleared and its original mask recorded in the duplicate error entry; a retry restores the original mask, on queue storage and canonical storage alike, so cancelling the job again later keeps its key as configured. A cancelled duplicate that 0.6.18 or earlier stored without its unique key can no longer be retried: the retry fails with a unique conflict, and a bulk retry skips and reports it. To run such a job again, enqueue it afresh.
- **`insert_many` of several unique jobs no longer deadlocks with another insert or retry of the same keys.** `insert_many` inserts a row at a time, claiming each row's unique key and then reserving its lane, so it claimed the second row's key while holding the first row's lane. A batch insert, a retry or a promotion that claimed that key first and then needed the same lane waited on it in the opposite order, and PostgreSQL aborted one with `deadlock detected` (`40P01`). With more than one row, `insert_many` now takes every unique key its rows claim, in key order, before it reserves any lane, in the same statement; a key another job already holds fails the insert there, with the same unique conflict as before, before any lane is reserved. `insert_many_copy` does the same on a schema without the `insert_jobs_compat_batch` patch, or for a role that cannot execute it, in one extra statement, and skips the rows whose key another job holds at that point without trying them. Single-row inserts, inserts without unique keys and the results are unchanged. No configuration or schema change.
- **Canonical rescue no longer leaves a duplicate running when its `unique_states` claim `cancelled`.** On canonical storage, when a stale, expired or timed-out attempt's rescue conflicted with a newer job's unique claim, rescue cancelled it instead; but when the job's mask also claimed `cancelled`, the cancellation conflicted too, and the job stayed `running` with an error logged on every rescue tick. The cancellation now clears `cancelled` from the stored mask and records the original mask in its error entry, as every other duplicate cancellation does, and a retry restores it. No configuration or schema change.
- **Deleting a DLQ row releases its unique claim.** A job whose unique states include `failed` keeps its unique key claimed while it sits in the DLQ, as it does while failed. `dlq::purge_dlq`, `dlq::purge_dlq_job`, `dlq::cleanup_dlq` and the maintenance leader's DLQ retention cleanup deleted the row and left the claim, so a new job with that key was refused as a duplicate of a job that no longer existed; `awa dlq purge`, `POST /api/dlq/bulk-purge`, the single-row DLQ purge route and Python `purge_dlq` went through the same paths. They now release the claim in the same transaction, as discard already did, releasing a transaction's claims in key order so a purge does not deadlock with a retry of other rows with the same keys. Keys whose states leave out `failed`, which includes the default, were not affected. To find claims left by an earlier purge, list `awa.job_unique_claims` rows whose `job_id` matches no job and no DLQ row.

### Documentation

- [Ring prune stays blocked under claim load](docs/troubleshooting.md#ring-prune-stays-blocked-under-claim-load) tells the fault apart from a pinned lane by the prune outcome alone. It said `awa.maintenance.prune.pinned_ready_age` stays absent or `0` during the fault, but the leader leaves the gauge unchanged when prune is `blocked`, so it can be positive while a lane also pins the slot. The storage-isolation section of the deployment guide is corrected the same way.

## [0.6.18] — 2026-11-18

Recommended for everyone on 0.6.17 using queue storage, and especially if you run more than one queue stripe, publish the awa schema for logical replication, or see retry storms. Jobs inserted through the compatibility path into a striped queue were never claimed; that is fixed. An idle runtime now costs the database far less: in a comparison against 0.6.17 on PostgreSQL 18, idle transactions fell from 60 to 26 a second and idle WAL by about 60%, and with 200 idle queues from about 670 to 125 transactions a second. A retry storm no longer floods the connection pool, completing 230 to 300 jobs a second where 0.6.17 completed 90 to 150. Moving, reprioritising or cancelling the jobs of a stuck lane now lets the queue ring reclaim storage again. Saturation throughput and claim latency match or improve on 0.6.17. One new schema patch takes brief table locks when `awa migrate` applies it; see the [upgrade guide](docs/upgrade-0.6.17-to-0.6.18.md).

### Upgrading

- The schema stays at v40, and binaries and the schema patch can roll out in either order: 0.6.17 binaries run unchanged on the patched schema.
- `awa migrate` applies one new repeatable patch, `replica_identity` (see the logical-replication fix below). Unlike earlier 0.6 patches it takes table locks: `ACCESS EXCLUSIVE` on `awa.admin_dirty_queue_marks`, `awa.admin_dirty_kind_marks`, `awa.job_unique_claims` and each `queue_terminal_count_deltas` table and partition, and `SHARE` on `idx_awa_jobs_unique`. They are held for milliseconds once granted. Each lock wait is bounded by the session's `lock_timeout`, or 300 ms when none is set; a timeout fails the patch with `55P03` and changes nothing, and running `awa migrate` again resumes from `replica_identity` (#774). A re-run after success takes no lock.
- External migration runners apply `R__replica_identity.sql` after `V40` and after the other `R__` scripts, as the owner of the awa and queue-storage tables.
- The maintenance leader holds one extra database connection while it leads, outside the pool: the leader's process can have one connection more than its pool's `max_connections`. Pool sizing is unchanged. The connection shows in `pg_stat_activity` as `awa-maintenance-idle-check`.
- On an idle runtime `awa.ring.generation` stops rising and `awa.maintenance.rotate.attempts` reports `awa.ring.outcome="skipped_idle"`. A dashboard or alert that expects rotations while queues are empty needs updating; a flat generation is a problem only together with `skipped_busy` outcomes.

### Added

- **See which lane is stopping queue-ring reclamation (#779).** A single lane nobody claims, such as a paused queue, a queue no worker serves, or a low priority starved by a busy higher priority with `priority_aging_interval` at zero, stops the queue ring from reclaiming storage for every queue in the schema. The maintenance leader now reports the lane: the gauge `awa.maintenance.prune.pinned_ready_age` gives the age of each pinning lane's oldest pending job by queue, priority and enqueue shard (0 once it stops pinning), and a warning names the oldest lane when the pin starts and every 5 minutes while it lasts. `QueueStorage::queue_ring_pin` returns the same lanes. See [queue ring stops wrapping behind an unclaimed lane](docs/troubleshooting.md#queue-ring-stops-wrapping-behind-an-unclaimed-lane).
- **Moving, reprioritising or cancelling a stuck lane's jobs releases the queue ring (#779).** Before, these commands left the lane pinning the ring until something claimed from it. The maintenance leader now steps the lane past jobs that were moved, reprioritised or cancelled, in any order, and the ring resumes reclaiming once the lane is clear. In the pre-release soak a 200,000-job lane released 12 s after its jobs were moved and about 7 minutes after they were cancelled. `awa.maintenance.prune.claim_cursor_advances` counts the steps. 0.6 workers of any release claim safely alongside it.
- `ClientBuilder::max_concurrent_finalizes` sets how many retry, snooze, cancel, failure and DLQ transactions a runtime runs at once (default: a quarter of the pool, between 4 and 64). See the retry-storm fix below.
- Python `Job.run_lease` exposes the attempt's lease identifier, read-only, for correlating logs.

### Changed

- **An idle runtime costs the database much less (0.6 ports of #756 and #371).** With no jobs, the maintenance leader no longer rotates and prunes the queue, lease and claim rings every second, and promotion, batch operations and idle dispatchers check cheaply before doing any work. A ring starts rotating again on the first job written to it. Promotion still runs every `promote_interval`, and the lost-notification fallback still polls every 2 seconds.
- **`wait_for_callback` polls less often.** A waiting handler checked its callback every 200 ms, so a thousand waiting handlers ran about 5,000 queries a second. The interval now starts at 200 ms and doubles up to 5 seconds, in Rust and Python, so a resolved callback can take up to 5 seconds to be noticed. Cancelling a waiting job still takes effect within 200 ms.
- **Canonical-storage runtimes bound their concurrent claims.** The per-runtime claim limit (`max_concurrent_claims`) now applies on canonical storage as it does on queue storage, so many queues can no longer claim at once and take the whole pool from heartbeats and completions. This affects deployments still migrating from 0.5 and drain-only runtimes.
- Ring prune no longer rewrites partitions that never held a row, such as the receipt partitions of a schema without receipts, saving WAL and catalog churn on every prune (0.6 port of #512).
- New `QueueStorage::rotate_if_active`, `rotate_leases_if_active` and `rotate_claims_if_active`, with `_on` variants that run the idle check on a given connection, rotate a ring only when it holds rows. `rotate`, `rotate_leases` and `rotate_claims` are unchanged.

### Fixed

- **Striped queues claim jobs inserted through the compatibility path (#749).** With `queue_stripe_count` (`queue_storage_queue_stripe_count`) above 1, jobs inserted with the Rust `insert` family and `insert_many_copy`, the Python inserts, cron, follow-up jobs from handlers, or producers configured with one stripe landed in a queue the striped workers never read, so they were never claimed or counted. Workers now read it alongside the stripes. To see what was waiting before you upgrade, run `SELECT queue, state, count(*) FROM awa.jobs WHERE state IN ('available', 'scheduled', 'retryable') AND strpos(queue, '#') = 0 GROUP BY queue, state;`; after the upgrade those jobs are claimed without being moved or re-enqueued.
- **Jobs that share an `ordering_key` keep their order in striped queues (#749).** Striped enqueues spread a key's jobs across stripes, so they were claimed out of order, and single inserts without a unique key all went to stripe 0. A key's jobs now go to one stripe, and other jobs spread evenly. During a rolling upgrade a key's existing backlog may be split; per-key order holds again once old producers have stopped and their backlog has drained.
- **awa works with its schema in a logical-replication publication (0.6 port of #509).** Under a `CREATE PUBLICATION ... FOR ALL TABLES` (Debezium's default) or `FOR TABLES IN SCHEMA awa`, PostgreSQL rejected updates and deletes on several awa tables, so maintenance failed every tick with `cannot delete from table "admin_dirty_queue_marks" because it does not have a replica identity` and unique-key release failed too. The `replica_identity` patch fixes it. Keeping the awa schema out of CDC publications is still recommended; see [logical replication and CDC](docs/deploying-on-managed-postgres.md#logical-replication-and-cdc).
- **A retry storm no longer floods the connection pool.** When many jobs failed, retried, snoozed or were cancelled at once, each opened its own transaction with no limit, so a thousand retrying jobs could queue a thousand transactions on a pool of 24, delaying claims, heartbeats and completions; finalizes that hit the pool's acquire timeout logged `Failed to complete job` and the job ran again after rescue. These transactions now wait for a runtime-wide limit, `max_concurrent_finalizes`, while keeping their heartbeat. The default suits most deployments; if retry storms make Postgres CPU-bound, setting it near the database's core count helps.
- **A handler no longer runs after an operator cancelled its job.** A cancel that committed between the job's claim and the start of its handler was missed, so the handler ran in full with `is_cancelled()` false and its side effects happened, though its result was discarded. The runtime now remembers such cancels and skips the handler.
- **`flush_progress` always writes the progress.** On queue storage with receipts, the default, `JobContext::flush_progress` (Python `ctx.flush_progress()`) could report success without writing when it overlapped a heartbeat or completion of the same job (since 0.6.16).
- **Claimed jobs are no longer left for rescue when a claimer lease refresh fails.** A pool timeout or dropped connection right after a claim made the dispatcher log `Failed to claim queue storage jobs` and leave the claimed jobs until rescue ran them; they now run immediately.
- **Finished jobs are written promptly under steady load (0.6 port of #732).** At a steady completion rate a completion shard could hold finished jobs for up to about 250 ms before writing them; it now writes them within `AWA_COMPLETION_FLUSH_MS` (1 ms by default).
- **`drain_queue` no longer leaves a drained lane pinning the queue ring** (0.6.15 to 0.6.17) when 1,000 or more rolled-back inserts preceded its jobs.

### Documentation

- [Ring prune stays blocked under claim load](docs/troubleshooting.md#ring-prune-stays-blocked-under-claim-load) explains queue and claim ring prunes that stay `blocked` under overlapping claims (#721), how to tell it from a stuck lane, and mitigations; 0.6.18 does not fix it. It also covers long-running monitoring queries on the queue-storage tables, which stall prune for as long as they run, and gives a query that lists them.
- [Storage isolation](docs/deployment.md#storage-isolation) recommends a separate database for queues likely to sit paused, unserved or starved, since every queue in a database shares one queue ring and one maintenance leader (#779, #721), and explains why a separate schema in the same database is not enough.

## [0.6.17] — 2026-11-12

Recommended for everyone on 0.6.16 using queue storage. Claims commit asynchronously and reuse the runtime's claimer lease, which raised throughput by 19 to 21% at 4, 16 and 64 workers and cut end-to-end p99 at 800 jobs/s from 31 ms to 24 ms in a three-round comparison against 0.6.16 on PostgreSQL 18 with `synchronous_commit = on`. Promotion and rescue no longer wait behind the leader's other maintenance work, a runtime can opt out of maintenance leadership, and several admin reads and the admin UI are fixed. See the [upgrade guide](docs/upgrade-0.6.16-to-0.6.17.md).

### Upgrading

- The schema stays at v40. `awa migrate` applies one new repeatable patch, `runtime_maintenance_eligibility`, which creates the `awa.runtime_maintenance_eligibility` table and locks no existing table. External migration runners apply `R__runtime_maintenance_eligibility.sql` after `V40`. Runtime roles need `SELECT, INSERT, DELETE` on the table; the default privileges in the security guide grant them. 0.6.16 binaries ignore the table, so binaries and the patch can roll in either order.
- `awa migrate` also applies a new repeatable patch, `correlated_claim_tombstones`, which replaces `claim_ready_runtime` in every queue-storage schema and takes no table lock. External migration runners apply `R__correlated_claim_tombstones.sql` after `V40`, as the owner of the claim functions. 0.6.16 binaries run unchanged against the patched functions, so binaries and the patch can roll in either order.

### Added

- `ClientBuilder::maintenance_leader(false)` (Python `client.start(..., maintenance_leader=False)`) keeps a runtime from ever contending for maintenance leadership, so leadership stays on the deployments that may lead. The runtime still claims and executes jobs, heartbeats, publishes runtime snapshots, reports runtime-control observations and syncs its own periodic job declarations. `awa control status` (`maintenance_leader` per runtime, `leader_eligible_runtimes`), the admin API (`maintenance_leader`, `leader_eligible_instances`) and the admin UI show which runtimes may lead. An opted-out runtime logs a warning and records `awa.maintenance.leader_eligible_runtimes = 0` while it sees no live runtime that may lead; every runtime records `awa.maintenance.leader_eligible`. See [maintenance leader election](docs/configuration.md#leader-election). `Rescued` hooks and enqueue specs fire only from the leader's registrations, so register them on a runtime that may lead.

### Changed

- Syncing a periodic job declaration that matches the stored schedule no longer rewrites its `awa.cron_jobs` row or moves `updated_at`, so runtimes that sync on a timer stop generating a row version per schedule per interval.
- **Claim transactions commit asynchronously (0.6 port of #507).** Claims and the claim-cursor advance that follows them run with `synchronous_commit = off`, so a lane's claim head is no longer locked across a WAL fsync. A claim lost to a server crash leaves the job claimable again, consistent with at-least-once delivery; enqueues, completions and every other transaction stay synchronous. The setting is `SET LOCAL` in those transactions only. A post-claim cursor advance now applies only while the claim it follows is visible on the server it runs against, so a retry that lands on a promoted standby cannot move the cursor past a claim that never reached it. A worker still running a claim lost this way is not fenced by its run lease, because the job's next claim reuses it; see [architecture](docs/architecture.md). No schema or configuration change.
- **Claims reuse the instance's claimer lease (0.6 port of #508).** A queue-storage claim no longer re-reads the queue's claimer target and its own claimer lease on every call; the last read or refreshed lease is reused for up to 250 ms (never within a second of expiry), removing two round trips and two transactions from each claim. On `main` at 4 workers this cut transactions per completed job from 2.35 to 1.39.

### Fixed

- Queue prune no longer runs its safety checks under `ACCESS EXCLUSIVE`, and neither ring prune holds a lock-order cycle with rescue, heartbeats or claims while it waits (#721, partial). Queue prune takes `SHARE ROW EXCLUSIVE` on the sealed slot first, which blocks writes to the slot and no reads, runs the checks, the failed-row carry and the rollup scan under it, and requests `ACCESS EXCLUSIVE` only for the `TRUNCATE`; after the upgrade it re-checks active leases and pending ready rows. On 0.6.16 a prune that got the lock made every reader of those partitions wait for the checks, which take seconds on a large slot. For both rings the `ACCESS EXCLUSIVE` request now waits the prune lock timeout, lets waiting readers through, and retries with twice the wait up to 320 ms (`QueueStorage::prune_lock_wait_ceiling`) before reporting `blocked`, so a reader of a sealed slot can wait up to 320 ms behind a contended prune instead of 10 ms. Queue prune requests the segment partition first because claims lock it first, and claim prune locks its `claim_ring_slots` row only after the slot's partitions because rescue takes them in that order. A deadlock that PostgreSQL resolves by cancelling a prune is counted as `blocked` rather than `error`. The startup warning compares the 320 ms ceiling with `deadlock_timeout`, and eight times the ceiling with `statement_timeout`. This does not end the starvation the issue describes: with a large backlog of abandoned claims prune is still blocked in most attempts, as on 0.6.16, because claims, completions and heartbeats still lock sealed slots.
- The embedded admin UI now works when its axum router is nested under a path such as `/awa` (#502). Assets, API requests, navigation and direct deep links automatically use the mount path, including outer nested routers, without rebuilding the frontend or changing existing router calls.
- `admin::list_jobs` and `admin::job_kind_overviews` no longer omit a failed job, or leave it out of its kind's count, while queue prune moves its row out of the slot being pruned. Both read several queries from one snapshot and release partition locks between them, so the queries after a prune committed saw neither the pruned slot's rows nor the moved ones. These reads and the point reads such as `admin::get_job` now compare the relfilenode of every ring partition before their snapshot and after it ends, and read again in a new snapshot when prune or the terminal-count rollup truncated one in between, where 0.6.16 read a single job again only when it found nothing. After three reads that each overlapped a truncation, the fourth locks the ring partitions before taking its snapshot and holds them until it commits, so a read never returns a result a truncation could have changed; prune skips its pass if it cannot get its locks within its lock timeout. The comparison adds two catalog lookups to each read and takes no partition locks, so prune is blocked no more often than before.
- Claiming from a ready slot that holds tombstones no longer scans the slot's whole tombstone partition on every claim (#713, reported and fixed by @Wallace99). Each claim checks its candidate rows against `ready_tombstones`, and for a small batch PostgreSQL could plan that check as a hashed subplan over the partition instead of one index probe per row: a 32-row claim read 10,000 tombstone rows in the regression test. The check now carries `OFFSET 0`, which keeps it correlated. Tombstones are left by cancelled, retried and moved jobs, so the cost grew with churn in the slot. Applied by the `correlated_claim_tombstones` schema patch; no configuration or protocol change.
- The admin queue views no longer time out on a large backlog with many ready tombstones. Tombstone checks in the admin SQL are per-row index probes, and the per-queue `available` count reads at most 5,000 unclaimed rows per lane (`admin::AVAILABLE_LANE_EXACT_COUNT_CAP`). A deeper lane reports its head-sequence depth, as the worker queue-depth gauge does, and sets `QueueOverview::available_is_estimate`; the UI shows `≈N` and `awa queue stats` shows `~N`. While a queue's count is an estimate its `lag_seconds` is a lower bound. The state timeseries reads each lane's newest 5,000 available rows, so a lane that gained more than that inside the window is undercounted there. No schema change. `admin::state_counts` now returns `StateCounts { counts, available_is_estimate }` and `/api/stats` returns `{ "counts": {...}, "available_is_estimate": bool }` instead of a bare state map.
- Cleanup, cron sync, batch operations, metadata refresh, rollup and ring rotation no longer hold back promotion and rescue (#303). The maintenance leader ran every branch from one loop, so while one branch's statement waited on a lock or ran a long scan, scheduled and retryable jobs were not promoted and stale, overdue and timed-out attempts were not rescued. With one `awa.cron_jobs` row locked by another session, the leader's cron sync stalled both for as long as the lock was held, and stopped cron from firing. Promotion and the three rescues now run in their own loop within the leader term, and the cron evaluator starts before the startup cron sync. A rescue pass still delays promotion, and the other branches still delay one another: a stuck cleanup or cron sync still holds back ring rotation and prune. Leadership and the shutdown grace are unchanged, and no configuration or schema change is needed. A leader holds one more pool connection at a time. While a rescue pass runs, lease prune may report more `blocked` outcomes and claim prune may wait out a rescue batch. See [ADR-051](docs/adr/051-maintenance-recovery-loop.md).
- One completion waiting on another transaction's lock no longer stalls every other completion in the runtime. A transaction that changes a running attempt, such as `admin::cancel_tx` inside an application's transaction, holds the attempt's completion lock until it commits. If the attempt's handler returned `Completed` meanwhile, the completion batch waited on that lock, so no other job's completion committed. Once the in-flight completion allowance filled, the runtime stopped claiming in every queue until the transaction ended. With receipts on (the default), a completion batch now leaves an attempt whose lock is held out of the batch, and the worker retries that attempt with backoff for up to two minutes without holding a pool connection, then leaves it to stale-heartbeat rescue as before. Non-success outcomes and kinds with follow-up enqueues already finalized one job at a time and still wait on the lock. With receipts off, a batch still waits. No configuration or schema change. See [a completion waits on an application's transaction](docs/troubleshooting.md#a-completion-waits-on-an-applications-transaction).
- Python handlers receive an asyncio cancellation request when the Rust executor abandons their attempt after its deadline grace or shutdown exceeds its worker timeout (#697). Previously, dropping the Rust result receiver left the Python coroutine running, so repeated abandoned attempts leaked live handlers and could produce late effects. Shutdown also waits up to one additional second for that client's Python handlers to finish cancellation cleanup, then warns if any remain. Cancellable handlers receive `asyncio.CancelledError` and can release resources in `finally`; cancellation is cooperative and cannot stop blocking code, spawned threads, child tasks or handlers that suppress cancellation. No schema change.

## [0.6.16] — 2026-11-10

Recommended for everyone on 0.6.15 using queue storage. Rescue drains a large backlog of abandoned claims, which a killed runtime leaves behind and which stops the queue and claim rings from rotating, in minutes instead of the hours or days 0.6.15 took. Batch inserts (`insert_many_copy`, `insert_many_skip_unique_conflicts`) give way to per-row producers that share their keys or lanes instead of deadlocking with them, and creating a new queue lane no longer deadlocks between `QueueStorage` and SQL producers. Operators can durably halt and resume `maintenance.prune` across the fleet, `admin::get_job` no longer misses a failed job while prune moves it, and `awa migrate` re-applies the claim batch index and batch insert patches with fixes.

### Upgrading

- The schema stays at v40. Run `awa migrate` once as the schema owner while traffic keeps running. On a 0.6.15 database it applies three repeatable patches, each in its own transaction and none taking a table lock: `claim_batch_job_index` again, replacing each queue-storage schema's `ensure_claim_batch_job_index`; `insert_jobs_compat_batch`, replacing the body of `awa.insert_jobs_compat_batch`, so 0.6.15 producers get the deadlock fix as soon as it commits; and the new `prune_controls`, which adds the `awa.runtime_controls` and `awa.runtime_control_observations` tables and the halt and resume functions without altering existing tables. See the [upgrade guide](docs/upgrade-0.6.15-to-0.6.16.md).
- The patch does not grant runtime or operator access. Grant runtime roles `SELECT` on `awa.runtime_controls` and `SELECT, INSERT, UPDATE, DELETE` on `awa.runtime_control_observations`, and an operator role `SELECT` on both and on `awa.runtime_instances` plus `EXECUTE` on `awa.halt_runtime_scope` and `awa.resume_runtime_scope` ([runtime controls](docs/runtime-controls.md#install)). A 0.6.16 runtime that cannot read the control stops admitting prune within five seconds of the patch committing, while other maintenance continues, so apply the grants before rolling binaries, or expect prune to pause until they are in place.
- External migration runners: apply the new `R__claim_batch_job_index.sql` and `R__insert_jobs_compat_batch.sql`, then `R__prune_controls.sql`, after `V40`. Replace all `R__` files together with the full set from `awa migrate --extract-to <dir> --from 40`; `--pending` lists only the patches a database lacks.
- During the roll, a 0.6.15 `QueueStorage` process that is the first to use a new `(queue, priority)` lane can still deadlock with another producer of that lane. Create a new queue's lanes ahead of traffic with the 0.6.16 `awa storage prepare-queue`, or retry the failed transaction.
- 0.6.15 binaries ignore a prune halt and can still become maintenance leader. Upgrade or fence every process that can lead before relying on a halt, and check `awa control status`.
- Faster rescue needs no migration and starts once the maintenance leader runs 0.6.16. On a fleet with a backlog of abandoned claims, expect a burst of retries as it drains: every rescued attempt counts against `max_attempts`, so its job goes back to `retryable` with the usual backoff (2^attempt seconds plus up to 25%, about 2 s for a first attempt) and becomes due at about the rate rescue drains, or fails or moves to the DLQ if that was its last attempt. Closures, retry rows and their WAL arrive at the same rate. Setting `rescue_pass_budget` or `rescue_pass_max_rows` to zero keeps the 0.6.15 cadence of one batch per rescue interval.
- Binaries can roll back to 0.6.15 with the patches left in place. A 0.6.15 leader ignores a stored halt. Rolling the maintenance leader back restores the 0.6.15 rescue rate.

### Fixed

**Rescue and heartbeats**

- Queue-storage rescue drains a large backlog of abandoned claims in bounded time (#627). A killed runtime leaves every attempt it claimed open, and until they close, queue prune skips the queue slots they reference (`queue.unclosed_claim_refs`) and claim prune skips their claim slots, so neither ring can wrap. 0.6.15 rescued at most 500 attempts per kind per 30-second interval, about 33 a second, and its cursor scans reread every claim already swept. A rescue pass now takes 500-attempt batches, each in its own transaction, until a batch comes back short, `rescue_pass_budget` (default 1 s, at most half the rescue interval) is spent, or it has rescued `rescue_pass_max_rows` (default 5,000), and while a backlog remains the next pass runs a second later. Cursor scans seek through the index, so a batch costs the same at the end of a drain as at the start, and rescue runs without JIT, whose compilation took seconds per statement. With the defaults, 1.6 million abandoned row-local claims past their deadlines drained in about 17 minutes (1,600 a second) instead of about 13 hours, and both rings moved past the pinned slots about two minutes later. Deadline and callback rescue act on expired deadlines from their first pass; stale-heartbeat rescue takes more than one batch per pass only once runtime snapshots show the claims' owners gone, about 3 to 3.5 minutes after a runtime stops reporting with default settings. See [draining a backlog of abandoned claims](docs/configuration.md#rescue-backlog).
- Heartbeats no longer queue behind a completion. Compact receipt claims are heartbeated by their claim batch and item index, an attempt whose closer holds its lock is skipped rather than waited for, and lease and progress writes skip rows a finalizer has locked and retry them on the next pass. One stalled completion could otherwise hold up a whole heartbeat pass until other attempts went stale and were rescued. A finished attempt stops flushing progress once its handler returns.

**Enqueue deadlocks**

- `insert_many_copy` and `insert_many_skip_unique_conflicts` no longer deadlock with per-row producers (generic `insert_many`, single-job inserts, 0.6.14 and earlier binaries) that share their unique keys or lanes. Since 0.6.15 the batch function took all of a batch's unique claims before its lanes, so a per-row transaction that held a lane and then inserted a key the batch had claimed waited on the batch while the batch waited on it, and PostgreSQL aborted one of them with `deadlock detected` (`40P01`). For its first 2 s the function now limits each lock wait to 500 ms, or half of its own session's `deadlock_timeout` if lower. A longer wait rolls back the claims and lanes it holds and retries, so the per-row transaction proceeds and the batch then skips, or fails on, the keys that transaction committed. The same covers a transaction that enqueues lanes in separate statements in the opposite order to a batch. This holds when the batch call is the first thing its transaction locks, the per-row session's `deadlock_timeout` is above 500 ms (PostgreSQL's default is 1 s), and the batch inserts its unique claims within 500 ms: roughly 10,000 to 20,000 keys on a fast server, fewer on a slow or busy one. Results, the caller's `lock_timeout` on each wait, and the lane lock window are unchanged.
- Creating a new queue lane through `QueueStorage` (its batch enqueues, and workers promoting scheduled or retried jobs) no longer deadlocks with a concurrent `insert`, `insert_many` or `insert_many_copy`, or a 0.6.14 or 0.6.15 per-row producer, that is also the first to use the same `(queue, priority)` (#692). `QueueStorage` took the lane's provisioning lock before writing its `queue_lanes` row, while SQL inserts write the row first and take the lock in the head-table trigger that creates the lane's sequences, so each waited on the other and one failed with `40P01`. `QueueStorage` now writes the row first too. Lanes that already existed were never affected. No schema change.

**Claim batch index**

- Claim prune no longer treats a partial GIN index on `lease_claim_batches.job_ids`, or a session with `quote_all_identifiers` on, as the claim batch index. It recognises only a valid, non-partial GIN index on `job_ids` alone. When another index or relation already has the index's name, `ensure_claim_batch_job_index` leaves it in place, returns false and raises a warning naming it, instead of reporting the slot indexed; the slot keeps scanning until an operator drops or renames it.
- Refreshing `ensure_claim_batch_job_index` as a migration role that owns it but may only `SET ROLE` to the table owner (PostgreSQL 16+ membership `WITH INHERIT FALSE`) no longer leaves `EXECUTE` with `PUBLIC`. The refresh used to hand the function to the table owner first, after which that role could no longer revoke or grant on it, and PostgreSQL only warned. It now resets `EXECUTE` after the transfer, acting as the new owner when it cannot as itself, so exactly the roles holding `TRUNCATE` on `lease_claim_batches` can execute it, the former owner included. Migrations run with the owner as the effective role, as documented, were not affected.

**Reads during prune**

- `admin::get_job` and the other queue-storage point reads of one job no longer return `JobNotFound` for a failed job while queue prune moves its row out of the slot being pruned. Since 0.6.14 the read used one snapshot, and a prune that committed after that snapshot was taken left the old slot empty and the moved row invisible to it. Prune moves each retained failed row once per ring cycle, and on a new schema prunes slot 0 right after the first rotation, so a read polling for `failed` could hit it within a second of a worker starting. A read that finds nothing now reads once more in a new snapshot.

### Changed

- While a backlog remains, each rescue pass holds the maintenance leader for up to `rescue_pass_budget` plus one batch, so promotion, rotation and prune wait up to that long between passes. On DLQ-enabled queues, exhausted attempts move to the DLQ at the drain rate, and `Rescued` lifecycle hooks that run slower than the drain have events dropped, with a warning, once 1,024 are outstanding on a worker.
- When the batch function's bounded retries run out, it makes one last attempt with ordinary lock waits, as 0.6.15 did. A per-row transaction that holds a lane for longer than about 2.5 s before it inserts one of the batch's keys can therefore still deadlock with it, as can cycles of three or more transactions. A cycle through a lock the batch's own transaction took in an earlier statement, which rolling back the batch cannot release, now ends in `40P01` after about 3 to 4 s instead of 1 to 2 s, and usually aborts the batch's transaction rather than the per-row one. A batch whose unique claims take longer than 500 ms to insert behaves as in 0.6.15; split such batches if they share keys or lanes with per-row producers.

### Added

- `ClientBuilder::rescue_pass_budget` and `rescue_pass_max_rows` (Python `rescue_pass_budget_ms` and `rescue_pass_max_rows`) control how long and how far one queue-storage rescue pass drains. `awa.maintenance.rescue.pass_size` (by `awa.rescue.kind` and `awa.rescue.pass_end`) and `awa.maintenance.rescue.oldest_attempt_age` show a drain in progress.
- Durable operator halt and resume for `maintenance.prune`, in drain mode: `awa control halt`, `status` and `resume`, or the `awa.halt_runtime_scope` and `awa.resume_runtime_scope` functions from an existing SQL session. Compatible leaders observe it on their existing session about once a second and stop admitting rotation, prune, rollups, cleanup, admin metadata refresh and descriptor publication; enqueue, dispatch, handlers, cron, promotion, rescue and admin batches continue. Resume names the current halt's UUID. Status lists live runtimes without supported, recent reports and cannot report the fleet halted while any remain. Older binaries ignore the control. See [runtime controls](docs/runtime-controls.md).

## [0.6.15] — 2026-11-09

Recommended for everyone on 0.6.14 or 0.6.13 using queue storage. A worker whose completions or lifecycle hooks fall behind stops claiming instead of holding every finished job in memory until it runs out, by-job lookups of compact claims no longer read every retained claim batch, and large COPY batches take a queue lane's enqueue lock when they write that lane rather than at their first ready row.

### Upgrading

- The schema stays at v40. Run `awa migrate` once as the schema owner, before or after rolling binaries, while traffic keeps running. It applies two repeatable patches, `claim_batch_job_index` and `insert_jobs_compat_batch`, which add functions and take no table locks. Binaries can roll back to 0.6.14 with the patches left in place. See the [upgrade guide](docs/upgrade-0.6.14-to-0.6.15.md).
- External migration runners: apply `R__claim_batch_job_index.sql` and `R__insert_jobs_compat_batch.sql` after `V40`. Replace all `R__` files together with the full set from `awa migrate --extract-to <dir> --from 40`; `--pending` lists only the patches a database lacks.
- Deployments that revoke `EXECUTE` on new functions from `PUBLIC` should grant it on `awa.insert_jobs_compat_batch` to runtime roles; without it, `insert_many_copy` keeps its per-row path.

### Fixed

**Worker memory**

- Worker finalization is bounded to the larger of the runtime's worker capacity and twice the completion batch size times the completion shard count (1,024 attempts with the queue-storage defaults). A finished handler keeps its worker slot while it waits for finalizer capacity, so when durable completion falls behind the runtime stops claiming instead of holding an unbounded backlog of finished attempts and their payloads in memory. Before, a 120-second completion stall could leave about 77,000 finished attempts and 1 GB in one worker. Attempt heartbeats continue until finalization settles. Lowering `AWA_COMPLETION_BATCH_SIZE` lowers the bound in proportion, for jobs with large payloads.
- Lifecycle hooks (`on_event`, `on_event_kind`) no longer accumulate without bound when they are slower than job throughput. Each attempt's `Started` and outcome hooks now hold its finalizer slot until they return, so slow hooks slow claiming instead of growing worker memory, and a worker-finalized outcome hook runs after that attempt's `Started` hook has returned. Maintenance's `Rescued` and duplicate `Cancelled` events allow 1,024 outstanding hook tasks per worker and drop further events with a warning.

**Claim lookups**

- By-job lookups of zero-deadline (compact) receipt claims — heartbeat and progress flush, completion fallbacks, receipt close, cancellation, rescue and `load_job` — use a GIN index on `lease_claim_batches.job_ids` instead of reading every retained claim batch. Under load those scans could pick parallel plans and exhaust dynamic shared memory. The `claim_batch_job_index` patch installs the index function and takes no table locks; claim prune builds the index on each claim partition right after emptying it, so every partition gains it within one claim-ring cycle and live claims are never blocked behind a build.
- Retried queue-storage jobs and jobs carrying metadata complete by their compact claim batch and item index, instead of reading every retained claim batch.

**Rescue, events and admin reads**

- Heartbeat, deadline and callback rescue of lease-backed attempts reach the stale attempts behind a full batch of attempts whose retained ready bodies are ambiguous. Before, every pass selected the same ambiguous attempts first, left them running, and rescued nothing else.
- A `Completed` lifecycle event, and the job a `Completed` follow-up enqueue spec receives, no longer carry the finished attempt's `heartbeat_at` and `deadline_at`; both are `None`, as a read of the completed job returns them.
- Admin job lists and kind counts work on a queue-storage schema installed with more claim slots than the default, instead of failing with `invalid physical claim slot`, and no longer read other claim slots' receipt closure partitions when they read one slot's open claims.
- Queue-storage job lists without a kind filter select receipt candidate IDs before loading their ready bodies. Kind filters still apply before the limit.

### Changed

- Compatibility COPY inserts (`insert_many_copy` in Rust and Python) take a queue lane's enqueue lock when the batch writes that lane, instead of at the batch's first ready row. The lock is transaction-scoped, so it is still held until the transaction ends. Many producers enqueuing large batches into one queue no longer queue behind each other's whole batches, and promotion into a busy queue waits less. The batch goes through the new `awa.insert_jobs_compat_batch` function, which prepares job ids, unique claims and payloads first, then registers each new lane and reserves each lane once, in the sorted `(queue, priority, shard)` order every other producer uses. Each call checks its connection for the function and keeps the per-row path where it is missing or not executable. Results are unchanged: input order, with jobs whose unique key is already claimed skipped.
- A batch through `awa.insert_jobs_compat_batch` takes all its unique claims before any lane lock, while per-row inserts (generic `insert_many`, single-job inserts, 0.6.14 and earlier binaries) take each job's claim and lane together, lane by lane. A per-row transaction that already holds a lane the batch needs and then inserts a job whose unique key the batch has claimed but not committed now fails with `deadlock detected` (SQLSTATE `40P01`) instead of skipping the job or failing with a unique violation (`23505`). Retry the aborted transaction. Batches through the function do not deadlock with each other this way.

### Added

- `insert_many_skip_unique_conflicts` (Rust) inserts a batch through `awa.insert_jobs_compat_batch`, skipping jobs whose unique key is already claimed, and returns the inserted rows in input order. Use it instead of retrying a failed `insert_many` one job at a time, which takes the lane lock once per job. It needs the `insert_jobs_compat_batch` patch. Generic `insert_many` is unchanged.
- `enqueue_lane_contention_test` benchmarks many producers on one lane, with a nightly gate on per-lane throughput and lock hold time.

## [0.6.14] — 2026-11-08

Recommended for everyone on 0.6.13 using queue storage. A busy queue no longer stalls promotion of the others, prune backs off cleanly under lock contention, new queue lanes are usable by every runtime role, and jobs no longer stay running, run again or get misreported after priority aging.

### Upgrading

- The schema stays at v40. Run `awa migrate` once as the schema owner while workers keep running. It applies the repeatable `definer_lane_provisioning` patch and repairs existing lane sequences. Then roll workers, producers and admin processes in any order. Binaries can roll back to 0.6.13 with the patch left in place.
- `awa storage lane-sequences` checks lane-sequence ownership and grants and exits with code 2 while problems remain; `--repair` fixes what the connected role may.
- External migration runners: apply `R__definer_lane_provisioning.sql` after `V40` (`awa migrate --extract-to <dir> --pending`), replacing all `R__` files together, then run `awa storage lane-sequences --repair` as the migration role. See the [upgrade guide](docs/upgrade-0.6.13-to-0.6.14.md).

### Fixed

**Lane ownership**

- A queue lane created by one runtime role is usable by every other runtime role. Before, its sequences belonged to whichever role created it, so other roles could fail with `permission denied for sequence`, for example after `enqueue_shards` was raised. New lanes now belong to the schema owner with the head table's grants, and migration repairs existing ones, including when the migration role can only `SET ROLE` to the schema owner.

**Promotion, prune and lock contention**

- A busy queue lane no longer delays promotion of other queues or maintenance. Promotion waits 50 ms for a lane's locks and hands a busy lane to a dedicated waiter.
- A lock timeout anywhere in prune or terminal rollup rolls the attempt back and reports `Blocked` instead of an error, and prune backs off.
- Admin job details, lists and kind counts release partition locks between read phases, so they block prune less, and lists of retained history do less repeated work.
- A read cancelled while starting its transaction closes its connection, so the next caller cannot inherit an open transaction and its partition locks.

**Job correctness after priority aging and recovery**

- Physical priority aging no longer moves a ready row that is being claimed. Before, it could tombstone the body of a just-claimed job, after which completion, cancellation and rescue failed and the claim ring stayed pinned. Bodies left tombstoned by older releases are recovered when the job is read, completed, cancelled or rescued.
- Reads and callbacks find attempts that priority aging or a priority change moved, and admin lists and kind counts include running jobs whose claims have not yet become leases.
- Failed jobs keep their arguments, attempt limit and lane in terminal history; manual retries and DLQ moves keep the correct priority and lane.
- Schema-only admin clients work with ready rings larger than the default.

**Workers**

- Workers retry lock contention during finalization for up to 120 s with the handler's saved result, keeping the job's heartbeat until the outcome settles.
- Graceful shutdown waits for pending finalization before stopping heartbeat and maintenance, within the existing drain timeout.
- A completion or callback wait that has committed is no longer reported as failed if re-reading the job for its lifecycle event fails.

**CLI**

- `awa migrate` rejects `--sql` combined with `--extract-to`. Before, `--sql` silently won and nothing was extracted.

### Since 0.6.14-alpha.1

For testers of the prerelease, these fix behaviour that alpha.1 introduced:

- Promotion no longer holds a lane's locks while waiting for PostgreSQL's cluster-wide NOTIFY lock at commit, where under concurrent enqueues the 50 ms lane timeout could expire and roll the batch back. Claimers are woken once after the lanes commit.
- With lifecycle hooks registered, a completion builds its event from the job the worker holds instead of re-reading it, which cost about 24 round trips per completion.
- Rescue skips an attempt with ambiguous retained bodies and logs an error on each pass, instead of failing the whole rescue.

### Added

- `ClientBuilder::prune_lock_timeout` in Rust and `queue_storage_prune_lock_timeout_ms` in Python configure prune's lock wait. The timeout applies to each acquisition; queue prune can wait on up to eight partition locks. The default remains 10 ms. `awa.maintenance.prune.attempts` includes the outcomes `backed_off` and `error`.
- `awa.maintenance.promote.lane_contention` records promotion lane contention and waiter outcomes by queue.
- Multi-runtime soak coverage for killed workers, shard changes, mixed Rust and Python workloads, durable recovery evidence and ring-lock diagnostics.

### Changed

- Python CI tests 3.14 and 3.15. Older interpreter versions remain best-effort; package classifiers list 3.14 and 3.15.
- Operator guidance explains that longer rotation intervals reduce churn while increasing rows and index size per slot and extending retained history.

### Known limitations

- A job-detail read can race prune and briefly show a completed job as available or missing; reading again returns the current state.
- If an older release's aging race left two equally plausible bodies for one running attempt, reads and direct transitions of that attempt fail with an ambiguity error, and rescue skips it until the bodies are repaired.
- A worker completing a job with the body it already holds does not retire an unclaimed copy left by older aging, so that copy can run again (at-least-once).
- Direct API calls that recover a body left by older aging (external callback complete, fail and retry; admin cancel and retry; completion by ID) can fail with SQLSTATE 55P03 under contention and must be retried. Workers retry automatically.
- The installed `terminal_jobs` SQL view still reports the stored priority for older rows whose priority changed.

## [0.6.14-alpha.1] — 2026-11-07

Prerelease of 0.6.14; every change is listed under 0.6.14.

## [0.6.13] — 2026-11-06

Ships everything in 0.6.13-alpha.1, which soaked without regressions, plus the batch-enqueue deadlock fix.

### Added

- **`QueueStorage::rescue_stale_heartbeats_with_dlq`,
  `rescue_expired_deadlines_with_dlq` and `rescue_expired_callbacks_with_dlq`**
  take a per-queue predicate and dead-letter exhausted attempts in the rescue
  transaction. The existing methods keep their behaviour and fail exhausted
  attempts into `done_entries`.

### Changed

- **One LISTEN connection per runtime, idle polling backoff and bounded claims.** Queue dispatchers share a listener and a runtime-wide claim semaphore (`ClientBuilder::max_concurrent_claims`). Empty queues back off from `poll_interval` to a 2 s cap when notifications are available; poll-only runtimes retain `poll_interval`. Saturated claim waits observe shutdown, and late-starting tasks receive cancellation. Dispatcher exit and worker drain share the timeout. The idle cap stays internal to preserve `QueueConfig` struct literals.

### Fixed

- **Batch enqueues take their lane locks in one order, so they no longer
  deadlock with each other.** On queue storage every enqueue holds a
  transaction-scoped advisory lock on its `(queue, priority, shard)` lane
  until commit. `insert_many` and `insert_many_copy` took those locks in input
  order, while `QueueStorage` batch enqueues took them in sorted order, so a
  batch spanning several queues listed differently from another batch or from
  a `QueueStorage` enqueue could deadlock with it (`40P01`). The two insert
  paths now sort rows by `(queue, priority, shard)`, queues compared bytewise,
  before they reach `awa.insert_job_compat`, the order `QueueStorage` already
  used, and still return rows in input order. Job ids within a batch that
  spans several lanes are now allocated lane by lane rather than in input
  order, and when an `insert_many_copy` batch carries the same unique key in
  more than one lane, the row in the lowest lane is the one inserted. A
  transaction that enqueues with separate statements still takes locks in
  statement order; see "`deadlock detected` while enqueueing" in the
  troubleshooting guide.

- **Scheduled, snoozed and retry-after jobs are no longer held back while
  the maintenance leader is overloaded.** The leader backs a maintenance
  branch off for a cooldown after its body repeatedly runs longer than its
  interval, and promotion, which makes every scheduled, snoozed and
  retry-after job runnable, was backed off like the rest, so those jobs
  waited out the cooldown. The cooldown also counted ticks, and under CPU
  starvation the leader loop services a branch's tick only once many other
  branches have run, so a cooldown of a few seconds could last several times
  that. Promotion is no longer backed off; other branches (rescues, cleanup)
  back off for a wall-clock duration of twice the overrunning body, capped
  at five seconds. The leader's interval timers also delay rather than burst
  after a stall, so a stall no longer queues back-to-back catch-up ticks. This replaces the fixed 120-tick
  cooldown, which a branch running slightly over 1.5x its interval re-armed
  on every overrun: a 250 ms promote interval could go quiet for about 30
  seconds at a time, and slow rescue sweeps left expired claims waiting the
  same way.
- **Queue storage's admin counts no longer report zero running jobs when
  lease-claim receipts are on** (backport of the running count in
  [#581](https://github.com/hardbyte/awa/pull/581)). A receipt-held job is
  running without a `leases` row, and `admin::queue_overviews`,
  `admin::queue_overview`, `admin::state_counts` and `admin::state_timeseries`
  counted only `leases`, so `awa queue stats` and the web UI showed no running
  jobs. They now also count open receipt claims.

- **`insert_many` no longer fails above 5,461 jobs in one call.** It built one
  multi-row `VALUES` statement with twelve bind parameters per job, so a call
  with more than 5,461 jobs exceeded PostgreSQL's 65,535-parameter limit and
  failed client-side with `too many arguments for query` before reaching the
  server. It now sends one array per column through a single fixed-text
  statement over `unnest(...)`, so the bind count no longer depends on the
  batch size and the call keeps its single-statement, caller-transaction
  semantics, on both the canonical and queue-storage engines.

- **Cancelling a running job on queue storage no longer races its completion
  into two outcomes.** The fast completion path closes a receipt-backed
  attempt under the attempt's completion lock without locking its claim, and
  the receipt-only cancel locked only the claim. A cancel that ran while a
  completion was uncommitted saw no closure, so both committed: the attempt
  ended with a completion record and a cancelled terminal row. Cancel now finds
  the open attempt, takes its completion lock, and looks again, so it either
  sees the completion and leaves the job alone or cancels it before the
  completion can close it. Bulk cancels take every attempt's lock up front, in
  the order completion batches use.

- **A duplicate unique follow-up no longer fails the job that triggered it.**
  A follow-up enqueued with unique options whose key already existed returned
  `UniqueConflict` from the follow-up `INSERT`, which aborted the trigger's
  transaction and rolled back its completion (or other outcome). The executor
  does not retry a unique conflict, so the attempt stayed running until
  rescue, re-ran, hit the same conflict, and failed once its attempts ran out;
  every trigger after the first failed this way. Each follow-up with unique
  options now inserts under a savepoint, and a conflict on the unique-key
  index skips the duplicate while the trigger commits and the existing
  follow-up stands. Any other unique violation, or a follow-up without unique
  options, still rolls the trigger back as before. The guide to
  [lifecycle hooks](docs/lifecycle-hooks.md) gains a section on deduplicating
  follow-ups.
- **Python: a query after `AsyncClient.migrate()` no longer stalls until the
  pool's acquire timeout.** `migrate()` and `install_queue_storage(reset=True)`
  ran the migrations on a throwaway tokio runtime but with the client's pool,
  so connections the pool opened during the migration went back into it tied
  to a runtime that no longer existed. A later query that picked one up could
  wait 30 s and fail with `pool timed out while waiting for an open
  connection`. The migrations now run on the bindings' shared runtime.
- **JSON floats read back from Postgres exactly.** Postgres prints `jsonb`
  numbers in plain decimal, and serde_json's default parser could round a long
  one to the neighbouring `f64`, so a value like `5.130112436774387e-96` in job
  args read back one unit in the last place off. serde_json's
  `float_roundtrip` feature is now enabled in the workspace and in the Python
  bindings.
- **Poison jobs no longer cycle forever.** A job whose worker crashed or hung
  on every attempt was rescued back to `retryable` indefinitely: stale-heartbeat
  and deadline rescue never checked `max_attempts`, so `attempt` climbed past
  it, on both storage engines. Those rescues now fail the job once its attempts
  are spent, as callback timeouts already did, and on queue storage a
  DLQ-enabled queue dead-letters it with reason `heartbeat_stale` or
  `deadline_exceeded`. On queue storage the DLQ row is written in the rescue
  transaction for all three rescue reasons, including `callback_timeout`; an
  exhausted callback timeout used to be moved in a second transaction, so an
  error between the two left it `failed` outside the DLQ. A job with `max_attempts = 1` that loses its worker
  therefore fails instead of running again. Rescue runs on the maintenance
  leader, so the new behaviour applies once the leader runs this release.
- **A hung handler no longer holds its worker slot forever.** Rescue only
  signalled cancellation, so a handler awaiting something that never resolved
  kept its permit: the rescued retry could not be claimed, and a one-worker
  queue stopped. A handler still running two `deadline_rescue_interval`s past
  its deadline is now dropped at its next `.await`. Blocking code that never
  yields still keeps its slot. For a Python handler the slot is freed but the
  coroutine is not cancelled: it keeps running on its event loop until it
  finishes on its own, so concurrency can exceed `max_workers` while it runs.
  Python handlers should enforce their own timeouts.
- **`JobResult::RetryAfter` now respects `max_attempts`.** `RetryAfter` is
  documented as "this attempt failed; try again after delay X", but the
  completion path never checked exhaustion: a handler that always returned
  `RetryAfter` looped forever, invisible to the DLQ and appending nothing to
  `errors`. A retry requested on the final attempt (`attempt >= max_attempts`)
  now exhausts the job exactly like a retryable error: `failed` state,
  `dlq_reason = max_attempts_exhausted` when the DLQ is enabled, an `Exhausted`
  event, and `on_exhausted_enqueue` follow-ups. A job gets exactly
  `max_attempts` executions regardless of which failure primitive reports
  them. **If your `RetryAfter` loop meant "not yet" rather than "failed",
  return `Snooze`**, which reschedules without consuming the attempt budget.
  `TestClient` (Rust and Python) mirrors the bound.
- **A panicking Rust handler is a failed attempt.** A panic used to escape the
  job task: the job stayed registered in flight, kept heartbeating until its
  deadline rescued it (5 minutes by default), and its message was lost. The
  executor now catches the panic and records `handler panicked: <message>` as
  a retryable failure.
- **An attempt lost to a stall or to a shutdown whose drain timed out now
  costs a real attempt.** On the final attempt, the stale-heartbeat or deadline
  rescue fails the job, or dead-letters it when the queue's DLQ is enabled,
  instead of running it again, and the late completion from the original
  worker is ignored as stale. A job with `max_attempts = 1` therefore fails if
  a deploy's drain times out while it runs.
- **Rescue-exhausted jobs are reported as rescues.** When a stale-heartbeat,
  deadline or callback-timeout rescue takes a job's last attempt, the job emits
  the `Rescued` lifecycle event and runs its `on_rescued_enqueue` follow-ups,
  not `Exhausted` and `on_exhausted_enqueue`. It counts in `maintenance_rescues`
  (and in `dlq_moved` when queue storage dead-letters it) rather than
  `jobs_failed`, as an exhausted callback timeout already did.

- **Duration and size histograms now export explicit bucket boundaries, so latency quantiles are accurate.** `awa.job.duration`, `awa.dispatch.claim_duration`, `awa.dispatch.wake_to_claim_duration`, `awa.completion.flush_duration` and `awa.maintenance.promote_duration` record seconds but were exported with the OpenTelemetry SDK's default millisecond-scale buckets (0, 5, 10, 25, ... 10000), so almost every observation landed in the first bucket and `histogram_quantile` p50/p95/p99 were flat lines near 2.5 s, 4.75 s and 4.95 s whatever the real latency. Latency histograms now use 0.5 ms to 30 s buckets and job duration uses 1 ms to 1 h buckets. The batch-size, capacity and skipped-row histograms (`awa.enqueue.batch_size`, `awa.dispatch.capacity_available`, `awa.dispatch.claim_batch_size`, `awa.completion.flush_batch_size`, `awa.maintenance.promote_batch_size`, `awa.maintenance.rotate.skipped_rows`, `awa.maintenance.prune.skipped_rows`) now use power-of-two buckets from 0 to 8192. Quantile panels become accurate after upgrading. The `le` labels of these histograms change, so a quantile computed over a range that spans the upgrade mixes old and new buckets until the old series age out.

- **Stale-heartbeat and deadline rescue on queue storage no longer reopen an
  attempt that a worker has just completed.** The rescues checked an
  attempt's closure evidence and took its completion lock in the same
  statement. Under READ COMMITTED that statement's snapshot is taken first, so
  a completion that committed between the snapshot and the lock released the
  lock and let the rescue take it while its checks still could not see the
  completion, most easily when the rescue had waited on the claim slot's
  cursor row. The attempt then had a `completed` closure and a `rescued` or
  `deadline_expired` one, plus a retryable row, and the job ran again after it
  had finished. Each rescue now takes the completion locks in a statement of
  its own and decides in a second statement that starts after them, as the
  completion, retry and failure paths already do.

## [0.6.12] — 2026-11-05

Patch release: queue storage no longer drives PostgreSQL 18 into a backend crash when a rescue, cancel or claim close locks a claim that was just rewritten, batch completion and bulk "move failed to DLQ" on queue storage no longer fail once a batch grows past PostgreSQL's bind-parameter limit, draining a queue cancels its backlog in bulk, and cancelling or moving an available job no longer acts on one a worker has already claimed. No migration, no schema patch and no public API change. Upgrading from 0.6.11 is a rolling upgrade of processes; the rescues run on the maintenance leader and any runtime can become leader, so roll all of them.

- **Queue storage no longer drives PostgreSQL 18 into a backend crash when a
  rescue, cancel or claim close locks a claim that was just rewritten.** A
  statement that locks a row another transaction updated after the
  statement's snapshot rechecks the row (EvalPlanQual). In PostgreSQL 18
  (reproduced on 18.6) that recheck rebuilds the statement's run-time partition
  pruning state in memory that is freed when the lock runs out of rows, so a
  later pruning pass in the same statement reads freed memory and the backend
  segfaults ([pgsql-bugs report](https://www.postgresql.org/message-id/CAP2G_gGpV%3DrKMLuET4RW-qO41GvBvi6Czsjsj16eT9hAwHxG6w%40mail.gmail.com)).
  The server then restarts, dropping every connection; on managed services
  with `restart_after_crash` off it fails over instead. The deadline and
  stale-heartbeat rescues hit this whenever a heartbeat rewrote an expired or
  stale claim while they ran: they locked the claim, then marked it closed
  through a pruned scan of `lease_claims`. The rescues now update the slot's
  own claim partition, the completion, heartbeat, callback and close paths
  lock their attempts' claims in a statement that prunes nothing before the
  statements that lock them again, and cancel looks up row and batch receipts
  in separate statements.
- **Completing a large batch and moving many failed jobs to the DLQ no longer
  fail on queue storage** (backport of the writer approach in
  [#506](https://github.com/hardbyte/awa/pull/506)). The `done_entries` and
  `dlq_entries` writers bound every column of every row as its own parameter,
  so a single statement of more than 4,681 completed jobs (3,276 for rows
  written without ready-entry backing) or more than 3,449 DLQ rows exceeded
  PostgreSQL's 65,535-parameter limit and failed with
  `too many arguments for query`, rolling the whole operation back. Bulk
  "move failed to DLQ" on a queue with more than about 3,450 failed jobs
  always failed this way, and completion batches could hit it when
  `AWA_COMPLETION_BATCH_SIZE` is raised above the default of 512. Both writers
  now send one array per column through a fixed-text
  `INSERT ... SELECT FROM unnest(...)`.
- **`admin::drain_queue` on queue storage cancels a backlog in bulk and
  drains every stripe of a striped queue.** It found the queue's jobs through
  a lookup that read every retained ready row, then cancelled them one at a
  time, several statements each, inside one transaction, so draining a large
  backlog took minutes and held its row locks throughout. Scheduled,
  retryable and available jobs are now cancelled 1,000 at a time, each chunk
  one short transaction, with available rows read from each lane's claim
  cursor; waiting jobs are still cancelled one by one and running jobs are
  left alone. Jobs enqueued after the drain starts are left for a later
  call, so draining a queue that keeps receiving work still returns, and
  the drain moves each lane's claim cursor past the rows it cancelled, so
  workers reach the jobs behind them on their next poll. It also matched
  only the logical queue name, so draining a striped queue cancelled
  nothing; it now covers every stripe. `awa queue drain` and the Python
  `drain_queue` use this path.
- **Cancelling, moving or reprioritising an available job on queue storage
  no longer acts on a job a worker has already claimed.** A claim moves its
  lane's claim cursor past the rows it took only after it commits, so
  briefly, or until the next claim if that advance failed, a claimed row
  still looked available. A cancel in that window wrote a cancelled terminal
  row while the attempt kept running, and a move re-enqueued a job that was
  already executing. A claim still in progress was missed the same way.
  These paths now wait for any claim in progress on the job's lane and skip
  rows a claim has recorded, the same evidence claims use to skip them, so a
  cancel reaches the running attempt instead.

## [0.6.11] — 2026-11-04

Patch release: promotion of due scheduled and retryable jobs on queue storage no longer stalls once a backlog builds. No migration, no schema patch and no public API change. Upgrading from 0.6.10 is a rolling upgrade of processes; promotion runs on the maintenance leader, so a stalled deployment recovers once the leader runs 0.6.11, and any runtime can become leader, so roll all of them.

- **Promoting due jobs no longer fails above 3,640 rows in one tick on queue
  storage** (backport of the writer changes in
  [#506](https://github.com/hardbyte/awa/pull/506)). Promotion moves up to
  4,096 due rows from `deferred_jobs` to `ready_entries` in one statement that
  bound every column of every row as its own parameter, so a tick with more
  than 3,640 due rows exceeded PostgreSQL's 65,535-parameter limit and failed
  with `too many arguments for query`. The transaction rolled back and every
  later tick failed the same way, so the backlog only grew. The ready,
  ready-segment and deferred writers now send one array per column through a
  fixed-text `INSERT ... SELECT FROM unnest(...)`, which also lifts the same
  ceiling from batch enqueues of more than 3,640 ready or 4,095 scheduled jobs.

## [0.6.10] — 2026-11-03

Patch release: the admin UI's queue and dashboard reads on queue storage no longer scan retained history, a request the UI's client abandons no longer holds a database connection, and restricted runtime roles can run against pre-provisioned queue lanes without schema `CREATE`. No new migration version and no public API change. The lane fix ships as the idempotent schema patch `prepared_lane_sequences`: `awa migrate` applies it on any v040 database; external runners apply the exported `R__prepared_lane_sequences.sql` (and `R__wait_free_dirty_marks.sql` if not yet applied) after `V40`. The admin fix needs no migration; only the process serving the admin UI has to run 0.6.10 to get it. Upgrading from 0.6.9 is a rolling upgrade: run `awa migrate` once as the owner while traffic continues, then roll processes; binaries can roll back to 0.6.9 with the patch left in place. [`docs/upgrade-0.6.9-to-0.6.10.md`](https://github.com/hardbyte/awa/blob/v0.6.10/docs/upgrade-0.6.9-to-0.6.10.md) has the steps, the rollback, and the optional procedure for running the runtime role without schema `CREATE`.

- **Admin queue and dashboard reads on queue storage follow live work, not
  retained history** (backport of
  [#580](https://github.com/hardbyte/awa/pull/580) and
  [#581](https://github.com/hardbyte/awa/pull/581)). `admin::queue_overviews`
  (the queues and dashboard pages, `awa queue stats`, the Python queue
  stats), `admin::state_counts` and `admin::state_timeseries` built every
  current job through `terminal_jobs`, expanding each completion batch and
  joining it back to `ready_entries`. One production deployment saw the queue
  overview take 22 s, re-run by an open dashboard. They now read the
  live-work tables the worker queue gauges read, count completions from
  batch sizes, and bound the timeseries to rows finalised within its window.
  Counts are unchanged; `running` keeps 0.6's leases-only definition.
  Available rows are found through each lane's segments from its claim
  cursor, as claims find them; recent deletions are matched against each
  affected completion batch once, rather than one batch scan per deletion;
  and queue lag is the age of the oldest available job, as in 0.6.9. A new
  test, `admin_read_cost_test`, serves every endpoint the UI polls against
  ten times more retained history and fails if a read does more work
  (backport of [#584](https://github.com/hardbyte/awa/pull/584)).
- **DLQ retries, purges and moves refresh the admin UI's cached stats and
  queue counts**, which otherwise lagged a DLQ action by up to the cache TTL.
- **The admin UI's runtime page no longer shows the storage transition card
  once the transition is finalized.** It stayed up on every cluster running
  queue storage; it now appears only while an engine is prepared or a mixed
  transition is in flight.
- **`admin::cancel_by_unique_key` and `cancel_by_unique_key_tx` on queue
  storage find running jobs and no longer read retained history**
  (backport of [#586](https://github.com/hardbyte/awa/pull/586), for
  [#585](https://github.com/hardbyte/awa/issues/585)). The candidate lookup
  built every available ready row before filtering by key, reading every
  retained ready row, and missed jobs running on receipt claims not yet
  materialised into `leases`. Given a queue, the lookup now starts from that
  queue's ready rows holding the key and checks only those jobs for being
  available, leased or on an open receipt claim; with no such row, only the
  `deferred_jobs` key index is read. Its cost follows that queue's own rows,
  not other queues' backlogs or the claim ring, which a long-running job can
  keep from pruning. On a database with 180,000 retained ready rows and
  120,000 retained claims in other queues, a lookup took 1.7 ms for a missing
  key and 11–20 ms to cancel a scheduled or available job, against 2.8 s for
  0.6.9. Without a queue, available rows are walked lane by lane from the
  claim cursor and open receipt claims are read in full. Two older gaps are
  also closed: on a striped queue, a lookup by the logical name now finds
  jobs in its `queue#N` lanes, and a job that finishes between the lookup
  and the cancel returns `None` instead of `JobNotFound`, as on the
  canonical engine.
- **A request the admin UI's client abandons no longer holds a database
  connection for good.** When a browser closes a tab or a proxy times out,
  the server drops the request but Postgres keeps running its query. If that
  query then ended in an error, sqlx closed the connection with a hard close,
  which hangs on a TLS connection, so the pool lost that slot permanently.
  `awa serve` now sets a 60-second statement timeout (`--statement-timeout`,
  `AWA_STATEMENT_TIMEOUT`), recovers such connections when they are released,
  and on Postgres 14+ sets `client_connection_check_interval` so a query stops
  when its connection closes. Applications embedding `awa_ui::router` can
  build their pool with the new `awa_ui::admin_pool_options` and
  `admin_connect_options`. Backport of
  [#583](https://github.com/hardbyte/awa/pull/583).
- Restricted runtimes can use pre-provisioned queue lanes without schema
  `CREATE` ([#501](https://github.com/hardbyte/awa/pull/501)). The lane helpers
  skip `CREATE SEQUENCE` when the sequence exists and raise SQLSTATE `42501`
  with a provisioning hint when it does not. Ships as the schema patch
  `prepared_lane_sequences` (applied by `awa migrate`, exported as
  `R__prepared_lane_sequences.sql`). The patch replaces only those three
  functions on each queue-storage schema, so it takes no table locks and
  can run under live workers. New `awa storage prepare-queue` and
  `QueueStorage::prepare_queue` provision lanes as the migrator; runtime roles
  need `USAGE, SELECT, UPDATE` on the lane sequences.
- **The patch counts as applied only when every queue-storage schema has it.**
  The `prepared_lane_sequences` probe checked the helpers in `awa` alone, so a
  custom schema restored or prepared with the 0.6.9 helpers was missed once
  `awa` passed, and a database whose only active substrate was a custom schema
  never passed. The probe now checks the installer, the refresh function and
  every substrate's helpers, and the new `migrations::schema_patch_status`
  names each schema still lacking the patch.
- **`awa migrate` reports what it did and refuses ranges it cannot honour.**
  It prints the schema version, each patch and what it updated, and storage
  routing before and after, and exits 1 naming any schema a patch could not
  reach (`migrations::run_with_report` returns the same report). `--from`,
  `--to` and `--version` are refused when applying, where they used to be
  ignored in favour of a full migration. `--sql` output is one transaction
  holding the migration advisory lock, with `ON_ERROR_STOP` guidance in its
  header; `--no-transaction` prints it bare.
- **`awa storage prepare-queue` works on lanes a 0.6.9 runtime created.**
  A runtime role with schema `CREATE` owns the lane sequences it creates, and
  provisioning such a lane as the owner failed with `permission denied for
  sequence`: the head tables' `BEFORE INSERT` triggers run even for a row that
  `ON CONFLICT DO NOTHING` then skips. Lane provisioning now inserts only the
  rows that are missing.
- **The 0.6.9 → 0.6.10 → 0.6.9 journey is a release gate.** A new CI job,
  `patch_upgrade_rehearsal_test` on PostgreSQL 17 and 18, installs with the
  released 0.6.9 CLI, runs the released 0.6.9 Python worker as a separate
  runtime role in a custom queue-storage schema, patches under that traffic
  (no Awa table locks, sequence positions kept, routing unchanged), runs both
  versions together through worker kills, retries and scheduled jobs, rolls
  back to 0.6.9, tightens privileges, and accounts for every job.

## [0.6.9] — 2026-09-14

Patch release: widens the OpenTelemetry dependency range so `awa-metrics` unifies with a consumer's existing provider. No schema change, no migration, and no public API change.

- **`awa-metrics` no longer forces a second `opentelemetry` crate into the dep
  tree ([#489](https://github.com/hardbyte/awa/pull/489)).** The workspace
  pinned `opentelemetry` and `opentelemetry_sdk` at `0.31`, so a consumer held
  on 0.30 — for example through `tower-otel-http-metrics` 0.16, which has no
  0.31+ release — ended up with both versions linked. Each carries its own
  static global meter provider, so `AwaMetrics::from_global()` bound to a no-op
  provider and the queue depth and lag gauges recorded into a void. The range is
  now `>=0.30, <0.33` for both, letting Cargo unify on whatever the consumer
  already has; the metric API surface used by `awa-metrics` (`Meter`, `Counter`,
  `Gauge`, `Histogram`, `UpDownCounter`, `KeyValue`, `global::meter`) is
  identical across 0.30–0.32. Backported from main; thanks to
  [@sean-nzl](https://github.com/sean-nzl).

## [0.6.8] — 2026-09-14

Patch release: removes a deadlock class in the canonical engine's admin dirty-key triggers, retries finalize transactions aborted as deadlock victims, and carries the Python shutdown and storage-upgrade fixes merged since 0.6.7. No new migration version and no public API changes. The fix arrives as the idempotent schema patch `wait_free_dirty_marks`: `awa migrate` applies it on any v040 database; external runners apply the exported `R__wait_free_dirty_marks.sql` (from `awa migrate --sql`, `--extract-to`, or `awa.schema_patches()`) after `V40`.

- **Job transitions no longer wait on, or deadlock through, the admin
  dirty-key triggers ([#492](https://github.com/hardbyte/awa/issues/492)).**
  The v006 triggers marked touched queues and kinds with `INSERT ... ON
  CONFLICT DO NOTHING` into keyed tables, which blocks on another transaction
  whenever the keyed row is uncommitted; the 2 s drain and the
  `TRUNCATE`-based 60 s refresh made that routine, and two re-schedules in one
  queue could deadlock through it. The fix ships as the idempotent schema patch
  `wait_free_dirty_marks` (the same SQL as awa 0.7 migration v046): append-only
  `admin_dirty_queue_marks` / `admin_dirty_kind_marks` with no unique index, a
  drain that deletes only the visible rows it recounts, and a refresh without
  `TRUNCATE`. `awa migrate` applies the patch on a v040 schema; `awa migrate
  --sql` / `--pending` / `--extract-to` and Python `awa.schema_patches()` emit
  it as a repeatable `R__wait_free_dirty_marks` script for external runners; it
  records no `schema_version` row. The executor re-runs a finalize transaction
  aborted as a deadlock victim (SQLSTATE `40P01`, three retries) instead of
  leaving the job to heartbeat rescue, counted in
  `awa.completion.deadlock_retry`.

- Python `Transaction`/`SyncTransaction` handles released without commit or
  rollback now roll back on the shared Tokio runtime. Previously garbage
  collection on a thread without a runtime, including interpreter exit,
  panicked inside sqlx's pool return with "this functionality requires a
  Tokio context".

- Emit a stderr diagnostic after five seconds of stalled native Python shutdown,
  while retaining the join required for safe interpreter finalization.

- Rejected Python bridge operations preserve client lifecycle state; canonical
  callback retries notify dispatchers only when their transaction commits.

- Cancel and join native Python async operations and join completion callbacks
  before interpreter finalization, preventing the reproduced exit-time CPython 3.12 SIGSEGV after
  `await client.close()`. Worker shutdown and pool close remain explicit.

- Preserve canonical callback resolution during mixed storage transitions (#462),
  including handler registration, polling, lease fencing, and transaction rollback.
- Add `storage enter-mixed-transition --quiesced` for a stopped fleet, refusing
  fresh runtime snapshots with millisecond precision, checking the complete target
  substrate, and retaining canonical backlog/finalize gates (#457).

## [0.6.7] — 2026-08-31

Patch release: CLI help credential redaction and dependency security updates. No migrations, schema changes, or public API changes.

### Fixed

- **CLI help no longer prints credential-bearing environment values.** `awa --help` hides the resolved `DATABASE_URL`, while `awa serve --help` and `awa callbacks serve --help` hide `AWA_CALLBACK_HMAC_SECRET`. The CLI still accepts those environment variables and help still identifies their names, but their current values are never rendered.
  - If help output containing either value was captured in CI logs, support bundles, or another shared location, remove that output where possible and rotate the exposed credential.
- **The bundled admin UI no longer resolves the vulnerable `seroval` 1.5.1 transitive dependency.** The lockfile now selects 1.5.6, which contains the fix for [GHSA-mv8w-475r-vwqw](https://github.com/advisories/GHSA-mv8w-475r-vwqw).
- **Rust transitive dependencies with published advisories are updated.** Both Rust lockfiles now select `h2` 0.4.16, fixing [RUSTSEC-2026-0258](https://rustsec.org/advisories/RUSTSEC-2026-0258), and the main workspace selects `crossbeam-epoch` 0.9.20, fixing [RUSTSEC-2026-0204](https://rustsec.org/advisories/RUSTSEC-2026-0204).

## [0.6.6] — 2026-08-14

Patch release: storage-transition convergence and recovery fixes. No migrations, schema changes, or public API changes.

### Fixed

- **Canonical drain now converges for perpetually snoozing jobs ([#456](https://github.com/hardbyte/awa/issues/456)).** During a storage transition, the re-scheduling completions of canonical-claimed jobs — snooze, retry backoff, and `RetryAfter` — now leave the canonical plane instead of writing back into canonical `scheduled_jobs`. Ordinarily the fresh-id successor lands in the active queue-storage schema's `deferred_jobs`, with any required unique claim acquired and attempt/errors/progress preserved. If a newer duplicate already owns that claim, the successor is recorded as cancelled terminal evidence with `rescheduled as duplicate`; it is never executable, and the newer holder wins. A workload whose handlers snooze on every run previously replenished `canonical_live_backlog` forever, so `awa storage finalize --wait` could never pass. No migration and no schema change: the fix is runtime SQL against the existing v040 schema, because the clusters that need it are exactly the unfinalized ones. Stale-completion protection is unchanged — the take of the canonical row carries the same `state = 'running' AND run_lease = $n` guard, the successor takes a fresh id, and the transaction holds `FOR SHARE` on the transition singleton so a concurrent `storage abort` cannot restore canonical routing between the routing decision and the insert. Maintenance leaders also promote the other plane's deferred backlog for the duration of the transition, so drain and post-flip execution no longer depend on which runtime holds leadership. The rescue sweeps (stale heartbeat, expired deadline, callback timeout) mirror the same way, covering both planes from either leader, so jobs mid-flight at the routing flip no longer stay stuck `running` — the issue's related sharp edge. The canonical rescue and terminal completion writes (fail, cancel, callback park) now target the physical tables directly: the `awa.jobs` compatibility view routes to the queue-storage plane once routing flips, so writing through it silently missed canonical rows and wedged the very jobs the drain must retire — callback-carrying jobs above all, since they deliberately stay canonical.

## [0.6.5] — 2026-07-29

Patch release: one telemetry fix. No migrations, no schema changes, no API changes.

### Fixed

- **Dispatcher and heartbeat traces no longer grow for the lifetime of the worker ([#449](https://github.com/hardbyte/awa/issues/449)).** `Dispatcher::run` and `HeartbeatService::run` own loops that run until shutdown, so instrumenting them kept one span open and accumulated every poll, claim, lease heartbeat, and progress flush under it. Traces grew past backend size limits — Tempo rejected them with `TRACE_TOO_LARGE` at 5 MB — and the export pressure surfaced as `BatchSpanProcessor` timeouts. Neither loop is instrumented now, and each poll and heartbeat tick is its own `debug`-level trace root. Poll spans keep their `queue` attribute.
  - The roots are `debug` rather than `info` so the fix does not trade one telemetry problem for another: they tick whether or not there is work, and at the default 200 ms `poll_interval` an info-level poll span would open ~5 traces/s per queue-claimer recording "claimed nothing". An `info` pipeline creates neither span; empty polls stay visible through `awa.dispatch.empty_claim` and the claim-duration histogram, which are metrics. Raise your filter to `debug` for the dispatcher target when you want them.
  - Span names are unchanged on this line. The 0.7 fix additionally renames these roots to follow OTel messaging conventions and adds `messaging.destination.name` alongside `queue`; neither is backported, because this line has no ADR-039 producer-side conventions for them to pair with and a patch release should not move or grow telemetry names.
  - Both PG-listener fallback paths now log `queue` explicitly and log at `warn`: poll-only is degraded but working, and is the expected path under a transaction-mode pooler ([#374](https://github.com/hardbyte/awa/issues/374)).
  - No schema, migration, or API change. Backport of [#450](https://github.com/hardbyte/awa/pull/450); the regression test added there covers the same code on `main` (0.6 predates the span-exporter harness it uses).

## [0.6.4] — 2026-07-22

Patch release: one performance fix for idle background IO. No migrations, no schema changes, no API changes.

### Performance

- **Idle rings no longer `TRUNCATE` empty sealed slots every maintenance tick.** On an idle queue the ring-rotation cursor keeps advancing over empty slots, so `prune_oldest` / `prune_oldest_leases` / `prune_oldest_claims` re-took `ACCESS EXCLUSIVE` and issued a destructive `TRUNCATE` on an already-empty oldest sealed slot every rotation tick — continuous relfilenode churn and WAL-flushing commits with **zero jobs in the system**. That idle DDL is near-free on local-SSD Postgres but saturates the IO path on disaggregated-storage engines such as AlloyDB, inflating p99 latency for co-located application queries. Each prune now proves the target slot's child partitions are empty before locking and returns `PruneOutcome::Noop` when there is nothing to reclaim.
  - Non-empty slots still follow the same lock + liveness-recheck + truncate path, so no reclamation is skipped and no data can be stranded; the queue prune also keeps its per-slot `queue_terminal_live_counts` cleanup on the skip path so exact per-queue counters cannot drift.
  - Measured on an idle queue against AlloyDB Omni (30 s window, zero jobs): destructive `TRUNCATE`s dropped from ~82/s to 0 and WAL generation fell ~50×.
  - This is the prune-side equivalent of the rotation-side idle-skip that ships in 0.7.0 ([#409](https://github.com/hardbyte/awa/pull/409)).

## [0.6.3] — 2026-07-15

- **Migrations no longer require superuser ([#431](https://github.com/hardbyte/awa/pull/431)).** The queue-storage migrations (v024 onward) discovered substrate schemas by probing every schema in `pg_namespace` with `to_regprocedure()` / `to_regclass()`, which raise `permission denied for schema pg_toast` (or any other schema the role lacks `USAGE` on) for a non-superuser — so on managed Postgres, where the migration role owns the `awa` schema but is deliberately not a superuser, provisioning failed at migration v024. Discovery now uses shared-catalog lookups (`pg_proc` / `pg_class`) gated on `has_schema_privilege()`, which never trigger per-schema permission checks. No behavioural change for superusers or single-schema installs; on shared databases, discovery is additionally restricted to substrates the role can actually access. A regression test now runs the full migration chain as a `NOSUPERUSER` owner role, so the scan idiom cannot creep back in. If you run migrations through your own external tooling, note that the historical migration files changed in place (semantically equivalent SQL); Awa's built-in migrator tracks applied versions by number and is unaffected.

## [0.6.2] — 2026-07-13

- **Safe 0.7 rolling-upgrade stepping-stone ([#392](https://github.com/hardbyte/awa/issues/392)).** The 0.6 migrator now refuses unknown newer schemas before legacy-version normalization can rewrite `awa.schema_version`. It recognizes exactly the additive v043 schema while every installed ring cursor remains in `columns` authority, allowing a 0.6.2/0.7 mixed fleet during the expand phase; it refuses after the one-way ledger-authority flip. Upgrade every 0.6.0/0.6.1 runtime to 0.6.2 before applying 0.7 migrations. If migration runs first, roll 0.7 workers promptly: crash and heartbeat rescue remain available, but deadline-based rescue for jobs claimed on v043 resumes when the first 0.7 maintenance runtime starts. Awa's built-in migrator applies v041-v043 atomically, so other sessions see v040 or v043. An external runner that commits each version separately can expose v041/v042; a restarting 0.6.2 worker refuses those transient schemas and reconnects after v043 is committed.
- **Queue-storage finalization no longer requires restarting drained workers.** Migration v040 narrows the finalization gate to live canonical-only runtimes. Pre-flip auto runtimes still report `canonical_drain_only`, but once `canonical_live_backlog()` is zero all supported writes already route to queue storage, so `awa storage finalize --wait` can complete immediately and those idle runtimes can roll normally afterward.

## [0.6.1] — 2026-07-07

Patch release: one canonical-engine bug fix, no migrations, no API changes.

### Fixed

- **Rescue sweeps no longer wedge on a unique-key conflict ([#388](https://github.com/hardbyte/awa/issues/388)) — both engines.** A unique job whose `unique_states` mask excludes `running` holds no claim while executing, so a newer duplicate can legitimately be enqueued and take the claim; returning the older job to a claiming state then conflicts. On the **canonical** engine the batched rescue UPDATEs (`running -> retryable`, `waiting_external -> retryable`) tripped the `sync_job_unique_claims` trigger (`idx_awa_jobs_unique`) and the whole 500-row sweep aborted every maintenance tick. On the **queue-storage** engine the same shape hid one layer deeper: rescue re-inserts each rescued job as a `retryable` deferred row inside one batch transaction, and `sync_unique_claim` raised `UniqueConflict` — aborting the whole batch identically. Both engines now degrade per row: clean rows rescue as before; the conflicted row is **cancelled** with an error entry (`rescued as duplicate: unique claim held by a newer job`) — the claim holder wins — via a savepoint on queue storage (terminal counters stay exact) and a row-at-a-time retry on canonical. Fallback cancellations dispatch the normal `Cancelled` lifecycle event and are counted under `awa.rescue.kind = "<kind>_duplicate_cancelled"`. Modelled in `correctness/storage/AwaCanonicalUniqueRescue.tla` (per-row config passes the `Convergence` liveness property; the batch-only config is the retained production-wedge counterexample), with end-to-end regression tests on both engines.

- **Admin UI no longer renders storage *capability* as the engine in use.** The per-instance badge previously showed `storage_capability` — which reads `queue_storage` for every capable worker even on a fully canonical cluster — and the sidebar cluster chip aggregated the same field. The runtime page now derives and shows the **effective engine** (from capability, transition role, and the authoritative transition state), noting capability only when it adds information, and the sidebar chip labels the cluster from `/api/storage` instead. Publishing the resolved engine in runtime snapshots (so the UI need not derive it) is tracked in [#391](https://github.com/hardbyte/awa/issues/391).

### Operator note

If a cluster is currently wedged (repeating `Failed to rescue ... idx_awa_jobs_unique` logs), upgrading is sufficient — the next sweep resolves it. The mask itself is still worth revisiting: on the canonical engine, a `unique_states` mask that a runtime transition can *enter* from outside (e.g. including `retryable` but not `running`) always risks superseded-job cancellations; masks closed under retry/rescue/promotion (`{}` or the full non-terminal set) avoid the conflict entirely. See the new [troubleshooting entry](docs/troubleshooting.md#rescue-fails-with-idx_awa_jobs_unique).

## [0.6.0] — 2026-07-04

The 0.6 line makes the append-only **queue-storage engine** the default and the supported substrate for high-throughput, low-bloat operation on managed Postgres. The [#169](https://github.com/hardbyte/awa/issues/169) pinned-MVCC dead-tuple gate **passed** on `main`: after the rc line removed the last dominant hot-row update path (the `queue_claim_heads` ready-segment routing cache), a 60-minute idle-in-transaction soak holds bounded queue depth through the pinned hour and drains fully in recovery. See "Benchmark evidence" below for the caveats — awa is not immune to long readers, and this release does not claim otherwise.

This entry frames the consolidated `0.5.x → 0.6.0` diff as one release; the dated `0.6.0-{alpha,beta,rc}` sections below remain the granular development log. Migrations v001–v039 apply via `awa migrate`; existing installs walk the staged transition (see "Upgrading from 0.5.x"). The SQL-only path for external migration tooling is documented in [`docs/migrations.md`](docs/migrations.md).

### What's new since 0.5.x

**Storage and durability**

- **Queue-storage engine, default-on** ([ADR-019](docs/adr/019-queue-storage-redesign.md)). Append-only `ready_entries`, `deferred_jobs`, `done_entries`, and `dlq_entries` paired with a partitioned receipt ring keep dead-tuple footprint bounded under sustained load. Replaces the row-mutating canonical engine for fresh installs.
- **No remaining hot-row update paths on the claim/complete loop.**
  - Lane cursors moved from MVCC-updated rows to Postgres sequences ([#321](https://github.com/hardbyte/awa/pull/321), v027).
  - Completion, DLQ, retry, and discard no longer `DELETE FROM ready_entries`; they route through append-only ready segments plus a tombstone ledger ([#323](https://github.com/hardbyte/awa/pull/323), v028).
  - Terminal counts append signed rows to a delta ledger that the maintenance leader folds asynchronously ([#329](https://github.com/hardbyte/awa/pull/329), v030, [ADR-026](docs/adr/026-narrow-terminal-history.md)).
  - The per-claim `queue_claim_heads` routing-cache update — the last dominant dead-tuple accumulator under a pinned horizon — is gone; claim routes through the `ready_segments` control plane instead ([#355](https://github.com/hardbyte/awa/pull/355), v039).
  - Rollup mutation and segment truncation stand down while another backend pins the MVCC horizon, then catch up once it clears ([#333](https://github.com/hardbyte/awa/pull/333)).
- **Compact receipt claim and completion batches** ([#352](https://github.com/hardbyte/awa/pull/352), v036–v038, [ADR-026](docs/adr/026-narrow-terminal-history.md)). Receipt-backed successful completions write compact terminal batches instead of one `done_entries` row per job, with compact claim-local closure, ready-segment, claim-attempt, and lease-claim evidence so stale scans stay bounded. `{schema}.terminal_jobs` is the public terminal read surface — direct SQL against `done_entries` must not assume all completed jobs are physically stored there.
- **Failed-terminal retention floor** ([#337](https://github.com/hardbyte/awa/issues/337), v032, [ADR-032](docs/adr/032-failed-terminal-retention.md)). Non-DLQ `failed` terminal rows stay retryable for at least `failed_retention` (default `72h`); rows aged past the floor are folded into a cumulative, monotonic `QueueCounts.pruned_failed` so operators have standing visibility of loss that was previously silent. `retry_failed_by_kind` / `retry_failed_by_queue` report the matched/retried/pruned split rather than silently dropping ids.
- **Receipt-plane ring partitioning** ([ADR-023](docs/adr/023-receipt-plane-ring-partitioning.md)). `lease_claims` and `lease_claim_closures` partitioned by claim slot, rotated by the maintenance leader, with bounded per-slot cursors so rescue/close/deadline sweeps cost work proportional to live receipts ([#349](https://github.com/hardbyte/awa/pull/349), v033–v035).
- **Per-claim deadlines** in receipts mode. Set `QueueConfig.deadline_duration` to bound a single attempt; rescue force-closes expired claims with `'deadline_expired'`.
- **Staged 0.5 → 0.6 transition tooling**: `awa storage prepare`, `prepare-queue-storage-schema`, `enter-mixed-transition`, `finalize` (with `--wait` / `--check`, [#298](https://github.com/hardbyte/awa/pull/298)), `abort`, plus a storage-transition readiness UI ([#299](https://github.com/hardbyte/awa/pull/299)). `awa migrate` owns the `awa.*` substrate DDL ([#308](https://github.com/hardbyte/awa/issues/308), v023) — it is no longer installed opportunistically, and `awa --reset --schema awa` is rejected. Fresh installs auto-finalize on first `awa migrate`. Full procedure in [`docs/upgrade-0.5-to-0.6.md`](docs/upgrade-0.5-to-0.6.md).

**Operator surfaces**

- **Dead Letter Queue** ([ADR-020](docs/adr/020-dead-letter-queue.md)). Per-queue `dlq_enabled` policy plus a full admin surface: `awa dlq depth | list | retry | retry-bulk | move | purge` (CLI), matching admin UI tab, Rust/Python client APIs.
- **Durable batch operations** ([#328](https://github.com/hardbyte/awa/pull/328), v029, [ADR-030](docs/adr/030-batch-operations.md)). Crash-safe, maintenance-driven bulk `set_priority` and `move_queue` over job selections, with preview/submit/list/get/cancel/purge through the HTTP API, CLI, and admin-UI Batch Ops tab; Python parity via [#332](https://github.com/hardbyte/awa/pull/332). The first-class reprioritization surface ([#307](https://github.com/hardbyte/awa/issues/307)).
- **Transaction-scoped admin cancel** ([#357](https://github.com/hardbyte/awa/pull/357)/[#358](https://github.com/hardbyte/awa/pull/358)). `admin::cancel_tx` and `admin::cancel_by_unique_key_tx` take a caller-provided `&mut PgConnection` and run the cancellation (and the cooperative `awa:cancel` NOTIFY) atomically with the caller's other work; the pool-based `cancel` / `cancel_by_unique_key` are unchanged.
- **Descriptor catalog** ([ADR-022](docs/adr/022-descriptor-catalog.md)). Code-declared queue and job-kind metadata (`display_name`, `description`, `owner`, `tags`, `docs_url`) drives admin UI labels and drift detection.
- **Cron missed-fire policy** (`coalesce` default / `catch_up`) plus **pause / resume** ([#320](https://github.com/hardbyte/awa/pull/320), v026): `POST /api/cron/{name}/pause` / `/resume`, evaluator skips paused rows, manual `trigger_cron_job` bypasses pause, `/cron` UI controls.
- **Metrics off the exact-scan path** ([#330](https://github.com/hardbyte/awa/pull/330), v031) — worker health reads lane-head cursor signals instead of scanning ready rows — plus **maintenance branch observability** ([#302](https://github.com/hardbyte/awa/pull/302)).
- **`awa-pg[ui]` Python extra** + `python -m awa serve`. The bare `awa-pg` install stays small; `pip install 'awa-pg[ui]'` pulls in the `awa-cli` wheel and launches the embedded React dashboard.
- **Managed-Postgres deployment guide** ([`docs/deploying-on-managed-postgres.md`](docs/deploying-on-managed-postgres.md)). Per-vCPU sizing data, Cloud SQL IAM grants, AlloyDB notes, auth-proxy sidecar pattern, and MVCC operator guidance (separate database for long readers, `idle_in_transaction_session_timeout`, `xact_start` alerting).

**Producer APIs and tuning**

- **`PartitionedQueue`** ([#348](https://github.com/hardbyte/awa/pull/348), [ADR-031](docs/adr/031-partitioned-queues.md)) — deterministic routing from one hot logical queue to multiple physical partitions. Partition 0 is the logical queue name itself (`email`, `email__p1`, …) so direct enqueues to the logical name stay consumable, and key→partition selection uses a domain-separated hash so it composes with ADR-025 enqueue-shard routing. Replaces the beta-series `QueueFanout` (see Breaking changes).
- **Per-job routing in Python COPY batch APIs** ([#348](https://github.com/hardbyte/awa/pull/348)). `insert_many_copy` / `enqueue_many_copy` accept `opts=[...]` entries that override `queue` and `ordering_key` per job, so one COPY call can carry a mixed-partition batch.
- **Transactional follow-up jobs** ([ADR-029](docs/adr/029-transactional-followup-jobs.md), [#285](https://github.com/hardbyte/awa/pull/285)/[#288](https://github.com/hardbyte/awa/pull/288)). `ClientBuilder::on_completed_enqueue` (and friends) registers a follow-up job inserted in the same transaction as the lifecycle transition.
- **Callback-only router and user-owned callback layers** ([#291](https://github.com/hardbyte/awa/pull/291)/[#293](https://github.com/hardbyte/awa/pull/293)) with a configurable URL prefix — embed Awa's router or implement the contract in your own API layer (axum and FastAPI examples). The `WaitingForCallback` lifecycle event plus client-side `resolve_callback` / `complete_external` / `fail_external` / `retry_external` ([#276](https://github.com/hardbyte/awa/pull/276)) make parked jobs visible to hooks and resolvable in-process.
- **Direct queue-storage COPY producer path** as the documented high-volume entry point. Rust: `QueueStorage::enqueue_params_copy(pool, &jobs)`. Python: `Client.enqueue_many_copy(jobs)`. The compat `insert_many_copy` route remains for ad-hoc inserts.
- **`InsertOpts::ordering_key`** pins related jobs to the same shard at `enqueue_shards > 1` (a Kafka-partition-key analogue), and **`awa.queue_meta.enqueue_shards`** ([ADR-025](docs/adr/025-sharded-enqueue-heads.md)) is the per-queue semantic switch: default `1` preserves strict `(queue, priority)` FIFO; `≥ 2` switches to partitioned FIFO.
- **Completion-batcher defaults tuned** to `(batch=512, flush=1ms)` with adaptive completion shards, tunable via `AWA_COMPLETION_BATCH_SIZE` / `AWA_COMPLETION_FLUSH_MS` / `AWA_COMPLETION_SHARDS`.
- **`awa-seaorm` crate** ([#275](https://github.com/hardbyte/awa/pull/275)) for transactional enqueue alongside SeaORM application writes.
- **Registered handler futures no longer require `Sync`** ([#331](https://github.com/hardbyte/awa/pull/331)) — only `Send + 'static`, so handlers awaiting `sqlx` / `reqwest` compile without workarounds.

**Telemetry**

- **`awa-metrics` crate** so non-runtime callers (`awa-ui`, `awa-cli`) emit the same OTel counters as the worker (`awa-worker::AwaMetrics` re-exports for source compatibility).
- **Sub-second buckets on `awa.job.wait_duration`**, **`awa.enqueue.batch_size` / `awa.enqueue.duration` histograms**, and an **`awa.enqueue.shard` attribute on `awa.job.claimed`** for per-shard claim throughput.
- **`queue_counts_fast`** ([#289](https://github.com/hardbyte/awa/pull/289)) — index-only depth probe for high-cadence pollers. It under-counts unrolled terminal rows; use `queue_counts` when exact terminal counts matter.
- **Exact terminal counts without `done_entries` scans** ([#290](https://github.com/hardbyte/awa/issues/290) via [#304](https://github.com/hardbyte/awa/pull/304)/[#306](https://github.com/hardbyte/awa/pull/306)): folded counters serve exact reads when the terminal-counter trust marker is set (`awa storage rebuild-terminal-counters`; fresh installs auto-mark).
- **Maintenance branch duration histograms** + `awa_maintenance_branch_overrun_total{branch=…}` ([#302](https://github.com/hardbyte/awa/pull/302)).

### Breaking changes

Coming from 0.5.x, only the storage transition (below) needs action — the 0.5 public client API is otherwise source-compatible. The renames below landed within the 0.6 beta/rc series, so early-0.6 adopters must handle them:

- **`QueueFanout` → `PartitionedQueue`** ([#348](https://github.com/hardbyte/awa/pull/348)), no compatibility alias: `width` → `partitions`, `queue_fanout` → `partitioned_queue`, Python `*_per_queue` kwargs → `*_per_partition`. Routing also differs from the beta.2 `QueueFanout` (partition 0 is the logical name; domain-separated hash), so a given key may land on a different partition. Drain fanout queues before upgrading, or pin explicit names via `from_physical_queues`.
- **`QueueCounts.completed` → `QueueCounts.terminal`** ([#306](https://github.com/hardbyte/awa/pull/306)) — it counts completed, cancelled, and discarded terminal rows; `QueueCounts` also gains `pruned_failed`.
- **`retry_failed_by_kind` / `retry_failed_by_queue` return `RetryFailedOutcome { retried, matched, pruned_failed_count }`** ([#337](https://github.com/hardbyte/awa/issues/337)) instead of a bare `Vec<JobRow>`; Python `retry_failed` / `retry_failed_sync` return the outcome rather than a plain list.
- **`JobEvent` / `UntypedJobEvent` gain a `WaitingForCallback` variant** ([#276](https://github.com/hardbyte/awa/pull/276)) — exhaustive matches need a new arm.
- **`PruneOutcome::Pruned` gains `carried_failed_rows`** and **`QueueStorage::prune_oldest` takes a `failed_retention: Duration`** ([#337](https://github.com/hardbyte/awa/issues/337)) — `Duration::ZERO` disables the floor.

### Upgrading from 0.5.x

- **Fresh installs:** nothing to do. `awa migrate` auto-finalizes to the queue-storage engine on first run.
- **Existing 0.5.x clusters:** roll out 0.6 workers first (they understand both engines and the transition states), then walk `prepare → enter-mixed-transition → finalize`, following [`docs/upgrade-0.5-to-0.6.md`](docs/upgrade-0.5-to-0.6.md). **Rollback boundary:** one-way after `enter-mixed-transition` followed by any queue-storage write — plan to restore from backup if rollback is needed past that point.
- Update the dependency: `awa = "0.6.0"` (Rust) / `awa-pg==0.6.0` (Python).

### Operating notes

- **Set `enqueue_shards` explicitly per queue.** The default `1` is the conservative FIFO-preserving choice but serialises producers on a single head row; `4`/`8` is operator tuning for contended hot queues. The trade-off is semantic, not a free perf win — see [`docs/configuration.md`](docs/configuration.md#sharding-the-enqueue-head-per-queue).
- **MVCC discipline.** If your application runs long-lived `REPEATABLE READ` / `SERIALIZABLE` transactions on the same database awa lives in, give awa its own database. A long-pinned `xmin` blocks dead-tuple cleanup and degrades queue-storage throughput over long horizons — bound non-awa sessions with `idle_in_transaction_session_timeout` and alert on `pg_stat_activity.xact_start` age. Tracked in [#169](https://github.com/hardbyte/awa/issues/169).
- **Cloud SQL with IAM auth:** the runtime SA needs `cloudsqlsuperuser` for `prepare_schema` to install. Run `GRANT cloudsqlsuperuser TO "your-sa@project.iam"` once per instance. AlloyDB grants this automatically. Full guide: [`docs/deploying-on-managed-postgres.md`](docs/deploying-on-managed-postgres.md).

### Benchmark evidence (#169)

Long-horizon pinned-MVCC behaviour, measured with the [companion harness](https://github.com/hardbyte/postgresql-job-queue-benchmarking) (1 replica, 64 workers, 800 jobs/s offered, 60-minute idle-in-transaction reader). **These are point-in-time results from that harness and hardware, not universal claims.**

- **Awa on the 0.6 storage engine:** the clean phase holds the offered rate at shallow median depth. Under the 60-minute pinned reader, completion sags but queue depth stays bounded (no dead-tuple cliff) and drains fully once the pin releases — the append-only segments hold zero dead tuples, with residual pressure confined to terminal-counter and ring-state metadata. This bounded-depth-through-the-pin / full-drain-in-recovery shape is the [#169](https://github.com/hardbyte/awa/issues/169) gate the 0.6.0 tag was held on, and it passed.
- **Reference comparison:** a feature-minimal reference queue (no per-row retries, heartbeats, cancellation, or deadlines) holds flat through the same phase at a fraction of the WAL/job. Every per-row-state-machine Postgres queue — River, Oban, pg-boss, Graphile, pgmq — shares awa's degradation shape under a pinned horizon. Awa is not immune to long readers; the MVCC-discipline rules above are the supported mitigation.
- A separate Cloud SQL PG18 16-vCPU staging sweep (v021 shard-aware lane indexes) moved end-to-end drain on a 3.5M-row backlog from ~1,300 jobs/s to ~8,800–10,600 jobs/s. That is a producer/claim-throughput result on contended backlog, independent of the MVCC question above.

## [0.6.0-rc.4] — 2026-06-30

### Fixed

- **`admin::cancel_by_unique_key` / `cancel_by_unique_key_tx` on the queue-storage engine** ([#359](https://github.com/hardbyte/awa/pull/359)). The candidate lookup's running-job branch read `unique_key` directly from `{schema}.leases`, but the `leases` table does not carry that column, so any cancel-by-unique-key issued while queue storage was the active engine failed at plan time with `column "unique_key" does not exist`. The running-job branch now recovers the key by joining each lease back to its originating `ready_entries` row — the same lane-identity join the candidate and jobs-compat views already use. Canonical-engine behaviour was unaffected.

## [0.6.0-rc.3] — 2026-06-25

### Changed

- **`admin::cancel_tx` / `admin::cancel_by_unique_key_tx` now take `&mut PgConnection`** ([#358](https://github.com/hardbyte/awa/pull/358)) instead of the `&mut sqlx::Transaction` introduced in rc.2. A `&mut Transaction` deref-coerces to `&mut PgConnection`, so existing callers are unaffected, while callers that only hold a connection mid-transaction (e.g. behind a `transact!`-style helper that derefs the transaction) can now use them too. This matches awa's existing multi-statement consumer convention (`insert_many_copy`). Internally the cancel runs in a nested transaction — a `SAVEPOINT` when the connection is already in one — so a cancel error rolls back only the cancel rather than poisoning the caller's transaction.

## [0.6.0-rc.2] — 2026-06-25

### Added

- **Transaction-scoped admin cancel** ([#357](https://github.com/hardbyte/awa/pull/357)). `admin::cancel_tx` and `admin::cancel_by_unique_key_tx` accept a caller-provided `&mut sqlx::Transaction` and run the cancellation inside it, so the cancel commits or rolls back atomically with the caller's other work and the cooperative `awa:cancel` NOTIFY to a running worker fires only on the caller's commit. The pool-based `cancel` / `cancel_by_unique_key` are unchanged. On the queue-storage engine the `_tx` variants skip the best-effort post-commit claim-cursor advance the pool variants perform — the derived queue depth can briefly over-count by one until later committed rows on the lane are claimed; canonical counts are unaffected.

## [0.6.0-rc.1] — 2026-06-24

First release candidate for the 0.6 line. It promotes the beta.2 queue-storage engine after the [#169](https://github.com/hardbyte/awa/issues/169) pinned-MVCC dead-tuple gate passed on `main`: a 60-minute idle-in-transaction soak now holds throughput with no dead-tuple cliff, and the last dominant pinned-horizon hot row (`queue_claim_heads`) is removed in this delta. Migrations v032–v039 apply via `awa migrate` (or the SQL-only path in [`docs/migrations.md`](docs/migrations.md) for external migration tooling).

### Added

- **Compact receipt claim and completion batches** ([#352](https://github.com/hardbyte/awa/pull/352), migrations v036-v038, [ADR-026](docs/adr/026-narrow-terminal-history.md)). Receipt-backed successful completions can now write compact terminal batches instead of one `done_entries` row per job, plus compact claim-local closure batches so stale receipt scans stay bounded. Queue storage also records compact `ready_segments` lane ranges so claim can route through committed ready segment metadata before validating `ready_entries`, compact `ready_claim_attempt_batches` range evidence so stale claim cursors do not need to scan claim-ring partitions while old slots are being truncated, and compact `lease_claim_batches` receipt evidence for zero-deadline claims. Deadline-backed receipt claims remain row-local in `lease_claims` for indexed deadline rescue. `{schema}.terminal_jobs` remains the public terminal read surface; direct SQL against `done_entries` should not assume all completed jobs are physically stored there.
- **Per-job routing in Python COPY batch APIs** ([#348](https://github.com/hardbyte/awa/pull/348), [ADR-031](docs/adr/031-partitioned-queues.md)). `insert_many_copy` / `enqueue_many_copy` (async and sync) accept `opts=[...]` entries that override `queue` and `ordering_key` per job, so one COPY call can carry a mixed-partition batch. Batch-level kwargs remain defaults; an explicit `"ordering_key": None` clears the key for that job.
- **Failed terminal retention floor** ([#337](https://github.com/hardbyte/awa/issues/337) via [#350](https://github.com/hardbyte/awa/pull/350), migration v032, [ADR-032](docs/adr/032-failed-terminal-retention.md)). Non-DLQ `failed` terminal rows now stay retryable for at least `failed_retention` (default `72h`) in queue storage. Queue-ring prune carries in-floor `failed` rows forward into the live segment as wide self-contained terminal rows before truncating the old slot, instead of dropping them on the next rotation. Failed rows aged past the floor are folded into the new `queue_terminal_rollups.pruned_failed_count` column and surfaced as `QueueCounts.pruned_failed` — a cumulative, monotonic count of failed rows no longer retryable, giving operators standing visibility of loss that was previously silent. `retry_failed_by_kind` / `retry_failed_by_queue` now return a `RetryFailedOutcome { retried, matched, pruned_failed_count }` so raced or pruned ids are reported rather than silently dropped, and the CLI surfaces the matched/retried split and a pruned-past-retention warning. `cancelled` rows are not held by the floor.

### Changed

- **Breaking (beta series): `QueueFanout` is replaced by `PartitionedQueue`** ([#348](https://github.com/hardbyte/awa/pull/348), [ADR-031](docs/adr/031-partitioned-queues.md)); no compatibility alias. Besides the rename (`width` → `partitions`, `queue_fanout` → `partitioned_queue`, Python `*_per_queue` config kwargs → `*_per_partition`), routing behavior differs from beta.2: partition 0 is now the logical queue name itself (`email`, `email__p1`, ...) so direct enqueues to the logical name stay consumable, and key→partition selection uses a domain-separated hash so it composes with ADR-025 enqueue-shard routing (the same key may land on a different partition than under beta.2 `QueueFanout`). Drain fanout queues before upgrading producers/workers, or pin explicit names via `from_physical_queues`.
- **Breaking (beta series): `retry_failed_by_kind` and `retry_failed_by_queue` return `RetryFailedOutcome`** ([#337](https://github.com/hardbyte/awa/issues/337)) instead of a bare `Vec<JobRow>`; `RetryFailedOutcome` carries `retried`, `matched`, and `pruned_failed_count`. Python `retry_failed` / `retry_failed_sync` return the outcome rather than a plain list of jobs.
- **Breaking (beta series): `PruneOutcome::Pruned` gains a `carried_failed_rows` field** ([#337](https://github.com/hardbyte/awa/issues/337)) — `Pruned { slot, carried_failed_rows }`; exhaustive matches on `PruneOutcome` need the new binding.
- **Breaking (beta series): `QueueStorage::prune_oldest` takes a `failed_retention: Duration`** ([#337](https://github.com/hardbyte/awa/issues/337)). `Duration::ZERO` disables the floor; `MaintenanceService` passes its configured `failed_retention`. `QueueCounts` gains a `pruned_failed: i64` field.
- **Maintenance prune lock avoidance + bounded receipt-plane scans** ([#349](https://github.com/hardbyte/awa/pull/349), migrations v033–v035). Queue-ring prune no longer queues behind a held lock — it skips a contended slot and retries on the next maintenance cycle, and genuine (non-lock) prune errors now propagate instead of being swallowed. Receipt rescue, receipt terminal-delete closures, and receipt deadline-rescue sweeps are bounded by per-slot cursors so they cost work proportional to live receipts rather than scanning whole rings; queue-storage metrics and maintenance emptiness checks stay off the receipt rings; and the default lease-ring rotation cadence is lowered to cut idle maintenance churn.

### Fixed

- **Stop writing the `queue_claim_heads` ready-segment routing cache** ([#355](https://github.com/hardbyte/awa/pull/355); completes the [#169](https://github.com/hardbyte/awa/issues/169) / [#197](https://github.com/hardbyte/awa/issues/197) HOT-update audit, migration v039). The per-claim `UPDATE` of the `ready_segment_*` routing cache on the singleton `queue_claim_heads` row was the dominant dead-tuple accumulator under a pinned MVCC horizon — a 60-minute idle-in-transaction soak left ~130k dead row versions on a single live row (~80% of all dead tuples), unreclaimable until the horizon released. `claim_ready_runtime` now resolves the target ready slot directly from the `ready_segments` control plane, ordered by `next_lane_seq` (ready segments are non-overlapping, so the smallest `next_lane_seq > claim_seq` is the next covering segment; the subsequent `ready_entries` lookup validates the row, so reservation gaps fall through safely) so the existing `(queue, priority, enqueue_shard, next_lane_seq, …)` index short-circuits at `LIMIT 1` instead of materialising and sorting the tail. The now-unused `ready_segment_slot` / `ready_segment_generation` / `ready_segment_next_lane_seq` columns are **retained** so a rolling-upgrade worker on the previous `queue_storage_schema_ready` check still starts (the additive-only migration policy defers dropping them to a major version). In the pinned-MVCC gate this removes the table's dead-tuple stream entirely and lowers claim p99 under the pin versus the previous cache. Continues the HOT-update audit from the `queue_lanes.available_count` removal (v016, [#251](https://github.com/hardbyte/awa/pull/251)) and the `leases` / `lease_claims` fillfactor pass ([#315](https://github.com/hardbyte/awa/pull/315)).
- **Compact claims close into the compact closure ledger on every path** ([#352](https://github.com/hardbyte/awa/pull/352)). Receipt rescue, terminal close (completion / fail / retryable / cancel), and admin cancel of a compact (zero-deadline) claim now write a `lease_claim_closure_batches` row instead of an explicit `lease_claim_closures` row. A compact claim has no `lease_claims` row, so an explicit closure was invisible to the queue-ring prune count proof and wedged the slot on `SkippedActive { QueueUnclosedClaimRefs }` until the claim ring pruned. Deadline-backed row-local claims continue to write explicit closures.

## [0.6.0-beta.2] — 2026-06-10

Second beta of the 0.6 line. The headline is storage-engine work under pinned MVCC horizons ([#169](https://github.com/hardbyte/awa/issues/169)): sequence-backed cursors, append-only ready segments, and a terminal-count delta ledger replace the remaining hot-row update paths that beta.1 still carried. This is also the release the #169 stable gate will be validated against — see "Benchmark evidence" below.

Migrations v022–v031 apply via `awa migrate` (or the SQL-only path in [`docs/migrations.md`](docs/migrations.md) for external migration tooling).

### Storage engine under pinned MVCC horizons (#169)

- **Sequence-backed lane cursors** ([#321](https://github.com/hardbyte/awa/pull/321), migration v027). Enqueue/claim lane cursors move from hot MVCC-updated rows to PostgreSQL sequences; the head tables remain as lane registries and lock targets. Claim cursors advance post-commit so non-transactional sequence state cannot skip work on rollback. `queue_terminal_live_counts` is striped by `job_id % 256` so completion-heavy lanes don't hammer one counter row.
- **Append-only ready segments + tombstone ledger** ([#323](https://github.com/hardbyte/awa/pull/323), migration v028). Completion, DLQ, retry, and discard no longer `DELETE FROM ready_entries`; rare ready invalidations append to `ready_tombstones`, claim treats tombstones as spent cursor evidence, and maintenance truncates ready/done/tombstone partitions together. Under a pinned reader, ready/done/tombstone partitions now hold zero dead tuples.
- **Terminal-count delta ledger + async rollup** ([#329](https://github.com/hardbyte/awa/pull/329), migration v030, [ADR-026](docs/adr/026-narrow-terminal-history.md)). Terminal mutations append signed rows to `queue_terminal_count_deltas` in the same transaction instead of upserting a live counter; the maintenance leader folds sealed-slot deltas into `queue_terminal_live_counts`. Exact reads stay honest while rollup lags: folded counts plus pending deltas.
- **Rollup deferral under pinned horizons** ([#333](https://github.com/hardbyte/awa/pull/333)). Maintenance stands down from mutating folded counters or truncating delta segments while another backend pins the MVCC horizon, then folds after the horizon clears. Prevents the counter table itself from bloating while vacuum is blocked.
- **Exact terminal counts without `done_entries` scans** ([#290](https://github.com/hardbyte/awa/issues/290) via [#304](https://github.com/hardbyte/awa/pull/304)/[#306](https://github.com/hardbyte/awa/pull/306)). `queue_counts_exact` reads the folded counters (bounded by slots × priorities × shards) when the terminal-counter trust marker is set, falling back to scanning `done_entries` mid-rolling-upgrade. Operators flip the marker with `awa storage rebuild-terminal-counters`; fresh installs auto-mark.
- **`queue_counts_fast`** ([#289](https://github.com/hardbyte/awa/pull/289)) — index-only depth probe for high-cadence pollers (dashboards, depth-target producers). Under-counts terminal rows the live segment hasn't rolled up; use `queue_counts` when exact terminal counts matter.
- **Metrics off the exact-scan path** ([#330](https://github.com/hardbyte/awa/pull/330), migration v031). Worker health/metrics availability reads lane-head cursor signals instead of exact ready-row scans; lag probing is bounded to the next claimable row per lane; a partial index serves the failed-count probe.
- **Maintenance and receipt-plane mitigations**: `fillfactor=50` + autovacuum knobs on `leases` / `lease_claims` partitions ([#315](https://github.com/hardbyte/awa/pull/315), migration v024); exponential prune backoff + branch-tracker hysteresis ([#316](https://github.com/hardbyte/awa/pull/316)); receipts mode drops the `leases.heartbeat_at` write and `state_hb` index — heartbeats live in `attempt_state` ([#317](https://github.com/hardbyte/awa/pull/317), migration v025); duration-margin hysteresis, per-branch cooldown, and a 250 ms lease-rotate default.

### Added

- **Durable batch operations** ([#328](https://github.com/hardbyte/awa/pull/328), migration v029, [ADR-030](docs/adr/030-batch-operations.md)). Crash-safe, maintenance-driven bulk `set_priority` and `move_queue` over job selections, with preview/submit/list/get/cancel/purge through the HTTP API, CLI, and a new admin-UI Batch Ops tab. Python parity — raw sync/async batch methods plus typed `Client` / `AsyncClient` helpers — via [#332](https://github.com/hardbyte/awa/pull/332). This is the first-class reprioritization surface ([#307](https://github.com/hardbyte/awa/issues/307)).
- **Transactional follow-up jobs** ([ADR-029](docs/adr/029-transactional-followup-jobs.md), [#285](https://github.com/hardbyte/awa/pull/285)/[#288](https://github.com/hardbyte/awa/pull/288)). `ClientBuilder::on_completed_enqueue` (and friends) registers a follow-up job inserted in the same transaction as the lifecycle transition for worker-driven outcomes; callback resolution through the worker `Client` commits transition + follow-up atomically too. Maintenance rescue stays best-effort by design.
- **Callback-only router and user-owned callback layers** ([#291](https://github.com/hardbyte/awa/pull/291)/[#293](https://github.com/hardbyte/awa/pull/293), closes [#281](https://github.com/hardbyte/awa/issues/281)). The callback ingress contract is shared and the URL prefix configurable; embed Awa's router or implement the contract in your own API layer — axum and FastAPI examples documented.
- **`WaitingForCallback` lifecycle event + client-side callback resolution** ([#276](https://github.com/hardbyte/awa/pull/276)). Jobs parking on `WaitForCallback` are now visible to lifecycle hooks, and `Client` gains `resolve_callback` / `complete_external` / `fail_external` / `retry_external` that dispatch the matching terminal event in-process.
- **Queue fanout helper** ([#327](https://github.com/hardbyte/awa/pull/327)). Rust `QueueFanout` + `ClientBuilder::queue_fanout` and Python `awa.QueueFanout` for deterministic routing from one hot logical queue to multiple physical queues; duplicate physical declarations are rejected. Replaced by `PartitionedQueue` in [#348](https://github.com/hardbyte/awa/pull/348).
- **Cron schedule pause / resume** ([#320](https://github.com/hardbyte/awa/pull/320), migration v026). `POST /api/cron/{name}/pause` / `/resume`; the evaluator skips paused rows and the `atomic_enqueue` CTE re-checks `paused_at IS NULL` so a pause asserted mid-evaluation still takes effect. `last_enqueued_at` is untouched while paused, so `missed_fire_policy` decides catch-up on resume. Manual `trigger_cron_job` bypasses pause. The `/cron` UI gains Pause/Resume controls.
- **`awa storage finalize --wait` / `--check`** ([#298](https://github.com/hardbyte/awa/pull/298)). `--wait` polls and finalizes once readiness gates stay clear for two consecutive observations; `--check` is a dry-run that exits 2 when blocked.
- **Storage-transition readiness UI** ([#299](https://github.com/hardbyte/awa/pull/299)). Time-in-state, epoch-anchored backlog history, a prominent `prepared_schema_ready=false` warning with the remediation command, and a rollback-boundaries panel.
- **`awa-seaorm` crate** ([#275](https://github.com/hardbyte/awa/pull/275)). Focused SeaORM adapter for transactional enqueue alongside application writes.
- **Maintenance branch observability** ([#302](https://github.com/hardbyte/awa/pull/302)). `awa.maintenance.branch.duration` histograms, delayed-tick warnings on on-time→delayed transitions, and `awa_maintenance_branch_overrun_total{branch=...}`.

### Changed

- **Breaking (beta series): `QueueCounts.completed` is renamed `QueueCounts.terminal`** ([#306](https://github.com/hardbyte/awa/pull/306)) — it counts completed, cancelled, and discarded terminal rows, and the old name misread as completed-only.
- **Breaking (beta series): `JobEvent` / `UntypedJobEvent` gain a `WaitingForCallback` variant** ([#276](https://github.com/hardbyte/awa/pull/276)) — exhaustive matches need a new arm.
- **`awa migrate` owns the default `awa.*` queue-storage substrate** ([#308](https://github.com/hardbyte/awa/issues/308) via [#310](https://github.com/hardbyte/awa/pull/310)/[#312](https://github.com/hardbyte/awa/pull/312)/[#313](https://github.com/hardbyte/awa/pull/313)/[#314](https://github.com/hardbyte/awa/pull/314), migration v023). Substrate DDL is migration-owned rather than installed opportunistically by `prepare_schema()`; `awa --reset --schema awa` is rejected; the SQL-only install/upgrade path for external migration tooling is documented and tested.
- **Registered handler futures no longer need `Sync`** ([#331](https://github.com/hardbyte/awa/pull/331)). Returned futures only require `Send + 'static`, so handlers awaiting `sqlx` / `reqwest` work compile without workarounds.
- **Chaos tests observe DB state, not stdout** ([#301](https://github.com/hardbyte/awa/pull/301), closes [#167](https://github.com/hardbyte/awa/issues/167)).

### Fixed

- **Concurrent queue-storage sequence reservations** ([#326](https://github.com/hardbyte/awa/pull/326)). `reserve_enqueue_seq` assumed `N × nextval()` returned a contiguous block; concurrent COPY producers could reserve overlapping ranges and hit `ready_entries_*_pkey`. Blocks now allocate under a per-sequence advisory lock (`nextval` + `setval`), and compatibility sync uses the same lock so it cannot rewind a hot enqueue sequence.
- **Flaky admin metadata cache test under parallel runners** ([#274](https://github.com/hardbyte/awa/pull/274)).

### Documentation

- **MVCC operator guidance** in [`docs/deploying-on-managed-postgres.md`](docs/deploying-on-managed-postgres.md): keep long-running analytical readers on a separate database, bound non-Awa sessions with `idle_in_transaction_session_timeout`, alert on `pg_stat_activity.xact_start` age (query included), and give autovacuum instance-level capacity on managed engines.
- **Security guide: deployable roles and callback ingress boundaries** ([#294](https://github.com/hardbyte/awa/pull/294)).
- **Deadline-bounded polling example** ([#273](https://github.com/hardbyte/awa/pull/273)) — `poll_until_deadline.rs` plus an integration test pinning the retry-until-deadline pattern.
- App-owned database usage in examples ([#286](https://github.com/hardbyte/awa/pull/286)); callback ingress + maintenance ADR proposals ([#277](https://github.com/hardbyte/awa/pull/277)); the #169 storage spike archived under `docs/` ([#300](https://github.com/hardbyte/awa/pull/300)).

### Benchmark evidence and operating notes (#169)

Long-horizon pinned-MVCC behaviour, measured with the [companion harness](https://github.com/hardbyte/postgresql-job-queue-benchmarking) (1 replica, 64 workers, 800 jobs/s offered, 60-minute idle-in-transaction reader; numbers are point-in-time results from that harness and hardware, not universal claims):

- **Awa on this release's storage engine (post-#330 main, 2026-06-09 run):** clean phase holds 800/s at median depth 21. Under the 60-minute pinned reader, median completion is ~741/s, sagging to ~606/s by phase end with queue depth peaking at ~312k; peak sampled dead tuples ~91k (down from ~2.54M two iterations earlier — the append-only segments hold zero dead tuples, with the residual pressure in the terminal-counter and ring-state metadata). Recovery after the pin releases drained at ~963/s median but still held ~198k backlog after 10 minutes.
- **pgque reference on the same harness (2026-05-17/18):** holds ~800/s with median depth 0 through the same phase shape, at ~450 B WAL/job versus Awa's ~2.2–2.9 KiB/job. pgque buys that immunity by trading away per-row feature surface (per-row retries, heartbeats, cancellation, deadlines); every per-row-state-machine Postgres queue — River, Oban, pg-boss, Graphile, pgmq — shares Awa's degradation shape under a pinned horizon. Awa is not immune to long readers, and this release does not claim otherwise.
- **Operating guidance:** the MVCC-discipline rules above are the supported mitigation — separate database for long analytical readers, session timeouts, `xact_start` alerting. `enqueue_shards=1` remains the conservative default; `4`/`8` is operator tuning for contended hot queues, independent of the MVCC question.
- The `0.6.0` **stable** tag is gated on this release passing the long-horizon shape (bounded depth through the pinned hour, full drain in recovery) — tracked in [#169](https://github.com/hardbyte/awa/issues/169).

## [0.6.0-beta.1] — 2026-05-19

First beta of the 0.6 line. Frames the user-facing diff between `0.5.x` and `0.6.0-beta.1` as one release; the `0.6.0-alpha.N` entries below remain as the granular development log.

### What's new since 0.5.x

**Storage and durability**

- **Queue-storage engine, default-on** ([ADR-019](docs/adr/019-queue-storage-redesign.md)). Append-only `ready_entries`, `deferred_jobs`, `done_entries`, and `dlq_entries` paired with a partitioned receipt ring keep dead-tuple footprint bounded under sustained load. Replaces the row-mutating canonical engine for fresh installs.
- **Receipt-plane ring partitioning** ([ADR-023](docs/adr/023-receipt-plane-ring-partitioning.md)). `lease_claims` and `lease_claim_closures` partitioned by claim slot, rotated by the maintenance leader.
- **Per-claim deadlines** in receipts mode. Set `QueueConfig.deadline_duration` to bound a single attempt; rescue force-closes expired claims with `'deadline_expired'`.
- **Staged 0.5 → 0.6 transition tooling**: `awa storage prepare`, `prepare-queue-storage-schema`, `enter-mixed-transition`, `finalize`, `abort`. Fresh installs auto-finalize on first `awa migrate`. Full procedure in [`docs/upgrade-0.5-to-0.6.md`](docs/upgrade-0.5-to-0.6.md).

**Operator surfaces**

- **Dead Letter Queue** ([ADR-020](docs/adr/020-dead-letter-queue.md)). Per-queue `dlq_enabled` policy plus a full admin surface: `awa dlq depth | list | retry | retry-bulk | move | purge` (CLI), matching admin UI tab, Rust/Python client APIs.
- **Descriptor catalog** ([ADR-022](docs/adr/022-descriptor-catalog.md)). Code-declared queue and job-kind metadata (`display_name`, `description`, `owner`, `tags`, `docs_url`) drives admin UI labels and drift detection.
- **Cron missed-fire policy**. Periodic schedules persist an explicit `missed_fire_policy`: `coalesce` (default) or `catch_up`. Exposed in Rust/Python APIs and CLI schedule output.
- **`awa-pg[ui]` Python extra** + `python -m awa serve`. The bare `awa-pg` install stays small (workers/producers don't pay for the ~10 MB axum + dashboard bundle); `pip install 'awa-pg[ui]'` pulls in the `awa-cli` wheel and lets `python -m awa serve` launch the embedded React dashboard.
- **Managed-Postgres deployment guide** ([`docs/deploying-on-managed-postgres.md`](docs/deploying-on-managed-postgres.md)). Per-vCPU sizing data, Cloud SQL IAM grants, AlloyDB notes, auth-proxy sidecar pattern.

**Producer APIs and tuning**

- **Direct queue-storage COPY producer path** as the documented high-volume entry point. Rust: `QueueStorage::enqueue_params_copy(pool, &jobs)`. Python: `Client.enqueue_many_copy(jobs)`. The compat-friendly `insert_many_copy_from_pool` / `client.insert_many_copy` routes through `awa.insert_job_compat()` once per row — fine for ad-hoc inserts but ~100–150 ms per row through a real DB proxy, not what you want for bursts.
- **`InsertOpts::ordering_key: Option<Vec<u8>>`** pins related jobs to the same shard at `enqueue_shards > 1`. Kafka-partition-key analogue: jobs sharing a key inherit that shard's strict FIFO. `None` rotates batches across shards.
- **`awa.queue_meta.enqueue_shards` per-queue semantic switch** ([ADR-025](docs/adr/025-sharded-enqueue-heads.md)). Default `1` preserves strict `(queue, priority)` FIFO. Setting `≥ 2` switches that queue to partitioned FIFO (strict within `(queue, priority, enqueue_shard)`, no order across shards) — comparable to choosing SQS Standard over FIFO.
- **Queue-storage completion-batcher defaults tuned** to `(batch=512, flush=1ms)`, with adaptive queue-storage completion shards: ordinary runtimes use `1`; runtimes configured for at least `512` workers use `4`. Tunable via `AWA_COMPLETION_BATCH_SIZE`, `AWA_COMPLETION_FLUSH_MS`, and `AWA_COMPLETION_SHARDS`.

**Telemetry**

- **`awa-metrics` crate**. `AwaMetrics` and its `record_*` methods live in their own crate so non-runtime callers (`awa-ui`, `awa-cli`) can emit the same OTel counters as the worker. `awa-worker::AwaMetrics` re-exports for source compatibility.
- **Sub-second buckets on `awa.job.wait_duration`**. Previous boundaries didn't resolve pickup latency below 5 s.
- **`awa.enqueue.batch_size` and `awa.enqueue.duration`** histograms on the direct COPY enqueue path.
- **`awa.enqueue.shard` attribute on `awa.job.claimed`** so dashboards can see per-shard claim throughput.

### Upgrading from 0.5.x

- Fresh installs: nothing to do. `awa migrate` auto-finalizes to the queue-storage engine on first run.
- Existing 0.5.x clusters: walk the staged transition documented in [`docs/upgrade-0.5-to-0.6.md`](docs/upgrade-0.5-to-0.6.md). Roll out 0.6 workers first (they understand both engines and the transition states), then walk `prepare → enter-mixed-transition → finalize`. **Rollback boundary:** one-way after `enter-mixed-transition` followed by any queue-storage write. Plan to restore from backup if rollback is needed past that point.
- Update the dependency: `awa = "0.6.0-beta.1"` (Rust) / `awa-pg==0.6.0-beta.1` (Python).

### Operating notes

- **Set `enqueue_shards` explicitly per queue.** The default `1` is the conservative FIFO-preserving choice but serialises producers on a single head row. We recommend `4` for contended hot queues. The trade-off is semantic, not a free perf win — see [`docs/configuration.md`](docs/configuration.md#sharding-the-enqueue-head-per-queue).
- **MVCC discipline.** If your application runs long-lived `REPEATABLE READ` / `SERIALIZABLE` transactions on the same database awa lives in, give awa its own database. Long-pinned `xmin` blocks dead-tuple cleanup and degrades queue-storage throughput over long horizons. Tracked in [#169](https://github.com/hardbyte/awa/issues/169).
- **Cloud SQL with IAM auth:** the runtime SA needs `cloudsqlsuperuser` for `prepare_schema` to install. Run `GRANT cloudsqlsuperuser TO "your-sa@project.iam"` once per instance. AlloyDB grants this automatically. Full guide: [`docs/deploying-on-managed-postgres.md`](docs/deploying-on-managed-postgres.md).

### Changes since 0.6.0-alpha.9

For users already running an alpha:

- v021 shard-aware lane indexes on `ready_entries` / `done_entries` / `leases` partitions (#263). The narrow `(queue, priority, lane_seq)` indexes from before v017 didn't include `enqueue_shard`; on heavy backlog the planner discarded `(shards-1)/shards` of rows per partition per claim. Drain throughput at depth restored to equilibrium rate.
- `prepare_schema` startup race fixed (#264, #266). Concurrent worker startup on a fresh DB previously hung on PG18; install now runs in a single transaction with `pg_advisory_xact_lock`.
- `queue_storage_schema_ready` tightened to require every object the runtime depends on, so a partial install can't report ready (#266).
- Managed-Postgres deploy guide added (#265).
- `awa.enqueue.batch_size` / `awa.enqueue.duration` histograms added (#265).
- Direct queue-storage COPY producer path is the documented high-volume entry point (#263); compat path semantics unchanged.

### Performance

- Drop the `queue_lanes.available_count` cache (migration `v016`). The dispatcher derives availability from `queue_enqueue_heads.next_seq - queue_claim_heads.claim_seq` and the admin API (`queue_counts`) scans `ready_entries` for an exact count. Removes the queue-storage schema's largest dead-tuple source under pinned-xmin workloads (long-running reader transactions) without changing public API behaviour. See ADR-019 § `lane_state` and segment cursor tables.
- Cache `(queue, priority, enqueue_shard)` lane presence in-process on the queue-storage path so subsequent enqueue batches skip the three `INSERT ... ON CONFLICT DO NOTHING` round-trips on `queue_lanes` / `queue_enqueue_heads` / `queue_claim_heads`. The cache invalidates and re-runs `ensure_lane` if a subsequent `UPDATE queue_enqueue_heads` finds no row (the observable signal of an earlier ensure_lane that ran inside a rolled-back transaction), so correctness is preserved.
- Shard the queue-storage active plane by `enqueue_shard` (migration `v017`). `awa.queue_meta.enqueue_shards` (default 1, range 1..=64) is a per-queue semantic mode switch — comparable to choosing SQS Standard over SQS FIFO, raising Kafka partition count, or using Pub/Sub ordering keys. The ordering contract at `enqueue_shards = 1` is unchanged (strict FIFO per `(queue, priority)`); at `enqueue_shards > 1` it becomes **partitioned FIFO** — strict FIFO within `(queue, priority, enqueue_shard)`, no order promised across shards. The shard column runs end-to-end: `queue_enqueue_heads`, `queue_claim_heads`, `ready_entries`, `leases`, and `done_entries` carry it in their primary keys; `lease_claims` carries it as a regular column. Raising the value per noisy queue delivers near-linear throughput scaling on contended enqueue workloads: a 16-producer same-queue local sweep measured 1.0× → 1.60× → 2.75× → 3.69× at S=1/2/4/8. Scope: this addresses producer-side enqueue contention. The high-worker-count rescue-path regression (1 replica × 256 workers, receipts on, `LEASE_DEADLINE_MS` A/B) is a separate effect on the claim / rescue side and remains open for follow-up measurement. See ADR-025 for the full design.
- **Shard-aware lane indexes on `ready_entries`, `done_entries`, and `leases` child partitions** (migration `v021`, [#263](https://github.com/hardbyte/awa/pull/263)). The narrow `(queue, priority, lane_seq)` lane indexes that predated v017 did not include `enqueue_shard`, while `claim_ready_runtime` (since v017) filters on it. Under `enqueue_shards > 1` and deep backlog the planner scanned the lane index forward and post-filtered shard, discarding roughly `(shards-1)/shards` of rows per partition per claim. v021 replaces those with `(queue, priority, enqueue_shard, lane_seq)` indexes and drops the originals; `prepare_schema` is updated to match for fresh installs. On a Cloud SQL PG18 16 vCPU staging instance with a 3.5M row backlog, end-to-end drain went from ~1,300 jobs/s to ~8,800–10,600 jobs/s (single-claim probe: 11.4 ms → 0.81 ms).

### Added

- `InsertOpts::ordering_key: Option<Vec<u8>>` pins related jobs to the same shard at `enqueue_shards > 1`. The key bytes are mapped by Awa's portable shard hash and reduced modulo the queue's shard count, so Rust, SQL, and Python enqueue paths agree on routing. Use it as a Kafka-partition-key analogue: jobs for the same customer / order / account share a shard and inherit that shard's strict FIFO. `None` falls back to one rotor pick per `(queue, priority)` sub-batch. Ignored at `enqueue_shards = 1`.
- `awa.job.claimed` counter now carries an `awa.enqueue.shard` attribute on the queue-storage claim path so dashboards can see per-shard claim throughput. Canonical claims continue to emit the un-decorated series; the two attribute sets do not overlap, so Prometheus `sum by (awa_enqueue_shard)(rate(awa_job_claimed[1m]))` is the per-shard fairness panel.
- Tune the queue-storage completion-batcher defaults to `(batch=512, flush=1ms)`. The larger batch cap keeps the durable completion path amortised under load, while the 1 ms flush keeps low-latency finalization for short jobs. Tunable via `AWA_COMPLETION_BATCH_SIZE` and `AWA_COMPLETION_FLUSH_MS`.
- **Direct queue-storage COPY producer path is the documented high-volume entry point** ([#263](https://github.com/hardbyte/awa/pull/263)). Rust: `QueueStorage::enqueue_params_copy(pool, &jobs)`. Python: `Client.enqueue_many_copy(jobs)`. `insert_many_copy_from_pool` / `client.insert_many_copy` remain available as the compatibility COPY surface and route through `awa.insert_job_compat()`. See [`docs/configuration.md`](docs/configuration.md#producer-path-choice).
- **Explicit sub-second buckets on `awa.job.wait_duration`** ([#263](https://github.com/hardbyte/awa/pull/263)). Histogram now resolves pickup latency below 5 s, which the previous bucket boundaries did not.
- **`awa.enqueue.batch_size` and `awa.enqueue.duration` histograms** ([#265](https://github.com/hardbyte/awa/pull/265)). Per-batch observability on the direct COPY enqueue path. Lets producers tell "batches are tiny" from "batches are slow" when an enqueue rate target is missed — neither was distinguishable from existing metrics. Recorded by Python `Client.enqueue_many_copy` (sync and async). Rust callers using `QueueStorage::enqueue_params_copy` directly can record via `AwaMetrics::from_global().record_enqueue_batch(queue, count, duration)`.
- **Managed-Postgres deployment guide** ([#265](https://github.com/hardbyte/awa/pull/265)). New [`docs/deploying-on-managed-postgres.md`](docs/deploying-on-managed-postgres.md) covering Cloud SQL and AlloyDB specifics: per-vCPU sizing measurements from staging, Postgres-version recommendations, IAM `cloudsqlsuperuser` grant for Cloud SQL IAM users, the auth-proxy native-sidecar pattern, and `enqueue_shards` operator guidance.

### Fixed

- **`prepare_schema` no longer deadlocks on fresh-DB / small-pool / concurrent worker startup** ([#264](https://github.com/hardbyte/awa/issues/264), [#266](https://github.com/hardbyte/awa/pull/266)). Previously the install acquired `pg_advisory_lock(…)` on one dedicated pool connection but issued every DDL through `.execute(pool)`, which acquired _different_ connections per statement. With a one- connection pool that self-deadlocked; with a small pool and concurrent worker startup it exhausted the pool with every worker holding one connection for the lock and competing for the rest for DDL. The PG18-on-fresh-DB hang reported in #264 is the most visible symptom. Install now runs in a single transaction on a single connection with `pg_advisory_xact_lock(…)`; the lock auto-releases on COMMIT/ROLLBACK and the install is atomic.
- **`queue_storage_schema_ready` checks the full required surface** ([#266](https://github.com/hardbyte/awa/pull/266)). Previously it only checked for `queue_ring_state`, `ready_entries`, and `leases`; if `prepare_schema` had failed partway through (a real failure mode under the old non-atomic install) the schema could report ready while `awa.job_id_seq`, `done_entries`, `deferred_jobs`, or the `claim_ready_runtime` function were missing — at which point producers got `relation "awa.job_id_seq" does not exist`. The check now requires every queue-storage substrate object the runtime depends on.
- **`AwaMetrics::from_global()` no longer rebuilt per call on hot paths** ([#265](https://github.com/hardbyte/awa/pull/265)). `from_global()` registers the entire instrument set on every invocation. The Python `Client`, `awa-ui` `AppState`, and `awa-cli` DLQ command now cache a single `AwaMetrics` handle and reuse it instead of rebuilding ~30 instruments per operation.

## [0.6.0-alpha.9] — 2026-05-08

### Fixed

- **Queue-storage priority-aging completions now preserve the lane priority in terminal storage.** Workers still receive the aged effective priority, with `_awa_original_priority` in metadata, but `done_entries` now uses the original queue lane priority for its storage key. This prevents aged low-priority jobs from colliding with high-priority jobs that share the same per-lane sequence.

## [0.6.0-alpha.8] — 2026-05-08

### Added

- **Lifecycle hooks now include `Started` events**. `JobEvent<T>` and `UntypedJobEvent` fire `Started` after a claim commits and just before the worker handler is invoked, so applications can observe job execution beginning as well as final outcomes.

### Changed

- **Breaking alpha API change:** exhaustive matches on `JobEvent<T>` or `UntypedJobEvent` must handle the new `Started` variant. No stable Awa release has been published yet, so this is documented as an alpha-series source break.

- **Reduced queue-storage per-claim deadline overhead.** Fresh queue-storage schemas now use a low-write BRIN index for `lease_claims.deadline_at`, and the claim helper computes claim/deadline timestamps once per batch instead of per returned row. Deadline rescue semantics are unchanged; this targets the alpha.8 benchmark path where non-zero `QueueConfig::deadline_duration` is enabled for short receipt-plane jobs.

## [0.6.0-alpha.7] — 2026-05-07

### Added

- **Cron missed-fire policy** ([#239](https://github.com/hardbyte/awa/issues/239), [#240](https://github.com/hardbyte/awa/pull/240)). Periodic schedules now persist an explicit `missed_fire_policy`: `coalesce` remains the default and enqueues only the latest due fire after delayed evaluation, while `catch_up` enqueues missed fires in timestamp order for idempotent reconciliation jobs. The policy is exposed through the Rust and Python APIs, CLI schedule output, docs, and migration v015.

### Changed

- **Cron evaluation runs in its own leader-scoped maintenance lane** ([#240](https://github.com/hardbyte/awa/pull/240)). Slow cleanup, rotation, or reconciliation work no longer starves the scheduler branch. Coalesced schedules also use a bounded latest-fire lookup so a stale high-frequency schedule does not scan every missed tick.
- **Runtime grants now document required `TRUNCATE` privileges** ([#239](https://github.com/hardbyte/awa/issues/239), [#240](https://github.com/hardbyte/awa/pull/240)). The security guide now includes `TRUNCATE` in runtime table grants and default privileges, with a DB-backed regression covering the previously documented grants.

### Fixed

- **Queue-storage claim transactions commit before rescueable runtime payload conversion** ([#222](https://github.com/hardbyte/awa/pull/222)). Runtime claims now keep hot claim transactions shorter while preserving rollback behavior for legacy zero-deadline claims that cannot be rescued after a conversion error.

## [0.6.0-alpha.6] — 2026-05-07

### Added

- **`awa-metrics` crate** ([#176](https://github.com/hardbyte/awa/issues/176), [#232](https://github.com/hardbyte/awa/pull/232)). The `AwaMetrics` type and its `record_*` methods move from `awa-worker` into a dedicated `awa-metrics` crate so non-runtime callers (`awa-ui`, `awa-cli`) can emit the same OTel counters as the worker without depending on the dispatcher/runtime crate graph. `awa-worker::AwaMetrics` re-exports for source compatibility — no semver break for `awa-cli` or `awa-python`. `awa-metrics::names` exposes public string constants for every metric, and `AwaMetrics::new()` is built from those constants so registered instruments and the public names can't drift.

### Changed

- **Multi-queue NOTIFY collapses to one round-trip per enqueue tx** ([#235](https://github.com/hardbyte/awa/pull/235)). The three queue-storage enqueue paths (`enqueue_runtime_rows`, `enqueue_params_batch`, `enqueue_params_copy`) used to issue one `pg_notify($1, '')` per distinct destination queue inside the enqueue transaction. Now routed through `notify_queues_tx`, which uses `SELECT pg_notify(channel, '') FROM unnest($1::text[])` so any number of queues becomes one round-trip. Single-queue enqueue (the common case) is unchanged.
- **Completion path: lease delete and `attempt_state` cleanup merge into a single CTE-as-DML statement** ([#235](https://github.com/hardbyte/awa/pull/235)). `complete_runtime_batch` previously issued two consecutive DELETEs (leases, then `attempt_state`) on the receipt-disabled path and on the materialized fallback inside the receipt-enabled path. They now share one statement — one fewer round-trip per completion batch, identical atomicity and return shape.

### Fixed

- **`awa.job.dlq_retried` tagged with the source queue** ([#232](https://github.com/hardbyte/awa/pull/232)). Single-job retry from `awa-ui` previously read `job.queue` from the returned `JobRow`, which carries the _destination_ queue if the request body supplied a `queue` override. The metric now looks the source queue up before retry runs (matching `record_dlq_purged`'s pattern).

## [0.6.0-alpha.5] — 2026-05-04

### Added

- **`awa-pg[ui]` optional extra** ([#186](https://github.com/hardbyte/awa/issues/186)). `pip install 'awa-pg[ui]'` pulls in the [`awa-cli`](https://pypi.org/project/awa-cli/) wheel so `python -m awa serve` (and `awa serve` directly) launches the embedded React dashboard. The default `awa-pg` install stays small — workers and producers don't pay for the ~10 MB axum + UI bundle they don't need.
- `python -m awa serve` is now a subcommand. It detects the `awa` binary in `sys.prefix/{bin,Scripts}` (where `awa-cli`'s wheel installs it) and forwards the full argument tail verbatim. If the extra isn't installed, it exits with a `pip install 'awa-pg[ui]'` hint.

### Fixed

- **Restored queue-storage dispatcher throughput under high concurrency** ([#223](https://github.com/hardbyte/awa/issues/223)). Capacity-release wakes still drain ready work immediately, but the dispatcher now uses the configured fixed fallback poll interval instead of geometrically backing off after empty or permit-saturated polls.

### Changed

- Queue-storage throughput benchmarks can run against a non-canonical storage schema and configurable worker count, making local A/B checks safer and easier to reproduce.
- Added TLA+ trace witnesses for receipt-only cancel, callback wait, and DLQ purge paths, plus documentation alignment for the queue-storage design.

## [0.6.0-alpha.4] — 2026-05-03

### Changed

- Added capacity-wake suppression to reduce empty claim churn in quiet queues. This improved some operational churn metrics but regressed high-concurrency queue-storage throughput; alpha.5 keeps the useful wake-drain repair while restoring fixed fallback polling.

## [0.6.0-alpha.3] — 2026-05-02

### Changed

- **Completion-batcher default size lowered from `512` to `128`.** Cross-system matrix runs (1–4 worker processes × 16–128 workers per process) showed `128` delivered the lowest p99 in every cell and `512` bought no throughput while hurting tail latency under multi-process deployments. Override via `AWA_COMPLETION_BATCH_SIZE`. See `docs/benchmarking.md` for tuning notes.
- **Reduced queue-storage claimer heartbeat churn.** Claimer leases now skip refresh writes while still fresh, cutting coordination writes in the dispatch path without changing claim ownership semantics.
- **Updated architecture documentation.** The architecture guide now reflects the queue-storage receipt path, lazy lease materialization, crash recovery, maintenance leadership, and callback orchestration.

### Fixed

- **Receipt completion now serializes with heartbeat materialization.** The queue-storage completion path locks the matching receipt claim before writing its closure, preventing a concurrent heartbeat from recreating `attempt_state` after completion.
- **Hardened mixed Rust/Python chaos smoke coverage.** The mixed-fleet smoke test now waits for worker-observed completions from both runtimes instead of relying on transient terminal-row presence.

## [0.6.0-alpha.2] — 2026-05-02

### Added

- **Vacuum-aware queue storage engine, default-on** ([ADR-019](docs/adr/019-queue-storage-redesign.md)). Append-only `ready_entries`, `deferred_jobs`, `done_entries`, and `dlq_entries` tables, paired with a partitioned receipt ring, keep the dead-tuple footprint bounded under sustained load. Replaces the canonical row-mutating engine for new installs.
- **Receipt-plane ring partitioning** ([ADR-023](docs/adr/023-receipt-plane-ring-partitioning.md)). `lease_claims` and `lease_claim_closures` are partitioned by claim slot and rotated by the maintenance leader.
- **Dead Letter Queue** ([ADR-020](docs/adr/020-dead-letter-queue.md)). Per-queue `dlq_enabled` policy and a full operator surface: `awa dlq depth | list | retry | retry-bulk | move | purge`, plus the matching admin UI tab. See [`docs/dead-letter-queue.md`](docs/dead-letter-queue.md).
- **Descriptor catalog** ([ADR-022](docs/adr/022-descriptor-catalog.md)). Code-declared queue and job-kind metadata (`display_name`, `description`, `owner`, `tags`, `docs_url`) drives admin UI labels and stale/drift detection.
- **Per-claim deadlines** in receipts mode. `QueueConfig.deadline_duration` writes `lease_claims.deadline_at`; the rescue path force-closes expired claims with `'deadline_expired'`.
- **Storage transition tooling**. `awa storage prepare`, `prepare-queue-storage-schema`, `enter-mixed-transition`, `finalize`, and `abort` cover the staged upgrade path. Fresh installs auto-finalize on first migrate.
- **`transition_role` runtime capability**. The `enter_mixed_transition` SQL gate requires a live `queue_storage_target` runtime, so a stale fleet cannot accidentally skip the staged path.
- **Migrations** v012, v013, and v014. All idempotent.

### Changed

- New installs default to the queue-storage engine; canonical row-mutating storage is no longer the implicit backend.
- Receipts mode is on by default for fresh deployments.

### Removed

- `benchmarks/portable/` extracted to its own repo at [hardbyte/postgresql-job-queue-benchmarking](https://github.com/hardbyte/postgresql-job-queue-benchmarking).
- The pre-0.6 `EXPERIMENTAL_LEASE_CLAIM_RECEIPTS` env alias.

### Upgrade notes

- Update your dependency to `awa = "0.6"` (Rust) / `awa-cli`, `awa-pg` (Python) at the matching version.
- Existing 0.5.x clusters with canonical data must walk the staged storage transition documented in [`docs/upgrade-0.5-to-0.6.md`](docs/upgrade-0.5-to-0.6.md). Fresh installs auto-finalize.
- Rollback after `enter-mixed-transition` followed by queue-storage writes is one-way (database restore only).
