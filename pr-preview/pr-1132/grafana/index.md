> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Grafana Dashboards for Awa

Three dashboards are provided:

- **`awa-dashboard.json`**: Prometheus / OTel fleet overview. Requires an OTLP collector (e.g., Grafana LGTM, Prometheus + OTLP receiver). The top of the page says whether work is flowing and whether storage upkeep is healthy, a table ranks every queue, and the rows below explain why.
- **`awa-queue-detail.json`**: Prometheus / OTel drill-down for one queue: backlog, latency, per-kind outcomes, dispatcher, DLQ and how the queue compares with its neighbours. The overview links to it from the queue table and every per-queue series.
- **`awa-dashboard-postgres.json`**: SQL dashboard querying Postgres directly. No collector needed. Shows every queue's backlog and oldest job, late scheduled jobs, runtimes, storage rings, recent failures, open transactions, cron schedules and descriptor health. It shows the present, not history. See [Postgres dashboard](#postgres-dashboard).

Previews, from a demo workload with 120 queues. In the OTel one a queue has lost its workers, and then a long transaction holds a lock:

| Postgres                          | OTel / Prometheus             |
| --------------------------------- | ----------------------------- |
| ![](screenshots/awa-postgres.png) | ![](screenshots/awa-otel.png) |

Alert rules (see the [alert provisioning guide](alerts/index.md)) import as Grafana unified-alerting file provisioning. Here's the rule browser after provisioning both variants, with the "no active runtime (Postgres)" rule firing after we stopped the demo worker:

![](screenshots/awa-alerts.png)

### Descriptor metrics on the OTel dashboard

The Prometheus / OTel dashboard surfaces descriptors via two info-style gauges the runtime emits every snapshot tick:

- `awa_queue_info{awa_job_queue, awa_queue_display_name, awa_queue_owner, awa_queue_tags, awa_queue_docs_url, awa_queue_description}` — always 1
- `awa_job_kind_info{awa_job_kind, awa_job_kind_display_name, awa_job_kind_owner, ...}` — always 1

This is the idiomatic Prometheus/OTel pattern (same shape as `kube-state-metrics` `kube_deployment_labels`): the value is a constant and the descriptor fields live in the label set. That keeps cardinality under control — you don't want `display_name` as a label on every `awa_job_completed_total` sample, because a rolling descriptor change would split every metric into new time series. Dashboards lift descriptor fields into panels at query time via a `group_left` join:

```promql
sum by (awa_job_queue, awa_queue_display_name) (
    rate(awa_job_completed_total[$__rate_interval])
    * on(awa_job_queue) group_left(awa_queue_display_name) awa_queue_info
)
```

The overview's **Queues** table shows each queue's display name and owner this way, and **Declared queues** and **Declared job kinds** list the descriptors. Charts name queues by their raw name, so a queue reads the same everywhere. Descriptor drift / stale detection still lives on the Postgres dashboard because deriving it from metrics alone would require emitting per-runtime hash gauges, which the Postgres catalog does more cleanly.

## Prometheus / OTel dashboards

### Template variables

Both dashboards use the same variables, so they import unmodified against any Prometheus-compatible datasource:

| Variable | Purpose |
| --- | --- |
| `datasource` | Which Prometheus-compatible datasource to query. |
| `queue` | Queue filter (multi-select with All on the overview, single queue on the detail dashboard). |
| `kind` | Job kind filter (detail dashboard). |
| `filters` | Ad hoc label filters applied to every query. Use it to scope to an environment, cluster, namespace or service, whatever label your metrics pipeline attaches to awa's series, for example `service_name = my-worker`. |
| `awa_ui_url` | Base URL of awa-ui for drill-through links. |

The dashboards never reference a deployment label directly, so no edit is needed when a fleet runs in several environments behind one datasource: pick the environment in `filters`.

Queue depth, queue lag, DLQ depth and the descriptor info gauges are published by the maintenance leader (or by every runtime, for the info gauges), so the dashboards collapse them with `max by (...)` to stay correct during a leader handover and when the metrics pipeline keeps per-instance labels.

### Overview panels

The top of the overview is for triage. Eight stats cover the work: the oldest waiting job, how overdue the latest scheduled job is, jobs waiting and running, throughput, error rate, DLQ and the busiest queue. Below them:

- **Storage upkeep** shows, for each storage ring, whether it keeps rotating to a fresh slot and cleaning up old ones. Green and grey are healthy.

  | State | Meaning |
  | --- | --- |
  | Rotating, Cleaning up | Working |
  | Nothing to do | The current slot is empty or still filling, or no old slot needs cleaning |
  | Held by unfinished jobs | An old slot still holds a waiting or running job. Normal for a while; a problem once rotation is stuck |
  | Stuck: next slot still in use | The ring has no free slot left, so the current slot keeps growing |
  | Blocked by a lock | Every cleanup attempt lost to another transaction, often a long read |
  | Failing | Cleanup hit a database error |
  | No attempts | The maintenance leader is not getting to this work, or an operator halted it with `awa control` |

- **Maintenance leader**, **Runtimes**, **Failed runs** and **Rescues** say whether the fleet is there to do the work.

| Row | What it answers |
| --- | --- |
| **Backlog by queue** | Which queues are behind. The **Queues** table has one row per queue with its waiting time, overdue time, backlog, workers busy, throughput, error rate, DLQ and owner; sort or filter any column, and click a queue for its own dashboard. |
| **Scheduled and retried jobs** | Are due jobs being promoted on time, and if not, is promotion slow or stopped? |
| **Throughput and failures** | Which queue or kind is failing; whether one queue is crowding out others. |
| **Latency** | Wait time (creation to claim) and run time percentiles for the fleet, and the slowest queues and kinds. |
| **Dispatch and claims** | Claim query time and batch size, wake-ups by reason, empty claims, rate limiting, completion flush time. |
| **Rescues, DLQ and database retries** | Rescues by kind, DLQ size and arrivals, deadlock and database-unavailability retries. |
| **Maintenance** | Which runtime leads, how long each branch takes, and which branches fail, overrun or stop. |
| **Ring rotation and cleanup** | What stops a ring: the blockers, the reasons cleanup skips a slot, and the queues whose unclaimed jobs hold the ring. |
| **Job outputs and follow-ups (0.7 and later)**, **Declared queues and job kinds**, **Storage transition** | As named. |

The rows from **Dispatch and claims** down start collapsed, and Grafana runs a collapsed row's queries only when you open it.

Panels backed by metrics that a release does not emit render empty; the job output, staged follow-up, `awa_completion_reconnect_retry_total` and cleanup time series arrive in 0.7, and the overdue, maintenance leader and failed run series in 0.6.19.

Fleets can have hundreds of queues, so the per-queue and per-kind panels draw the ten series with the highest value over the selected time range. The set is fixed for the whole range, and the legend is a table sorted by its maximum. Use the **Queue** variable to look at specific queues.

Event counters such as failures, retries, DLQ moves and parked jobs only exist after their first event, so those panels read "None in range" on a healthy fleet.

Quantiles of the duration histograms (run time, claim query time, wake to first claim, completion flush, promotion batch duration) need AWA 0.6.13 or later; earlier versions export buckets that are too coarse below 5 s. Those panels also plot a dashed `mean` series where they show the whole fleet, which is correct on every version. The wait time histogram stops at 60 s, so longer waits read as 60 s.

Colours keep one meaning across panels: blue for waiting jobs and neutral counts, green for healthy or running, purple for scheduled, orange for retries and warnings, yellow for callback waits, red for failures.

### Queue utilization

Every runtime samples two gauges per queue on each runtime snapshot (every 10 s by default; `ClientBuilder::runtime_snapshot_interval` in Rust):

| Metric | Prometheus name | Meaning |
| --- | --- | --- |
| `awa.queue.worker.in_use` | `awa_queue_worker_in_use` | Worker slots of the queue held in this runtime: a handler running, or a finished handler waiting for finalizer capacity. It is the same count as `awa_job_in_flight`, sampled at the same moment as the capacity. |
| `awa.queue.worker.capacity` | `awa_queue_worker_capacity` | Worker slots this runtime can give the queue: `max_workers` in hard-reserved mode, `min_workers` plus the whole overflow pool (`global_max_workers` minus the sum of every queue's `min_workers`) in weighted mode. |
| `awa.queue.fleet_share.stale` | `awa_queue_fleet_share_stale` | `1` while this runtime's snapshot is past the stale cutoff (30 s by default) and the queue has a fleet rate limit, else `0`. Runtimes that still publish have taken up its share, so the fleet can exceed the limit ([ADR-056](../adr/056-fleet-rate-limits/index.md#tolerance)). |

Both carry `awa_job_queue`. Their ratio is the queue's utilization, the fraction of its workers that are busy:

```promql
sum by (awa_job_queue) (awa_queue_worker_in_use)
  / sum by (awa_job_queue) (awa_queue_worker_capacity)
```

A weighted queue reaches its ceiling only while no other queue wants overflow, so it can be saturated below 1 when other queues hold part of the pool; for weighted runtimes also watch `sum(awa_queue_worker_in_use)` against `global_max_workers`. See [sizing workers from utilization](../configuration/index.md#sizing-workers-from-utilization) for how to read the number.

### Partitioned queues

A [partitioned queue](../configuration/index.md#partitioned-queues) is several physical queues: `email`, `email__p1`, `email__p2` and so on. The overview's **Queues** table and charts list each partition by its own name. On the queue detail dashboard, choosing `email` adds up all its partitions, and the **Partitions** row at the bottom lists them side by side; choosing `email__p1` shows that partition alone. The first partition has the queue's own name, so it can only be told apart in that table. The dashboard finds partitions by these default names: it leaves out partitions you gave names of your own, and would add in an unrelated queue called `email__p1`. In weighted mode the **Worker slots** capacity counts the shared overflow pool once per partition, so it reads higher than the queue can reach.

### What the dashboards cannot show

- **Paused queues.** No metric reports them, so a paused queue looks like one without workers. The Postgres dashboard and awa-ui show them.
- **Waits over 60 s in the wait time histogram.** Use *Oldest job* for those.
- **All running jobs in `awa.queue.depth`.** Its `running` state counts only jobs with a materialised lease, which on queue storage is a small part. The dashboards use `awa.job.in_flight` instead.
- **Runtime versions.** No panel shows them. `count by (awa_version) (awa_runtime_info)` does, from 0.7, and the Postgres dashboard lists them.

## Postgres dashboard

Every tile and the **Queues** table share one query a minute. No panel reads the `awa.jobs` view, which visits every retained job and takes many seconds on a busy fleet; they read the live storage tables instead, as awa's own queue metrics do. The **Recent work** row runs its two queries only while it is open.

- **Waiting** counts each lane from its first waiting job to its last committed one, so it can include jobs cancelled after the first, and briefly one that was just claimed. It is 0 when no job waits. **Running** comes from each runtime's last snapshot.
- Failure counts include jobs in the dead-letter queue, by the time they failed, not the time they were moved.
- **Failures in the last hour** (in the **Recent work** row) shows the first 200 characters of each latest error as your handlers wrote it. If errors can hold sensitive text, remove that panel or limit who can open the dashboard.

- Completed jobs leave storage as the queue ring rotates, often within minutes. The dashboard counts the last minute only; use the Prometheus dashboards for history.
- **Storage rings** reports a ring as *stalled* when it has not rotated for 5 minutes and still holds rows. An empty ring is *idle*. It finds the storage schema with `awa.active_queue_storage_schema()`.
- **Oldest open transactions** lists other roles' sessions only when the datasource's role is a member of `pg_read_all_stats`.
- **Descriptor health** lists stale and drifted descriptors (see `docs/architecture.md#descriptors-and-runtime-liveness` for the model). An empty table means a healthy fleet.

To set it up, give the datasource's role read access, add a PostgreSQL datasource that uses it, import or provision `awa-dashboard-postgres.json`, and choose the datasource with the **Datasource** variable. The role needs `SELECT` on tables and on sequences: without the sequences, the **Queues** table and the tiles that share its query fail.

```sql
GRANT USAGE ON SCHEMA awa TO grafana;
GRANT SELECT ON ALL TABLES IN SCHEMA awa TO grafana;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA awa TO grafana;
-- Tables and lane sequences created later. awa_owner is the role that owns the schema's objects.
ALTER DEFAULT PRIVILEGES FOR ROLE awa_owner IN SCHEMA awa GRANT SELECT ON TABLES TO grafana;
ALTER DEFAULT PRIVILEGES FOR ROLE awa_owner IN SCHEMA awa GRANT SELECT ON SEQUENCES TO grafana;
```

If queue storage uses another schema (`SELECT awa.active_queue_storage_schema()`), repeat all five statements for it.

## Setup

### 1. Configure OTLP export in your worker

```rust
// In your worker binary, before starting the client:
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::metrics::SdkMeterProvider;

let exporter = opentelemetry_otlp::MetricExporter::builder()
    .with_tonic()
    .with_endpoint("http://localhost:4317")
    .build()?;

let provider = SdkMeterProvider::builder()
    .with_periodic_exporter(exporter)
    .build();

let client = awa::Client::builder(pool)
    .meter_provider(&provider)
    // queues and workers as usual
    .build()?;
```

`meter_provider` hands awa your provider directly. If your `opentelemetry` is a different version from awa's, that line fails to compile, with rustc noting that there are multiple versions of `opentelemetry` in the dependency graph, instead of awa's metrics silently going to a provider with no exporter. Without it, the client records to the global provider: call `opentelemetry::global::set_meter_provider(provider.clone())` before building the client, as the admin UI server and the CLI also read the global provider.

### 2. Import the dashboard

**Option A: Grafana UI**

1. Open Grafana (default: http://localhost:3000)
2. Go to Dashboards → Import
3. Upload `awa-dashboard.json`, then repeat for `awa-queue-detail.json`
4. Choose the Prometheus datasource with the **Datasource** variable at the top of the dashboard

**Option B: Provisioning** Copy `awa-dashboard.json` and `awa-queue-detail.json` to the directory a Grafana dashboard provider reads. The dashboards need no datasource substitution: the `datasource` variable defaults to your default Prometheus datasource.

```
/var/lib/grafana/dashboards/awa-dashboard.json
/var/lib/grafana/dashboards/awa-queue-detail.json
```

**Option C: API**

```bash
# The Grafana API requires a wrapper object around the dashboard JSON
for dashboard in awa-dashboard.json awa-queue-detail.json; do
  curl -X POST "http://admin:admin@localhost:3000/api/dashboards/db" \
    -H "Content-Type: application/json" \
    -d "{\"dashboard\": $(cat $dashboard), \"overwrite\": true}"
done
```

### 3. Verify metrics are flowing

Check Prometheus has awa metrics:

```
curl -s "http://localhost:9090/api/v1/label/__name__/values" | grep awa
```

Expected metrics: `awa_job_completed_total`, `awa_job_in_flight`, `awa_job_duration_seconds_*`, etc.

If your own metrics arrive and awa's do not and you rely on the global provider, check that it is set before the client is built, or pass it with `meter_provider`; then check that your application and awa use the same copy of `opentelemetry`. Each 0.x version is a separate crate with its own global meter provider, and Cargo resolves awa's requirements to the newest versions they allow, not to the ones your application uses, unless your lock file already holds them: a fresh lock file or a plain `cargo update` gives awa the newest. `cargo tree -d` lists every crate with more than one version. If `opentelemetry` is among them, run `cargo tree -i opentelemetry@<version>` for each listed version: awa records to a provider your exporter never sees only when awa's crates sit under a different version from your application's own `opentelemetry`.

`awa-worker` also depends on `tracing-opentelemetry`, and each of its releases requires one `opentelemetry` version, so move that to the release that matches yours: for `opentelemetry` 0.32, `cargo update -p tracing-opentelemetry --precise 0.33.0` (0.32.x for 0.31, 0.31.x for 0.30). awa's `opentelemetry` follows it. The command works only when every crate that depends on awa's copy accepts the older version; if another dependency requires the newer one, update that dependency or move your application up instead. A plain `cargo update` resolves to the newest versions again and splits them, so repeat the command after one, or move your application to the newest `opentelemetry` awa supports.

### 4. Traces

With trace propagation enabled (ADR-039; automatic when your producer runs
an OpenTelemetry pipeline), the runtime's `send {queue}` and
`job.execute {kind}` spans arrive alongside the metrics — browse them in
Grafana under **Explore → Tempo**, or search TraceQL like
`{ span.messaging.system = "awa" }`.

Worker-side, each dispatcher poll roots its own trace at `receive {queue}`
(consumer kind, same messaging attributes, so the TraceQL above finds it) and
each heartbeat tick roots one at `heartbeat.tick`. Both are **`debug`**, so an
`info` pipeline shows neither — they tick whether or not there is work, and at
the default poll interval that would be ~5 traces/s per queue-claimer. Raise the
filter when you want them; see
[Worker-side traces](../configuration/index.md#worker-side-traces).

Spans and log events for work on a *specific* queue carry both `queue` and the
OTel `messaging.destination.name`, so
`{ span.messaging.destination.name = "email" }` finds the messaging spans and the
`queue_storage.*` claim/count spans together. Bulk DLQ operations
(`bulk_move_failed_to_dlq`, `bulk_retry_from_dlq`) carry only `queue`, because
theirs is an optional filter rather than a destination — query those by `queue`.
The bare key is retained everywhere for existing queries
([#454](https://github.com/hardbyte/awa/issues/454) tracks whether it is
eventually dropped).

## Keeping these assets honest

These dashboards and alert rules are validated in CI against a live LGTM
stack on every full run (`scripts/validate-grafana.sh`): every `awa_*`
identifier they reference must exist in Prometheus (or still be defined in
`awa-metrics` for condition-gated metrics), the dashboards must import
through the Grafana API, every Postgres panel's SQL must `EXPLAIN` against
a migrated schema, the alert files must have no duplicate keys (Grafana refuses
to load a file that does), and a trace must be readable through Grafana's Tempo
datasource. Run the whole thing locally with `scripts/telemetry-e2e-local.sh`.

## Metrics Reference

All metrics use the `awa` OTel meter name and are exported via OTLP to your configured collector.

In Prometheus they appear under the OpenTelemetry [OTLP-to-Prometheus translation](https://opentelemetry.io/docs/specs/otel/compatibility/prometheus_and_openmetrics/), which the collector's Prometheus exporter applies by default: dots become underscores, the unit is appended (`s` → `_seconds`, `By` → `_bytes`; annotations such as `{job}` are dropped), counters end in `_total`, and histograms export `_bucket`, `_sum` and `_count`. So `awa.job.duration` (unit `s`) is queried as `awa_job_duration_seconds_bucket`, and the attribute `awa.job.queue` as the label `awa_job_queue`. `scripts/otel-prometheus-names.py` prints every series and label name awa exports; `scripts/validate-grafana.sh` checks the shipped dashboard and alert rules against that list and against a live Prometheus.

### Job lifecycle

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `awa.job.completed` | Counter | kind, queue | Jobs completed |
| `awa.job.failed` | Counter | kind, queue, terminal | Jobs failed |
| `awa.job.retried` | Counter | kind, queue | Jobs retried |
| `awa.completion.deadlock_retry` | Counter | kind, queue | Re-runs of a finalize transaction after Postgres aborted it as a deadlock victim (SQLSTATE 40P01); one increment per retry, up to three per completion. Any sustained rate means job transitions are waiting on each other |
| `awa.completion.reconnect_retry` | Counter | kind, queue | Retries of a lease-guarded finalization after database unavailability, including transport/TLS/protocol errors, pool-acquire timeouts, SQLSTATE 08xxx, 57P01–57P03 and 25006. Counts retries that start, rather than recovered jobs. A burst can indicate an outage or pool pressure; correlate with pool wait and database errors |
| `awa.job.staged_follow_ups_committed` | Counter | kind, queue, `awa.follow_up.result` | Staged follow-ups (ADR-046) of committed completions: `inserted`, or `duplicate` when a job with the same unique key already existed. Recorded after the completion transaction commits, so a stale attempt counts nothing |
| `awa.job.staged_follow_ups_discarded` | Counter | kind, queue | Follow-ups a handler staged (ADR-046) and then discarded by returning `WaitForCallback`, which parks the job without completing it. Almost always a handler bug: stage after `ctx.wait_for_callback` instead |
| `awa.job.output_recorded` | Counter | kind, queue, outcome | Job outputs (ADR-048) published: `completed` as the job's output, `failed` in an error entry |
| `awa.job.output_size` | Histogram | kind, queue, outcome | Size of published job outputs, in bytes of JSON text |
| `awa.job.output_dropped` | Counter | kind, queue, `awa.output.reason` | Outputs that were not published: `canonical`, `schema_missing` (a binary ahead of migration v052), `outcome` (`Snooze` or `WaitForCallback`), `abandoned`, `no_claim`, and `too_large` / `invalid` for each recording the handler made that was rejected |
| `awa.job.cancelled` | Counter | kind, queue | Jobs cancelled |
| `awa.job.claimed` | Counter | queue | Jobs claimed from DB |
| `awa.job.in_flight` | UpDownCounter | queue | Currently executing |
| `awa.job.duration` | Histogram (s) | kind, queue | Execution time |
| `awa.job.wait_duration` | Histogram (s) | kind, queue | Time from creation to claim; explicit buckets include 1ms, 5ms, 10ms, 25ms, 50ms, 100ms, 250ms, 500ms, and 1s |
| `awa.job.waiting_external` | Counter | kind, queue | Parked for callback |
| `awa.job.dlq_moved` | Counter | kind, queue, `awa.dlq.reason` | Jobs moved to the DLQ. A bulk move leaves out the kind or queue it did not filter on |
| `awa.job.dlq_retried` | Counter | queue | Jobs retried out of the DLQ; no queue label when the retry did not filter on one |
| `awa.job.dlq_purged` | Counter | queue | DLQ rows deleted; no queue label when the purge did not filter on one |
| `awa.job.dlq_depth` | Gauge | queue | Jobs in the DLQ |

### Dispatcher

| Metric                          | Type          | Labels | Description      |
| ------------------------------- | ------------- | ------ | ---------------- |
| `awa.dispatch.claim_batches`    | Counter       | queue  | Claim queries    |
| `awa.dispatch.claim_batch_size` | Histogram     | queue  | Jobs per claim   |
| `awa.dispatch.claim_duration`   | Histogram (s) | queue  | Claim query time |
| `awa.dispatch.wakeups` | Counter | queue, `awa.dispatch.reason` | Dispatcher wake-ups |
| `awa.dispatch.wake_to_claim_duration` | Histogram (s) | queue, `awa.dispatch.reason` | Time from a wake-up to its first claim query |
| `awa.dispatch.capacity_available` | Histogram | queue, `awa.dispatch.reason` | Free worker slots when a wake-up is handled |
| `awa.dispatch.empty_claims` | Counter | queue, `awa.dispatch.reason` | Wake-ups that had free slots and found no job |
| `awa.dispatch.unused_permits` | Counter | queue | Worker slots taken for a claim and given back because it returned fewer jobs |
| `awa.dispatch.rate_limited` | Counter | queue, `awa.dispatch.reason` | Wake-ups that could not claim because of a rate limit |

### Completion batcher

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `awa.completion.flushes` | Counter | shard | Flush operations |
| `awa.completion.flush_batch_size` | Histogram | shard | Jobs per flush |
| `awa.completion.flush_duration` | Histogram (s) | shard | Flush time |

### Maintenance

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `awa.maintenance.promote_batches` | Counter | state | Promotion batches |
| `awa.maintenance.promote_batch_size` | Histogram | state | Jobs promoted |
| `awa.maintenance.promote_duration` | Histogram (s) | state, error.type | Promotion time. A batch that failed is recorded with `error.type`; the batch counter and size count successful batches only |
| `awa.maintenance.branch.duration` | Histogram (s) | branch, error.type | Wall-clock time of each run of a maintenance leader branch (`promote_scheduled`, `rescue_heartbeat`, `rotate_claim`, …). A run that hit an error carries `error.type`, so a branch failing on every tick is `rate(awa_maintenance_branch_duration_seconds_count{error_type!=""}[5m]) > 0`, whichever runtime leads |
| `awa.maintenance.branch.running_age` | Gauge (s) | branch, `awa.runtime.instance_id` | How long the leader's run in progress of each branch has taken, sampled every second; `0` between runs. The duration histogram only sees runs that end, so this is where a branch stuck on a lock shows up. When a leader is killed, its last exported value names the branch it was in |
| `awa.maintenance.promote.lane_contention` | Counter | state, queue, outcome | Promotion lanes whose lock was busy: `handed_off` to a dedicated waiter, `waiter_limit` when every waiter was busy, `waiter_timed_out` when a waiter's 30 s wait ran out |
| `awa.maintenance.rescues` | Counter | rescue_kind | Jobs rescued |
| `awa.maintenance.prune.attempts` | Counter | ring, outcome, reason | Ring prune outcomes, including destructive `pruned` and no-DDL `already_pruned` |
| `awa.maintenance.prune.skipped_rows` | Histogram | ring, outcome, reason | Rows that made a prune skip its slot (`skipped_active`), by reason |
| `awa.maintenance.rotate.attempts` | Counter | ring, outcome, blocker | Ring rotations: `rotated`, or `skipped_busy` with what the next slot still holds. One attempt counts once per blocker |
| `awa.maintenance.rotate.skipped_rows` | Histogram | ring, outcome, blocker | Rows of that blocker in the next slot |
| `awa.maintenance.prune.pinned_ready_age` | Gauge (s) | ring, queue, priority, enqueue_shard | Age of the first pending ready row of each lane keeping queue prune from reclaiming the oldest sealed queue ring slot (prune reason `queue.pending_ready`); `0` once the lane no longer pins it. See [queue ring stops wrapping behind an unclaimed lane](../troubleshooting/index.md#queue-ring-stops-wrapping-behind-an-unclaimed-lane) |
| `awa.maintenance.prune.claim_cursor_advances` | Counter | ring, outcome, queue, priority, enqueue_shard | Claim-cursor advances the maintenance leader made (`outcome` `advanced`), or failed to make (`failed`), over the moved, reprioritised, cancelled or already-claimed rows at the head of a lane pinning the oldest sealed queue ring slot; one per lane per attempt. See [queue ring stops wrapping behind an unclaimed lane](../troubleshooting/index.md#queue-ring-stops-wrapping-behind-an-unclaimed-lane) |
| `awa.maintenance.prune.parked_rows` | Counter | ring, queue, priority, enqueue_shard | Unclaimed ready rows the maintenance leader moved out of the oldest sealed queue ring slot so that the ring could reclaim it, when [parked slots](../adr/058-parked-slots/index.md) are enabled |
| `awa.maintenance.prune.parked_attempts` | Counter | — | Long-running attempts the maintenance leader moved out of the queue, claim and lease rings so that they could reclaim their slots, when [parked slots](../adr/058-parked-slots/index.md) are enabled. The attempts go on running |
| `awa.maintenance.prune.duration` | Histogram (s) | ring, phase | Successful destructive prune time split into `lock`, `truncate`, and `commit` |
| `awa.maintenance.rescue.pass_size` | Histogram | rescue_kind, rescue_pass_end | Attempts rescued per queue-storage rescue pass, and why the pass stopped (`drained`, `time_budget`, `row_limit`, `owners_unconfirmed`, `error`) |
| `awa.maintenance.rescue.oldest_attempt_age` | Gauge (s) | rescue_kind | Age of the oldest attempt the latest queue-storage rescue pass on this process rescued; `0` when it rescued none. A former leader retains its last value until it runs another pass; filter to the current leader |
| `awa.maintenance.leader` | Gauge | runtime.instance_id | `1` on the runtime holding the maintenance leader lock, `0` on every other runtime, one series per runtime even when several clients share a process. Summed over a fleet it is `1`: `0` means nothing promotes, rescues or prunes, and more than `1` past a handover means two leaders |
| `awa.runtime.info` | Gauge | `awa.runtime.instance_id`, `awa.version` | Always `1`, one series per runtime. `count by (awa_version) (awa_runtime_info)` shows a rolling upgrade: how many runtimes are on each version. A client that shuts down while its process keeps exporting is still counted. Recorded every `runtime_snapshot_interval` |
| `awa.cron.fire.delay` | Histogram (s) | queue, kind, error.type | Time from a periodic job's scheduled fire time to its enqueue. An attempt that failed carries `error.type` and is tried again, so one late fire can record several. A fire that catches up after an outage records its whole delay |
| `awa.maintenance.leader_eligible` | Gauge | `awa.runtime.instance_id` | `1` when this runtime contends for maintenance leadership, `0` when it was started with `maintenance_leader(false)` |
| `awa.maintenance.leader_eligible_runtimes` | Gauge | — | Recorded only by runtimes started with `maintenance_leader(false)`: how many other live runtimes may take leadership. `0` means none will |

`error.type` is a low-cardinality class, never an error message: `bind_limit` (more bind parameters than Postgres accepts), `timeout` (`statement_timeout`, a cancelled statement, or no pool connection in time), `lock_not_available` (`lock_timeout` or `NOWAIT`), `deadlock`, `serialization_failure`, `connection`, `database` for any other database error, or the `AwaError` variant (`validation`, `serialization`, …).

### Queue health

Published by the maintenance leader every `queue_stats_interval`.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `awa.queue.depth` | Gauge | queue, state | Jobs per queue and state. On queue storage `available` is an upper bound, and `0` when no job waits. Up to 0.7.0-rc.2 it could stay above 0 on an empty queue after a rolled-back insert or a server crash |
| `awa.queue.lag` | Gauge (s) | queue | Age of the oldest available job, `0` when there is none. Before 0.6.23 and 0.7.0 the gauge kept its last value after a queue drained, until the leader restarted |
| `awa.queue.due.depth` | Gauge | queue, state (`scheduled`, `retryable`) | Deferred jobs whose `run_at` has passed but that are not yet promoted |
| `awa.queue.due.lag` | Gauge (s) | queue, state (`scheduled`, `retryable`) | Age of the oldest of those, `0` when none is due: the deferred counterpart of `awa.queue.lag`. It grows when promotion stops, which `awa.queue.depth{state="scheduled"}` can't tell from work scheduled for later |

### Storage

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `awa.ring.current_slot` | Gauge | ring | Slot that each ring writes to |
| `awa.ring.generation` | Gauge | ring | Goes up by one with each rotation. Alert when it stands still while rows pile up |
| `awa.storage.state` | Gauge | `awa.storage.state`, `awa.storage.current_engine`, `awa.storage.active_engine`, `awa.storage.prepared_engine` | Always `1`; the labels carry the state |
| `awa.storage.ring_ledger` | Gauge | none | From the maintenance leader: `0` while an upgraded database can still go back to 0.6, `1` after the switch. Take the maximum |
| `awa.storage.transition_ready` | Gauge | `awa.storage.action` | `1` when that step of the 0.5 to 0.6 storage transition can run, `0` when something blocks it |
| `awa.storage.live_runtime_capability` | Gauge | `awa.storage.capability` | Live runtimes, by the storage they support |
| `awa.storage.canonical_live_backlog` | Gauge | | Unfinished jobs left on the old engine |

### Heartbeat

| Metric                  | Type    | Labels | Description       |
| ----------------------- | ------- | ------ | ----------------- |
| `awa.heartbeat.batches` | Counter | —      | Heartbeat updates |
| `awa.heartbeat.pass.duration` | Histogram | — | Time to refresh every attempt a runtime holds. Rescue takes live attempts once this plus the heartbeat interval passes `heartbeat_staleness` |

### Descriptors (info-style gauges)

Emitted on every `runtime_snapshot_interval` tick. Value is always 1; the useful payload is the label set. Use with `group_left` joins to enrich other panels (see the "Descriptor metrics on the OTel dashboard" section above).

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `awa.queue.info` | Gauge | queue, display_name?, description?, owner?, docs_url?, tags? | Declared queue descriptor (label-join target) |
| `awa.job_kind.info` | Gauge | kind, display_name?, description?, owner?, docs_url?, tags? | Declared job-kind descriptor (label-join target) |

Optional labels are only emitted when the corresponding descriptor field is set (no empty-string series).
