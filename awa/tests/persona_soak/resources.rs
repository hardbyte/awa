//! Postgres-side resources, sampled through the run and the idle phase after it:
//!
//! - the private memory (`RssAnon`) of every client backend, read from
//!   `/proc/<pid>/status` inside the server's container (or on this host for a local
//!   server), labelled by `application_name`;
//! - backends per runtime fleet against the connections the harness budgeted for it;
//! - named prepared statements on the runtimes' own pooled connections;
//! - transactions and WAL written per second while the workload is idle.
//!
//! Sampling and judging are separate: the judgements are pure functions over the samples,
//! run once the run is over.

use super::intent::{Intent, IntentSpan};
use super::maintenance_checks::LEADER_LOCK_KEY;
use super::sample_file::SampleFile;
use super::shared::Shared;
use super::stop::Stop;
use serde::Serialize;
use sqlx::PgPool;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// `application_name` of the maintenance leader's dedicated idle-check connection, where
/// a runtime has one.
pub const IDLE_CHECK_APPLICATION: &str = "awa-maintenance-idle-check";

/// Connections the maintenance leader opens outside its pool, under its pool's
/// `application_name`, while it holds long reads back so that prune can run.
const GATED_PRUNE_CONNECTIONS: i64 = 3;

#[derive(Debug, Clone, Serialize)]
pub struct BackendSample {
    pub at_ms: i64,
    pub pid: i32,
    pub application: String,
    pub backend_start: String,
    pub state: String,
    pub rss_anon_kib: Option<i64>,
    /// Whether the backend's runtime led maintenance when the sample was taken.
    pub runtime_leads: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct FleetConnections {
    pub fleet: String,
    pub backends: i64,
    pub allowed: i64,
    pub runtimes: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectionSample {
    pub at_ms: i64,
    pub total: i64,
    pub queues: usize,
    pub idle_check: i64,
    pub fleets: Vec<FleetConnections>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PreparedSample {
    pub at_ms: i64,
    pub runtime: String,
    pub statements: i64,
    pub generic_plans: i64,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct IdleSample {
    pub at_ms: i64,
    /// `xact_commit + xact_rollback` of the soak database.
    pub xacts: i64,
    /// Transactions the sampler itself ran since its previous sample.
    pub own_xacts: i64,
    pub wal_bytes: i64,
    pub autovacuum_workers: i64,
}

#[derive(Default)]
pub struct ResourceLog {
    backends: Mutex<Vec<BackendSample>>,
    /// How backend memory is read, or why it is not.
    memory_source: Mutex<Option<Result<String, String>>>,
    connections: Mutex<Vec<ConnectionSample>>,
    prepared: Mutex<Vec<PreparedSample>>,
    prepared_source: Mutex<Option<String>>,
    idle: Mutex<Vec<IdleSample>>,
    idle_window: Mutex<Option<(i64, i64)>>,
    verdict: Mutex<Option<ResourceVerdict>>,
}

impl ResourceLog {
    pub fn set_idle_window(&self, from_ms: i64, to_ms: i64) {
        *self.idle_window.lock().expect("idle window") = Some((from_ms, to_ms));
    }

    pub fn backends(&self) -> Vec<BackendSample> {
        self.backends.lock().expect("backend samples").clone()
    }

    pub fn verdict(&self) -> Option<ResourceVerdict> {
        self.verdict.lock().expect("resource verdict").clone()
    }
}

/// Reads `RssAnon` for a set of server pids.
enum MemoryReader {
    Docker(String),
    LocalProc,
}

impl MemoryReader {
    fn describe(&self) -> String {
        match self {
            MemoryReader::Docker(container) => {
                format!("/proc/<pid>/status inside container {container}")
            }
            MemoryReader::LocalProc => "/proc/<pid>/status on this host".into(),
        }
    }

    fn read(&self, pids: &[i32]) -> Result<HashMap<i32, i64>, String> {
        if pids.is_empty() {
            return Ok(HashMap::new());
        }
        match self {
            MemoryReader::Docker(container) => {
                let list = pids
                    .iter()
                    .map(i32::to_string)
                    .collect::<Vec<_>>()
                    .join(" ");
                let script = format!(
                    "for p in {list}; do v=$(grep '^RssAnon:' /proc/$p/status 2>/dev/null); [ -n \"$v\" ] && echo \"$p $v\"; done"
                );
                let output = Command::new("docker")
                    .args(["exec", container, "sh", "-c", &script])
                    .output()
                    .map_err(|error| format!("docker exec: {error}"))?;
                if !output.status.success() {
                    return Err(format!(
                        "docker exec {container}: {}",
                        String::from_utf8_lossy(&output.stderr).trim()
                    ));
                }
                Ok(parse_rss_lines(&String::from_utf8_lossy(&output.stdout)))
            }
            MemoryReader::LocalProc => Ok(pids
                .iter()
                .filter_map(|pid| {
                    let comm = std::fs::read_to_string(format!("/proc/{pid}/comm")).ok()?;
                    if !comm.trim().starts_with("postgres") {
                        return None;
                    }
                    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
                    Some((*pid, rss_anon_kib(&status)?))
                })
                .collect()),
        }
    }
}

fn rss_anon_kib(status: &str) -> Option<i64> {
    status
        .lines()
        .find(|line| line.starts_with("RssAnon:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

/// Lines of `<pid> RssAnon: <kib> kB`.
fn parse_rss_lines(text: &str) -> HashMap<i32, i64> {
    text.lines()
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            let pid = words.next()?.parse().ok()?;
            let _label = words.next()?;
            Some((pid, words.next()?.parse().ok()?))
        })
        .collect()
}

fn host_of(url: &str) -> Option<String> {
    let rest = url.split_once("://")?.1;
    let authority = rest.split('/').next()?;
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    // An IPv6 address is bracketed, and its own colons are not a port separator.
    let host = match host_port.find(']') {
        Some(end) => &host_port[..=end],
        None => host_port
            .rsplit_once(':')
            .map_or(host_port, |(host, _)| host),
    };
    Some(host.to_string())
}

fn memory_reader(shared: &Shared) -> Result<MemoryReader, String> {
    if let Some(container) = &shared.config.pg_container {
        return Ok(MemoryReader::Docker(container.clone()));
    }
    let local = host_of(&shared.config.database_url)
        .is_some_and(|host| matches!(host.as_str(), "localhost" | "127.0.0.1" | "::1" | "[::1]"));
    if local && std::path::Path::new("/proc/self/status").exists() {
        return Ok(MemoryReader::LocalProc);
    }
    Err("the server runs neither in a container named by AWA_SOAK_PG_CONTAINER nor on this host, so backend memory cannot be read from /proc; pg_backend_memory_contexts only reports the calling session and pg_log_backend_memory_contexts only writes to the server log".into())
}

/// Whether `application` is a pooled connection of one of the harness's runtime hosts:
/// `soak_<fleet>_<replica>`.
pub fn runtime_host_of<'a>(application: &str, fleets: &'a [String]) -> Option<&'a str> {
    fleets
        .iter()
        .filter(|fleet| {
            application
                .strip_prefix("soak_")
                .and_then(|rest| rest.strip_prefix(fleet.as_str()))
                .and_then(|rest| rest.strip_prefix('_'))
                .is_some_and(|replica| {
                    !replica.is_empty() && replica.chars().all(|ch| ch.is_ascii_digit())
                })
        })
        .max_by_key(|fleet| fleet.len())
        .map(String::as_str)
}

/// Samples until `stop`, every `AWA_SOAK_RESOURCE_SAMPLE_SECONDS`.
pub async fn sample(shared: Arc<Shared>, pool: PgPool, stop: Stop) {
    let reader = memory_reader(&shared);
    *shared
        .resources
        .memory_source
        .lock()
        .expect("memory source") = Some(
        reader
            .as_ref()
            .map(MemoryReader::describe)
            .map_err(Clone::clone),
    );
    let every = shared.config.checks.resource_sample_every;
    let mut own_xacts = 0i64;
    let mut file = SampleFile::create(&shared, "pg-backends.csv");
    loop {
        own_xacts += sample_once(&shared, &pool, reader.as_ref().ok(), &mut file).await;
        own_xacts = sample_idle(&shared, &pool, own_xacts).await;
        if stop.sleep(every).await {
            return;
        }
    }
}

/// Pid, application, start, state, and whether the session holds the maintenance leader lock.
type ActivityRow = (i32, String, String, String, bool);

/// One sample of backends, their memory, connections per fleet and prepared statements.
/// Returns the transactions it ran on the soak database.
async fn sample_once(
    shared: &Shared,
    pool: &PgPool,
    reader: Option<&MemoryReader>,
    file: &mut SampleFile,
) -> i64 {
    let at_ms = shared.now_ms();
    let mut own = 0;
    let activity: Result<Vec<ActivityRow>, _> = sqlx::query_as(
        "SELECT pid, COALESCE(application_name, ''), COALESCE(backend_start::text, ''), COALESCE(state, ''),
                pid IN (SELECT pid FROM pg_locks
                        WHERE locktype = 'advisory' AND granted AND objsubid = 1
                          AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                          AND classid::bigint = $1 AND objid::bigint = $2)
         FROM pg_stat_activity
         WHERE datname = current_database() AND backend_type = 'client backend'",
    )
    .bind(LEADER_LOCK_KEY >> 32)
    .bind(LEADER_LOCK_KEY & 0xffff_ffff)
    .fetch_all(pool)
    .await;
    own += 1;
    let activity = match activity {
        Ok(rows) => {
            shared.samplers.ok("resources.activity");
            rows
        }
        Err(error) => {
            shared.sample_skipped("resources.activity", &error);
            return own;
        }
    };
    let memory = match reader {
        Some(reader) => {
            let pids: Vec<i32> = activity.iter().map(|row| row.0).collect();
            let read = tokio::task::spawn_blocking({
                let pids = pids.clone();
                let reader = match reader {
                    MemoryReader::Docker(container) => MemoryReader::Docker(container.clone()),
                    MemoryReader::LocalProc => MemoryReader::LocalProc,
                };
                move || reader.read(&pids)
            })
            .await
            .map_err(|error| error.to_string())
            .and_then(|result| result);
            match read {
                Ok(memory) => {
                    shared.samplers.ok("resources.backend_memory");
                    memory
                }
                Err(error) => {
                    let count =
                        shared
                            .samplers
                            .skipped("resources.backend_memory", "read_failed", &error);
                    if count <= 3 {
                        shared.note("resources", format!("backend memory not read: {error}"));
                    }
                    HashMap::new()
                }
            }
        }
        None => HashMap::new(),
    };
    {
        let leader = activity
            .iter()
            .find(|(_, _, _, _, leads)| *leads)
            .map(|(_, application, _, _, _)| application.as_str());
        let samples: Vec<BackendSample> = activity
            .iter()
            .map(
                |(pid, application, backend_start, state, _)| BackendSample {
                    at_ms,
                    pid: *pid,
                    application: application.clone(),
                    backend_start: backend_start.clone(),
                    state: state.clone(),
                    rss_anon_kib: memory.get(pid).copied(),
                    runtime_leads: leader == Some(application.as_str()),
                },
            )
            .collect();
        file.append(shared, &backends_csv(&samples));
        shared
            .resources
            .backends
            .lock()
            .expect("backend samples")
            .extend(samples);
    }

    let fleets: Vec<Arc<super::fleet::Fleet>> = shared
        .fleets
        .lock()
        .expect("fleets")
        .values()
        .cloned()
        .collect();
    let names: Vec<String> = fleets.iter().map(|fleet| fleet.name.clone()).collect();
    let mut per_fleet: BTreeMap<String, i64> = BTreeMap::new();
    let mut idle_check = 0;
    let mut leading = None;
    for (_, application, _, _, leads) in &activity {
        if application == IDLE_CHECK_APPLICATION {
            idle_check += 1;
        } else if let Some(fleet) = runtime_host_of(application, &names) {
            *per_fleet.entry(fleet.to_string()).or_default() += 1;
            if *leads {
                leading = Some(fleet);
            }
        }
    }
    let extra = i64::from(shared.config.checks.connections_extra_per_runtime);
    let mut fleet_rows = Vec::new();
    for fleet in &fleets {
        let runtimes = fleet.connected_runtimes().await as i64;
        let leader_extra = if leading == Some(fleet.name.as_str()) {
            GATED_PRUNE_CONNECTIONS
        } else {
            0
        };
        fleet_rows.push(FleetConnections {
            fleet: fleet.name.clone(),
            backends: per_fleet.get(&fleet.name).copied().unwrap_or(0),
            allowed: runtimes * (i64::from(fleet.pool_size()) + extra) + leader_extra,
            runtimes,
        });
    }
    shared
        .resources
        .connections
        .lock()
        .expect("connection samples")
        .push(ConnectionSample {
            at_ms,
            total: activity.len() as i64,
            queues: shared.queues.all().len(),
            idle_check,
            fleets: fleet_rows,
        });

    for fleet in &fleets {
        for (runtime, handle, runtime_pool) in fleet.host_pools().await {
            let query = handle.spawn(async move {
                let mut connection =
                    tokio::time::timeout(Duration::from_secs(1), runtime_pool.acquire())
                        .await
                        .map_err(|_| sqlx::Error::PoolTimedOut)??;
                sqlx::query_as::<_, (i64, i64)>(
                    "SELECT count(*)::bigint, count(*) FILTER (WHERE generic_plans > 0)::bigint
                     FROM pg_prepared_statements",
                )
                .persistent(false)
                .fetch_one(&mut *connection)
                .await
            });
            own += 1;
            match query.await {
                Ok(Ok((statements, generic_plans))) => {
                    shared.samplers.ok("resources.prepared_statements");
                    shared
                        .resources
                        .prepared
                        .lock()
                        .expect("prepared samples")
                        .push(PreparedSample {
                            at_ms,
                            runtime,
                            statements,
                            generic_plans,
                        });
                }
                Ok(Err(error)) => shared.sample_skipped("resources.prepared_statements", &error),
                Err(error) => {
                    shared.samplers.skipped(
                        "resources.prepared_statements",
                        "runtime_gone",
                        &error.to_string(),
                    );
                }
            }
        }
    }
    *shared
        .resources
        .prepared_source
        .lock()
        .expect("prepared source") = Some(
        "one idle connection of each runtime's own pool per sample, read on that connection".into(),
    );
    own
}

/// Records the counters behind the idle rates; returns the sampler's own transactions not
/// yet attributed to a sample.
async fn sample_idle(shared: &Shared, pool: &PgPool, own_xacts: i64) -> i64 {
    let row: Result<(i64, i64, i64), _> = sqlx::query_as(
        "SELECT (SELECT COALESCE(xact_commit + xact_rollback, 0)::bigint FROM pg_stat_database
                 WHERE datname = current_database()),
                (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint,
                (SELECT count(*)::bigint FROM pg_stat_activity WHERE backend_type = 'autovacuum worker')",
    )
    .fetch_one(pool)
    .await;
    match row {
        Ok((xacts, wal_bytes, autovacuum_workers)) => {
            shared.samplers.ok("resources.idle_counters");
            shared
                .resources
                .idle
                .lock()
                .expect("idle samples")
                .push(IdleSample {
                    at_ms: shared.now_ms(),
                    xacts,
                    own_xacts: own_xacts + 1,
                    wal_bytes,
                    autovacuum_workers,
                });
            0
        }
        Err(error) => {
            shared.sample_skipped("resources.idle_counters", &error);
            own_xacts + 1
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct BackendGrowth {
    pub pid: i32,
    pub application: String,
    pub idle_check: bool,
    pub baseline_kib: i64,
    pub end_kib: i64,
    pub growth_kib: i64,
    pub limit_kib: i64,
    pub span_seconds: f64,
    /// Run time of the first judged sample.
    pub baseline_at_ms: i64,
    /// `(at_s, kib)` of every judged sample, for the reproducer.
    pub series: Vec<(f64, i64)>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct MemoryJudgement {
    pub not_evaluated: Option<String>,
    pub judged: Vec<BackendGrowth>,
    /// Growth of the memory all pooled backends held at the same time.
    pub total_growth_kib: i64,
    pub total_limit_kib: i64,
    pub over_backend_limit: Vec<BackendGrowth>,
    pub over_total_limit: bool,
}

fn median(values: &mut [i64]) -> i64 {
    values.sort_unstable();
    values[values.len() / 2]
}

/// A backend's application and its samples: time, KiB, and whether its runtime led maintenance.
type BackendSeries = (String, Vec<(i64, i64, bool)>);

const BACKEND_GROWTH_PER_HOUR_KIB: i64 = 1024;

/// What a backend may grow beyond its limit when its runtime led maintenance while it was
/// watched. Maintenance reads and locks every partition of the rings, and PostgreSQL keeps
/// the catalog entries of each relation a session has touched, so a backend grows once by
/// 20 to 30 MiB whenever leadership first reaches it.
const LEADER_CACHE_KIB: i64 = 32 * 1024;

/// The fleet of the `deadletters` persona. Its jobs come in rounds of thousands, and it is
/// idle in between, so a backend can be past its warm-up before it first does their work.
const BURST_APPLICATION: &str = "soak_dead-letters_";

/// What one of those backends may grow beyond its limit: the catalog entries and plans it
/// caches in its first round. In a 12-hour soak some grew by up to 26 MiB, to between 36 and
/// 39 MiB, and then stayed flat.
const BURST_CACHE_KIB: i64 = 12 * 1024;

/// The total may grow by this share of its baseline when that is more than the configured
/// limit, because it moves with how many backends each restarted runtime has open.
const TOTAL_GROWTH_SHARE: i64 = 10;

/// The growth of the total from the first third of the samples to the last, by their
/// medians, and the baseline. `totals` is in time order.
fn total_growth(totals: &[i64]) -> (i64, i64) {
    let third = totals.len() / 3;
    if third == 0 {
        return (0, 0);
    }
    let baseline = median(&mut totals[..third].to_vec());
    let end = median(&mut totals[totals.len() - third..].to_vec());
    (end - baseline, baseline)
}

/// Judges each pooled backend over at least `min_window_ms` once `warmup_ms` has passed
/// both since the load began and since the backend was first seen, so a backend opened by
/// a restarted runtime gets its own warm-up. Its growth is the median of its last three
/// judged samples less the median of its first three. A backend keeps meeting tables and
/// plans it hasn't cached yet, so its limit rises by [`BACKEND_GROWTH_PER_HOUR_KIB`], by
/// [`LEADER_CACHE_KIB`] if its runtime led maintenance meanwhile, and by
/// [`BURST_CACHE_KIB`] for [`BURST_APPLICATION`].
///
/// The total is what the pooled backends held at the same time, so a backend that closed
/// no longer counts. See [`total_growth`].
pub fn judge_backend_memory(
    samples: &[BackendSample],
    is_pooled: impl Fn(&str) -> bool,
    load_started_ms: i64,
    warmup_ms: i64,
    min_window_ms: i64,
    backend_limit_kib: i64,
    total_limit_kib: i64,
) -> MemoryJudgement {
    // (pid, backend start) -> (application, (at_ms, kib))
    let mut series: BTreeMap<(i32, String), BackendSeries> = BTreeMap::new();
    for sample in samples {
        let Some(kib) = sample.rss_anon_kib else {
            continue;
        };
        if !is_pooled(&sample.application) && sample.application != IDLE_CHECK_APPLICATION {
            continue;
        }
        series
            .entry((sample.pid, sample.backend_start.clone()))
            .or_insert_with(|| (sample.application.clone(), Vec::new()))
            .1
            .push((sample.at_ms, kib, sample.runtime_leads));
    }
    let mut totals: BTreeMap<i64, i64> = BTreeMap::new();
    for (application, points) in series.values() {
        if application != IDLE_CHECK_APPLICATION {
            for (at_ms, kib, _) in points {
                if *at_ms >= load_started_ms + warmup_ms {
                    *totals.entry(*at_ms).or_default() += kib;
                }
            }
        }
    }
    let mut longest = 0;
    let mut judgement = MemoryJudgement::default();
    for ((pid, _), (application, mut points)) in series {
        let first_seen = points.first().map_or(0, |first| first.0);
        let warm_from = (load_started_ms + warmup_ms).max(first_seen + warmup_ms);
        points.retain(|point| point.0 >= warm_from);
        let span =
            points.last().map_or(0, |last| last.0) - points.first().map_or(0, |first| first.0);
        longest = longest.max(span);
        if span < min_window_ms || points.len() < 6 {
            continue;
        }
        let mut head: Vec<i64> = points.iter().take(3).map(|point| point.1).collect();
        let mut tail: Vec<i64> = points.iter().rev().take(3).map(|point| point.1).collect();
        let baseline_kib = median(&mut head);
        let end_kib = median(&mut tail);
        let leader_kib = if points.iter().any(|point| point.2) {
            LEADER_CACHE_KIB
        } else {
            0
        };
        let burst_kib = if application.starts_with(BURST_APPLICATION) {
            BURST_CACHE_KIB
        } else {
            0
        };
        judgement.judged.push(BackendGrowth {
            pid,
            idle_check: application == IDLE_CHECK_APPLICATION,
            application,
            baseline_kib,
            end_kib,
            growth_kib: end_kib - baseline_kib,
            limit_kib: backend_limit_kib
                + leader_kib
                + burst_kib
                + span * BACKEND_GROWTH_PER_HOUR_KIB / 3_600_000,
            span_seconds: span as f64 / 1000.0,
            baseline_at_ms: points.first().map_or(0, |first| first.0),
            series: points
                .iter()
                .map(|(at, kib, _)| (*at as f64 / 1000.0, *kib))
                .collect(),
        });
    }
    if judgement.judged.is_empty() {
        judgement.not_evaluated = Some(format!(
            "no pooled backend was observed for {} s after its warm-up (longest {} s)",
            min_window_ms / 1000,
            longest / 1000
        ));
        return judgement;
    }
    judgement
        .judged
        .sort_by_key(|backend| std::cmp::Reverse(backend.growth_kib));
    let (growth_kib, baseline_kib) = total_growth(&totals.into_values().collect::<Vec<_>>());
    judgement.total_growth_kib = growth_kib;
    judgement.total_limit_kib = total_limit_kib.max(baseline_kib / TOTAL_GROWTH_SHARE);
    judgement.over_backend_limit = judgement
        .judged
        .iter()
        .filter(|backend| backend.growth_kib > backend.limit_kib)
        .cloned()
        .collect();
    judgement.over_total_limit = judgement.total_growth_kib > judgement.total_limit_kib;
    judgement
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectionOverrun {
    pub fleet: String,
    pub first_at_ms: i64,
    pub samples: Vec<(f64, i64, i64)>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ConnectionJudgement {
    /// Pairs of consecutive samples, and how many of them lay outside every disruption.
    pub pairs: usize,
    pub judged: usize,
    pub overruns: Vec<ConnectionOverrun>,
}

/// Samples a lasting overrun needs, however far apart they are.
const LASTING_OVERRUN_SAMPLES: usize = 3;

/// A fleet holding more backends than its budget in two consecutive samples, neither
/// inside a disruption, or in every sample for `lasting_ms`, disrupted or not.
///
/// A killed runtime's backends stay until their statement ends, and a leader that lost its
/// lock finishes the prune it was in. Both take seconds, up to about half a minute on an
/// overloaded server, so an overrun that lasts is not the disruption's. Statements that wait
/// for a lock held on purpose can take longer, and end a lasting overrun.
pub fn judge_connections(
    samples: &[ConnectionSample],
    spans: &[IntentSpan],
    grace_ms: i64,
    lasting_ms: i64,
) -> ConnectionJudgement {
    let during = |index: usize, intent: Intent| {
        super::intent::covering(spans, None, samples[index].at_ms, grace_ms)
            .any(|span| span.intent == intent)
    };
    let disrupted: Vec<bool> = (0..samples.len())
        .map(|index| during(index, Intent::Disruption))
        .collect();
    let undisturbed = |pair: &[usize]| pair.iter().all(|index| !disrupted[*index]);
    let lasts = |stretch: &[usize]| {
        stretch.len() >= LASTING_OVERRUN_SAMPLES
            && samples[stretch[stretch.len() - 1]].at_ms - samples[stretch[0]].at_ms >= lasting_ms
    };

    // Per fleet, the stretches of consecutive samples over its budget.
    let mut stretches: BTreeMap<&str, Vec<Vec<usize>>> = BTreeMap::new();
    for (index, sample) in samples.iter().enumerate() {
        for fleet in &sample.fleets {
            if fleet.backends <= fleet.allowed {
                continue;
            }
            let fleet = stretches.entry(&fleet.fleet).or_default();
            match fleet.last_mut() {
                Some(stretch) if stretch.last().is_some_and(|last| last + 1 == index) => {
                    stretch.push(index)
                }
                _ => fleet.push(vec![index]),
            }
        }
    }

    let mut overruns = Vec::new();
    for (fleet, stretches) in stretches {
        let mut found: BTreeSet<usize> = BTreeSet::new();
        for stretch in stretches {
            for pair in stretch.windows(2).filter(|pair| undisturbed(pair)) {
                found.extend(pair);
            }
            for part in stretch.split(|index| during(*index, Intent::HoldsLocks)) {
                if lasts(part) {
                    found.extend(part);
                }
            }
        }
        let Some(first) = found.first() else {
            continue;
        };
        overruns.push(ConnectionOverrun {
            fleet: fleet.to_string(),
            first_at_ms: samples[*first].at_ms,
            samples: found
                .iter()
                .filter_map(|index| {
                    let sample = &samples[*index];
                    let row = sample.fleets.iter().find(|row| row.fleet == fleet)?;
                    Some((sample.at_ms as f64 / 1000.0, row.backends, row.allowed))
                })
                .collect(),
        });
    }
    let indices: Vec<usize> = (0..samples.len()).collect();
    ConnectionJudgement {
        pairs: samples.len().saturating_sub(1),
        judged: indices.windows(2).filter(|pair| undisturbed(pair)).count(),
        overruns,
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct IdleJudgement {
    pub not_evaluated: Option<String>,
    pub measured_seconds: f64,
    pub excluded_seconds: f64,
    pub xacts_per_second: f64,
    pub wal_bytes_per_second: f64,
}

/// Rates over `[from_ms, to_ms]`, leaving out intervals with an autovacuum worker running,
/// and the sampler's own transactions.
pub fn judge_idle(samples: &[IdleSample], from_ms: i64, to_ms: i64, min_ms: i64) -> IdleJudgement {
    let window: Vec<&IdleSample> = samples
        .iter()
        .filter(|sample| sample.at_ms >= from_ms && sample.at_ms <= to_ms)
        .collect();
    let mut judgement = IdleJudgement::default();
    let (mut measured, mut excluded, mut xacts, mut wal) = (0i64, 0i64, 0i64, 0i64);
    for pair in window.windows(2) {
        let elapsed = pair[1].at_ms - pair[0].at_ms;
        if pair[0].autovacuum_workers > 0 || pair[1].autovacuum_workers > 0 {
            excluded += elapsed;
            continue;
        }
        measured += elapsed;
        xacts += (pair[1].xacts - pair[0].xacts - pair[1].own_xacts).max(0);
        wal += (pair[1].wal_bytes - pair[0].wal_bytes).max(0);
    }
    judgement.measured_seconds = measured as f64 / 1000.0;
    judgement.excluded_seconds = excluded as f64 / 1000.0;
    if measured < min_ms {
        judgement.not_evaluated = Some(format!(
            "{:.0} s of idle measured ({:.0} s left out while autovacuum ran), {} s needed",
            judgement.measured_seconds,
            judgement.excluded_seconds,
            min_ms / 1000
        ));
        return judgement;
    }
    judgement.xacts_per_second = xacts as f64 * 1000.0 / measured as f64;
    judgement.wal_bytes_per_second = wal as f64 * 1000.0 / measured as f64;
    judgement
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ResourceVerdict {
    pub memory_source: Option<String>,
    pub memory: MemoryJudgement,
    pub connection_peak_total: i64,
    pub connection_peak_queues: usize,
    pub fleet_peaks: Vec<FleetConnections>,
    pub idle_check_peak: i64,
    pub connections: ConnectionJudgement,
    pub prepared_source: Option<String>,
    pub prepared_samples: usize,
    pub prepared_max: Option<PreparedSample>,
    pub idle: IdleJudgement,
}

const IDLE_MIN_MS: i64 = 30_000;

/// Judges the samples and raises the resource violations.
pub fn evaluate(shared: &Shared) {
    let checks = &shared.config.checks;
    let spans = shared.intents.spans();
    let grace_ms = checks.pin_release.as_millis() as i64;
    let fleets: Vec<String> = shared
        .fleets
        .lock()
        .expect("fleets")
        .keys()
        .cloned()
        .collect();
    let mut verdict = ResourceVerdict::default();

    let source = shared
        .resources
        .memory_source
        .lock()
        .expect("memory source")
        .clone();
    verdict.memory = match &source {
        Some(Ok(_)) => judge_backend_memory(
            &shared.resources.backends(),
            |application| runtime_host_of(application, &fleets).is_some(),
            shared.load_started_ms(),
            checks.pg_memory_warmup.as_millis() as i64,
            checks.pg_memory_min_window.as_millis() as i64,
            (checks.pg_memory_backend_growth_mib * 1024.0) as i64,
            (checks.pg_memory_total_growth_mib * 1024.0) as i64,
        ),
        Some(Err(reason)) => MemoryJudgement {
            not_evaluated: Some(format!("not measured: {reason}")),
            ..Default::default()
        },
        None => MemoryJudgement {
            not_evaluated: Some("not sampled".into()),
            ..Default::default()
        },
    };
    verdict.memory_source = source.and_then(Result::ok);
    for backend in &verdict.memory.over_backend_limit {
        shared.violation_at(
            "pg_backend_memory_growth",
            backend.baseline_at_ms,
            format!(
                "backend {} ({}) private memory grew {:.1} MiB to {:.1} MiB over {:.0} s after the warm-up (limit {:.0} MiB); see pg-backends.csv",
                backend.pid,
                backend.application,
                backend.growth_kib as f64 / 1024.0,
                backend.end_kib as f64 / 1024.0,
                backend.span_seconds,
                backend.limit_kib as f64 / 1024.0
            ),
            vec![series_row(backend)],
        );
    }
    if verdict.memory.over_total_limit {
        shared.violation_at(
            "pg_backend_memory_growth_total",
            verdict
                .memory
                .judged
                .iter()
                .map(|backend| backend.baseline_at_ms)
                .min()
                .unwrap_or(0),
            format!(
                "the memory held by all pooled backends at the same time grew {:.1} MiB after the warm-up (limit {:.0} MiB); see pg-backends.csv",
                verdict.memory.total_growth_kib as f64 / 1024.0,
                verdict.memory.total_limit_kib as f64 / 1024.0
            ),
            verdict.memory.judged.iter().take(10).map(series_row).collect(),
        );
    }

    let connections = shared
        .resources
        .connections
        .lock()
        .expect("connections")
        .clone();
    if let Some(peak) = connections.iter().max_by_key(|sample| sample.total) {
        verdict.connection_peak_total = peak.total;
        verdict.connection_peak_queues = peak.queues;
    }
    verdict.idle_check_peak = connections
        .iter()
        .map(|sample| sample.idle_check)
        .max()
        .unwrap_or(0);
    let mut peaks: BTreeMap<String, FleetConnections> = BTreeMap::new();
    for sample in &connections {
        for fleet in &sample.fleets {
            let entry = peaks
                .entry(fleet.fleet.clone())
                .or_insert_with(|| fleet.clone());
            if fleet.backends > entry.backends {
                *entry = fleet.clone();
            }
        }
    }
    verdict.fleet_peaks = peaks.into_values().collect();
    let lasting_ms = checks.connections_overrun_max.as_millis() as i64;
    verdict.connections = judge_connections(&connections, &spans, grace_ms, lasting_ms);
    for overrun in &verdict.connections.overruns {
        shared.violation_at(
            "connection_budget_exceeded",
            overrun.first_at_ms,
            format!(
                "fleet {} held more backends than its pools and listeners allow in consecutive samples",
                overrun.fleet
            ),
            overrun
                .samples
                .iter()
                .take(10)
                .map(|(at, backends, allowed)| {
                    format!("{{\"fleet\":\"{}\",\"at_s\":{at:.1},\"backends\":{backends},\"allowed\":{allowed}}}", overrun.fleet)
                })
                .collect(),
        );
    }

    let prepared = shared.resources.prepared.lock().expect("prepared").clone();
    verdict.prepared_samples = prepared.len();
    verdict.prepared_max = prepared
        .iter()
        .max_by_key(|sample| sample.statements)
        .cloned();
    verdict.prepared_source = shared
        .resources
        .prepared_source
        .lock()
        .expect("prepared source")
        .clone();
    let over: Vec<&PreparedSample> = prepared
        .iter()
        .filter(|sample| sample.statements > checks.prepared_statements_max)
        .collect();
    if let Some(first) = over.first() {
        shared.violation_at(
            "prepared_statements_unbounded",
            first.at_ms,
            format!(
                "{} sample(s) found more than {} named prepared statements on a runtime connection, at most {}",
                over.len(),
                checks.prepared_statements_max,
                over.iter().map(|sample| sample.statements).max().unwrap_or(0)
            ),
            over.iter()
                .take(10)
                .map(|sample| serde_json::to_string(sample).unwrap_or_default())
                .collect(),
        );
    }

    let idle_window = *shared.resources.idle_window.lock().expect("idle window");
    verdict.idle = match idle_window {
        Some((from, to)) => judge_idle(
            &shared.resources.idle.lock().expect("idle samples"),
            from + checks.idle_warmup.as_millis() as i64,
            to,
            IDLE_MIN_MS,
        ),
        None => IdleJudgement {
            not_evaluated: Some(
                "no idle phase (AWA_SOAK_IDLE_SECONDS=0, or the run did not quiesce)".into(),
            ),
            ..Default::default()
        },
    };
    if verdict.idle.not_evaluated.is_none() {
        let at_ms = idle_window.map_or(0, |(from, _)| from);
        if verdict.idle.xacts_per_second > checks.idle_xacts_per_second_max {
            shared.violation_at(
                "idle_transactions",
                at_ms,
                format!(
                    "{:.1} transactions/s while the workload was idle (ceiling {:.1}) over {:.0} s",
                    verdict.idle.xacts_per_second,
                    checks.idle_xacts_per_second_max,
                    verdict.idle.measured_seconds
                ),
                vec![],
            );
        }
        if verdict.idle.wal_bytes_per_second > checks.idle_wal_bytes_per_second_max {
            shared.violation_at(
                "idle_wal",
                at_ms,
                format!(
                    "{:.0} WAL bytes/s while the workload was idle (ceiling {:.0}) over {:.0} s",
                    verdict.idle.wal_bytes_per_second,
                    checks.idle_wal_bytes_per_second_max,
                    verdict.idle.measured_seconds
                ),
                vec![],
            );
        }
    }
    *shared.resources.verdict.lock().expect("resource verdict") = Some(verdict);
}

fn series_row(backend: &BackendGrowth) -> String {
    serde_json::json!({
        "pid": backend.pid,
        "application": backend.application,
        "baseline_mib": backend.baseline_kib as f64 / 1024.0,
        "end_mib": backend.end_kib as f64 / 1024.0,
        "series_at_s_kib": backend.series.iter().step_by((backend.series.len() / 12).max(1)).collect::<Vec<_>>(),
    })
    .to_string()
}

pub fn backends_csv(samples: &[BackendSample]) -> String {
    let mut out =
        String::from("at_s,pid,application,backend_start,state,rss_anon_kib,runtime_leads\n");
    for sample in samples {
        let _ = writeln!(
            out,
            "{:.1},{},{:?},{:?},{},{},{}",
            sample.at_ms as f64 / 1000.0,
            sample.pid,
            sample.application,
            sample.backend_start,
            sample.state,
            sample
                .rss_anon_kib
                .map_or(String::new(), |kib| kib.to_string()),
            u8::from(sample.runtime_leads)
        );
    }
    out
}

pub fn render(out: &mut String, verdict: Option<&ResourceVerdict>, shared: &Shared) {
    let checks = &shared.config.checks;
    let _ = writeln!(out, "## Postgres resources");
    let Some(verdict) = verdict else {
        let _ = writeln!(out, "- not sampled\n");
        return;
    };
    match &verdict.memory.not_evaluated {
        Some(reason) => {
            let _ = writeln!(
                out,
                "- private memory per pooled backend: not evaluated: {reason}"
            );
        }
        None => {
            let pooled: Vec<&BackendGrowth> = verdict
                .memory
                .judged
                .iter()
                .filter(|backend| !backend.idle_check)
                .collect();
            let _ = writeln!(
                out,
                "- private memory per pooled backend (RssAnon, {}): {} backends judged after a {} s warm-up over at least {} s; largest growth {:.1} MiB (limit {:.0} plus {} an hour, plus {} once its runtime led maintenance), all held at the same time {:.1} MiB (limit {:.0}) ([pg-backends.csv](pg-backends.csv))",
                verdict.memory_source.as_deref().unwrap_or("?"),
                pooled.len(),
                checks.pg_memory_warmup.as_secs(),
                checks.pg_memory_min_window.as_secs(),
                pooled.first().map_or(0.0, |backend| backend.growth_kib as f64 / 1024.0),
                checks.pg_memory_backend_growth_mib,
                BACKEND_GROWTH_PER_HOUR_KIB / 1024,
                LEADER_CACHE_KIB / 1024,
                verdict.memory.total_growth_kib as f64 / 1024.0,
                verdict.memory.total_limit_kib as f64 / 1024.0,
            );
            for backend in pooled.iter().take(5) {
                let _ = writeln!(
                    out,
                    "    - {} pid {}: {:.1} to {:.1} MiB over {:.0} s",
                    backend.application,
                    backend.pid,
                    backend.baseline_kib as f64 / 1024.0,
                    backend.end_kib as f64 / 1024.0,
                    backend.span_seconds
                );
            }
            match verdict
                .memory
                .judged
                .iter()
                .find(|backend| backend.idle_check)
            {
                Some(backend) => {
                    let _ = writeln!(
                        out,
                        "- maintenance idle-check connection ({IDLE_CHECK_APPLICATION}): {:.1} to {:.1} MiB over {:.0} s",
                        backend.baseline_kib as f64 / 1024.0,
                        backend.end_kib as f64 / 1024.0,
                        backend.span_seconds
                    );
                }
                None => {
                    let _ = writeln!(
                        out,
                        "- maintenance idle-check connection ({IDLE_CHECK_APPLICATION}): none seen for the whole window (peak {} at once)",
                        verdict.idle_check_peak
                    );
                }
            }
        }
    }
    let _ = writeln!(
        out,
        "- backends: peak {} on the soak database with {} queues registered; budget {} usable by personas, {} extra per runtime allowed",
        verdict.connection_peak_total,
        verdict.connection_peak_queues,
        shared.budget.usable(),
        checks.connections_extra_per_runtime
    );
    let _ = writeln!(
        out,
        "- backends per fleet: judged in {} of {} pairs of consecutive samples; the others fell within {} s of a disruption, where only a fleet over its budget for {} s fails",
        verdict.connections.judged,
        verdict.connections.pairs,
        checks.pin_release.as_secs(),
        checks.connections_overrun_max.as_secs()
    );
    for fleet in &verdict.fleet_peaks {
        let _ = writeln!(
            out,
            "    - {}: peak {} backends with {} runtime(s), allowed {}",
            fleet.fleet, fleet.backends, fleet.runtimes, fleet.allowed
        );
    }
    let _ = match &verdict.prepared_max {
        Some(max) => writeln!(
            out,
            "- named prepared statements per runtime connection: at most {} ({} with generic plans) on {}, over {} samples (limit {}); {}",
            max.statements,
            max.generic_plans,
            max.runtime,
            verdict.prepared_samples,
            checks.prepared_statements_max,
            verdict.prepared_source.as_deref().unwrap_or("")
        ),
        None => writeln!(out, "- named prepared statements per runtime connection: not measured (no runtime connection could be sampled)"),
    };
    let _ = match &verdict.idle.not_evaluated {
        Some(reason) => writeln!(out, "- idle rates: not evaluated: {reason}"),
        None => writeln!(
            out,
            "- idle rates over {:.0} s ({:.0} s left out while autovacuum ran): {:.1} transactions/s (ceiling {:.0}), {:.0} WAL bytes/s (ceiling {:.0})",
            verdict.idle.measured_seconds,
            verdict.idle.excluded_seconds,
            verdict.idle.xacts_per_second,
            checks.idle_xacts_per_second_max,
            verdict.idle.wal_bytes_per_second,
            checks.idle_wal_bytes_per_second_max
        ),
    };
    let _ = writeln!(out);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_host_of_a_url_keeps_an_ipv6_address() {
        for (url, host) in [
            ("postgres://u:p@[::1]/awa_soak_test", "[::1]"),
            ("postgres://u:p@[::1]:5433/awa_soak_test", "[::1]"),
            ("postgres://u:p@localhost:5432/awa_soak_test", "localhost"),
            ("postgres://localhost/awa_soak_test", "localhost"),
        ] {
            assert_eq!(host_of(url).as_deref(), Some(host), "{url}");
        }
    }

    fn backend(at_s: i64, pid: i32, application: &str, mib: f64) -> BackendSample {
        BackendSample {
            at_ms: at_s * 1000,
            pid,
            application: application.into(),
            backend_start: format!("start-{pid}"),
            state: "idle".into(),
            rss_anon_kib: Some((mib * 1024.0) as i64),
            runtime_leads: false,
        }
    }

    fn pooled(application: &str) -> bool {
        runtime_host_of(
            application,
            &[
                "tom".to_string(),
                "sam-stripe".to_string(),
                "sam".to_string(),
            ],
        )
        .is_some()
    }

    /// The #787 shape: pooled backends climbing from 17 MB towards 55 MB over 25 idle minutes.
    fn climbing(
        pid: i32,
        application: &str,
        from_mib: f64,
        per_minute_mib: f64,
    ) -> Vec<BackendSample> {
        (0..=25)
            .map(|minute| {
                backend(
                    minute * 60,
                    pid,
                    application,
                    from_mib + per_minute_mib * minute as f64,
                )
            })
            .collect()
    }

    #[test]
    fn runtime_hosts_are_recognised_by_fleet_and_replica() {
        let fleets = ["sam".to_string(), "sam-stripe".to_string()];
        assert_eq!(runtime_host_of("soak_sam_0", &fleets), Some("sam"));
        assert_eq!(
            runtime_host_of("soak_sam-stripe_1", &fleets),
            Some("sam-stripe")
        );
        assert_eq!(runtime_host_of("soak_sam_producer", &fleets), None);
        assert_eq!(runtime_host_of("soak_oracle", &fleets), None);
    }

    #[test]
    fn backend_memory_growth_after_warm_up_fails() {
        let mut samples = climbing(101, "soak_tom_0", 17.0, 1.5);
        samples.extend(climbing(102, "soak_tom_1", 17.0, 0.1));
        samples.extend(climbing(103, "soak_oracle", 17.0, 5.0));
        samples.extend(climbing(104, IDLE_CHECK_APPLICATION, 12.0, 0.0));
        let judgement =
            judge_backend_memory(&samples, pooled, 0, 300_000, 600_000, 24 * 1024, 64 * 1024);
        assert!(judgement.not_evaluated.is_none());
        assert_eq!(
            judgement.judged.len(),
            3,
            "the oracle's own backend is not judged"
        );
        assert_eq!(judgement.over_backend_limit.len(), 1);
        assert_eq!(judgement.over_backend_limit[0].pid, 101);
        assert!(judgement.judged.iter().any(|backend| backend.idle_check));
        assert!(!judgement.over_total_limit);
    }

    #[test]
    fn a_first_round_of_dead_letters_may_fill_the_caches_once() {
        let round = |pid, application: &str, after_mib| -> Vec<BackendSample> {
            (0..=25)
                .map(|minute| {
                    let mib = if minute < 15 { 12.0 } else { after_mib };
                    backend(minute * 60, pid, application, mib)
                })
                .collect()
        };
        let mut samples = round(401, "soak_dead-letters_0", 39.0);
        samples.extend(round(402, "soak_dead-letters_1", 52.0));
        samples.extend(round(403, "soak_tom_0", 39.0));
        let judgement = judge_backend_memory(
            &samples,
            |_| true,
            0,
            300_000,
            600_000,
            24 * 1024,
            64 * 1024,
        );
        let mut over: Vec<i32> = judgement
            .over_backend_limit
            .iter()
            .map(|backend| backend.pid)
            .collect();
        over.sort_unstable();
        assert_eq!(over, [402, 403]);
    }

    #[test]
    fn backend_memory_that_levels_off_passes() {
        let mut samples: Vec<BackendSample> = (0..=25)
            .map(|minute| {
                let mib = if minute < 10 {
                    17.0 + 1.8 * minute as f64
                } else {
                    35.0 + (minute % 2) as f64 * 0.4
                };
                backend(minute * 60, 201, "soak_tom_0", mib)
            })
            .collect();
        samples.extend(climbing(202, "soak_sam-stripe_0", 20.0, 0.05));
        let judgement =
            judge_backend_memory(&samples, pooled, 0, 900_000, 600_000, 24 * 1024, 64 * 1024);
        assert!(judgement.over_backend_limit.is_empty(), "{judgement:?}");
        assert!(!judgement.over_total_limit);
        assert_eq!(judgement.judged.len(), 2);
    }

    #[test]
    fn many_small_climbs_fail_the_total() {
        let samples: Vec<BackendSample> = (0..12)
            .flat_map(|index| climbing(300 + index, &format!("soak_tom_{index}"), 17.0, 0.6))
            .collect();
        let judgement =
            judge_backend_memory(&samples, pooled, 0, 300_000, 600_000, 24 * 1024, 64 * 1024);
        assert!(judgement.over_backend_limit.is_empty());
        assert!(judgement.over_total_limit, "{}", judgement.total_growth_kib);
    }

    #[test]
    fn replaced_backends_do_not_add_up_in_the_total() {
        // Twelve hours in which each hour's backends grow 20 MiB, then close.
        let samples: Vec<BackendSample> = (0..12)
            .flat_map(|hour| {
                (0..10).flat_map(move |index| {
                    (0..60).map(move |minute| {
                        backend(
                            (hour * 60 + minute) * 60,
                            500 + (hour * 10 + index) as i32,
                            &format!("soak_tom_{index}"),
                            17.0 + minute as f64 / 3.0,
                        )
                    })
                })
            })
            .collect();
        let judgement =
            judge_backend_memory(&samples, pooled, 0, 300_000, 600_000, 24 * 1024, 64 * 1024);
        assert_eq!(judgement.judged.len(), 120);
        assert!(
            !judgement.over_total_limit,
            "{}",
            judgement.total_growth_kib
        );
    }

    #[test]
    fn a_backend_limit_rises_with_the_time_it_was_watched() {
        let steady = |hours: i64, growth_mib: f64| -> Vec<BackendSample> {
            (0..=hours * 60)
                .map(|minute| {
                    let share = minute as f64 / (hours * 60) as f64;
                    backend(minute * 60, 601, "soak_tom_0", 17.0 + growth_mib * share)
                })
                .collect()
        };
        let over = |samples: &[BackendSample]| {
            !judge_backend_memory(samples, pooled, 0, 300_000, 600_000, 24 * 1024, 64 * 1024)
                .over_backend_limit
                .is_empty()
        };
        assert!(!over(&steady(12, 28.0)));
        assert!(over(&steady(1, 35.0)));
        assert!(over(&steady(12, 40.0)));
    }

    #[test]
    fn a_backend_grows_once_when_its_runtime_takes_over_maintenance() {
        // Flat, 26 MiB more within two minutes of leadership at 15 minutes, then `after`
        // MiB a minute.
        let samples = |leads: bool, after: f64| -> Vec<BackendSample> {
            (0..=60)
                .map(|minute| {
                    let jump = 13.0 * (minute - 15).clamp(0, 2) as f64;
                    let later = after * (minute - 17).max(0) as f64;
                    let mut sample = backend(minute * 60, 701, "soak_tom_0", 13.0 + jump + later);
                    sample.runtime_leads = leads && (15..18).contains(&minute);
                    sample
                })
                .collect()
        };
        let over = |samples: &[BackendSample]| {
            !judge_backend_memory(samples, pooled, 0, 300_000, 600_000, 24 * 1024, 64 * 1024)
                .over_backend_limit
                .is_empty()
        };
        assert!(!over(&samples(true, 0.0)));
        assert!(
            over(&samples(false, 0.0)),
            "no leadership explains the jump"
        );
        assert!(over(&samples(true, 1.0)), "it kept growing");
    }

    #[test]
    fn a_backend_of_a_restarted_runtime_gets_its_own_warm_up() {
        // Opened at 10 minutes, filling its caches for five minutes, then flat.
        let samples: Vec<BackendSample> = (10..=30)
            .map(|minute| {
                let mib = 4.0 + 18.0 * (minute - 10).min(5) as f64;
                backend(minute * 60, 401, "soak_tom_0", mib)
            })
            .collect();
        let judgement =
            judge_backend_memory(&samples, pooled, 0, 300_000, 600_000, 24 * 1024, 64 * 1024);
        assert!(judgement.over_backend_limit.is_empty(), "{judgement:?}");
        assert_eq!(judgement.judged.len(), 1);
        assert_eq!(judgement.judged[0].baseline_at_ms, 15 * 60_000);
    }

    #[test]
    fn short_runs_are_not_evaluated() {
        let samples = climbing(101, "soak_tom_0", 17.0, 5.0);
        let judgement =
            judge_backend_memory(&samples[..12], pooled, 0, 300_000, 600_000, 1024, 1024);
        assert!(judgement.not_evaluated.is_some());
        assert!(judgement.over_backend_limit.is_empty());
    }

    fn connections(at_s: i64, backends: i64) -> ConnectionSample {
        ConnectionSample {
            at_ms: at_s * 1000,
            total: backends,
            queues: 10,
            idle_check: 0,
            fleets: vec![FleetConnections {
                fleet: "tom".into(),
                backends,
                allowed: 24,
                runtimes: 2,
            }],
        }
    }

    #[test]
    fn connection_overruns_need_two_samples_outside_disruptions() {
        let log = super::super::intent::IntentLog::default();
        log.window(None, Intent::Disruption, "kill", 40_000, 45_000);
        let spans = log.spans();
        let blip = [connections(0, 20), connections(15, 30), connections(30, 20)];
        assert!(judge_connections(&blip, &spans, 0, 120_000)
            .overruns
            .is_empty());
        let restart = [connections(30, 30), connections(45, 30)];
        let excused = judge_connections(&restart, &spans, 0, 120_000);
        assert!(excused.overruns.is_empty());
        assert_eq!((excused.judged, excused.pairs), (0, 1));
        let held = [
            connections(60, 20),
            connections(75, 30),
            connections(90, 31),
        ];
        let judgement = judge_connections(&held, &spans, 0, 120_000);
        assert_eq!((judgement.judged, judgement.pairs), (2, 2));
        let overruns = judgement.overruns;
        assert_eq!(overruns.len(), 1);
        assert_eq!(overruns[0].first_at_ms, 75_000);
    }

    #[test]
    fn a_lasting_connection_overrun_fails_inside_a_disruption() {
        let series = |from_s: i64, to_s: i64, over: &dyn Fn(i64) -> bool| -> Vec<_> {
            (from_s..=to_s)
                .step_by(20)
                .map(|at_s| connections(at_s, if over(at_s) { 30 } else { 20 }))
                .collect()
        };
        let judge = |samples: &[ConnectionSample], spans: &[IntentSpan]| {
            judge_connections(samples, spans, 60_000, 120_000)
        };
        let log = super::super::intent::IntentLog::default();
        log.window(None, Intent::Disruption, "kill", 0, 1_000_000);
        let spans = log.spans();

        let lingering = series(0, 400, &|at_s| (100..=200).contains(&at_s));
        assert!(judge(&lingering, &spans).overruns.is_empty());
        let interrupted = series(0, 400, &|at_s| at_s != 200);
        let broken = judge(&interrupted[5..16], &spans);
        assert!(broken.overruns.is_empty(), "{broken:?}");
        let leaked = judge(&series(0, 400, &|at_s| at_s >= 100), &spans);
        assert_eq!(leaked.judged, 0);
        assert_eq!(leaked.overruns.len(), 1);
        assert_eq!(leaked.overruns[0].first_at_ms, 100_000);
        assert_eq!(leaked.overruns[0].samples.len(), 16);
        let sparse = [connections(100, 30), connections(400, 30)];
        assert!(judge(&sparse, &spans).overruns.is_empty());

        log.window(
            None,
            Intent::HoldsLocks,
            "completion stall",
            140_000,
            240_000,
        );
        let spans = log.spans();
        let waiting = series(0, 400, &|at_s| (100..=300).contains(&at_s));
        assert!(judge(&waiting, &spans).overruns.is_empty());
        let after = judge(&series(0, 500, &|at_s| at_s >= 100), &spans);
        assert_eq!(after.overruns[0].first_at_ms, 320_000);
    }

    fn idle(at_s: i64, xacts: i64, wal: i64, autovacuum: i64) -> IdleSample {
        IdleSample {
            at_ms: at_s * 1000,
            xacts,
            own_xacts: 3,
            wal_bytes: wal,
            autovacuum_workers: autovacuum,
        }
    }

    #[test]
    fn idle_rates_leave_out_autovacuum_and_the_sampler() {
        let samples = [
            idle(0, 0, 0, 0),
            idle(15, 303, 15_000, 0),
            idle(30, 606, 30_000, 1),
            idle(45, 909, 9_000_000, 1),
            idle(60, 1212, 9_015_000, 0),
            idle(75, 1515, 9_030_000, 0),
        ];
        let judgement = judge_idle(&samples, 0, 75_000, 30_000);
        assert!(judgement.not_evaluated.is_none());
        assert_eq!(judgement.measured_seconds, 30.0);
        assert_eq!(judgement.excluded_seconds, 45.0);
        assert!((judgement.xacts_per_second - 20.0).abs() < 1e-9);
        assert!((judgement.wal_bytes_per_second - 1000.0).abs() < 1e-9);
        let short = judge_idle(&samples, 0, 20_000, 30_000);
        assert!(short.not_evaluated.is_some());
    }

    #[test]
    fn rss_lines_parse() {
        let parsed = parse_rss_lines("12 RssAnon:\t  4096 kB\n13 RssAnon: 10 kB\ngarbage\n");
        assert_eq!(parsed.get(&12), Some(&4096));
        assert_eq!(parsed.get(&13), Some(&10));
        assert_eq!(
            host_of("postgres://u:p@localhost:5432/db").as_deref(),
            Some("localhost")
        );
    }
}
