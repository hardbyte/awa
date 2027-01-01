//! Run configuration, read from the environment.

use super::personas::chaos::POOL_HOLD;
use crate::ci_timing::{scaled_staleness, scaled_timeout};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

/// The harness's fast heartbeat cadence, so that rescues happen many times in a short run.
pub const DEFAULT_HEARTBEAT_SECONDS: u64 = 2;
pub const DEFAULT_STALENESS_SECONDS: u64 = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Persona {
    Mia,
    Tom,
    Priya,
    Sam,
    Alex,
    Chaos,
    /// Admin UI users, through the real HTTP server.
    Watchers,
    Support,
    UiOps,
    Impatient,
    /// A separate Python process: producers, async workers and the migrate path.
    Python,
    /// Handlers that batch-insert unique child jobs into their own queue.
    Fanout,
    /// An operator changing `enqueue_shards` on hot queues under live load, with the
    /// actors running as different non-superuser roles.
    ShardOps,
    /// A separate process that claims as much as it can and is SIGKILLed again and again.
    ClaimAbandon,
    /// Producers that enqueue inside their own REPEATABLE READ and SERIALIZABLE transactions.
    Txn,
    /// A runtime with few connections, all of them taken away now and then.
    SmallPool,
    /// An outage that dead-letters a whole batch of jobs, which an operator then retries or
    /// purges in one bulk operation.
    DeadLetters,
}

impl Persona {
    pub const ALL: [Persona; 17] = [
        Persona::Mia,
        Persona::Tom,
        Persona::Priya,
        Persona::Sam,
        Persona::Alex,
        Persona::Chaos,
        Persona::Watchers,
        Persona::Support,
        Persona::UiOps,
        Persona::Impatient,
        Persona::Python,
        Persona::Fanout,
        Persona::ShardOps,
        Persona::ClaimAbandon,
        Persona::Txn,
        Persona::SmallPool,
        Persona::DeadLetters,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Persona::Mia => "mia",
            Persona::Tom => "tom",
            Persona::Priya => "priya",
            Persona::Sam => "sam",
            Persona::Alex => "alex",
            Persona::Chaos => "chaos",
            Persona::Watchers => "watchers",
            Persona::Support => "support",
            Persona::UiOps => "uiops",
            Persona::Impatient => "impatient",
            Persona::Python => "python",
            Persona::Fanout => "fanout",
            Persona::ShardOps => "shardops",
            Persona::ClaimAbandon => "abandon",
            Persona::Txn => "txn",
            Persona::SmallPool => "smallpool",
            Persona::DeadLetters => "deadletters",
        }
    }

    pub fn index(self) -> u8 {
        self as u8
    }

    pub fn from_index(index: u8) -> Persona {
        Persona::ALL[(index as usize).min(Persona::ALL.len() - 1)]
    }
}

impl FromStr for Persona {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Persona::ALL
            .into_iter()
            .find(|persona| persona.name() == value.trim().to_ascii_lowercase())
            .ok_or_else(|| {
                format!("unknown persona {value:?}; expected one of mia,tom,priya,sam,alex,chaos,watchers,support,uiops,impatient,python,fanout,shardops,abandon,txn,smallpool,deadletters")
            })
    }
}

#[derive(Debug, Clone)]
pub struct SoakConfig {
    /// URL of the disposable soak database. Its database name must start with `awa_soak`.
    pub database_url: String,
    pub personas: Vec<Persona>,
    /// Length of the load phase.
    pub load: Duration,
    /// How long the oracle waits for the system to quiesce after load stops.
    pub drain_grace: Duration,
    pub seed: u64,
    /// Multiplies each persona's rates and queue counts.
    pub scale: f64,
    pub report_dir: PathBuf,
    /// Postgres server log file readable from this host.
    pub pg_log_file: Option<PathBuf>,
    /// Docker container running the server, used to read its log.
    pub pg_container: Option<String>,
    /// Log file path inside `pg_container`; when absent `docker logs` is used.
    pub pg_container_log: Option<String>,
    /// Seconds a scheduled job may be overdue before the promotion check fails.
    pub promotion_overdue: Duration,
    /// Seconds a queue may hold available jobs with idle workers before the stall check fails.
    pub stall_window: Duration,
    /// The `awa` binary that serves the admin UI; located next to the test binary when unset.
    pub awa_bin: Option<PathBuf>,
    /// Python interpreter of a virtualenv with the `awa` extension installed.
    pub python_bin: Option<PathBuf>,
    /// Server-side statement timeout of the admin server, and the matching client timeout.
    pub ui_statement_timeout: Duration,
    pub ui_client_timeout: Duration,
    /// Connections of the admin server's pool, and seconds between the operator's admin reads.
    pub ui_pool_max: u32,
    pub admin_read_every: Duration,
    /// The load phase stops early when the report directory's filesystem has less free space.
    pub min_free_disk_gb: i64,
    /// Extra tolerance added to the stall and promotion thresholds while chaos is active.
    pub chaos_slack: Duration,
    /// Aims the pool exhaustion step at the maintenance leader and runs it more often.
    pub chaos_pool_leader: bool,
    /// Multiplies the shard-ops persona's rates independently of `scale`, which is
    /// usually lowered to keep the other personas light.
    pub shardops_scale: f64,
    /// Whether the application roles may create objects in the schema. Without it the
    /// operator provisions every lane before the shard count is raised, as the
    /// restricted-runtime procedure in `docs/security/database-roles.md` requires.
    pub shardops_schema_create: bool,
    /// The `awa` binary of an earlier release that creates the schema, which this build then
    /// migrates. Unset, this build creates it.
    pub upgrade_from: Option<PathBuf>,
    /// How far into the load the rings of that upgraded database move to the ledger.
    pub ring_switch_after: Option<Duration>,
    /// Whether to turn on parked slots and compact claim routing before the first
    /// runtime starts. A new database has both on and an upgraded one has both off.
    pub ring_parking: bool,
    pub claim_routes: bool,
    /// Claim-and-abandon persona: claims held by each killed process, seconds between
    /// kills, how many kills, and the bound within which the rescue backlog has to clear
    /// and the claim ring has to resume after a kill. Independent of `scale`.
    pub abandon_claims: u64,
    pub abandon_kill_every: Duration,
    pub abandon_kills: u32,
    pub abandon_bound: Duration,
    /// Pause between a kill and the replacement process.
    pub abandon_restart_delay: Duration,
    /// Overrides the heartbeat and deadline rescue intervals of every runtime, to run the
    /// soak with production's cadence instead of the harness's fast one.
    pub rescue_interval: Option<Duration>,
    /// Heartbeat interval and the heartbeat staleness after which a claim may be rescued,
    /// for every runtime. The library's own defaults are 30 s and 90 s.
    pub heartbeat_interval: Duration,
    pub heartbeat_staleness: Duration,
    /// How often the resident memory of the soak process is sampled.
    pub memory_sample_every: Duration,
    /// Load time excluded from the memory growth gate while caches and pools fill.
    pub memory_warmup: Duration,
    /// Executions after the warm-up below which the memory growth gate is not evaluated.
    pub memory_min_executions: i64,
    /// Largest accepted growth of resident memory, in MiB per 100k executions.
    pub memory_slope_limit_mib_per_100k: f64,
    /// Resident memory the `awa serve` process may reach.
    pub server_memory_limit_mib: f64,
    /// How long completions are held back halfway through the load; zero skips it.
    pub completion_stall: Duration,
    /// Largest accepted rise of resident memory, in MiB, during and after that stall.
    pub completion_stall_memory_limit_mib: f64,
    /// How long the stall may wait to connect and take its table locks before it is
    /// reported as not started.
    pub completion_stall_acquire_timeout: Duration,
    /// Dead-letter persona: jobs in each bulk retry or purge, and the time between rounds.
    /// Independent of `scale`.
    pub dead_letters: usize,
    pub dead_letters_every: Duration,
    /// Queue and claim ring rotation intervals and the prune lock timeout of every
    /// in-process runtime. Unset keeps the library defaults.
    pub queue_rotate_interval: Option<Duration>,
    pub claim_rotate_interval: Option<Duration>,
    pub prune_lock_timeout: Option<Duration>,
    /// Thresholds of the resource, maintenance-progress, admin-latency, drain and
    /// sampler checks.
    pub checks: ChecksConfig,
    /// Statement and lock timeouts of diagnostic reads that can hold a lock ring prune
    /// waits for: the txn persona's samples and the open-claims capture.
    pub diag_statement_timeout: Duration,
    pub diag_lock_timeout: Duration,
    /// Transactional producers: how many run concurrently, the share of their
    /// transactions that are SERIALIZABLE rather than REPEATABLE READ, and the longest
    /// pause between a transaction's first read and its enqueue.
    pub txn_producers: u64,
    pub txn_serializable_percent: u64,
    pub txn_hold: Duration,
}

/// Admin reads with a p99 budget, in the order the report lists them.
pub const ADMIN_READS: [&str; 4] = ["get_job", "find_jobs", "queue_overview", "counts"];

#[derive(Debug, Clone)]
pub struct ChecksConfig {
    /// How often the Postgres resource sampler runs.
    pub resource_sample_every: Duration,
    /// Run time before the per-backend memory baseline is taken, and the shortest span a
    /// backend must be observed over after it to be judged.
    pub pg_memory_warmup: Duration,
    pub pg_memory_min_window: Duration,
    /// Largest accepted growth of one pooled backend's private memory (RssAnon), and of all
    /// judged pooled backends together, after the warm-up.
    pub pg_memory_backend_growth_mib: f64,
    pub pg_memory_total_growth_mib: f64,
    /// Backends a runtime may hold beyond its pool size. Its `LISTEN` connections and the
    /// leader's lock come out of the pool, and the leader's detached idle-check connection
    /// is counted apart under its own `application_name`. The fleet that leads maintenance
    /// may also hold the connections of a gated prune, whatever this is set to.
    pub connections_extra_per_runtime: u32,
    /// How long a fleet may stay over its connection budget while a disruption excuses it.
    pub connections_overrun_max: Duration,
    /// Largest accepted number of named prepared statements on one runtime connection.
    pub prepared_statements_max: i64,
    /// Idle phase after the run quiesced: its length, the part left out while the rings
    /// empty, and the ceilings while it lasts.
    pub idle: Duration,
    pub idle_warmup: Duration,
    pub idle_xacts_per_second_max: f64,
    pub idle_wal_bytes_per_second_max: f64,
    /// A ring whose generation stands still this long while rotation is skipped busy.
    pub ring_stall: Duration,
    /// Prune `blocked` rising this many times with no `pruned` over the window.
    pub prune_blocked_window: Duration,
    pub prune_blocked_min: u64,
    /// Oldest accepted age of a ready row pinning the queue ring with no declared intent
    /// and no claim progress on its queue.
    pub pinned_age_max: Duration,
    /// Time allowed after a declared state ends, or an operator operation returns, for a
    /// pin to clear and a ring to move again.
    pub pin_release: Duration,
    /// How long the operator holds a queue before every third batch operation, so its
    /// lane is old enough to pin the queue ring when the operation runs.
    pub pin_hold: Duration,
    /// p99 budgets in milliseconds for the admin reads, through the library and over HTTP.
    pub admin_budgets_ms: BTreeMap<String, i64>,
    pub admin_http_budgets_ms: BTreeMap<String, i64>,
    pub admin_warmup: Duration,
    pub admin_min_samples: usize,
    /// Jobs whose insert began this long after a drain started count as enqueued after it.
    pub drain_margin: Duration,
    /// Session timeouts of the oracle and sampler pools, and the statement timeout of the
    /// final reconciliation.
    pub sampler_statement_timeout: Duration,
    pub sampler_lock_timeout: Duration,
    pub final_statement_timeout: Duration,
}

fn budgets(name: &str, defaults: [i64; 4]) -> Result<BTreeMap<String, i64>, String> {
    let mut budgets: BTreeMap<String, i64> = ADMIN_READS
        .iter()
        .zip(defaults)
        .map(|(read, budget)| (read.to_string(), budget))
        .collect();
    if let Some(list) = env_string(name) {
        for entry in list.split(',').filter(|entry| !entry.trim().is_empty()) {
            let (read, value) = entry
                .split_once('=')
                .ok_or_else(|| format!("{name}: expected read=ms, got {entry:?}"))?;
            let read = read.trim();
            if !ADMIN_READS.contains(&read) {
                return Err(format!(
                    "{name}: unknown read {read:?}; expected one of {ADMIN_READS:?}"
                ));
            }
            let value = value
                .trim()
                .parse()
                .map_err(|_| format!("{name}: {read} must be milliseconds, got {value:?}"))?;
            budgets.insert(read.to_string(), value);
        }
    }
    Ok(budgets)
}

fn seconds(name: &str, default: u64) -> Duration {
    Duration::from_secs(env_parse(name).unwrap_or(default))
}

fn millis(name: &str, default: u64) -> Duration {
    Duration::from_millis(env_parse(name).unwrap_or(default))
}

impl ChecksConfig {
    pub fn from_env() -> Result<Self, String> {
        Ok(Self {
            resource_sample_every: seconds("AWA_SOAK_RESOURCE_SAMPLE_SECONDS", 15),
            pg_memory_warmup: seconds("AWA_SOAK_PG_MEMORY_WARMUP_SECONDS", 300),
            pg_memory_min_window: seconds("AWA_SOAK_PG_MEMORY_MIN_WINDOW_SECONDS", 600),
            pg_memory_backend_growth_mib: env_parse("AWA_SOAK_PG_MEMORY_GROWTH_MIB")
                .unwrap_or(24.0),
            pg_memory_total_growth_mib: env_parse("AWA_SOAK_PG_MEMORY_TOTAL_GROWTH_MIB")
                .unwrap_or(160.0),
            connections_extra_per_runtime: env_parse("AWA_SOAK_CONNECTIONS_EXTRA_PER_RUNTIME")
                .unwrap_or(0),
            connections_overrun_max: scaled_timeout(seconds(
                "AWA_SOAK_CONNECTIONS_OVERRUN_SECONDS",
                120,
            )),
            prepared_statements_max: env_parse("AWA_SOAK_PREPARED_STATEMENTS_MAX").unwrap_or(110),
            idle: seconds("AWA_SOAK_IDLE_SECONDS", 90),
            idle_warmup: seconds("AWA_SOAK_IDLE_WARMUP_SECONDS", 30),
            idle_xacts_per_second_max: env_parse("AWA_SOAK_IDLE_XACTS_PER_SECOND").unwrap_or(400.0),
            idle_wal_bytes_per_second_max: env_parse("AWA_SOAK_IDLE_WAL_BYTES_PER_SECOND")
                .unwrap_or(65_536.0),
            ring_stall: scaled_timeout(seconds("AWA_SOAK_RING_STALL_SECONDS", 180)),
            prune_blocked_window: scaled_timeout(seconds("AWA_SOAK_PRUNE_BLOCKED_SECONDS", 120)),
            prune_blocked_min: env_parse("AWA_SOAK_PRUNE_BLOCKED_MIN").unwrap_or(10),
            pinned_age_max: scaled_timeout(seconds("AWA_SOAK_PINNED_AGE_SECONDS", 120)),
            pin_release: scaled_timeout(seconds("AWA_SOAK_PIN_RELEASE_SECONDS", 60)),
            pin_hold: seconds("AWA_SOAK_PIN_HOLD_SECONDS", 50),
            admin_budgets_ms: budgets("AWA_SOAK_ADMIN_P99_MS", [2_000, 5_000, 5_000, 5_000])?,
            admin_http_budgets_ms: budgets(
                "AWA_SOAK_ADMIN_HTTP_P99_MS",
                [5_000, 15_000, 15_000, 15_000],
            )?,
            admin_warmup: seconds("AWA_SOAK_ADMIN_WARMUP_SECONDS", 60),
            admin_min_samples: env_parse("AWA_SOAK_ADMIN_MIN_SAMPLES").unwrap_or(20),
            drain_margin: millis("AWA_SOAK_DRAIN_MARGIN_MS", 250),
            sampler_statement_timeout: millis("AWA_SOAK_SAMPLER_STATEMENT_TIMEOUT_MS", 10_000),
            sampler_lock_timeout: millis("AWA_SOAK_SAMPLER_LOCK_TIMEOUT_MS", 1_000),
            final_statement_timeout: seconds("AWA_SOAK_FINAL_STATEMENT_TIMEOUT_SECONDS", 300),
        })
    }

    pub fn sampler_timeouts(&self) -> super::db::SamplerTimeouts {
        super::db::SamplerTimeouts {
            statement: self.sampler_statement_timeout,
            lock: self.sampler_lock_timeout,
        }
    }

    pub fn final_timeouts(&self) -> super::db::SamplerTimeouts {
        super::db::SamplerTimeouts {
            statement: self.final_statement_timeout,
            lock: self.sampler_lock_timeout,
        }
    }
}

fn env_string(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

fn env_parse<T: FromStr>(name: &str) -> Option<T> {
    env_string(name).and_then(|value| value.trim().parse().ok())
}

pub fn pressure_rotation_interval() -> Result<Duration, String> {
    match env_string("AWA_PRESSURE_ROTATE_MULTIPLIER")
        .as_deref()
        .map(str::trim)
    {
        None | Some("1") => Ok(Duration::from_secs(1)),
        Some("4") => Ok(Duration::from_secs(4)),
        Some(value) => Err(format!(
            "AWA_PRESSURE_ROTATE_MULTIPLIER must be 1 or 4, got {value:?}"
        )),
    }
}

/// The memory sampling interval: 5 s unless set, and never zero, which would spin the
/// sampler and grow its sample log as fast as it could append.
fn memory_sample_interval(seconds: Option<u64>) -> Result<Duration, String> {
    match seconds.unwrap_or(5) {
        0 => Err("AWA_SOAK_MEMORY_SAMPLE_SECONDS must be at least 1".to_string()),
        seconds => Ok(Duration::from_secs(seconds)),
    }
}

/// A limit that is not a finite number would never be exceeded.
fn server_memory_limit_mib(value: Option<&str>) -> Result<f64, String> {
    let Some(value) = value else { return Ok(512.0) };
    match value.trim().parse::<f64>() {
        Ok(limit) if limit.is_finite() && limit >= 0.0 => Ok(limit),
        _ => Err(format!(
            "AWA_SOAK_SERVER_MEMORY_MIB must be a number of MiB, got {value:?}"
        )),
    }
}

/// The rings of a new database start on the ledger, so only an upgraded one can switch.
fn check_ring_switch(
    upgraded: bool,
    switch_after: Option<Duration>,
    load: Duration,
) -> Result<(), String> {
    match switch_after {
        Some(_) if !upgraded => {
            Err("AWA_SOAK_RING_SWITCH_SECONDS needs AWA_SOAK_UPGRADE_FROM_BIN".to_string())
        }
        Some(after) if after >= load => {
            Err("AWA_SOAK_RING_SWITCH_SECONDS must be less than AWA_SOAK_SECONDS".to_string())
        }
        _ => Ok(()),
    }
}

/// The completion stall starts halfway through the load and ends early when the load
/// does, so a stall must be shorter than half of the load to hold for its whole length.
fn completion_stall(stall: Duration, load: Duration) -> Result<Duration, String> {
    if !stall.is_zero() && stall >= load / 2 {
        return Err(format!(
            "AWA_SOAK_COMPLETION_STALL_SECONDS={} must be shorter than half of \
             AWA_SOAK_SECONDS={}",
            stall.as_secs(),
            load.as_secs()
        ));
    }
    Ok(stall)
}

impl SoakConfig {
    /// Whether a live job's heartbeat stays fresh through everything the soak does to its
    /// runtime, so that nothing may start the job a second time. The longest silence is a
    /// pool exhaustion with a heartbeat interval before it and one after.
    pub fn live_jobs_stay_fresh(&self) -> bool {
        self.heartbeat_staleness > POOL_HOLD + 2 * self.heartbeat_interval
    }

    pub fn from_env() -> Result<Self, String> {
        let database_url = env_string("AWA_SOAK_DATABASE_URL").ok_or(
            "AWA_SOAK_DATABASE_URL is required (postgres://user:pass@host:port/awa_soak_<name>)",
        )?;
        Self::from_database_url(database_url)
    }

    #[cfg(test)]
    pub fn for_test(database_url: String) -> Self {
        let mut config = Self::from_database_url(database_url).expect("test database URL");
        config.personas.clear();
        config
    }

    fn from_database_url(database_url: String) -> Result<Self, String> {
        pressure_rotation_interval()?;
        let database_name = database_name(&database_url);
        if !database_name.starts_with("awa_soak")
            || !database_name
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        {
            return Err(format!(
                "refusing to run: the soak drops and recreates its database, so the name must \
                 match awa_soak[A-Za-z0-9_]*, got {database_name:?}"
            ));
        }

        let personas = match env_string("AWA_SOAK_PERSONAS") {
            Some(list) => list
                .split(',')
                .map(str::parse)
                .collect::<Result<Vec<Persona>, _>>()?,
            None => Persona::ALL.to_vec(),
        };
        let seed = env_parse("AWA_SOAK_SEED").unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_nanos() as u64)
                .unwrap_or(1)
        });
        let report_dir = env_string("AWA_SOAK_REPORT_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join(format!("awa-soak-{seed}")));

        let load = Duration::from_secs(env_parse("AWA_SOAK_SECONDS").unwrap_or(900));
        let memory_sample_every =
            memory_sample_interval(env_parse("AWA_SOAK_MEMORY_SAMPLE_SECONDS"))?;
        let server_memory_limit_mib =
            server_memory_limit_mib(env_string("AWA_SOAK_SERVER_MEMORY_MIB").as_deref())?;
        let completion_stall = completion_stall(
            Duration::from_secs(env_parse("AWA_SOAK_COMPLETION_STALL_SECONDS").unwrap_or(0)),
            load,
        )?;

        let upgrade_from = env_string("AWA_SOAK_UPGRADE_FROM_BIN").map(PathBuf::from);
        let ring_switch_after = env_parse("AWA_SOAK_RING_SWITCH_SECONDS").map(Duration::from_secs);
        check_ring_switch(upgrade_from.is_some(), ring_switch_after, load)?;
        let on_unless_upgraded =
            |name: &str| env_parse::<u8>(name).map_or(upgrade_from.is_none(), |value| value != 0);
        let ring_parking = on_unless_upgraded("AWA_SOAK_RING_PARKING");
        let claim_routes = on_unless_upgraded("AWA_SOAK_CLAIM_ROUTES");

        let staleness_seconds =
            env_parse("AWA_SOAK_STALENESS_SECONDS").unwrap_or(DEFAULT_STALENESS_SECONDS);

        Ok(Self {
            database_url,
            personas,
            load,
            // Claims of a process killed as the load ends are rescued only once they are stale.
            drain_grace: scaled_timeout(Duration::from_secs(
                env_parse("AWA_SOAK_DRAIN_GRACE_SECONDS").unwrap_or(120 + staleness_seconds),
            )),
            seed,
            scale: env_parse("AWA_SOAK_SCALE").unwrap_or(1.0),
            report_dir,
            pg_log_file: env_string("AWA_SOAK_PG_LOG").map(PathBuf::from),
            pg_container: env_string("AWA_SOAK_PG_CONTAINER"),
            pg_container_log: env_string("AWA_SOAK_PG_CONTAINER_LOG"),
            awa_bin: env_string("AWA_SOAK_AWA_BIN").map(PathBuf::from),
            python_bin: env_string("AWA_SOAK_PYTHON").map(PathBuf::from),
            ui_statement_timeout: Duration::from_secs(
                env_parse("AWA_SOAK_UI_STATEMENT_TIMEOUT_SECONDS").unwrap_or(30),
            ),
            ui_client_timeout: Duration::from_secs(
                env_parse("AWA_SOAK_UI_CLIENT_TIMEOUT_SECONDS").unwrap_or(45),
            ),
            ui_pool_max: env_parse("AWA_SOAK_UI_POOL_MAX").unwrap_or(10),
            admin_read_every: Duration::from_secs(
                env_parse("AWA_SOAK_ADMIN_READ_SECONDS").unwrap_or(2),
            ),
            min_free_disk_gb: env_parse("AWA_SOAK_MIN_FREE_DISK_GB").unwrap_or(8),
            promotion_overdue: scaled_timeout(Duration::from_secs(
                env_parse("AWA_SOAK_PROMOTION_OVERDUE_SECONDS").unwrap_or(10),
            )),
            stall_window: scaled_timeout(Duration::from_secs(
                env_parse("AWA_SOAK_STALL_SECONDS").unwrap_or(30),
            )),
            chaos_slack: scaled_timeout(Duration::from_secs(
                env_parse("AWA_SOAK_CHAOS_SLACK_SECONDS").unwrap_or(45),
            )),
            chaos_pool_leader: env_parse::<u8>("AWA_SOAK_CHAOS_POOL_LEADER")
                .is_some_and(|value| value != 0),
            shardops_scale: env_parse("AWA_SOAK_SHARDOPS_SCALE").unwrap_or(1.0),
            shardops_schema_create: env_parse::<u8>("AWA_SOAK_SHARDOPS_SCHEMA_CREATE")
                .map(|value| value != 0)
                .unwrap_or(true),
            upgrade_from,
            ring_switch_after,
            ring_parking,
            claim_routes,
            abandon_claims: env_parse("AWA_SOAK_ABANDON_CLAIMS").unwrap_or(4_000),
            abandon_kill_every: Duration::from_secs(
                env_parse("AWA_SOAK_ABANDON_KILL_SECONDS").unwrap_or(180),
            ),
            abandon_kills: env_parse("AWA_SOAK_ABANDON_KILLS").unwrap_or(4),
            abandon_bound: scaled_timeout(Duration::from_secs(
                env_parse("AWA_SOAK_ABANDON_BOUND_SECONDS").unwrap_or(120),
            )),
            abandon_restart_delay: Duration::from_secs(
                env_parse("AWA_SOAK_ABANDON_RESTART_SECONDS").unwrap_or(3),
            ),
            rescue_interval: env_parse::<u64>("AWA_SOAK_RESCUE_INTERVAL_SECONDS")
                .map(Duration::from_secs),
            heartbeat_interval: Duration::from_secs(
                env_parse("AWA_SOAK_HEARTBEAT_SECONDS").unwrap_or(DEFAULT_HEARTBEAT_SECONDS),
            ),
            heartbeat_staleness: scaled_staleness(Duration::from_secs(staleness_seconds)),
            memory_sample_every,
            memory_warmup: Duration::from_secs(
                env_parse("AWA_SOAK_MEMORY_WARMUP_SECONDS").unwrap_or(120),
            ),
            memory_min_executions: env_parse("AWA_SOAK_MEMORY_MIN_EXECUTIONS").unwrap_or(20_000),
            memory_slope_limit_mib_per_100k: env_parse("AWA_SOAK_MEMORY_SLOPE_MIB_PER_100K")
                .unwrap_or(64.0),
            server_memory_limit_mib,
            completion_stall,
            completion_stall_memory_limit_mib: env_parse("AWA_SOAK_COMPLETION_STALL_MEMORY_MIB")
                .unwrap_or(128.0),
            completion_stall_acquire_timeout: scaled_timeout(Duration::from_secs(30)),
            dead_letters: env_parse("AWA_SOAK_DEAD_LETTERS").unwrap_or(10_000),
            dead_letters_every: Duration::from_secs(
                env_parse("AWA_SOAK_DEAD_LETTERS_EVERY_SECONDS").unwrap_or(300),
            ),
            queue_rotate_interval: env_parse::<u64>("AWA_SOAK_QUEUE_ROTATE_MS")
                .map(Duration::from_millis),
            claim_rotate_interval: env_parse::<u64>("AWA_SOAK_CLAIM_ROTATE_MS")
                .map(Duration::from_millis),
            prune_lock_timeout: env_parse::<u64>("AWA_SOAK_PRUNE_LOCK_TIMEOUT_MS")
                .map(Duration::from_millis),
            checks: ChecksConfig::from_env()?,
            diag_statement_timeout: Duration::from_millis(
                env_parse("AWA_SOAK_DIAG_STATEMENT_TIMEOUT_MS").unwrap_or(2_000),
            ),
            diag_lock_timeout: Duration::from_millis(
                env_parse("AWA_SOAK_DIAG_LOCK_TIMEOUT_MS").unwrap_or(100),
            ),
            txn_producers: env_parse("AWA_SOAK_TXN_PRODUCERS").unwrap_or(16),
            txn_serializable_percent: env_parse::<u64>("AWA_SOAK_TXN_SERIALIZABLE_PERCENT")
                .unwrap_or(50)
                .min(100),
            txn_hold: Duration::from_millis(env_parse("AWA_SOAK_TXN_HOLD_MS").unwrap_or(40)),
        })
    }

    pub fn has(&self, persona: Persona) -> bool {
        self.personas.contains(&persona)
    }

    /// Scales a count, never below one.
    pub fn scaled(&self, base: u64) -> u64 {
        ((base as f64 * self.scale).round() as u64).max(1)
    }

    pub fn database_name(&self) -> String {
        database_name(&self.database_url)
    }

    /// The same server, connected to the maintenance database.
    pub fn admin_url(&self) -> String {
        replace_database_name(&self.database_url, "postgres")
    }
}

pub fn database_name(url: &str) -> String {
    let without_query = url.split_once('?').map_or(url, |(prefix, _)| prefix);
    without_query
        .rsplit_once('/')
        .map(|(_, name)| name.to_string())
        .unwrap_or_default()
}

pub fn replace_database_name(url: &str, database_name: &str) -> String {
    let (without_query, query) = match url.split_once('?') {
        Some((prefix, query)) => (prefix, Some(query)),
        None => (url, None),
    };
    let base = without_query
        .rsplit_once('/')
        .map_or(without_query, |(base, _)| base);
    match query {
        Some(query) => format!("{base}/{database_name}?{query}"),
        None => format!("{base}/{database_name}"),
    }
}

/// `url` with its user and password replaced.
pub fn replace_credentials(url: &str, user: &str, password: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    let authority_end = rest.find('/').unwrap_or(rest.len());
    let host = rest[..authority_end]
        .rsplit_once('@')
        .map_or(&rest[..authority_end], |(_, host)| host);
    format!(
        "{scheme}://{user}:{password}@{host}{}",
        &rest[authority_end..]
    )
}

#[cfg(test)]
mod tests {
    use super::{
        check_ring_switch, completion_stall, memory_sample_interval, server_memory_limit_mib,
    };
    use std::time::Duration;

    #[test]
    fn memory_sample_interval_must_be_positive() {
        assert_eq!(memory_sample_interval(None), Ok(Duration::from_secs(5)));
        assert_eq!(memory_sample_interval(Some(1)), Ok(Duration::from_secs(1)));
        assert!(memory_sample_interval(Some(0))
            .expect_err("a zero interval spins the sampler")
            .contains("AWA_SOAK_MEMORY_SAMPLE_SECONDS"));
    }

    #[test]
    fn a_server_memory_limit_must_be_a_finite_number() {
        assert_eq!(server_memory_limit_mib(None), Ok(512.0));
        assert_eq!(server_memory_limit_mib(Some("10")), Ok(10.0));
        for value in ["NaN", "inf", "-1", "10MiB"] {
            assert!(server_memory_limit_mib(Some(value)).is_err(), "{value}");
        }
    }

    #[test]
    fn completion_stall_must_fit_in_the_second_half_of_the_load() {
        let load = Duration::from_secs(900);
        assert_eq!(completion_stall(Duration::ZERO, load), Ok(Duration::ZERO));
        assert_eq!(
            completion_stall(Duration::from_secs(449), load),
            Ok(Duration::from_secs(449))
        );
        assert!(completion_stall(Duration::from_secs(450), load).is_err());
    }

    #[test]
    fn a_ring_switch_needs_an_upgraded_database_and_time_left() {
        let load = Duration::from_secs(900);
        let at = |seconds| Some(Duration::from_secs(seconds));
        assert!(check_ring_switch(false, None, load).is_ok());
        assert!(check_ring_switch(true, None, load).is_ok());
        assert!(check_ring_switch(true, at(450), load).is_ok());
        assert!(check_ring_switch(true, at(900), load).is_err());
        assert!(check_ring_switch(false, at(450), load).is_err());
    }
}
