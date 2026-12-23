mod control;
use control::ControlCommands;
use std::time::Duration;

use chrono::{DateTime, Utc};
use clap::{Args, Parser, Subcommand};
use sqlx::postgres::PgPoolOptions;

mod storage_wait;

/// Per-transaction bound and total cap shared by the bulk commands.
#[derive(Args, Clone, Copy, Debug)]
struct BulkArgs {
    /// Change at most this many rows per transaction, in job ID order, until
    /// none match. Rows another transaction holds are waited for, for up to
    /// 60 seconds without progress.
    #[arg(long, default_value_t = awa_model::bulk::DEFAULT_BATCH_SIZE, value_parser = clap::value_parser!(i64).range(1..=awa_model::bulk::MAX_BATCH_SIZE))]
    batch_size: i64,
    /// Stop after changing this many rows in total.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    limit: Option<u64>,
    /// Give up after this many seconds without progress while every
    /// remaining matching row is held by another transaction.
    #[arg(long, hide = true, default_value_t = awa_model::bulk::DEFAULT_BUSY_TIMEOUT.as_secs())]
    busy_timeout_secs: u64,
}

/// Run a batched admin operation, printing each batch to stderr.
/// `on_changed` sees the row count of each batch that changed rows, as the
/// batch commits, so a run that fails later still accounts for them. When a
/// batch fails, the rows earlier batches changed and any skipped jobs are
/// printed before the error is returned.
async fn run_bulk<F, Fut>(
    bulk: &BulkArgs,
    verb: &str,
    noun: &str,
    batch: F,
    mut on_changed: impl FnMut(u64),
) -> Result<awa_model::BulkRun, awa_model::AwaError>
where
    F: FnMut(i64, awa_model::BulkCursor) -> Fut,
    Fut: std::future::Future<Output = Result<awa_model::BulkBatch, awa_model::AwaError>>,
{
    awa_model::bulk::run_batches(
        awa_model::BulkRunOptions::default()
            .batch_size(bulk.batch_size)
            .limit(bulk.limit)
            .busy_timeout(Duration::from_secs(bulk.busy_timeout_secs)),
        batch,
        |batch, run| {
            if batch.count > 0 {
                on_changed(batch.count);
            }
            if batch.count > 0 || batch.skipped > 0 {
                eprintln!(
                    "{verb} {} {noun} ({} so far){}.",
                    batch.count,
                    run.count,
                    if batch.skipped > 0 {
                        format!("; skipped {}", batch.skipped)
                    } else {
                        String::new()
                    }
                );
            }
        },
    )
    .await
    .map_err(|err| {
        print_bulk(&err.partial, verb, noun);
        eprintln!("Stopped by an error; the rows above stay changed.");
        err.error
    })
}

/// Print how many rows a bulk run changed and the jobs it skipped.
fn print_bulk(run: &awa_model::BulkRun, verb: &str, noun: &str) {
    println!("{verb} {} {noun}.", run.count);
    if run.skipped > 0 {
        let ids: Vec<String> = run.conflicts.iter().map(i64::to_string).collect();
        eprintln!(
            "Skipped {} job(s) whose unique key a live job holds{}: {}",
            run.skipped,
            if run.skipped as usize > run.conflicts.len() {
                ", including"
            } else {
                ""
            },
            ids.join(", ")
        );
    }
    if run.left_above_sequence > 0 {
        eprintln!(
            "Left {} matching job(s) with an explicit ID above the job ID sequence: the database role may not advance the sequence past them. Grant UPDATE on the sequence and rerun to include them.",
            run.left_above_sequence
        );
    }
}

/// Print a bulk run's result, including any skipped jobs and whether it
/// gave up on held rows. Exits 1 when the run gave up on rows another
/// transaction held, otherwise 2 when it skipped rows over a unique
/// conflict.
async fn finish_bulk(pool: &sqlx::PgPool, run: &awa_model::BulkRun, verb: &str, noun: &str) {
    print_bulk(run, verb, noun);
    let code = if run.busy_timed_out {
        eprintln!(
            "Every remaining matching row stayed held by another transaction past the busy timeout; stopping. Rerun once it finishes."
        );
        1
    } else if run.skipped > 0 {
        2
    } else {
        return;
    };
    // The batches that did commit woke their queues; send those wake-ups
    // before exiting.
    awa_model::flush_wakeups(pool, CLI_WAKEUP_FLUSH_TIMEOUT).await;
    std::process::exit(code);
}

/// How long a CLI command waits for its pending queue wake-ups to be sent
/// before the process exits.
const CLI_WAKEUP_FLUSH_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Parser)]
#[command(
    name = "awa",
    version,
    about = "Awa — Postgres-native background job queue"
)]
struct Cli {
    /// Database URL (not required for migrate --sql without --pending)
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    database_url: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Control automatic maintenance pruning across this database.
    Control {
        #[command(subcommand)]
        command: ControlCommands,
    },
    /// Run database migrations
    Migrate {
        /// Extract migration SQL to a directory instead of applying
        #[arg(long)]
        extract_to: Option<String>,
        /// Print migration SQL to stdout instead of applying
        #[arg(long, conflicts_with = "extract_to")]
        sql: bool,
        /// Only include migrations after this version (exclusive)
        #[arg(long)]
        from: Option<i32>,
        /// Only include migrations up to this version (inclusive)
        #[arg(long)]
        to: Option<i32>,
        /// Show a single migration version
        #[arg(long, conflicts_with_all = ["from", "to"])]
        version: Option<i32>,
        /// Auto-detect: from=current DB version, to=latest
        #[arg(long, conflicts_with_all = ["from", "version"])]
        pending: bool,
        /// With --sql, print the statements without the BEGIN/COMMIT wrapper
        /// and migration lock, for runners that own the transaction
        #[arg(long, requires = "sql")]
        no_transaction: bool,
    },
    /// Job management
    Job {
        #[command(subcommand)]
        command: JobCommands,
    },
    /// Queue management
    Queue {
        #[command(subcommand)]
        command: QueueCommands,
    },
    /// Cron/periodic job management
    Cron {
        #[command(subcommand)]
        command: CronCommands,
    },
    /// Storage transition management
    Storage {
        #[command(subcommand)]
        command: StorageCommands,
    },
    /// Dead Letter Queue management
    Dlq {
        #[command(subcommand)]
        command: DlqCommands,
    },
    /// Durable batch operation management
    BatchOps {
        #[command(subcommand)]
        command: BatchOpsCommands,
    },
    /// Start the web UI server
    Serve {
        /// Host to bind to
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// Port to listen on
        #[arg(long, default_value = "3000")]
        port: u16,
        /// Maximum number of database connections
        #[arg(long, default_value = "10", env = "AWA_POOL_MAX")]
        pool_max: u32,
        /// Minimum idle connections kept open
        #[arg(long, default_value = "2", env = "AWA_POOL_MIN")]
        pool_min: u32,
        /// Seconds before an idle connection is closed
        #[arg(long, default_value = "300", env = "AWA_POOL_IDLE_TIMEOUT")]
        pool_idle_timeout: u64,
        /// Maximum lifetime of a connection in seconds
        #[arg(long, default_value = "1800", env = "AWA_POOL_MAX_LIFETIME")]
        pool_max_lifetime: u64,
        /// Seconds to wait when acquiring a connection
        #[arg(long, default_value = "10", env = "AWA_POOL_ACQUIRE_TIMEOUT")]
        pool_acquire_timeout: u64,
        /// Seconds any one database statement from the UI may run; 0 leaves
        /// the server's setting. Bounds queries a closed or timed-out request
        /// leaves running, and the pool connections they hold.
        #[arg(long, default_value = "60", env = "AWA_STATEMENT_TIMEOUT")]
        statement_timeout: u64,
        /// Cache TTL for dashboard queries in seconds
        #[arg(long, default_value = "5", env = "AWA_CACHE_TTL")]
        cache_ttl: u64,
        /// Hex-encoded 32-byte key used to verify callback signatures.
        #[arg(long, env = "AWA_CALLBACK_HMAC_SECRET", hide_env_values = true)]
        callback_hmac_secret: Option<String>,
        /// Force the server into read-only mode regardless of DB privilege.
        ///
        /// By default the server probes the Postgres connection and enables
        /// read-only mode only when the DB reports `transaction_read_only =
        /// on` (e.g. a read replica). Setting this flag forces read-only —
        /// mutation endpoints return 503 and `/api/capabilities` reports
        /// `read_only: true`. Useful for incident read-outs, shared debug
        /// instances, or public UI sessions against a writable DB.
        #[arg(long, env = "AWA_READ_ONLY")]
        read_only: bool,
    },
    /// Callback receiver subcommands
    Callbacks {
        #[command(subcommand)]
        command: CallbackCommands,
    },
}

#[derive(Subcommand)]
enum CallbackCommands {
    /// Start a callback-only receiver (no admin UI, no admin API).
    ///
    /// Use this when callbacks must be externally reachable but the admin
    /// surface must remain private. See ADR-027 and docs/http-callbacks.md.
    Serve {
        /// Host to bind to
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// Port to listen on
        #[arg(long, default_value = "4000")]
        port: u16,
        /// Maximum number of database connections
        #[arg(long, default_value = "10", env = "AWA_POOL_MAX")]
        pool_max: u32,
        /// Minimum idle connections kept open
        #[arg(long, default_value = "2", env = "AWA_POOL_MIN")]
        pool_min: u32,
        /// Seconds before an idle connection is closed
        #[arg(long, default_value = "300", env = "AWA_POOL_IDLE_TIMEOUT")]
        pool_idle_timeout: u64,
        /// Maximum lifetime of a connection in seconds
        #[arg(long, default_value = "1800", env = "AWA_POOL_MAX_LIFETIME")]
        pool_max_lifetime: u64,
        /// Seconds to wait when acquiring a connection
        #[arg(long, default_value = "10", env = "AWA_POOL_ACQUIRE_TIMEOUT")]
        pool_acquire_timeout: u64,
        /// Hex-encoded 32-byte key used to verify callback signatures.
        /// Required unless `--allow-unsigned` is set.
        #[arg(long, env = "AWA_CALLBACK_HMAC_SECRET", hide_env_values = true)]
        callback_hmac_secret: Option<String>,
        /// Path prefix the callback routes are mounted under. Defaults to
        /// `/api/callbacks`, matching the built-in `awa serve` layout.
        #[arg(
            long,
            default_value = "/api/callbacks",
            env = "AWA_CALLBACK_PATH_PREFIX"
        )]
        path_prefix: String,
        /// Accept inbound requests without `X-Awa-Signature` verification.
        /// Only safe when the receiver is reachable from a trusted network
        /// (mTLS at the load balancer, IP allow-list, private VPC, etc.).
        /// Mutually exclusive with `--callback-hmac-secret`.
        #[arg(long, env = "AWA_CALLBACK_ALLOW_UNSIGNED")]
        allow_unsigned: bool,
    },
}

fn parse_callback_hmac_secret(secret: &str) -> Result<[u8; 32], String> {
    let bytes = hex::decode(secret).map_err(|_| "callback secret must be valid hex".to_string())?;
    <[u8; 32]>::try_from(bytes.as_slice())
        .map_err(|_| "callback secret must be exactly 32 bytes (64 hex characters)".into())
}

fn parse_batch_operation_state(
    state: &str,
) -> Result<awa_model::batch_operations::BatchOperationState, Box<dyn std::error::Error>> {
    match state {
        "pending" => Ok(awa_model::batch_operations::BatchOperationState::Pending),
        "scanning" => Ok(awa_model::batch_operations::BatchOperationState::Scanning),
        "running" => Ok(awa_model::batch_operations::BatchOperationState::Running),
        "cancelling" => Ok(awa_model::batch_operations::BatchOperationState::Cancelling),
        "completed" => Ok(awa_model::batch_operations::BatchOperationState::Completed),
        "cancelled" => Ok(awa_model::batch_operations::BatchOperationState::Cancelled),
        "failed" => Ok(awa_model::batch_operations::BatchOperationState::Failed),
        _ => Err(format!("unknown batch operation state: {state}").into()),
    }
}

fn parse_batch_operation_spec(
    op_kind: &str,
    spec: &str,
) -> Result<awa_model::batch_operations::BatchOperationSpec, Box<dyn std::error::Error>> {
    match op_kind {
        "set_priority" => {
            #[derive(serde::Deserialize)]
            struct SetPrioritySpec {
                priority: i16,
            }
            let spec: SetPrioritySpec = serde_json::from_str(spec)?;
            Ok(
                awa_model::batch_operations::BatchOperationSpec::SetPriority {
                    priority: spec.priority,
                },
            )
        }
        "move_queue" => {
            #[derive(serde::Deserialize)]
            struct MoveQueueSpec {
                queue: String,
                priority: Option<i16>,
            }
            let spec: MoveQueueSpec = serde_json::from_str(spec)?;
            Ok(awa_model::batch_operations::BatchOperationSpec::MoveQueue {
                queue: spec.queue,
                priority: spec.priority,
            })
        }
        _ => Err(format!("unknown batch operation kind: {op_kind}").into()),
    }
}

#[derive(Subcommand)]
enum JobCommands {
    /// Dump a single job as a detailed JSON inspection snapshot
    Dump { id: i64 },
    /// Dump one attempt as a detailed JSON inspection snapshot
    DumpRun {
        id: i64,
        /// Attempt number to inspect. Defaults to the current attempt.
        #[arg(long)]
        attempt: Option<i16>,
    },
    /// Retry a failed or cancelled job
    Retry { id: i64 },
    /// Cancel a job
    Cancel { id: i64 },
    /// Retry all failed jobs by kind or queue
    RetryFailed {
        #[command(flatten)]
        filter: RetryFailedArgs,
        #[command(flatten)]
        bulk: BulkArgs,
    },
    /// Discard failed jobs by kind
    Discard {
        #[arg(long)]
        kind: String,
        #[command(flatten)]
        bulk: BulkArgs,
    },
    /// List jobs
    List {
        #[arg(long)]
        state: Option<String>,
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        queue: Option<String>,
        #[arg(long, default_value = "20")]
        limit: i64,
    },
}

#[derive(Subcommand)]
enum DlqCommands {
    /// List rows in the Dead Letter Queue
    List {
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        queue: Option<String>,
        #[arg(long)]
        tag: Option<String>,
        #[arg(long)]
        before_id: Option<i64>,
        #[arg(long)]
        before_dlq_at: Option<DateTime<Utc>>,
        #[arg(long, default_value = "20")]
        limit: i64,
    },
    /// Show DLQ depth (total, optionally by queue)
    Depth {
        #[arg(long)]
        queue: Option<String>,
    },
    /// Retry a single DLQ'd job by id
    Retry { id: i64 },
    /// Retry DLQ rows in bulk matching the filter
    RetryBulk {
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        queue: Option<String>,
        #[arg(long)]
        tag: Option<String>,
        /// Retry every row in the DLQ when no filter is provided.
        /// Required without `--kind`, `--queue`, or `--tag` to guard against
        /// accidentally reviving the entire DLQ.
        #[arg(long)]
        all: bool,
        #[command(flatten)]
        bulk: BulkArgs,
    },
    /// Move existing failed terminal rows into the DLQ
    Move {
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        queue: Option<String>,
        #[arg(long, default_value = "manual")]
        reason: String,
        /// Move every failed row when no filter is provided.
        #[arg(long)]
        all: bool,
        #[command(flatten)]
        bulk: BulkArgs,
    },
    /// Purge (delete) DLQ rows matching the filter
    Purge {
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        queue: Option<String>,
        #[arg(long)]
        tag: Option<String>,
        /// Purge every row in the DLQ when no filter is provided.
        /// Required without `--kind`, `--queue`, or `--tag` to guard against
        /// accidentally wiping the DLQ.
        #[arg(long)]
        all: bool,
        #[command(flatten)]
        bulk: BulkArgs,
    },
}

#[derive(Subcommand)]
enum BatchOpsCommands {
    /// List batch operations
    List {
        #[arg(long)]
        state: Option<String>,
        #[arg(long, default_value = "20", value_parser = clap::value_parser!(i64).range(1..))]
        limit: i64,
    },
    /// Show one batch operation as JSON
    Get { id: uuid::Uuid },
    /// Preview a batch operation without submitting it
    Preview {
        /// Operation kind: set_priority or move_queue
        #[arg(long)]
        op_kind: String,
        /// JSON spec, e.g. '{"priority":1}' or '{"queue":"escalations"}'
        #[arg(long)]
        spec: String,
        /// JSON filter, e.g. '{"queue":"default"}'
        #[arg(long, default_value = "{}")]
        filter: String,
    },
    /// Submit a batch operation
    Submit {
        /// Operation kind: set_priority or move_queue
        #[arg(long)]
        op_kind: String,
        /// JSON spec, e.g. '{"priority":1}' or '{"queue":"escalations"}'
        #[arg(long)]
        spec: String,
        /// JSON filter, e.g. '{"kind":"send_email"}'
        #[arg(long, default_value = "{}")]
        filter: String,
        /// Required when the filter is empty
        #[arg(long)]
        all: bool,
        #[arg(long)]
        submitted_by: Option<String>,
    },
    /// Request cancellation for a running batch operation
    Cancel { id: uuid::Uuid },
    /// Purge finalized operations before a timestamp
    Purge {
        #[arg(long)]
        before: DateTime<Utc>,
        /// Purge in transactions of at most this many operations until none
        /// match.
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=awa_model::bulk::MAX_BATCH_SIZE), conflicts_with = "limit")]
        batch_size: Option<i64>,
        /// Purge at most this many operations, in one transaction.
        #[arg(long, hide = true, value_parser = clap::value_parser!(i64).range(1..))]
        limit: Option<i64>,
    },
}

#[derive(Subcommand)]
enum CronCommands {
    /// List all registered cron job schedules
    List,
    /// Remove a cron job schedule by name
    Remove { name: String },
}

#[derive(Subcommand)]
enum StorageCommands {
    /// Show the current storage transition state
    Status,
    /// Prepare a future storage engine without changing execution routing
    Prepare {
        #[arg(long)]
        engine: String,
        /// Optional JSON details recorded alongside the prepared engine
        #[arg(long)]
        details: Option<String>,
    },
    /// Materialize the queue-storage schema without activating routing
    PrepareQueueStorageSchema {
        #[arg(long, default_value = "awa")]
        schema: String,
        #[arg(long, default_value_t = 16)]
        queue_slot_count: u32,
        #[arg(long, default_value_t = 8)]
        lease_slot_count: u32,
        /// Drop and recreate the target schema before preparing it
        #[arg(long)]
        reset: bool,
    },
    /// Provision every priority and shard of a queue ahead of its first enqueue
    PrepareQueue {
        /// Queue-storage schema to provision
        #[arg(long, default_value = "awa")]
        schema: String,
        /// Logical queue name, before queue striping
        #[arg(long)]
        queue: String,
        /// Enqueue shards to provision for every priority (1..=64)
        #[arg(long, default_value_t = 1)]
        enqueue_shards: i16,
        /// Match the runtime's queue-storage stripe count
        #[arg(long, default_value_t = 1)]
        queue_stripe_count: usize,
    },
    /// List lane sequences not owned by the schema owner or missing runtime
    /// grants, with the statements that fix them. Exits 2 while any remain.
    LaneSequences {
        /// Queue-storage schema to check
        #[arg(long, default_value = "awa")]
        schema: String,
        /// Reassign and grant first, as far as the connected role (or, failing
        /// that, its login role) is allowed to
        #[arg(long)]
        repair: bool,
    },
    /// Abort a prepared or mixed-transition storage rollout before final activation
    Abort,
    /// Enter mixed transition and begin routing new writes to the prepared engine
    EnterMixedTransition {
        /// Flip with all workers stopped; refuse any fresh runtime heartbeat.
        /// Keep workers stopped until this command returns, then restart them.
        #[arg(long)]
        quiesced: bool,
    },
    /// Finalize the storage transition once drain and capability gates pass
    Finalize {
        /// Dry-run: print the readiness report and exit. Exits 0 when
        /// ready to finalize, exits 2 when one or more blockers remain.
        /// No SQL state change.
        #[arg(long, conflicts_with = "wait")]
        check: bool,
        /// Poll the readiness gates until they stay clear for a few
        /// consecutive checks, then invoke finalize. Optional duration
        /// cap (e.g. `10m`, `2h30m`, `90s`). Without a value, waits
        /// indefinitely. Polls every 5s by default.
        #[arg(long, value_name = "DURATION", num_args = 0..=1, default_missing_value = "")]
        wait: Option<String>,
    },
    /// Rebuild terminal-count tables from `terminal_jobs`.
    ///
    /// Use this after upgrading from a pre-#290 fleet, after any incident
    /// that may have left folded counters or pending deltas inconsistent
    /// with `terminal_jobs`, or as a routine drift-recovery step before relying
    /// on counter-fed reads for billing-grade accuracy. Wraps the rebuild in
    /// an advisory lock; best run on a quiesced fleet.
    RebuildTerminalCounters,
    /// Delete unique-key claims whose job no longer exists, and claims held
    /// for a period that has ended.
    ///
    /// Releases before the fix for #577 left a claim behind for each unique
    /// job that queue pruning removed, which refuses the key to new jobs. The
    /// maintenance leader removes these in the background; this does it now.
    /// Safe on a live fleet. Exits non-zero, deleting nothing more, when it
    /// can't read every queue-storage schema.
    ReleaseUniqueClaims {
        /// Count the stale claims without deleting any.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum QueueCommands {
    /// Pause a queue
    Pause { queue: String },
    /// Resume a queue
    Resume { queue: String },
    /// Drain a queue (cancel all pending jobs)
    Drain {
        queue: String,
        #[command(flatten)]
        bulk: BulkArgs,
    },
    /// Show queue statistics
    Stats,
}

#[derive(Args)]
#[group(required = true, multiple = false)]
struct RetryFailedArgs {
    #[arg(long)]
    kind: Option<String>,
    #[arg(long)]
    queue: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    // Build the pool lazily — some commands (migrate --sql) don't need a DB.
    let require_pool = |url: &Option<String>| -> Result<String, Box<dyn std::error::Error>> {
        url.clone().ok_or_else(|| {
            "DATABASE_URL is required for this command. Set --database-url or DATABASE_URL env var."
                .into()
        })
    };

    match cli.command {
        Commands::Migrate {
            extract_to,
            sql,
            from,
            to,
            version,
            pending,
            no_transaction,
        } => {
            // `--from` / `--to` / `--version` select a range to render. Applying
            // has no range: it always brings the database to the current
            // version and its patches, so honouring them would apply more than
            // the operator asked for. `--pending` derives its range from the
            // database and is what applying does anyway.
            let applying = !sql && extract_to.is_none();
            if applying {
                let named: Vec<&str> = [
                    from.map(|_| "--from"),
                    to.map(|_| "--to"),
                    version.map(|_| "--version"),
                ]
                .into_iter()
                .flatten()
                .collect();
                if !named.is_empty() {
                    eprintln!(
                        "error: {} select a range to render, not a range to apply. Add --sql or \
                         --extract-to to render that range, or drop the flag to migrate the \
                         database to v{} with its schema patches.",
                        named.join(" / "),
                        awa_model::migrations::CURRENT_VERSION
                    );
                    std::process::exit(1);
                }
            }
            // Resolve the version range.
            let current_version = awa_model::migrations::CURRENT_VERSION;

            let (range_from, range_to) = if let Some(v) = version {
                if v < 1 || v > current_version {
                    eprintln!("Version {v} is out of range. Valid versions: 1..{current_version}");
                    std::process::exit(1);
                }
                (v - 1, v)
            } else if pending {
                let db_url = require_pool(&cli.database_url)?;
                let pool = PgPoolOptions::new()
                    .max_connections(2)
                    .connect(&db_url)
                    .await?;
                let db_version = awa_model::migrations::current_version(&pool).await?;
                (db_version, current_version)
            } else {
                (from.unwrap_or(0), to.unwrap_or(current_version))
            };

            // Schema patches are idempotent repairs the 0.6 series ships without a
            // version bump. They accompany any range that reaches the current
            // version and are emitted as repeatable scripts, never as a second
            // V40. With --pending only the patches the database lacks are listed.
            let patches: Vec<(&str, &str, String)> = if pending {
                let db_url = require_pool(&cli.database_url)?;
                let pool = PgPoolOptions::new()
                    .max_connections(2)
                    .connect(&db_url)
                    .await?;
                let missing = awa_model::migrations::pending_schema_patches(&pool).await?;
                awa_model::migrations::schema_patch_sql(&missing)
            } else if range_to >= current_version {
                awa_model::migrations::schema_patch_sql(awa_model::migrations::SCHEMA_PATCHES)
            } else {
                Vec::new()
            };

            if range_from >= range_to && patches.is_empty() {
                if pending {
                    println!("Schema is up to date (version {range_from}).");
                } else {
                    eprintln!("No migrations in range ({range_from}, {range_to}].");
                }
                return Ok(());
            }

            let selected = if range_from >= range_to {
                Vec::new()
            } else {
                awa_model::migrations::migration_sql_range(range_from, range_to)
            };

            if selected.is_empty() && patches.is_empty() {
                println!("No migrations matched the selected range.");
                return Ok(());
            }

            if sql {
                // Print to stdout — no DB required.
                //
                // One transaction holding the lock `awa migrate` takes, so
                // `awa migrate --sql | psql` applies all or nothing and never
                // interleaves with a concurrent `awa migrate`. psql without
                // ON_ERROR_STOP keeps going after an error, rolls back at the
                // COMMIT and still exits 0, hence the header.
                if !no_transaction {
                    println!(
                        "-- Generated by `awa migrate --sql`. Applies as one all-or-nothing \
                         transaction;\n\
                         -- the advisory lock serializes it against a concurrent `awa migrate`.\n\
                         -- With psql, pass -v ON_ERROR_STOP=1: without it psql exits 0 even \
                         when the\n\
                         -- transaction rolled back, so a deploy script reads a failed \
                         migration as success.\n\
                         -- Pass --no-transaction if your migration runner opens its own \
                         transaction.\nBEGIN;\nSELECT pg_advisory_xact_lock({});\n",
                        awa_model::migrations::MIGRATION_LOCK_KEY
                    );
                }
                for (v, description, sql_text) in &selected {
                    println!("-- Migration V{v}: {description}\n{sql_text}\n");
                }
                for (name, description, sql_text) in &patches {
                    println!(
                        "-- Schema patch R__{name}: {description} (idempotent; apply after V{current_version})\n{sql_text}\n"
                    );
                }
                if !no_transaction {
                    println!("COMMIT;");
                }
            } else if let Some(dir) = extract_to {
                std::fs::create_dir_all(&dir)?;
                for (v, description, sql_text) in &selected {
                    // Descriptions are prose; keep only filename-safe characters so
                    // a '/' or ':' cannot turn into a path component.
                    let slug: String = description
                        .chars()
                        .map(|c| {
                            if c.is_ascii_alphanumeric() || c == '.' || c == '-' {
                                c
                            } else {
                                '_'
                            }
                        })
                        .collect();
                    let filename = format!("{dir}/V{v}__{slug}.sql");
                    std::fs::write(&filename, sql_text)?;
                    println!("Extracted: {filename}");
                }
                for (name, _, sql_text) in &patches {
                    let filename = format!("{dir}/R__{name}.sql");
                    std::fs::write(&filename, sql_text)?;
                    println!("Extracted: {filename}");
                }
            } else {
                // Default: apply migrations to DB (sequential DDL).
                let db_url = require_pool(&cli.database_url)?;
                let pool = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&db_url)
                    .await?;
                let report = awa_model::migrations::run_with_report(&pool).await?;
                print_migration_report(&report);
                if !report.complete() {
                    std::process::exit(1);
                }
                if report.patches.iter().any(|patch| {
                    patch.name == "definer_lane_provisioning"
                        && patch.outcome == awa_model::migrations::PatchOutcome::AlreadyPresent
                }) {
                    // The patch was already in place, so this run repaired
                    // nothing: report what an earlier repair left behind.
                    let mut problems = Vec::new();
                    for (schema, _) in
                        awa_model::storage::lane_sequence_problem_counts(&pool).await?
                    {
                        problems.extend(
                            awa_model::storage::lane_sequence_problems(&pool, &schema).await?,
                        );
                    }
                    for next_step in awa_model::storage::lane_sequence_next_steps(
                        problems.iter().map(|problem| (problem, false)),
                    ) {
                        eprintln!("warning: {next_step}");
                    }
                }
            }
        }

        // Serve gets its own tuned pool — handle it before the generic CLI pool.
        Commands::Serve {
            host,
            port,
            pool_max,
            pool_min,
            pool_idle_timeout,
            pool_max_lifetime,
            pool_acquire_timeout,
            statement_timeout,
            cache_ttl,
            callback_hmac_secret,
            read_only,
        } => {
            let db_url = require_pool(&cli.database_url)?;
            let connect_options = awa_ui::admin_connect_options(
                db_url.parse()?,
                Some(Duration::from_secs(statement_timeout)),
            );
            let pool = awa_ui::admin_pool_options(PgPoolOptions::new())
                .max_connections(pool_max)
                .min_connections(pool_min)
                .idle_timeout(Duration::from_secs(pool_idle_timeout))
                .max_lifetime(Duration::from_secs(pool_max_lifetime))
                .acquire_timeout(Duration::from_secs(pool_acquire_timeout))
                .connect_with(connect_options)
                .await?;

            let cache_duration = Duration::from_secs(cache_ttl);
            let callback_hmac_secret = callback_hmac_secret
                .as_deref()
                .map(parse_callback_hmac_secret)
                .transpose()
                .map_err(|err| format!("invalid callback secret: {err}"))?;
            let read_only_mode = if read_only {
                awa_ui::state::ReadOnlyMode::ReadOnly
            } else {
                awa_ui::state::ReadOnlyMode::Auto
            };
            let app =
                awa_ui::router_with(pool, cache_duration, callback_hmac_secret, read_only_mode)
                    .await?;
            let addr = format!("{host}:{port}");
            let listener = tokio::net::TcpListener::bind(&addr).await?;
            if read_only {
                tracing::info!("AWA UI listening on http://{addr} (forced read-only)");
            } else {
                tracing::info!("AWA UI listening on http://{addr}");
            }
            axum::serve(listener, app).await?;
        }

        // Callback-only receiver. See ADR-027 and docs/http-callbacks.md.
        Commands::Callbacks {
            command:
                CallbackCommands::Serve {
                    host,
                    port,
                    pool_max,
                    pool_min,
                    pool_idle_timeout,
                    pool_max_lifetime,
                    pool_acquire_timeout,
                    callback_hmac_secret,
                    path_prefix,
                    allow_unsigned,
                },
        } => {
            let auth = match (callback_hmac_secret.as_deref(), allow_unsigned) {
                (Some(_), true) => {
                    return Err(
                        "--callback-hmac-secret and --allow-unsigned are mutually exclusive".into(),
                    );
                }
                (Some(hex), false) => {
                    let secret = parse_callback_hmac_secret(hex)
                        .map_err(|err| format!("invalid callback secret: {err}"))?;
                    awa_ui::callback_router::CallbackAuth::Signed(secret)
                }
                (None, true) => awa_ui::callback_router::CallbackAuth::Unsigned,
                (None, false) => {
                    return Err(
                        "a callback signing secret is required by default; pass --callback-hmac-secret <hex32> or, for a trusted-network deployment, --allow-unsigned"
                            .into(),
                    );
                }
            };

            let db_url = require_pool(&cli.database_url)?;
            let pool = PgPoolOptions::new()
                .max_connections(pool_max)
                .min_connections(pool_min)
                .idle_timeout(Duration::from_secs(pool_idle_timeout))
                .max_lifetime(Duration::from_secs(pool_max_lifetime))
                .acquire_timeout(Duration::from_secs(pool_acquire_timeout))
                .connect(&db_url)
                .await?;

            let config = awa_ui::callback_router::CallbackReceiverConfig { auth, path_prefix };
            let app = awa_ui::callback_router(pool, config).await?;
            let addr = format!("{host}:{port}");
            let listener = tokio::net::TcpListener::bind(&addr).await?;
            if allow_unsigned {
                tracing::warn!(
                    "AWA callback receiver listening on http://{addr} (UNSIGNED — only safe on a trusted network)"
                );
            } else {
                tracing::info!("AWA callback receiver listening on http://{addr}");
            }
            axum::serve(listener, app).await?;
        }

        // Most remaining CLI commands are single-shot (one query, then exit)
        // so a small pool is sufficient. `storage prepare-queue-storage-schema`
        // is the exception: it acquires an advisory-lock connection and then
        // runs DDL via the same pool, which deadlocks at max_connections=1.
        // Allow up to 4 connections so the lock connection and the DDL
        // executor coexist.
        command => {
            let db_url = require_pool(&cli.database_url)?;
            let pool = PgPoolOptions::new()
                .max_connections(4)
                .connect(&db_url)
                .await?;

            // Run the command in a block so its queue wake-ups are sent
            // whether it succeeds or fails after earlier batches committed.
            let outcome: Result<(), Box<dyn std::error::Error>> = async {
            match command {
                Commands::Migrate { .. } | Commands::Serve { .. } | Commands::Callbacks { .. } => {
                    unreachable!()
                }

                Commands::Control { command } => control::run(&pool, command).await?,

                Commands::Job { command } => match command {
                    JobCommands::Dump { id } => {
                        let dump = awa_model::admin::dump_job(&pool, id).await?;
                        println!("{}", serde_json::to_string_pretty(&dump)?);
                    }

                    JobCommands::DumpRun { id, attempt } => {
                        let dump = awa_model::admin::dump_run(&pool, id, attempt).await?;
                        println!("{}", serde_json::to_string_pretty(&dump)?);
                    }

                    JobCommands::Retry { id } => {
                        awa_model::admin::retry(&pool, id).await?;
                        println!("Retried job {id}");
                    }

                    JobCommands::Cancel { id } => {
                        awa_model::admin::cancel(&pool, id).await?;
                        println!("Cancelled job {id}");
                    }

                    JobCommands::RetryFailed {
                        filter: RetryFailedArgs { kind, queue },
                        bulk,
                    } => {
                        let run = if let Some(kind) = kind {
                            run_bulk(
                                &bulk,
                                "Retried",
                                "failed jobs",
                                |size, cursor| {
                                    awa_model::admin::retry_failed_by_kind_batch(
                                        &pool, &kind, size, cursor,
                                    )
                                },
                                |_| {},
                            )
                            .await?
                        } else if let Some(queue) = queue {
                            run_bulk(
                                &bulk,
                                "Retried",
                                "failed jobs",
                                |size, cursor| {
                                    awa_model::admin::retry_failed_by_queue_batch(
                                        &pool, &queue, size, cursor,
                                    )
                                },
                                |_| {},
                            )
                            .await?
                        } else {
                            unreachable!("clap requires exactly one retry-failed filter")
                        };
                        finish_bulk(&pool, &run, "Retried", "failed jobs").await;
                    }

                    JobCommands::Discard { kind, bulk } => {
                        let noun = format!("failed jobs of kind '{kind}'");
                        let run = run_bulk(
                            &bulk,
                            "Discarded",
                            &noun,
                            |size, cursor| {
                                awa_model::admin::discard_failed_batch(&pool, &kind, size, cursor)
                            },
                            |_| {},
                        )
                        .await?;
                        finish_bulk(&pool, &run, "Discarded", &noun).await;
                    }

                    JobCommands::List {
                        state,
                        kind,
                        queue,
                        limit,
                    } => {
                        let state = state.map(|s| {
                            s.parse::<awa_model::JobState>().unwrap_or_else(|e| {
                                eprintln!("{e}");
                                std::process::exit(1);
                            })
                        });

                        let filter = awa_model::admin::ListJobsFilter {
                            state,
                            kind,
                            queue,
                            limit: Some(limit),
                            ..Default::default()
                        };

                        let jobs = awa_model::admin::list_jobs(&pool, &filter).await?;
                        if jobs.is_empty() {
                            println!("No jobs found.");
                        } else {
                            println!(
                                "{:<8} {:<25} {:<10} {:<10} {:<5} {:<5}",
                                "ID", "KIND", "QUEUE", "STATE", "ATT", "MAX"
                            );
                            for job in &jobs {
                                println!(
                                    "{:<8} {:<25} {:<10} {:<10} {:<5} {:<5}",
                                    job.id,
                                    job.kind,
                                    job.queue,
                                    job.state,
                                    job.attempt,
                                    job.max_attempts,
                                );
                            }
                            println!("\n{} jobs listed.", jobs.len());
                        }
                    }
                },

                Commands::Dlq { command } => {
                    // Construct AwaMetrics once per `awa dlq` invocation —
                    // `AwaMetrics::from_global()` rebuilds the entire instrument
                    // set on each call. Cheap here since the CLI fires at most
                    // one DLQ branch per invocation, but the pattern matches
                    // the long-lived call sites.
                    let metrics = awa_worker::AwaMetrics::from_global();
                    match command {
                        DlqCommands::List {
                            kind,
                            queue,
                            tag,
                            before_id,
                            before_dlq_at,
                            limit,
                        } => {
                            let filter = awa_model::dlq::ListDlqFilter {
                                kind,
                                queue,
                                tag,
                                before_id,
                                before_dlq_at,
                                limit: Some(limit),
                            };
                            let rows = awa_model::dlq::list_dlq(&pool, &filter).await?;
                            if rows.is_empty() {
                                println!("DLQ is empty (no matching rows).");
                            } else {
                                println!(
                                    "{:<8} {:<25} {:<10} {:<30} {:<25}",
                                    "ID", "KIND", "QUEUE", "REASON", "DLQ_AT"
                                );
                                for row in &rows {
                                    // Truncate by characters, not bytes: byte
                                    // slicing mid-codepoint panics on Unicode
                                    // reasons (e.g. an operator typing a
                                    // non-ASCII note).
                                    let char_count = row.reason.chars().count();
                                    let reason = if char_count > 30 {
                                        let prefix: String = row.reason.chars().take(27).collect();
                                        format!("{prefix}...")
                                    } else {
                                        row.reason.clone()
                                    };
                                    println!(
                                        "{:<8} {:<25} {:<10} {:<30} {:<25}",
                                        row.job.id, row.job.kind, row.job.queue, reason, row.dlq_at
                                    );
                                }
                                println!("\n{} rows.", rows.len());
                                if let Some(last) = rows.last() {
                                    println!(
                                        "Next page: --before-id {} --before-dlq-at {}",
                                        last.job.id, last.dlq_at
                                    );
                                }
                            }
                        }
                        DlqCommands::Depth { queue } => {
                            if let Some(queue_name) = queue {
                                let depth =
                                    awa_model::dlq::dlq_depth(&pool, Some(&queue_name)).await?;
                                println!("{queue_name}: {depth}");
                            } else {
                                let total = awa_model::dlq::dlq_depth(&pool, None).await?;
                                let by_queue = awa_model::dlq::dlq_depth_by_queue(&pool).await?;
                                println!("Total: {total}");
                                for (q, count) in &by_queue {
                                    println!("  {q}: {count}");
                                }
                            }
                        }
                        DlqCommands::Retry { id } => {
                            let opts = awa_model::dlq::RetryFromDlqOpts::default();
                            match awa_model::dlq::retry_from_dlq(&pool, id, &opts).await? {
                                Some(job) => {
                                    metrics.record_dlq_retried(Some(&job.queue), 1);
                                    println!("Retried DLQ job {id} → job state {}", job.state);
                                }
                                None => println!("No DLQ row with id {id}"),
                            }
                        }
                        DlqCommands::RetryBulk {
                            kind,
                            queue,
                            tag,
                            all,
                            bulk,
                        } => {
                            let filter = awa_model::dlq::ListDlqFilter {
                                kind,
                                queue: queue.clone(),
                                tag,
                                ..Default::default()
                            };
                            let run = run_bulk(
                                &bulk,
                                "Retried",
                                "DLQ rows",
                                |size, cursor| {
                                    awa_model::dlq::bulk_retry_from_dlq_batch(
                                        &pool, &filter, all, size, cursor,
                                    )
                                },
                                |count| metrics.record_dlq_retried(queue.as_deref(), count),
                            )
                            .await?;
                            finish_bulk(&pool, &run, "Retried", "DLQ rows").await;
                        }
                        DlqCommands::Move {
                            kind,
                            queue,
                            reason,
                            all,
                            bulk,
                        } => {
                            let run = run_bulk(
                                &bulk,
                                "Moved",
                                "failed jobs into the DLQ",
                                |size, cursor| {
                                    awa_model::dlq::bulk_move_failed_to_dlq_batch(
                                        &pool,
                                        kind.as_deref(),
                                        queue.as_deref(),
                                        &reason,
                                        all,
                                        size,
                                        cursor,
                                    )
                                },
                                // Emit the same `awa.job.dlq_moved` counter the
                                // executor uses for automatic routing, so
                                // dashboards and alerting see admin bulk moves
                                // too.
                                |count| {
                                    metrics.record_dlq_moved_bulk(
                                        kind.as_deref(),
                                        queue.as_deref(),
                                        &reason,
                                        count,
                                    )
                                },
                            )
                            .await?;
                            finish_bulk(&pool, &run, "Moved", "failed jobs into the DLQ").await;
                        }
                        DlqCommands::Purge {
                            kind,
                            queue,
                            tag,
                            all,
                            bulk,
                        } => {
                            let filter = awa_model::dlq::ListDlqFilter {
                                kind,
                                queue: queue.clone(),
                                tag,
                                ..Default::default()
                            };
                            let run = run_bulk(
                                &bulk,
                                "Purged",
                                "DLQ rows",
                                |size, cursor| {
                                    awa_model::dlq::purge_dlq_batch(
                                        &pool, &filter, all, size, cursor,
                                    )
                                },
                                |count| metrics.record_dlq_purged(queue.as_deref(), count),
                            )
                            .await?;
                            finish_bulk(&pool, &run, "Purged", "DLQ rows").await;
                        }
                    }
                }

                Commands::BatchOps { command } => match command {
                    BatchOpsCommands::List { state, limit } => {
                        let state = state
                            .as_deref()
                            .map(parse_batch_operation_state)
                            .transpose()?;
                        let operations = awa_model::batch_operations::list_batch_operations(
                            &pool,
                            &awa_model::batch_operations::ListBatchOperationsFilter {
                                state,
                                limit: Some(limit),
                            },
                        )
                        .await?;
                        println!("{}", serde_json::to_string_pretty(&operations)?);
                    }
                    BatchOpsCommands::Get { id } => {
                        let operation =
                            awa_model::batch_operations::get_batch_operation(&pool, id).await?;
                        println!("{}", serde_json::to_string_pretty(&operation)?);
                    }
                    BatchOpsCommands::Preview {
                        op_kind,
                        spec,
                        filter,
                    } => {
                        let spec = parse_batch_operation_spec(&op_kind, &spec)?;
                        let filter: awa_model::batch_operations::BatchOperationFilter =
                            serde_json::from_str(&filter)?;
                        let preview = awa_model::batch_operations::preview_batch_operation(
                            &pool, spec, filter,
                        )
                        .await?;
                        println!("{}", serde_json::to_string_pretty(&preview)?);
                    }
                    BatchOpsCommands::Submit {
                        op_kind,
                        spec,
                        filter,
                        all,
                        submitted_by,
                    } => {
                        let spec = parse_batch_operation_spec(&op_kind, &spec)?;
                        let filter: awa_model::batch_operations::BatchOperationFilter =
                            serde_json::from_str(&filter)?;
                        let operation = awa_model::batch_operations::submit_batch_operation(
                            &pool,
                            awa_model::batch_operations::SubmitBatchOperation {
                                spec,
                                filter,
                                submitted_by,
                                allow_all: all,
                            },
                        )
                        .await?;
                        println!("{}", serde_json::to_string_pretty(&operation)?);
                    }
                    BatchOpsCommands::Cancel { id } => {
                        let operation =
                            awa_model::batch_operations::request_batch_operation_cancellation(
                                &pool, id,
                            )
                            .await?;
                        println!("{}", serde_json::to_string_pretty(&operation)?);
                    }
                    BatchOpsCommands::Purge {
                        before,
                        batch_size,
                        limit,
                    } => {
                        let purged = match batch_size {
                            Some(batch_size) => {
                                let mut purged = 0;
                                loop {
                                    let batch =
                                        match awa_model::batch_operations::purge_batch_operations_before(
                                            &pool, before, batch_size,
                                        )
                                        .await
                                        {
                                            Ok(batch) => batch,
                                            Err(err) => {
                                                println!("Purged {purged} batch operations.");
                                                eprintln!("Stopped by an error; the operations above stay purged.");
                                                return Err(err.into());
                                            }
                                        };
                                    purged += batch;
                                    if batch < batch_size as u64 {
                                        break purged;
                                    }
                                    eprintln!("Purged {batch} batch operations ({purged} so far).");
                                }
                            }
                            None => {
                                awa_model::batch_operations::purge_batch_operations_before(
                                    &pool,
                                    before,
                                    limit.unwrap_or(awa_model::bulk::DEFAULT_BATCH_SIZE),
                                )
                                .await?
                            }
                        };
                        println!("Purged {purged} batch operations.");
                    }
                },

                Commands::Cron { command } => match command {
                    CronCommands::List => {
                        let schedules = awa_model::cron::list_cron_jobs(&pool).await?;
                        if schedules.is_empty() {
                            println!("No cron job schedules found.");
                        } else {
                            println!(
                                "{:<25} {:<20} {:<12} {:<12} {:<25} {:<10}",
                                "NAME", "CRON", "TIMEZONE", "MISSED", "KIND", "QUEUE"
                            );
                            for s in &schedules {
                                println!(
                                    "{:<25} {:<20} {:<12} {:<12} {:<25} {:<10}",
                                    s.name,
                                    s.cron_expr,
                                    s.timezone,
                                    s.missed_fire_policy,
                                    s.kind,
                                    s.queue,
                                );
                            }
                            println!("\n{} schedules listed.", schedules.len());
                        }
                    }
                    CronCommands::Remove { name } => {
                        let deleted = awa_model::cron::delete_cron_job(&pool, &name).await?;
                        if deleted {
                            println!("Removed cron schedule '{name}'");
                        } else {
                            println!("No cron schedule found with name '{name}'");
                        }
                    }
                },

                Commands::Storage { command } => match command {
                    StorageCommands::Status => {
                        let report = awa_model::storage::status_report(&pool).await?;
                        println!("{}", serde_json::to_string_pretty(&report)?);
                    }
                    StorageCommands::Prepare { engine, details } => {
                        // Auto-fill `details.schema` for queue-storage when the
                        // operator didn't pass --details. Without this, v011's
                        // SQL fallback would resolve to the historical
                        // `awa_exp` default, mismatching the runtime's
                        // configured schema (`awa` in 0.6) and breaking
                        // `enter-mixed-transition`. Operators who pass
                        // --details with their own schema name override.
                        let details = match details {
                            Some(raw) => serde_json::from_str(&raw)?,
                            None if engine == "queue_storage" => serde_json::json!({
                                "schema": awa_model::QueueStorageConfig::default().schema,
                            }),
                            None => serde_json::json!({}),
                        };
                        awa_model::storage::prepare(&pool, &engine, details).await?;
                        let report = awa_model::storage::status_report(&pool).await?;
                        println!("{}", serde_json::to_string_pretty(&report)?);
                    }
                    StorageCommands::PrepareQueueStorageSchema {
                        schema,
                        queue_slot_count,
                        lease_slot_count,
                        reset,
                    } => {
                        // The default `awa` schema also holds the canonical
                        // migration tables (schema_version, runtime_instances,
                        // storage_transition_state, ...). `DROP SCHEMA awa
                        // CASCADE` would take them with it and leave the
                        // database unrecoverable. See
                        // docs/queue-storage-substrate.md.
                        if reset && schema == "awa" {
                            return Err(
                                "Refusing to DROP SCHEMA awa CASCADE — schema 'awa' is the \
                                 default migration-owned queue-storage substrate and also \
                                 contains the canonical migration tables (schema_version, \
                                 runtime_instances, storage_transition_state, etc.). \
                                 Use --schema <other> for a throwaway substrate, or \
                                 'awa storage abort' to rewind an in-flight transition."
                                    .into(),
                            );
                        }
                        let store = awa_model::QueueStorage::new(awa_model::QueueStorageConfig {
                            schema: schema.clone(),
                            queue_slot_count: queue_slot_count as usize,
                            lease_slot_count: lease_slot_count as usize,
                            ..Default::default()
                        })?;
                        if reset {
                            sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                                .execute(&pool)
                                .await?;
                        }
                        store.prepare_schema(&pool).await?;
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&serde_json::json!({
                                "schema": schema,
                                "queue_slot_count": queue_slot_count,
                                "lease_slot_count": lease_slot_count,
                                "routing_changed": false,
                            }))?
                        );
                    }
                    StorageCommands::PrepareQueue {
                        schema,
                        queue,
                        enqueue_shards,
                        queue_stripe_count,
                    } => {
                        let store = awa_model::QueueStorage::new(awa_model::QueueStorageConfig {
                            schema: schema.clone(),
                            queue_stripe_count,
                            ..Default::default()
                        })?;
                        store.prepare_queue(&pool, &queue, enqueue_shards).await?;
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&serde_json::json!({
                                "schema": schema, "queue": queue, "enqueue_shards": enqueue_shards,
                                "queue_stripe_count": queue_stripe_count, "routing_changed": false,
                            }))?
                        );
                    }
                    StorageCommands::LaneSequences { schema, repair } => {
                        let next_steps = if repair {
                            let mut conn = pool.acquire().await?;
                            let repairs =
                                awa_model::storage::repair_lane_sequences(&mut conn, &schema)
                                    .await?;
                            println!(
                                "{}",
                                serde_json::to_string_pretty(&serde_json::json!({
                                    "schema": schema, "results": repairs,
                                }))?
                            );
                            awa_model::storage::lane_sequence_repair_next_steps(&repairs)
                        } else {
                            let problems =
                                awa_model::storage::lane_sequence_problems(&pool, &schema).await?;
                            println!(
                                "{}",
                                serde_json::to_string_pretty(&serde_json::json!({
                                    "schema": schema, "problems": problems,
                                }))?
                            );
                            awa_model::storage::lane_sequence_next_steps(
                                problems.iter().map(|problem| (problem, false)),
                            )
                        };
                        if !next_steps.is_empty() {
                            for next_step in next_steps {
                                eprintln!("{next_step}");
                            }
                            std::process::exit(2);
                        }
                    }
                    StorageCommands::Abort => {
                        awa_model::storage::abort(&pool).await?;
                        let report = awa_model::storage::status_report(&pool).await?;
                        println!("{}", serde_json::to_string_pretty(&report)?);
                    }
                    StorageCommands::EnterMixedTransition { quiesced } => {
                        if quiesced {
                            awa_model::storage::enter_mixed_transition_quiesced(&pool).await?;
                        } else {
                            awa_model::storage::enter_mixed_transition(&pool).await?;
                        }
                        let report = awa_model::storage::status_report(&pool).await?;
                        println!("{}", serde_json::to_string_pretty(&report)?);
                    }
                    StorageCommands::Finalize { check, wait } => {
                        if check {
                            // Dry-run: print the same readiness report as
                            // `awa storage status` plus a concise blocker
                            // summary, and exit non-zero (2) if blocked.
                            let report = awa_model::storage::status_report(&pool).await?;
                            println!("{}", serde_json::to_string_pretty(&report)?);
                            if report.can_finalize {
                                eprintln!("storage finalize: ready");
                            } else {
                                eprintln!(
                                    "storage finalize: blocked ({} blocker{})",
                                    report.finalize_blockers.len(),
                                    if report.finalize_blockers.len() == 1 {
                                        ""
                                    } else {
                                        "s"
                                    }
                                );
                                for blocker in &report.finalize_blockers {
                                    eprintln!("  - {blocker}");
                                }
                                std::process::exit(2);
                            }
                        } else if let Some(wait_arg) = wait {
                            let cap = if wait_arg.is_empty() {
                                None
                            } else {
                                Some(storage_wait::parse_duration(&wait_arg).map_err(|e| {
                                    format!("--wait: invalid duration {wait_arg:?}: {e}")
                                })?)
                            };
                            match storage_wait::wait_for_finalize(&pool, cap).await? {
                                storage_wait::WaitOutcome::Finalized(report) => {
                                    println!("{}", serde_json::to_string_pretty(&report)?);
                                }
                                storage_wait::WaitOutcome::TimedOut(report) => {
                                    println!("{}", serde_json::to_string_pretty(&report)?);
                                    eprintln!(
                                        "storage finalize --wait: timed out after {:?} with {} blocker(s)",
                                        cap.unwrap_or_default(),
                                        report.finalize_blockers.len()
                                    );
                                    for blocker in &report.finalize_blockers {
                                        eprintln!("  - {blocker}");
                                    }
                                    std::process::exit(2);
                                }
                            }
                        } else {
                            awa_model::storage::finalize(&pool).await?;
                            let report = awa_model::storage::status_report(&pool).await?;
                            println!("{}", serde_json::to_string_pretty(&report)?);
                        }
                    }
                    StorageCommands::RebuildTerminalCounters => {
                        // Resolve the live queue-storage schema from the
                        // transition state; no point letting the operator
                        // pass it as a flag and risk targeting an inactive
                        // engine.
                        let schema = awa_model::QueueStorage::active_schema(&pool)
                            .await?
                            .ok_or_else(|| {
                                "no active queue-storage schema; nothing to rebuild".to_string()
                            })?;
                        let store = awa_model::QueueStorage::from_existing_schema(&schema)?;
                        let inserted = store.rebuild_terminal_counters(&pool).await?;
                        eprintln!(
                            "rebuilt terminal counters in schema '{schema}': \
                             {inserted} folded counter row(s) populated from terminal_jobs; \
                             pending deltas cleared"
                        );
                    }
                    StorageCommands::ReleaseUniqueClaims { dry_run } => {
                        let (mut scanned, mut orphaned, mut expired) = (0, 0, 0);
                        let mut after: Option<Vec<u8>> = None;
                        let mut lock_timeouts = 0;
                        loop {
                            let batch = match awa_model::unique_claims::release_stale_unique_claims(
                                &pool,
                                after.as_deref(),
                                5_000,
                                dry_run,
                            )
                            .await
                            {
                                Ok(batch) => batch,
                                // A queue prune holds the job tables; it is
                                // brief, so try the batch again.
                                Err(awa_model::AwaError::Database(err))
                                    if lock_timeouts < 20
                                        && err.as_database_error().is_some_and(|db| {
                                            db.code().as_deref() == Some("55P03")
                                        }) =>
                                {
                                    lock_timeouts += 1;
                                    tokio::time::sleep(std::time::Duration::from_millis(500))
                                        .await;
                                    continue;
                                }
                                Err(err) => return Err(err.into()),
                            };
                            lock_timeouts = 0;
                            scanned += batch.scanned;
                            orphaned += batch.orphaned;
                            expired += batch.expired;
                            after = batch.next;
                            if after.is_none() {
                                break;
                            }
                        }
                        println!(
                            "{} {orphaned} claim(s) whose job no longer exists and {expired} \
                             claim(s) whose period has ended, of {scanned} checked",
                            if dry_run { "found" } else { "deleted" }
                        );
                    }
                },

                Commands::Queue { command } => match command {
                    QueueCommands::Pause { queue } => {
                        awa_model::admin::pause_queue(&pool, &queue, Some("cli")).await?;
                        println!("Paused queue '{queue}'");
                    }
                    QueueCommands::Resume { queue } => {
                        awa_model::admin::resume_queue(&pool, &queue).await?;
                        println!("Resumed queue '{queue}'");
                    }
                    QueueCommands::Drain { queue, bulk } => {
                        let noun = format!("jobs from queue '{queue}'");
                        let run = run_bulk(
                            &bulk,
                            "Drained",
                            &noun,
                            |size, cursor| {
                                awa_model::admin::drain_queue_batch(&pool, &queue, size, cursor)
                            },
                            |_| {},
                        )
                        .await?;
                        finish_bulk(&pool, &run, "Drained", &noun).await;
                    }
                    QueueCommands::Stats => {
                        let stats = awa_model::admin::queue_overviews(&pool).await?;
                        if stats.is_empty() {
                            println!("No queues found.");
                        } else {
                            println!(
                                "{:<15} {:<10} {:<10} {:<10} {:<15} {:<10} {:<8}",
                                "QUEUE",
                                "AVAIL",
                                "RUNNING",
                                "FAILED",
                                "COMPLETED/1H",
                                "LAG(s)",
                                "PAUSED"
                            );
                            for stat in &stats {
                                println!(
                                    "{:<15} {:<10} {:<10} {:<10} {:<15} {:<10} {:<8}",
                                    stat.queue,
                                    if stat.available_is_estimate {
                                        format!("~{}", stat.available)
                                    } else {
                                        stat.available.to_string()
                                    },
                                    stat.running,
                                    stat.failed,
                                    stat.completed_last_hour,
                                    stat.lag_seconds
                                        .map(|s| format!("{:.1}", s))
                                        .unwrap_or_else(|| "-".to_string()),
                                    if stat.paused { "yes" } else { "no" },
                                );
                            }
                        }
                    }
                },
            }
            Ok(())
            }
            .await;

            // Retries and other commands commit and leave their queues'
            // wake-ups to be sent in the background; send them before the
            // process exits so running workers claim the jobs now.
            awa_model::flush_wakeups(&pool, CLI_WAKEUP_FLUSH_TIMEOUT).await;
            outcome?;
        }
    }

    Ok(())
}

/// The outcome of `awa migrate`: schema version, each schema patch, and
/// storage routing, which migrations never change.
fn print_migration_report(report: &awa_model::migrations::MigrationReport) {
    use awa_model::migrations::PatchOutcome;

    match report.migrations_applied.as_slice() {
        [] => println!("Schema: v{} (unchanged)", report.version_after),
        [first, .., last] => println!(
            "Schema: v{} -> v{} (applied v{first}..v{last})",
            report.version_before, report.version_after
        ),
        [only] => println!(
            "Schema: v{} -> v{} (applied v{only})",
            report.version_before, report.version_after
        ),
    }
    for patch in &report.patches {
        let outcome = match patch.outcome {
            PatchOutcome::Applied => "applied",
            PatchOutcome::AlreadyPresent => "already present",
            PatchOutcome::NotApplicable => "not applicable to a newer schema",
        };
        println!("Schema patch {}: {outcome}", patch.name);
        if !patch.repaired.is_empty() && patch.repaired != [patch.name] {
            println!("  updated: {}", patch.repaired.join(", "));
        }
        if !patch.still_needs_repair.is_empty() {
            eprintln!(
                "  still missing: {}. Run awa migrate as a role that can use and owns these \
                 schemas.",
                patch.still_needs_repair.join(", ")
            );
        }
    }
    if !report.lane_sequences.is_empty() {
        let repaired = report
            .lane_sequences
            .iter()
            .filter(|repair| repair.outcome == awa_model::storage::LaneSequenceOutcome::Repaired)
            .count();
        // Sequences left behind are logged by the migration runner.
        println!(
            "Lane sequences repaired: {repaired} of {}",
            report.lane_sequences.len()
        );
    }
    match (
        &report.storage_routing_before,
        &report.storage_routing_after,
    ) {
        (Some(before), Some(after)) if before == after => {
            println!("Storage routing: unchanged ({after})")
        }
        (Some(before), Some(after)) => {
            println!("Storage routing: {before} -> {after}")
        }
        (None, Some(after)) => println!("Storage routing: initialized ({after})"),
        (_, None) => {}
    }
    if report.complete() {
        println!("Migrations applied successfully.");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn job_retry_failed_requires_exactly_one_filter() {
        assert!(
            Cli::try_parse_from(["awa", "job", "retry-failed", "--kind", "email"]).is_ok(),
            "--kind alone should be accepted"
        );
        assert!(
            Cli::try_parse_from(["awa", "job", "retry-failed", "--queue", "critical"]).is_ok(),
            "--queue alone should be accepted"
        );
        assert!(
            Cli::try_parse_from(["awa", "job", "retry-failed"]).is_err(),
            "retry-failed must require a filter"
        );
        assert!(
            Cli::try_parse_from([
                "awa",
                "job",
                "retry-failed",
                "--kind",
                "email",
                "--queue",
                "critical",
            ])
            .is_err(),
            "retry-failed must reject ambiguous filters"
        );
    }
}
