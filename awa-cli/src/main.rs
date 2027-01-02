mod control;
use control::ControlCommands;
use std::time::Duration;

use chrono::{DateTime, Utc};
use clap::{Args, Parser, Subcommand};
use sqlx::postgres::PgPoolOptions;

mod context;
mod drain_wait;
mod health;
mod storage_wait;

#[derive(Parser)]
#[command(
    name = "awa",
    version,
    about = "Awa — Postgres-native background job queue"
)]
struct Cli {
    /// Database URL (not required for migrate --sql without --pending).
    ///
    /// Resolution order: --database-url > --context/AWA_CONTEXT >
    /// DATABASE_URL env > default_context from ~/.config/awa/config.toml.
    #[arg(long, global = true)]
    database_url: Option<String>,

    /// Named context from ~/.config/awa/config.toml (see `awa context list`)
    #[arg(long, global = true, env = "AWA_CONTEXT")]
    context: Option<String>,

    /// Skip the interactive confirmation for contexts marked
    /// `production = true` (for automation)
    #[arg(long, global = true)]
    yes: bool,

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
        /// Emit `--sql` without the surrounding transaction and advisory lock.
        ///
        /// Use this only when the consumer opens its own transaction per
        /// migration (Flyway, Liquibase, dbmate all do). Piping unwrapped SQL
        /// into `psql` applies it statement-by-statement in autocommit, so a
        /// mid-file failure leaves the schema half-migrated.
        #[arg(long, requires = "sql")]
        no_transaction: bool,
        /// Skip migration compatibility checks against live runtimes.
        ///
        /// A migration may require a minimum runtime version or, when no
        /// rolling-compatible shape exists, no live runtimes. This overrides
        /// those checks; use only after independently verifying compatibility.
        #[arg(long)]
        allow_live_runtimes: bool,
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
        #[arg(long, default_value = "10", env = "AWA_POOL_MAX", value_parser = clap::value_parser!(u32).range(1..))]
        pool_max: u32,
        /// Minimum idle connections kept open
        #[arg(long, default_value = "2", env = "AWA_POOL_MIN")]
        pool_min: u32,
        /// Seconds before an idle connection is closed
        #[arg(long, default_value = "300", env = "AWA_POOL_IDLE_TIMEOUT", value_parser = seconds(0))]
        pool_idle_timeout: u64,
        /// Maximum lifetime of a connection in seconds
        #[arg(long, default_value = "1800", env = "AWA_POOL_MAX_LIFETIME", value_parser = seconds(0))]
        pool_max_lifetime: u64,
        /// Seconds to wait when acquiring a connection
        #[arg(long, default_value = "10", env = "AWA_POOL_ACQUIRE_TIMEOUT", value_parser = seconds(1))]
        pool_acquire_timeout: u64,
        /// Seconds any one database statement from the UI may run; 0 leaves
        /// the server's setting. Bounds queries a closed or timed-out request
        /// leaves running, and the pool connections they hold.
        #[arg(
            long,
            default_value = "60",
            env = "AWA_STATEMENT_TIMEOUT",
            value_parser = clap::value_parser!(u64).range(..=MAX_STATEMENT_TIMEOUT_SECS)
        )]
        statement_timeout: u64,
        /// Cache TTL for dashboard queries in seconds
        #[arg(long, default_value = "5", env = "AWA_CACHE_TTL", value_parser = seconds(0))]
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
        /// Human-readable name identifying this instance/database.
        ///
        /// The UI is single-backend by design — run one `awa serve` per
        /// database. This name is exposed via `/api/capabilities` and
        /// rendered in the header, browser tab title, and favicon so
        /// operators with several instances open can tell them apart.
        #[arg(long, env = "AWA_INSTANCE_NAME")]
        instance_name: Option<String>,
        /// Accent color for this instance as a CSS hex value
        /// (e.g. '#0ea5e9'). Tints the UI header badge and favicon.
        #[arg(long, env = "AWA_INSTANCE_COLOR")]
        instance_color: Option<String>,
        /// Link to a peer Awa UI, as NAME=URL (repeatable).
        ///
        /// Rendered as plain links in the UI header — a zero-data-plane
        /// "switcher" between per-database instances. Example:
        /// `--peer alloydb=https://awa-alloydb.internal`.
        #[arg(long = "peer", value_name = "NAME=URL")]
        peer: Vec<String>,
    },
    /// Callback receiver subcommands
    Callbacks {
        #[command(subcommand)]
        command: CallbackCommands,
    },
    /// Inspect named contexts from ~/.config/awa/config.toml
    Context {
        #[command(subcommand)]
        command: ContextCommands,
    },
    /// Cluster readiness probe: database reachable, schema migrated, fleet heartbeats
    Health {
        /// Emit the report as JSON
        #[arg(long)]
        json: bool,
        /// Seconds to wait for the database connection
        #[arg(long, default_value = "5", value_parser = seconds(1))]
        connect_timeout: u64,
    },
}

/// Longest time, in seconds, an option may give: a century. The connection
/// pool and the cache can't add much longer ones to a clock.
const MAX_OPTION_SECS: u64 = 100 * 365 * 24 * 60 * 60;

/// PostgreSQL's `statement_timeout` is a 32-bit count of milliseconds.
const MAX_STATEMENT_TIMEOUT_SECS: u64 = i32::MAX as u64 / 1000;

/// Parses a time in whole seconds, from `min` to [`MAX_OPTION_SECS`].
fn seconds(min: u64) -> clap::builder::RangedU64ValueParser<u64> {
    clap::value_parser!(u64).range(min..=MAX_OPTION_SECS)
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
        #[arg(long, default_value = "10", env = "AWA_POOL_MAX", value_parser = clap::value_parser!(u32).range(1..))]
        pool_max: u32,
        /// Minimum idle connections kept open
        #[arg(long, default_value = "2", env = "AWA_POOL_MIN")]
        pool_min: u32,
        /// Seconds before an idle connection is closed
        #[arg(long, default_value = "300", env = "AWA_POOL_IDLE_TIMEOUT", value_parser = seconds(0))]
        pool_idle_timeout: u64,
        /// Maximum lifetime of a connection in seconds
        #[arg(long, default_value = "1800", env = "AWA_POOL_MAX_LIFETIME", value_parser = seconds(0))]
        pool_max_lifetime: u64,
        /// Seconds to wait when acquiring a connection
        #[arg(long, default_value = "10", env = "AWA_POOL_ACQUIRE_TIMEOUT", value_parser = seconds(1))]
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

#[derive(Subcommand)]
enum ContextCommands {
    /// List contexts defined in the awa config file
    List,
    /// Show one context in detail (defaults to default_context)
    Show { name: Option<String> },
}

/// Turn a migration description into one filename component.
///
/// Deliberately minimal: spaces become `_` (as they always have) and path
/// separators become `_` because they are what actually broke extraction — a
/// description containing `/` resolved to a nested directory. Nothing else is
/// touched, so every filename this tool has already published stays
/// byte-identical and re-extracting into an existing directory cannot leave two
/// files for the same version. Only v017 and v021 change, and neither could
/// previously be written at all.
fn sanitize_filename(description: &str) -> String {
    description
        .chars()
        .map(|ch| {
            if matches!(ch, ' ' | '/' | '\\') {
                '_'
            } else {
                ch
            }
        })
        .collect()
}

/// After a migration, say which lane sequences still need repair and how to
/// finish it. Read-only.
async fn print_lane_sequence_leftovers(
    pool: &sqlx::PgPool,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut problems = Vec::new();
    for (schema, _) in awa_model::storage::lane_sequence_problem_counts(pool).await? {
        problems.extend(awa_model::storage::lane_sequence_problems(pool, &schema).await?);
    }
    for next_step in awa_model::storage::lane_sequence_next_steps(
        problems.iter().map(|problem| (problem, false)),
    ) {
        eprintln!("warning: {next_step}");
    }
    Ok(())
}

/// Classify a command as read-only or mutating for context resolution.
///
/// Read-only commands may fall back to `DATABASE_URL` or `default_context`;
/// mutating commands require an explicit `--context` or `--database-url`
/// once more than one context is defined, and are confirmation-gated on
/// contexts marked `production = true`.
fn access_for(command: &Commands) -> context::Access {
    use context::Access::{Mutating, ReadOnly};
    match command {
        // `migrate` only mutates when it applies; --sql / --extract-to
        // render SQL without connecting. `--pending` is an apply-modifier
        // (it selects the range), so alone it stays Mutating; combined
        // with --sql it renders and the ReadOnly arm already wins.
        Commands::Migrate {
            sql, extract_to, ..
        } => {
            if *sql || extract_to.is_some() {
                ReadOnly
            } else {
                Mutating
            }
        }
        // Long-running servers; the UI has its own read-only enforcement.
        Commands::Serve { .. } | Commands::Callbacks { .. } => ReadOnly,
        Commands::Health { .. } | Commands::Context { .. } => ReadOnly,
        Commands::Job { command } => match command {
            JobCommands::Dump { .. } | JobCommands::DumpRun { .. } | JobCommands::List { .. } => {
                ReadOnly
            }
            JobCommands::Retry { .. }
            | JobCommands::Cancel { .. }
            | JobCommands::RetryFailed(_)
            | JobCommands::Discard { .. } => Mutating,
        },
        Commands::Queue { command } => match command {
            QueueCommands::Stats => ReadOnly,
            QueueCommands::AwaitDrain { .. } => ReadOnly,
            QueueCommands::Overrides {
                command: OverrideCommands::Show { .. },
            } => ReadOnly,
            QueueCommands::Pause { .. }
            | QueueCommands::Resume { .. }
            | QueueCommands::Drain { .. }
            | QueueCommands::Overrides { .. } => Mutating,
        },
        Commands::Control { command } => match command {
            ControlCommands::Status => ReadOnly,
            ControlCommands::Halt { .. } | ControlCommands::Resume { .. } => Mutating,
        },
        Commands::Cron { command } => match command {
            CronCommands::List | CronCommands::Plan { .. } => ReadOnly,
            CronCommands::Adopt { options, .. }
            | CronCommands::Retire { options, .. }
            | CronCommands::RetireOwner { options, .. }
            | CronCommands::Restore { options, .. }
            | CronCommands::RestoreOwner { options, .. } => {
                if options.apply {
                    Mutating
                } else {
                    ReadOnly
                }
            }
            CronCommands::Remove { .. } => Mutating,
        },
        Commands::Storage { command } => match command {
            StorageCommands::Status => ReadOnly,
            StorageCommands::LaneSequences { repair: false, .. } => ReadOnly,
            StorageCommands::ReleaseUniqueClaims { dry_run: true } => ReadOnly,
            StorageCommands::Finalize { check: true, .. } => ReadOnly,
            StorageCommands::FlipRingAuthority { check: true, .. } => ReadOnly,
            StorageCommands::Prepare { .. }
            | StorageCommands::BuildTagIndex { .. }
            | StorageCommands::PrepareQueueStorageSchema { .. }
            | StorageCommands::PrepareQueue { .. }
            | StorageCommands::LaneSequences { .. }
            | StorageCommands::Abort
            | StorageCommands::EnterMixedTransition { .. }
            | StorageCommands::Finalize { .. }
            | StorageCommands::RebuildTerminalCounters
            | StorageCommands::ReleaseUniqueClaims { .. }
            | StorageCommands::FlipRingAuthority { .. } => Mutating,
        },
        Commands::Dlq { command } => match command {
            DlqCommands::List { .. } | DlqCommands::Depth { .. } => ReadOnly,
            DlqCommands::Retry { .. }
            | DlqCommands::RetryBulk { .. }
            | DlqCommands::Move { .. }
            | DlqCommands::Purge { .. } => Mutating,
        },
        Commands::BatchOps { command } => match command {
            BatchOpsCommands::List { .. }
            | BatchOpsCommands::Get { .. }
            | BatchOpsCommands::Preview { .. } => ReadOnly,
            BatchOpsCommands::Submit { .. }
            | BatchOpsCommands::Cancel { .. }
            | BatchOpsCommands::Purge { .. } => Mutating,
        },
    }
}

/// Interactive y/N gate for mutating commands against a `production = true`
/// context. `--yes` skips it; a non-interactive stdin without `--yes`
/// refuses rather than hanging (or silently proceeding) in automation.
fn confirm_production(
    target: &context::ResolvedTarget,
    assume_yes: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::io::{BufRead, IsTerminal, Write};

    if assume_yes {
        return Ok(());
    }
    let name = target.context.as_deref().unwrap_or("<unnamed>");
    if !std::io::stdin().is_terminal() {
        return Err(format!(
            "context '{name}' is marked production = true and this command mutates the \
             database; re-run with --yes to proceed non-interactively"
        )
        .into());
    }
    eprint!("context '{name}' is marked production = true — proceed? [y/N] ");
    std::io::stderr().flush()?;
    let mut answer = String::new();
    std::io::stdin().lock().read_line(&mut answer)?;
    let answer = answer.trim().to_ascii_lowercase();
    if answer == "y" || answer == "yes" {
        Ok(())
    } else {
        Err(format!("aborted: not confirmed for production context '{name}'").into())
    }
}

/// Validate an instance accent color: '#' followed by 3, 4, 6, or 8 hex
/// digits. Rejecting anything else keeps arbitrary strings out of the UI's
/// inline styles.
fn parse_instance_color(color: &str) -> Result<String, String> {
    let trimmed = color.trim();
    let hex = trimmed.strip_prefix('#').ok_or_else(|| {
        format!("instance color must be a hex value like '#0ea5e9', got {trimmed:?}")
    })?;
    let valid_len = matches!(hex.len(), 3 | 4 | 6 | 8);
    if !valid_len || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(format!(
            "instance color must be '#' followed by 3, 4, 6, or 8 hex digits, got {trimmed:?}"
        ));
    }
    Ok(trimmed.to_string())
}

/// Parse a `--peer NAME=URL` spec into a link rendered by the UI header.
fn parse_peer_spec(spec: &str) -> Result<awa_ui::state::PeerLink, String> {
    let (name, url) = spec
        .split_once('=')
        .ok_or_else(|| format!("--peer expects NAME=URL, got {spec:?}"))?;
    let name = name.trim();
    let url = url.trim();
    if name.is_empty() {
        return Err(format!("--peer name must not be empty in {spec:?}"));
    }
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Err(format!(
            "--peer URL must start with http:// or https://, got {url:?}"
        ));
    }
    Ok(awa_ui::state::PeerLink {
        name: name.to_string(),
        url: url.to_string(),
    })
}

/// `awa context list|show` — config inspection, no database involved.
fn run_context_command(command: &ContextCommands) -> Result<(), Box<dyn std::error::Error>> {
    let loaded = context::load_from_default_path()?;
    let Some(loaded) = loaded else {
        let path = context::default_config_path()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "~/.config/awa/config.toml".to_string());
        println!("No awa config file found at {path}.");
        println!("Define [contexts.<name>] tables there to name your databases — see docs/configuration.md.");
        return Ok(());
    };
    if let Some(warning) = &loaded.warning {
        eprintln!("{warning}");
    }
    let config = &loaded.config;

    // Resolved, password-stripped display target for one context.
    let display_target = |entry: &context::ContextEntry| -> String {
        if let Some(url) = &entry.url {
            return context::redact_url(url);
        }
        let var = entry.url_env.as_deref().unwrap_or_default();
        match std::env::var(var) {
            Ok(url) => context::redact_url(&url),
            Err(_) => format!("(env {var} unset)"),
        }
    };

    match command {
        ContextCommands::List => {
            println!("# {}", loaded.path.display());
            if config.contexts.is_empty() {
                println!("No contexts defined.");
                return Ok(());
            }
            println!(
                "{:<2} {:<20} {:<11} {:<28} TARGET",
                "", "NAME", "PRODUCTION", "SOURCE"
            );
            for (name, entry) in &config.contexts {
                let default_marker = if config.default_context.as_deref() == Some(name) {
                    "*"
                } else {
                    ""
                };
                let source = entry
                    .url_env
                    .as_deref()
                    .map(|var| format!("env {var}"))
                    .unwrap_or_else(|| "url (in config file)".to_string());
                println!(
                    "{:<2} {:<20} {:<11} {:<28} {}",
                    default_marker,
                    name,
                    if entry.production { "yes" } else { "no" },
                    source,
                    display_target(entry),
                );
            }
            println!("\n* = default_context (honored by read-only commands only)");
        }
        ContextCommands::Show { name } => {
            let name = name
                .as_deref()
                .or(config.default_context.as_deref())
                .ok_or("no context name given and no default_context is set")?;
            let entry = config.contexts.get(name).ok_or_else(|| {
                format!("unknown context '{name}' — run `awa context list` to see defined contexts")
            })?;
            println!("name:        {name}");
            println!(
                "default:     {}",
                if config.default_context.as_deref() == Some(name) {
                    "yes (read-only commands only)"
                } else {
                    "no"
                }
            );
            println!(
                "production:  {}",
                if entry.production {
                    "yes (mutations require confirmation or --yes)"
                } else {
                    "no"
                }
            );
            match &entry.url_env {
                Some(var) => println!("source:      env {var}"),
                None => println!("source:      url (in config file)"),
            }
            println!("target:      {}", display_target(entry));
            println!("config:      {}", loaded.path.display());
        }
    }
    Ok(())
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

/// `submitted_by` of the batch operations `awa dlq retry-bulk` and `purge` submit.
const DLQ_SUBMITTED_BY: &str = "cli";

/// How often `--wait` reads the operation back.
const BATCH_OPERATION_WAIT_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// Submits a DLQ batch operation for the maintenance leader to apply and,
/// with `wait`, polls it until it is finalized.
async fn submit_dlq_batch_operation(
    pool: &sqlx::PgPool,
    spec: awa_model::batch_operations::BatchOperationSpec,
    filter: awa_model::JobFilter,
    all: bool,
    wait: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    use awa_model::batch_operations::{self, BatchOperationState, SubmitBatchOperation};

    let operation = batch_operations::submit_batch_operation(
        pool,
        SubmitBatchOperation {
            spec,
            filter,
            submitted_by: Some(DLQ_SUBMITTED_BY.to_string()),
            allow_all: all,
        },
    )
    .await?;
    let id = operation.id;
    println!(
        "Submitted {} batch operation {id} ({}).",
        operation.op_kind.as_str(),
        operation.state.as_str()
    );
    if !wait {
        println!(
            "The maintenance leader applies it while a worker runs; follow it with `awa batch-ops get {id}`."
        );
        return Ok(());
    }
    let operation = loop {
        let operation = batch_operations::get_batch_operation(pool, id).await?;
        if matches!(
            operation.state,
            BatchOperationState::Completed
                | BatchOperationState::Cancelled
                | BatchOperationState::Failed
        ) {
            break operation;
        }
        tokio::time::sleep(BATCH_OPERATION_WAIT_POLL).await;
    };
    println!(
        "Batch operation {id} {}: {} processed, {} skipped, {} errored.",
        operation.state.as_str(),
        operation.processed,
        operation.skipped,
        operation.errored
    );
    if let Some(last_error) = operation.last_error.as_deref() {
        println!("Last error: {last_error}");
    }
    if operation.state == BatchOperationState::Failed {
        return Err(format!("batch operation {id} failed").into());
    }
    Ok(())
}

fn parse_batch_operation_spec(
    op_kind: &str,
    spec: &str,
) -> Result<awa_model::batch_operations::BatchOperationSpec, Box<dyn std::error::Error>> {
    let kind = awa_model::batch_operations::BatchOperationKind::try_from(op_kind)?;
    let mut spec: serde_json::Map<String, serde_json::Value> = serde_json::from_str(spec)?;
    if spec.contains_key("op_kind") {
        return Err("the spec must not repeat op_kind; pass it with --op-kind".into());
    }
    spec.insert("op_kind".to_string(), kind.as_str().into());
    Ok(serde_json::from_value(serde_json::Value::Object(spec))?)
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
    RetryFailed(RetryFailedArgs),
    /// Discard failed jobs by kind
    Discard {
        #[arg(long)]
        kind: String,
    },
    /// List jobs, newest first
    List {
        #[command(flatten)]
        filter: FilterArgs,
        /// Only dead-lettered jobs (true) or none of them (false).
        #[arg(long)]
        dead_lettered: Option<bool>,
        /// Jobs with a smaller id: the last id of the previous page.
        #[arg(long)]
        before_id: Option<i64>,
        #[arg(long, default_value = "20")]
        limit: i64,
    },
}

/// A job filter (ADR-049), shared by `job list` and the DLQ commands.
#[derive(clap::Args, Debug, Clone, Default)]
struct FilterArgs {
    #[arg(long)]
    kind: Option<String>,
    #[arg(long)]
    queue: Option<String>,
    /// Repeat for jobs carrying all of the tags.
    #[arg(long = "tag")]
    tags: Vec<String>,
    /// Repeat for jobs in any of the states.
    #[arg(long = "state")]
    states: Vec<String>,
    /// Comma-separated, or repeated.
    #[arg(long = "id", value_delimiter = ',')]
    ids: Vec<i64>,
    /// RFC 3339 time; jobs created at or after it.
    #[arg(long)]
    created_at_gte: Option<DateTime<Utc>>,
    /// RFC 3339 time; jobs created before it.
    #[arg(long)]
    created_at_lt: Option<DateTime<Utc>>,
    /// Jobs enqueued by this cron schedule.
    #[arg(long = "cron")]
    cron_name: Option<String>,
    /// Dead-lettered jobs with this DLQ reason; implies dead-lettered.
    #[arg(long = "reason")]
    dlq_reason: Option<String>,
}

impl FilterArgs {
    fn job_filter(&self) -> Result<awa_model::JobFilter, Box<dyn std::error::Error>> {
        let mut states = Vec::with_capacity(self.states.len());
        for state in &self.states {
            states.push(state.parse::<awa_model::JobState>()?);
        }
        Ok(awa_model::JobFilter {
            kind: self.kind.clone(),
            queue: self.queue.clone(),
            ids: (!self.ids.is_empty()).then(|| self.ids.clone()),
            created_at_gte: self.created_at_gte,
            created_at_lt: self.created_at_lt,
            cron_name: self.cron_name.clone(),
            dlq_reason: self.dlq_reason.clone(),
            ..Default::default()
        }
        .tags(self.tags.clone())
        .states(states))
    }
}

#[derive(Subcommand)]
enum DlqCommands {
    /// List rows in the Dead Letter Queue
    List {
        #[command(flatten)]
        filter: FilterArgs,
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
    /// Submit a batch operation retrying the DLQ rows matching the filter
    RetryBulk {
        #[command(flatten)]
        filter: FilterArgs,
        /// Retry every row in the DLQ when no filter is provided.
        /// Required without a filter to guard against accidentally reviving
        /// the entire DLQ.
        #[arg(long)]
        all: bool,
        /// Wait for the batch operation to finish and print its counters
        #[arg(long)]
        wait: bool,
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
    },
    /// Submit a batch operation purging (deleting) the DLQ rows matching the filter
    Purge {
        #[command(flatten)]
        filter: FilterArgs,
        /// Purge every row in the DLQ when no filter is provided.
        /// Required without a filter to guard against accidentally wiping
        /// the DLQ.
        #[arg(long)]
        all: bool,
        /// Wait for the batch operation to finish and print its counters
        #[arg(long)]
        wait: bool,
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
        /// Operation kind: set_priority, move_queue, retry, cancel, discard,
        /// move_to_dlq, retry_from_dlq or purge_dlq
        #[arg(long)]
        op_kind: String,
        /// JSON spec, e.g. '{"priority":1}', '{"queue":"escalations"}' or
        /// '{"reason":"triage"}' for move_to_dlq; '{}' for the other kinds
        #[arg(long, default_value = "{}")]
        spec: String,
        /// JSON filter, e.g. '{"queue":"default"}'
        #[arg(long, default_value = "{}")]
        filter: String,
    },
    /// Submit a batch operation
    Submit {
        /// Operation kind: set_priority, move_queue, retry, cancel, discard,
        /// move_to_dlq, retry_from_dlq or purge_dlq
        #[arg(long)]
        op_kind: String,
        /// JSON spec, e.g. '{"priority":1}', '{"queue":"escalations"}' or
        /// '{"reason":"triage"}' for move_to_dlq; '{}' for the other kinds
        #[arg(long, default_value = "{}")]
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
        #[arg(long, default_value = "1000", value_parser = clap::value_parser!(i64).range(1..))]
        limit: i64,
    },
}

#[derive(Args)]
struct CronActionOptions {
    /// Commit the displayed operation; omitted means dry-run
    #[arg(long)]
    apply: bool,
    /// Audit label for the operator
    #[arg(long, default_value = "cli")]
    actor: String,
}

#[derive(Subcommand)]
enum CronCommands {
    /// Explain reconciliation for an owner using fresh runtime declarations
    Plan {
        owner: String,
        #[arg(long)]
        manifest: Option<std::path::PathBuf>,
    },
    /// Explicitly adopt an unowned schedule or transfer from --expected-owner
    Adopt {
        name: String,
        owner: String,
        #[arg(long)]
        expected_owner: Option<String>,
        #[command(flatten)]
        options: CronActionOptions,
    },
    /// Retire a schedule, preserving its durable tombstone
    Retire {
        name: String,
        #[command(flatten)]
        options: CronActionOptions,
    },
    /// Explicitly decommission an owner, including when no runtime is live
    RetireOwner {
        owner: String,
        #[command(flatten)]
        options: CronActionOptions,
    },
    /// Restore a retired schedule from now, without replaying retired time
    Restore {
        name: String,
        #[command(flatten)]
        options: CronActionOptions,
    },
    /// Restore all retired schedules belonging to an owner, from now
    RestoreOwner {
        owner: String,
        #[command(flatten)]
        options: CronActionOptions,
    },
    /// List all registered cron job schedules
    List,
    /// Remove a cron job schedule by name
    Remove { name: String },
}

#[derive(Subcommand)]
enum StorageCommands {
    /// Show the current storage transition state
    Status,
    /// Build the queue-storage tag indexes (ADR-049); run as the migrator
    BuildTagIndex {
        /// Build populated ring partitions now with CREATE INDEX
        /// CONCURRENTLY, instead of waiting for pruning to empty them. Holds
        /// back vacuum and blocks pruning of each partition while it builds.
        #[arg(long)]
        now: bool,
        /// Keep passing until every index exists, sleeping between passes.
        #[arg(long)]
        wait: bool,
        /// Seconds between passes with --wait.
        #[arg(long, default_value = "60")]
        interval_secs: u64,
    },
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
        #[arg(long, default_value_t = 8)]
        claim_slot_count: u32,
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
        /// Match the runtime's queue-storage stripe count. Deprecated: use
        /// --enqueue-shards for a hot queue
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
    /// Flip the #371 ring-cursor authority `columns -> ledger` for a
    /// queue-storage schema (one-way, idempotent).
    ///
    /// After a rolling 0.6 -> 0.7 upgrade the ring cursors run in `columns`
    /// (compat) mode so a mixed fleet is safe. Once every worker is on 0.7,
    /// flipping to `ledger` mode enables the dead-tuple-free rotation of
    /// #371. Refuses if any fresh-heartbeat runtime is not known to be
    /// flip-aware (an old or pre-flip binary may still be reading the compat
    /// columns) unless `--force` is given. The maintenance loop also
    /// auto-flips once the fleet has been fully 0.7 for a stable period.
    FlipRingAuthority {
        /// Queue-storage schema to flip.
        #[arg(long, default_value = "awa")]
        schema: String,
        /// Print the authority + fleet flip-readiness and exit without
        /// changing anything. Exits 0 when a flip would be allowed, 2 when
        /// blocking runtimes remain.
        #[arg(long, conflicts_with = "force")]
        check: bool,
        /// Flip even while fresh-heartbeat runtimes are not known to be
        /// flip-aware. Only safe once you have confirmed no pre-flip binary
        /// is live.
        #[arg(long)]
        force: bool,
    },
}

#[derive(Subcommand)]
enum QueueCommands {
    /// Pause a queue
    Pause { queue: String },
    /// Resume a queue
    Resume { queue: String },
    /// Drain a queue (cancel all pending jobs)
    Drain { queue: String },
    /// Show queue statistics
    Stats,
    /// Wait until no job is running, then exit 0. For deploys and upgrade
    /// windows: pause the queues or stop the producers first, then wait
    /// here. Exits 2 if --timeout passes first.
    AwaitDrain {
        /// Watch only this queue (repeatable). Default: every queue.
        #[arg(long = "queue", value_name = "QUEUE")]
        queues: Vec<String>,
        /// Give up after this many seconds. Default: wait without limit.
        #[arg(long)]
        timeout: Option<u64>,
        /// Also wait until no job is ready to run or waiting for a retry.
        #[arg(long)]
        ready: bool,
        /// Also wait until no job is waiting for an external callback.
        #[arg(long)]
        waiting_external: bool,
        /// Seconds between two readings.
        #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u64).range(1..))]
        poll_interval: u64,
    },
    /// Manage live runtime overrides for a queue (applied without restarts)
    Overrides {
        #[command(subcommand)]
        command: OverrideCommands,
    },
}

#[derive(Subcommand)]
enum OverrideCommands {
    /// Set the override state for a queue. Flags you pass become the new
    /// override set; omitted flags are cleared (whole-state semantics —
    /// run `show` first when adjusting one knob). Workers apply changes
    /// within their refresh cadence (~10s), no restart needed.
    Set {
        queue: String,
        /// Override the dispatch poll interval, in milliseconds
        #[arg(long)]
        poll_interval_ms: Option<i32>,
        /// Override the claim batch size
        #[arg(long)]
        claim_batch_size: Option<i32>,
        /// Override the rate limit each runtime enforces on its own
        /// (jobs/second). Enables one on a queue built without it.
        #[arg(long)]
        rate_limit: Option<f64>,
        /// Override the burst for the per-runtime rate limit (default
        /// ceil(rate))
        #[arg(long)]
        rate_burst: Option<i32>,
        /// Override the rate limit across every live runtime serving the
        /// queue (jobs/second). Each runtime enforces its share.
        #[arg(long)]
        fleet_rate_limit: Option<f64>,
        /// Override the burst for the fleet rate limit (default ceil(rate))
        #[arg(long)]
        fleet_rate_burst: Option<i32>,
        /// Override the per-attempt deadline, in milliseconds (cannot cross
        /// the zero boundary — claim mode is fixed at startup)
        #[arg(long)]
        deadline_ms: Option<i64>,
        /// Why the overrides changed, recorded with them
        #[arg(long)]
        reason: Option<String>,
        /// Who changed them, recorded with them (default "cli")
        #[arg(long)]
        by: Option<String>,
    },
    /// Clear every override — workers revert to builder-configured values
    Clear {
        queue: String,
        /// Why the overrides were cleared, recorded with the change
        #[arg(long)]
        reason: Option<String>,
        /// Who cleared them (default "cli")
        #[arg(long)]
        by: Option<String>,
    },
    /// Show the current override state
    Show {
        queue: String,
        #[arg(long)]
        json: bool,
    },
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
async fn main() {
    // Errors render through Display, not the derive(Debug) shape: operator
    // guidance (e.g. the ADR-037 migrate-gate message naming the finalize
    // steps) lives in the Display impls and must reach the terminal.
    if let Err(err) = run().await {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

/// How long a CLI command waits for its pending queue wake-ups to be sent
/// before the process exits.
const CLI_WAKEUP_FLUSH_TIMEOUT: Duration = Duration::from_secs(1);

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    // `awa context ...` inspects the config file only — no database.
    if let Commands::Context { command } = &cli.command {
        return run_context_command(command);
    }

    // An explicit --database-url is the documented highest-priority override
    // and must stay usable as the escape hatch even when the context config
    // itself is broken (typo, permissions): downgrade a load failure to a
    // warning in that case rather than aborting. Without the flag, a broken
    // config is fatal — silently ignoring it could route a command at the
    // wrong database via the DATABASE_URL fallback.
    let loaded_config = match context::load_from_default_path() {
        Ok(loaded) => loaded,
        Err(error) if cli.database_url.is_some() => {
            eprintln!(
                "warning: ignoring unreadable context config (--database-url given): {error}"
            );
            None
        }
        Err(error) => return Err(error),
    };
    if let Some(warning) = loaded_config.as_ref().and_then(|l| l.warning.as_deref()) {
        eprintln!("{warning}");
    }
    let access = access_for(&cli.command);

    // Resolve the database target lazily — some commands (migrate --sql)
    // don't need a DB. Resolution order: --database-url > --context/
    // AWA_CONTEXT > DATABASE_URL env > default_context, with the read/write
    // asymmetry and production gate enforced in `context` (#437). The
    // password-stripped target is echoed to stderr before acting. Memoized
    // so commands that connect twice (migrate --pending) echo and confirm
    // once.
    let resolved_db: std::cell::OnceCell<String> = std::cell::OnceCell::new();
    let resolve_db = || -> Result<String, Box<dyn std::error::Error>> {
        if let Some(url) = resolved_db.get() {
            return Ok(url.clone());
        }
        let env_database_url = std::env::var("DATABASE_URL").ok();
        let target = context::resolve_target(
            cli.database_url.as_deref(),
            cli.context.as_deref(),
            env_database_url.as_deref(),
            loaded_config.as_ref().map(|l| &l.config),
            access,
            |var| std::env::var(var).ok(),
        )?;
        eprintln!("{}", target.describe());
        if access == context::Access::Mutating && target.production {
            confirm_production(&target, cli.yes)?;
        }
        Ok(resolved_db.get_or_init(|| target.url).clone())
    };

    match cli.command {
        Commands::Migrate {
            extract_to,
            sql,
            from,
            to,
            version,
            pending,
            allow_live_runtimes,
            no_transaction,
        } => {
            // `--from` / `--to` / `--version` select a *range to render*. The
            // apply path has no range: it always brings the database to
            // CURRENT_VERSION, so honouring them silently would apply far more
            // than the operator asked for (`--to 20` on a v1 database applied
            // v1..v43). Refuse instead of guessing. `--pending` is different —
            // it derives the range from the database and is the apply default.
            let applying = !sql && extract_to.is_none();
            if applying {
                let selectors = [
                    from.map(|_| "--from"),
                    to.map(|_| "--to"),
                    version.map(|_| "--version"),
                ];
                let named: Vec<&str> = selectors.into_iter().flatten().collect();
                if !named.is_empty() {
                    eprintln!(
                        "error: {} select a range to render, not a range to apply. \
                         Add --sql or --extract-to to render that range, or drop the \
                         flag to migrate the database to v{}.",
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
                let db_url = resolve_db()?;
                let pool = PgPoolOptions::new()
                    .max_connections(2)
                    .connect(&db_url)
                    .await?;
                // `current_version` normalizes legacy pre-0.4 numbering (fine
                // on this mutation-adjacent path, per #392) but is now bounded
                // so it never rewrites a schema newer than the binary — it
                // returns the raw version untouched. Refuse that loudly rather
                // than silently reporting "up to date" (#392).
                let db_version = awa_model::migrations::current_version(&pool).await?;
                if db_version > current_version {
                    eprintln!(
                        "error: schema is at v{db_version} but this binary supports up to \
                         v{current_version} — upgrade the awa binaries (see \
                         docs/upgrade-0.6-to-0.7.md); refusing to migrate a newer schema"
                    );
                    std::process::exit(1);
                }
                (db_version, current_version)
            } else {
                (from.unwrap_or(0), to.unwrap_or(current_version))
            };

            // An up-to-date database still goes through the runner when applying:
            // it repairs a deleted control row.
            if range_from >= range_to && !(pending && applying) {
                if pending {
                    println!("Schema is up to date (version {range_from}).");
                } else {
                    eprintln!("No migrations in range ({range_from}, {range_to}].");
                }
                return Ok(());
            }

            let selected = awa_model::migrations::migration_sql_range(range_from, range_to);

            if selected.is_empty() && !applying {
                println!("No migrations matched the selected range.");
                return Ok(());
            }

            if sql {
                // Print to stdout — no DB required.
                //
                // Wrapped in one transaction taking the same advisory lock the
                // built-in runner takes, so `awa migrate --sql | psql` is
                // atomic and serialized exactly like `awa migrate`. Without the
                // wrapper psql runs in autocommit and a failure part-way leaves
                // a half-migrated schema. `--no-transaction` opts out for
                // runners that own the transaction boundary themselves.
                //
                // The wrapper makes the failure harmless but not *visible*:
                // plain psql reports the error, fails every later statement,
                // turns the trailing COMMIT into a rollback — and still exits 0.
                // The header tells the operator to pass ON_ERROR_STOP so a
                // deploy script can actually detect the rollback.
                if !no_transaction {
                    println!(
                        "-- Generated by `awa migrate --sql`. Applies as one \
                         all-or-nothing transaction;\n\
                         -- the advisory lock serializes it against a concurrent \
                         `awa migrate`.\n\
                         -- With psql, pass -v ON_ERROR_STOP=1. Without it psql exits 0 \
                         even though\n\
                         -- the transaction rolled back, so a deploy script sees a \
                         failed migration as success.\n\
                         -- Pass --no-transaction if your migration runner opens \
                         its own transaction.\nBEGIN;\nSELECT pg_advisory_xact_lock({});\n",
                        awa_model::migrations::MIGRATION_LOCK_KEY
                    );
                }
                for (v, description, sql_text) in &selected {
                    println!("-- Migration V{v}: {description}\n{sql_text}\n");
                }
                if !no_transaction {
                    println!("COMMIT;");
                }
            } else if let Some(dir) = extract_to {
                // Build every path before writing anything: a description
                // containing a path separator used to turn into a nested path
                // and abort the run part-way, leaving a partial — and silently
                // unusable — extraction on disk (v017's description contains
                // `/`, so this failed for every range reaching v017).
                let planned: Vec<(String, &String)> = selected
                    .iter()
                    .map(|(v, description, sql_text)| {
                        (
                            format!("{dir}/V{v}__{}.sql", sanitize_filename(description)),
                            sql_text,
                        )
                    })
                    .collect();
                let mut seen = std::collections::HashSet::new();
                for (path, _) in &planned {
                    if !seen.insert(path.clone()) {
                        eprintln!("error: two migrations would extract to {path}");
                        std::process::exit(1);
                    }
                }
                std::fs::create_dir_all(&dir)?;
                for (path, sql_text) in &planned {
                    std::fs::write(path, sql_text)
                        .map_err(|err| format!("writing {path}: {err}"))?;
                    println!("Extracted: {path}");
                }
            } else {
                // Default: apply migrations to DB (sequential DDL). The plan
                // line and per-migration timing are emitted as tracing `info!`
                // events from `apply_migrations` (see the subscriber init).
                let db_url = resolve_db()?;
                let pool = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&db_url)
                    .await?;
                let options = awa_model::migrations::MigrateOptions {
                    allow_live_runtimes,
                };
                awa_model::migrations::run_with_options(&pool, options).await?;
                if pending && selected.is_empty() {
                    println!("Schema is up to date (version {range_from}).");
                } else {
                    println!("Migrations applied successfully.");
                }
                print_lane_sequence_leftovers(&pool).await?;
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
            instance_name,
            instance_color,
            peer,
        } => {
            // Validate identity flags before touching the database so a
            // typo'd color or peer spec fails fast.
            let instance = awa_ui::state::InstanceIdentity {
                name: instance_name
                    .map(|name| name.trim().to_string())
                    .filter(|name| !name.is_empty()),
                color: instance_color
                    .as_deref()
                    .map(parse_instance_color)
                    .transpose()?,
                peers: peer
                    .iter()
                    .map(|spec| parse_peer_spec(spec))
                    .collect::<Result<Vec<_>, _>>()?,
            };
            let db_url = resolve_db()?;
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
            let app = awa_ui::router_with_identity(
                pool,
                cache_duration,
                callback_hmac_secret,
                read_only_mode,
                instance,
            )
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

            let db_url = resolve_db()?;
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

        Commands::Health {
            json,
            connect_timeout,
        } => {
            let db_url = resolve_db()?;
            let pool_result = PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(Duration::from_secs(connect_timeout))
                .connect(&db_url)
                .await;

            let report = match pool_result {
                Ok(pool) => {
                    health::probe_with_timeout(&pool, Duration::from_secs(connect_timeout)).await
                }
                Err(_) => health::unreachable_report(),
            };

            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!("{}", health::render_human(&report));
            }
            if !report.ready {
                std::process::exit(1);
            }
        }

        // Most remaining CLI commands are single-shot (one query, then exit)
        // so a small pool is sufficient. `storage prepare-queue-storage-schema`
        // is the exception: it acquires an advisory-lock connection and then
        // runs DDL via the same pool, which deadlocks at max_connections=1.
        // Allow up to 4 connections so the lock connection and the DDL
        // executor coexist.
        command => {
            let db_url = resolve_db()?;
            let pool = PgPoolOptions::new()
                .max_connections(4)
                .connect(&db_url)
                .await?;

            // Run the command in a block so its queue wake-ups are sent
            // whether it succeeds or fails after earlier work committed.
            let outcome: Result<(), Box<dyn std::error::Error>> = async {
            match command {
                Commands::Migrate { .. }
                | Commands::Serve { .. }
                | Commands::Callbacks { .. }
                | Commands::Health { .. }
                | Commands::Context { .. } => {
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

                    JobCommands::RetryFailed(RetryFailedArgs { kind, queue }) => {
                        let outcome = if let Some(kind) = kind {
                            awa_model::admin::retry_failed_by_kind(&pool, &kind).await?
                        } else if let Some(queue) = queue {
                            awa_model::admin::retry_failed_by_queue(&pool, &queue).await?
                        } else {
                            unreachable!("clap requires exactly one retry-failed filter")
                        };
                        let retried = outcome.retried.len() as u64;
                        let mut message = format!("Retried {retried} failed jobs");
                        if outcome.matched != retried {
                            let dropped = outcome.matched.saturating_sub(retried);
                            message.push_str(&format!(
                                " (matched {}; {dropped} raced or pruned)",
                                outcome.matched
                            ));
                        }
                        if let Some(pruned) = outcome.pruned_failed_count {
                            if pruned > 0 {
                                message.push_str(&format!(
                                    "; {pruned} failed rows have been pruned past retention \
                                     and are no longer retryable"
                                ));
                            }
                        }
                        println!("{message}");
                    }

                    JobCommands::Discard { kind } => {
                        let count = awa_model::admin::discard_failed(&pool, &kind).await?;
                        println!("Discarded {count} failed jobs of kind '{kind}'");
                    }

                    JobCommands::List {
                        filter,
                        dead_lettered,
                        before_id,
                        limit,
                    } => {
                        let mut filter = filter.job_filter()?;
                        filter.dead_lettered = dead_lettered;
                        let jobs = awa_model::admin::find_jobs(
                            &pool,
                            &filter,
                            awa_model::JobPage { before_id, limit },
                        )
                        .await?;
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
                            if let Some(last) = jobs.last() {
                                println!("Next page: --before-id {}", last.id);
                            }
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
                            filter,
                            before_id,
                            before_dlq_at,
                            limit,
                        } => {
                            let rows = awa_model::dlq::find_dlq(
                                &pool,
                                &filter.job_filter()?,
                                awa_model::DlqPage {
                                    before_dlq_at,
                                    before_id,
                                    limit,
                                },
                            )
                            .await?;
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
                        DlqCommands::RetryBulk { filter, all, wait } => {
                            submit_dlq_batch_operation(
                                &pool,
                                awa_model::batch_operations::BatchOperationSpec::RetryFromDlq,
                                filter.job_filter()?,
                                all,
                                wait,
                            )
                            .await?;
                        }
                        DlqCommands::Move {
                            kind,
                            queue,
                            reason,
                            all,
                        } => {
                            let count = awa_model::dlq::bulk_move_failed_to_dlq(
                                &pool,
                                kind.as_deref(),
                                queue.as_deref(),
                                &reason,
                                all,
                            )
                            .await?;
                            // Emit the same `awa.job.dlq_moved` counter the
                            // executor uses for automatic routing, so dashboards
                            // and alerting see admin bulk moves too.
                            metrics.record_dlq_moved_bulk(
                                kind.as_deref(),
                                queue.as_deref(),
                                &reason,
                                count,
                            );
                            println!("Moved {count} failed jobs into the DLQ.");
                        }
                        DlqCommands::Purge { filter, all, wait } => {
                            submit_dlq_batch_operation(
                                &pool,
                                awa_model::batch_operations::BatchOperationSpec::PurgeDlq,
                                filter.job_filter()?,
                                all,
                                wait,
                            )
                            .await?;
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
                                ..Default::default()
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
                    BatchOpsCommands::Purge { before, limit } => {
                        let purged = awa_model::batch_operations::purge_batch_operations_before(
                            &pool, before, limit,
                        )
                        .await?;
                        println!("Purged {purged} batch operations.");
                    }
                },

                Commands::Cron { command } => match command {
                    CronCommands::Plan { owner, manifest } => {
                        let plan = if let Some(path) = manifest {
                            let jobs = serde_json::from_slice::<Vec<awa_model::PeriodicJob>>(
                                &std::fs::read(path)?,
                            )?;
                            awa_model::cron_reconciliation::preview(&pool, &owner, &jobs).await?
                        } else {
                            awa_model::cron_reconciliation::plan(&pool, &owner).await?
                        };
                        println!("{}", serde_json::to_string_pretty(&plan)?);
                    }
                    CronCommands::Adopt {
                        name,
                        owner,
                        expected_owner,
                        options,
                    } => {
                        let action = awa_model::cron_reconciliation::CronOwnerAction::Adopt {
                            name,
                            owner_id: owner,
                            expected_owner,
                        };
                        println!(
                            "{}",
                            serde_json::to_string_pretty(
                                &awa_model::cron_reconciliation::operate(
                                    &pool,
                                    action,
                                    &options.actor,
                                    options.apply
                                )
                                .await?
                            )?
                        );
                    }
                    CronCommands::Retire { name, options } => {
                        let action =
                            awa_model::cron_reconciliation::CronOwnerAction::Retire { name };
                        println!(
                            "{}",
                            serde_json::to_string_pretty(
                                &awa_model::cron_reconciliation::operate(
                                    &pool,
                                    action,
                                    &options.actor,
                                    options.apply
                                )
                                .await?
                            )?
                        );
                    }
                    CronCommands::RetireOwner { owner, options } => {
                        let action = awa_model::cron_reconciliation::CronOwnerAction::RetireOwner {
                            owner_id: owner,
                        };
                        println!(
                            "{}",
                            serde_json::to_string_pretty(
                                &awa_model::cron_reconciliation::operate(
                                    &pool,
                                    action,
                                    &options.actor,
                                    options.apply
                                )
                                .await?
                            )?
                        );
                    }
                    CronCommands::Restore { name, options } => {
                        let action =
                            awa_model::cron_reconciliation::CronOwnerAction::Restore { name };
                        println!(
                            "{}",
                            serde_json::to_string_pretty(
                                &awa_model::cron_reconciliation::operate(
                                    &pool,
                                    action,
                                    &options.actor,
                                    options.apply
                                )
                                .await?
                            )?
                        );
                    }
                    CronCommands::RestoreOwner { owner, options } => {
                        let action =
                            awa_model::cron_reconciliation::CronOwnerAction::RestoreOwner {
                                owner_id: owner,
                            };
                        println!(
                            "{}",
                            serde_json::to_string_pretty(
                                &awa_model::cron_reconciliation::operate(
                                    &pool,
                                    action,
                                    &options.actor,
                                    options.apply
                                )
                                .await?
                            )?
                        );
                    }
                    CronCommands::List => {
                        let schedules = awa_model::cron::list_cron_jobs(&pool).await?;
                        if schedules.is_empty() {
                            println!("No cron job schedules found.");
                        } else {
                            println!(
                                "{:<25} {:<20} {:<12} {:<12} {:<25} {:<10}",
                                "NAME",
                                "CRON",
                                "TIMEZONE",
                                "MISSED",
                                "KIND",
                                "QUEUE / OWNER / STATE"
                            );
                            for s in &schedules {
                                println!(
                                    "{:<25} {:<20} {:<12} {:<12} {:<25} {:<10}",
                                    s.name,
                                    s.cron_expr,
                                    s.timezone,
                                    s.missed_fire_policy,
                                    s.kind,
                                    format!(
                                        "{} / {} / {}",
                                        s.queue,
                                        s.owner_id.as_deref().unwrap_or("unowned"),
                                        if s.retired_at.is_some() {
                                            "retired"
                                        } else if s.paused_at.is_some() {
                                            "paused"
                                        } else {
                                            "active"
                                        }
                                    ),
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
                        let tag_indexes = awa_model::tag_index::tag_index_status(&pool).await?;
                        let valid = tag_indexes
                            .iter()
                            .filter(|status| {
                                status.state == awa_model::tag_index::TagIndexState::Valid
                            })
                            .count();
                        // Stdout stays one JSON document; the hint goes to
                        // stderr.
                        let mut json = serde_json::to_value(&report)?;
                        if let Some(object) = json.as_object_mut() {
                            object.insert(
                                "tag_indexes".to_string(),
                                serde_json::json!({
                                    "valid": valid,
                                    "total": tag_indexes.len(),
                                }),
                            );
                        }
                        println!("{}", serde_json::to_string_pretty(&json)?);
                        if valid < tag_indexes.len() {
                            eprintln!(
                                "Tag indexes: {valid} of {} built; run `awa storage \
                                 build-tag-index` as the migrator.",
                                tag_indexes.len()
                            );
                        }
                    }
                    StorageCommands::BuildTagIndex {
                        now,
                        wait,
                        interval_secs,
                    } => {
                        let mode = if now {
                            awa_model::tag_index::BuildMode::Now
                        } else {
                            awa_model::tag_index::BuildMode::WhenEmpty
                        };
                        loop {
                            let pass = awa_model::tag_index::build_tag_indexes(&pool, mode).await?;
                            println!(
                                "Tag indexes: {} built, {} repaired, {} already valid, {} waiting \
                                 for pruning to empty their partition.",
                                pass.built,
                                pass.repaired,
                                pass.already_valid,
                                pass.waiting.len()
                            );
                            if pass.complete() || !wait {
                                if !pass.complete() {
                                    println!(
                                        "Run again later, add --wait to keep going, or --now to \
                                         build populated partitions concurrently."
                                    );
                                }
                                break;
                            }
                            tokio::time::sleep(std::time::Duration::from_secs(interval_secs)).await;
                        }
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
                        claim_slot_count,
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
                            claim_slot_count: claim_slot_count as usize,
                            ..Default::default()
                        })?;
                        if reset {
                            sqlx::query(awa_model::audited_sql(format!(
                                "DROP SCHEMA IF EXISTS {schema} CASCADE"
                            )))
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
                                "claim_slot_count": claim_slot_count,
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
                    StorageCommands::FlipRingAuthority {
                        schema,
                        check,
                        force,
                    } => {
                        let status =
                            awa_model::storage::ring_authority_status(&pool, &schema).await?;
                        if check {
                            println!(
                                "schema '{schema}': authority={} live={} flip_aware={} blocking={}",
                                status.authority,
                                status.live_instances,
                                status.flip_aware_instances,
                                status.blocking_instances,
                            );
                            if status.authority == "ledger" {
                                println!("already flipped to ledger authority");
                            } else if status.blocking_instances > 0 {
                                eprintln!(
                                    "{} fresh runtime(s) are not known to be flip-aware; \
                                     roll the whole fleet to 0.7 (or use --force)",
                                    status.blocking_instances
                                );
                                std::process::exit(2);
                            } else {
                                println!("ready to flip: no blocking runtimes");
                            }
                        } else {
                            let result =
                                awa_model::storage::flip_ring_authority(&pool, &schema, force)
                                    .await?;
                            eprintln!(
                                "ring-cursor authority for schema '{schema}' is now '{result}' \
                                 (was '{}'){}",
                                status.authority,
                                if force { " [--force]" } else { "" },
                            );
                        }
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
                    QueueCommands::Drain { queue } => {
                        let count = awa_model::admin::drain_queue(&pool, &queue).await?;
                        println!("Drained {count} jobs from queue '{queue}'");
                    }
                    QueueCommands::Overrides { command } => match command {
                        OverrideCommands::Set {
                            queue,
                            poll_interval_ms,
                            claim_batch_size,
                            rate_limit,
                            rate_burst,
                            fleet_rate_limit,
                            fleet_rate_burst,
                            deadline_ms,
                            reason,
                            by,
                        } => {
                            let overrides = awa_model::admin::QueueRuntimeOverrides {
                                poll_interval_ms,
                                claim_batch_size,
                                rate_limit,
                                deadline_ms,
                                rate_burst,
                                fleet_rate_limit,
                                fleet_rate_burst,
                            };
                            let audit = awa_model::admin::QueueRuntimeOverrideAudit {
                                updated_by: Some(by.unwrap_or_else(|| "cli".to_string())),
                                reason,
                            };
                            let revision = awa_model::admin::set_queue_runtime_overrides_audited(
                                &pool, &queue, &overrides, &audit,
                            )
                            .await?;
                            println!(
                                "Overrides set for queue '{queue}' (revision {revision}): {}",
                                serde_json::to_string(&overrides)?
                            );
                            println!(
                                "Workers apply them within their refresh cadence (~10s); \
                                 `awa queue overrides show {queue}` reports which have."
                            );
                        }
                        OverrideCommands::Clear { queue, reason, by } => {
                            let audit = awa_model::admin::QueueRuntimeOverrideAudit {
                                updated_by: Some(by.unwrap_or_else(|| "cli".to_string())),
                                reason,
                            };
                            let revision =
                                awa_model::admin::clear_queue_runtime_overrides_audited(
                                    &pool, &queue, &audit,
                                )
                                .await?;
                            println!(
                                "Overrides cleared for queue '{queue}' (revision {revision}) \
                                 — workers revert to builder values."
                            );
                        }
                        OverrideCommands::Show { queue, json } => {
                            let state =
                                awa_model::admin::queue_runtime_override_state(&pool, &queue)
                                    .await?;
                            let application = awa_model::admin::queue_override_application(
                                &pool,
                                &queue,
                                state.as_ref().map_or(0, |state| state.revision),
                            )
                            .await?;
                            if json {
                                println!(
                                    "{}",
                                    serde_json::to_string_pretty(&serde_json::json!({
                                        "state": state,
                                        "application": application,
                                    }))?
                                );
                            } else {
                                print_queue_overrides(&queue, state.as_ref(), &application);
                            }
                        }
                    },
                    QueueCommands::AwaitDrain {
                        queues,
                        timeout,
                        ready,
                        waiting_external,
                        poll_interval,
                    } => {
                        let target = drain_wait::DrainTarget {
                            queues,
                            ready,
                            waiting_external,
                        };
                        let timeout = timeout.map(Duration::from_secs);
                        match drain_wait::await_drain(
                            &pool,
                            &target,
                            timeout,
                            Duration::from_secs(poll_interval),
                        )
                        .await?
                        {
                            drain_wait::DrainOutcome::Drained => println!("drained"),
                            drain_wait::DrainOutcome::TimedOut(left) => {
                                eprintln!(
                                    "{}",
                                    drain_wait::timed_out_message(
                                        left,
                                        &target,
                                        timeout.unwrap_or_default()
                                    )
                                );
                                std::process::exit(2);
                            }
                        }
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

fn print_queue_overrides(
    queue: &str,
    state: Option<&awa_model::admin::QueueRuntimeOverrideState>,
    application: &awa_model::admin::QueueOverrideApplication,
) {
    match state {
        None => println!("queue '{queue}' has no control-plane row (no overrides)."),
        Some(state) => {
            let overrides = &state.overrides;
            println!("queue '{queue}' overrides (revision {}):", state.revision);
            println!("  poll_interval_ms:  {:?}", overrides.poll_interval_ms);
            println!("  claim_batch_size:  {:?}", overrides.claim_batch_size);
            println!("  rate_limit:        {:?}", overrides.rate_limit);
            println!("  rate_burst:        {:?}", overrides.rate_burst);
            println!("  fleet_rate_limit:  {:?}", overrides.fleet_rate_limit);
            println!("  fleet_rate_burst:  {:?}", overrides.fleet_rate_burst);
            println!("  deadline_ms:       {:?}", overrides.deadline_ms);
            if let Some(updated_at) = state.updated_at {
                println!(
                    "  updated:           {updated_at} by {} ({})",
                    state.updated_by.as_deref().unwrap_or("unknown"),
                    state.reason.as_deref().unwrap_or("no reason given"),
                );
            }
        }
    }
    println!(
        "applied by {} of {} live runtimes",
        application.applied_current, application.live_runtimes
    );
    for runtime in &application.runtimes {
        let host = runtime.hostname.as_deref().unwrap_or("?");
        match &runtime.rate_control {
            None => println!(
                "  {} ({host}): reports no rate control (older version)",
                runtime.instance_id
            ),
            Some(control) => {
                let effective = control.effective_rate_limit.as_ref().map_or_else(
                    || "unlimited".to_string(),
                    |limit| format!("{:.3}/s burst {}", limit.max_rate, limit.burst),
                );
                let share = control
                    .fleet_share
                    .map_or_else(|| "-".to_string(), |share| format!("{:.1}%", share * 100.0));
                println!(
                    "  {} ({host}): revision {}, weight {}, fleet share {share}, enforces {effective}",
                    runtime.instance_id, control.applied_overrides_revision, control.weight
                );
            }
        }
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

    #[test]
    fn database_url_is_taken_before_and_after_the_subcommand() {
        for args in [
            vec!["awa", "--database-url", "postgres://h/db", "job", "list"],
            vec!["awa", "job", "--database-url", "postgres://h/db", "list"],
            vec!["awa", "job", "list", "--database-url", "postgres://h/db"],
            vec!["awa", "job", "list", "--database-url=postgres://h/db"],
            vec!["awa", "queue", "stats", "--database-url", "postgres://h/db"],
        ] {
            let cli = Cli::try_parse_from(&args).unwrap_or_else(|err| panic!("{args:?}: {err}"));
            assert_eq!(
                cli.database_url.as_deref(),
                Some("postgres://h/db"),
                "{args:?}"
            );
        }
        let cli = Cli::try_parse_from(["awa", "job", "list"]).expect("no flag");
        assert_eq!(cli.database_url, None);
        // Given at two levels, the one nearest the subcommand is used.
        let cli = Cli::try_parse_from([
            "awa",
            "--database-url",
            "postgres://a/db",
            "job",
            "list",
            "--database-url",
            "postgres://b/db",
        ])
        .expect("two levels");
        assert_eq!(cli.database_url.as_deref(), Some("postgres://b/db"));
        assert!(
            Cli::try_parse_from([
                "awa",
                "job",
                "list",
                "--database-url",
                "postgres://a/db",
                "--database-url",
                "postgres://b/db",
            ])
            .is_err(),
            "twice at one level must be refused"
        );
    }

    #[test]
    fn filter_flags_take_a_cron_schedule_and_a_dlq_reason() {
        let cli = Cli::try_parse_from([
            "awa", "job", "list", "--kind", "report", "--cron", "nightly",
        ])
        .expect("job list should take --cron");
        let Commands::Job {
            command: JobCommands::List { filter, .. },
        } = cli.command
        else {
            panic!("expected job list");
        };
        assert_eq!(
            filter.job_filter().unwrap(),
            awa_model::JobFilter::new()
                .kind("report")
                .cron_name("nightly")
        );
        let cli = Cli::try_parse_from([
            "awa",
            "dlq",
            "purge",
            "--queue",
            "billing",
            "--reason",
            "bad input",
        ])
        .expect("dlq purge should take --reason");
        let Commands::Dlq {
            command: DlqCommands::Purge { filter, .. },
        } = cli.command
        else {
            panic!("expected dlq purge");
        };
        assert_eq!(
            filter.job_filter().unwrap(),
            awa_model::JobFilter::new()
                .queue("billing")
                .dlq_reason("bad input")
        );
        assert!(
            Cli::try_parse_from(["awa", "dlq", "move", "--reason", "triage", "--all"]).is_ok(),
            "dlq move keeps --reason for the reason it records"
        );
    }

    #[test]
    fn serve_accepts_instance_identity_flags() {
        let cli = Cli::try_parse_from([
            "awa",
            "serve",
            "--instance-name",
            "cloudsql-prod",
            "--instance-color",
            "#0ea5e9",
            "--peer",
            "alloydb=https://awa-alloydb.internal",
            "--peer",
            "staging=http://localhost:3001",
        ])
        .expect("serve should accept identity flags");
        match cli.command {
            Commands::Serve {
                instance_name,
                instance_color,
                peer,
                ..
            } => {
                assert_eq!(instance_name.as_deref(), Some("cloudsql-prod"));
                assert_eq!(instance_color.as_deref(), Some("#0ea5e9"));
                assert_eq!(peer.len(), 2);
            }
            _ => panic!("expected serve"),
        }
    }

    #[test]
    fn context_flag_is_global_and_yes_is_global() {
        let cli = Cli::try_parse_from([
            "awa",
            "queue",
            "drain",
            "default",
            "--context",
            "alloydb",
            "--yes",
        ])
        .expect("--context/--yes should parse after the subcommand");
        assert_eq!(cli.context.as_deref(), Some("alloydb"));
        assert!(cli.yes);
    }

    #[test]
    fn instance_color_validation() {
        assert_eq!(parse_instance_color("#0ea5e9").unwrap(), "#0ea5e9");
        assert_eq!(parse_instance_color(" #abc ").unwrap(), "#abc");
        assert!(
            parse_instance_color("#abcde").is_err(),
            "5 hex digits invalid"
        );
        assert!(
            parse_instance_color("red").is_err(),
            "named colors rejected"
        );
        assert!(
            parse_instance_color("#0ea5e9;background:url(x)").is_err(),
            "style injection rejected"
        );
    }

    #[test]
    fn peer_spec_parsing() {
        let peer = parse_peer_spec("alloydb=https://awa-alloydb.internal").unwrap();
        assert_eq!(peer.name, "alloydb");
        assert_eq!(peer.url, "https://awa-alloydb.internal");
        assert!(parse_peer_spec("no-equals").is_err());
        assert!(
            parse_peer_spec("=https://x").is_err(),
            "empty name rejected"
        );
        assert!(
            parse_peer_spec("x=javascript:alert(1)").is_err(),
            "non-http scheme rejected"
        );
    }

    #[test]
    fn access_classification_matches_the_safety_matrix() {
        use context::Access::{Mutating, ReadOnly};

        let access = |args: &[&str]| {
            let cli = Cli::try_parse_from([&["awa"], args].concat())
                .unwrap_or_else(|e| panic!("args {args:?} should parse: {e}"));
            access_for(&cli.command)
        };

        // Read-only surface honors default_context / DATABASE_URL.
        assert_eq!(access(&["job", "list"]), ReadOnly);
        assert_eq!(access(&["queue", "stats"]), ReadOnly);
        assert_eq!(access(&["dlq", "depth"]), ReadOnly);
        assert_eq!(access(&["health"]), ReadOnly);
        assert_eq!(access(&["storage", "status"]), ReadOnly);
        assert_eq!(access(&["storage", "finalize", "--check"]), ReadOnly);
        assert_eq!(
            access(&["storage", "flip-ring-authority", "--check"]),
            ReadOnly
        );
        assert_eq!(access(&["migrate", "--sql"]), ReadOnly);
        assert_eq!(
            access(&[
                "batch-ops",
                "preview",
                "--op-kind",
                "set_priority",
                "--spec",
                "{}"
            ]),
            ReadOnly
        );
        assert_eq!(access(&["queue", "overrides", "show", "q"]), ReadOnly);

        // The issue's destructive set is all mutating.
        assert_eq!(access(&["migrate"]), Mutating);
        assert_eq!(access(&["migrate", "--pending"]), Mutating);
        assert_eq!(access(&["storage", "enter-mixed-transition"]), Mutating);
        assert_eq!(access(&["storage", "finalize"]), Mutating);
        assert_eq!(
            access(&["storage", "prepare-queue", "--queue", "email"]),
            Mutating
        );
        assert_eq!(access(&["storage", "flip-ring-authority"]), Mutating);
        assert_eq!(access(&["dlq", "retry", "1"]), Mutating);
        assert_eq!(access(&["dlq", "purge", "--all"]), Mutating);
        assert_eq!(access(&["dlq", "move", "--all"]), Mutating);
        assert_eq!(access(&["queue", "drain", "q"]), Mutating);
        assert_eq!(access(&["queue", "pause", "q"]), Mutating);
        assert_eq!(
            access(&[
                "batch-ops",
                "submit",
                "--op-kind",
                "set_priority",
                "--spec",
                "{}",
                "--all"
            ]),
            Mutating
        );
        assert_eq!(access(&["cron", "remove", "nightly"]), Mutating);

        // Other write commands are held to the same rules.
        assert_eq!(access(&["job", "retry", "1"]), Mutating);
        assert_eq!(access(&["job", "cancel", "1"]), Mutating);
        assert_eq!(access(&["queue", "overrides", "clear", "q"]), Mutating);
        assert_eq!(
            access(&[
                "batch-ops",
                "cancel",
                "00000000-0000-0000-0000-000000000000"
            ]),
            Mutating
        );
    }

    #[test]
    fn batch_operation_specs_parse_for_every_kind() {
        use awa_model::batch_operations::BatchOperationSpec;
        let parse = |kind: &str, spec: &str| parse_batch_operation_spec(kind, spec).unwrap();
        assert_eq!(
            parse("set_priority", r#"{"priority":1}"#),
            BatchOperationSpec::SetPriority { priority: 1 }
        );
        assert_eq!(
            parse("move_queue", r#"{"queue":"escalations"}"#),
            BatchOperationSpec::MoveQueue {
                queue: "escalations".into(),
                priority: None
            }
        );
        assert_eq!(parse("retry", "{}"), BatchOperationSpec::Retry);
        assert_eq!(parse("cancel", "{}"), BatchOperationSpec::Cancel);
        assert_eq!(parse("discard", "{}"), BatchOperationSpec::Discard);
        assert_eq!(
            parse("move_to_dlq", "{}"),
            BatchOperationSpec::MoveToDlq { reason: None }
        );
        assert_eq!(
            parse("move_to_dlq", r#"{"reason":"triage"}"#),
            BatchOperationSpec::MoveToDlq {
                reason: Some("triage".into())
            }
        );
        assert_eq!(
            parse("retry_from_dlq", "{}"),
            BatchOperationSpec::RetryFromDlq
        );
        assert_eq!(parse("purge_dlq", "{}"), BatchOperationSpec::PurgeDlq);

        assert!(parse_batch_operation_spec("bogus", "{}").is_err());
        assert!(parse_batch_operation_spec("set_priority", "{}").is_err());
        assert!(parse_batch_operation_spec("retry", r#"{"op_kind":"cancel"}"#).is_err());
    }
}
