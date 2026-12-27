use crate::error::AwaError;
use semver::Version;
use sqlx::postgres::PgConnection;
use sqlx::PgPool;
use tracing::{info, warn};

/// Current schema version.
pub const CURRENT_VERSION: i32 = 81;

/// Migrations that require an exclusive (no-live-runtime) upgrade window.
///
/// A migration belongs here when a pre-migration binary cannot operate against
/// the post-migration schema — i.e. crossing it needs all workers stopped or
/// drained first. The pre-flight [`check_live_runtimes_gate`] refuses to apply
/// a pending range that includes any version in this list while a worker is
/// heartbeating (overridable with `MigrateOptions::allow_live_runtimes`).
///
/// Prefer an additive migration plus a minimum-runtime-version pre-flight when
/// the previous patch release can operate the expanded schema. Reserve this
/// list for migrations for which no rolling path exists.
const EXCLUSIVE_WINDOW_MIGRATIONS: &[i32] = &[];

/// Minimum runtime versions for additive migrations whose compatibility shim
/// first shipped in a patch release. This is a defense-in-depth rollout check,
/// not capability proof for an irreversible authority flip: operators can
/// override it with `--allow-live-runtimes`, while flip gates use explicit
/// feature capability state.
const MIGRATION_RUNTIME_VERSION_FLOORS: &[(i32, &str)] = &[(43, "0.6.2")];

/// Advisory-lock key that serializes migration runners against one database
/// ("AWA_MIGR" as ASCII). Exposed so SQL emitted for an external runner can
/// take the *same* lock the built-in runner takes, rather than a copy that
/// could drift out of sync.
pub const MIGRATION_LOCK_KEY: i64 = 0x4157_415f_4d49_4752;

/// Heartbeat-staleness window (seconds) for the pre-flight live-runtime check.
/// Matches the window used by the ADR-037 finalize gate and
/// `awa.storage_auto_finalize_if_fresh`.
const LIVE_RUNTIME_WINDOW_SECS: i64 = 90;

/// Live workers can deadlock with a migration that refreshes several hot
/// relations in one transaction: an old transaction may hold relation A and
/// wait for B while the migration has already changed B and is waiting for A.
/// PostgreSQL aborts one participant, so retry the complete atomic migration
/// transaction after the short worker transaction has cleared.
const MIGRATION_DEADLOCK_RETRIES: u32 = 5;

/// Options controlling a migration run.
#[derive(Debug, Clone, Default)]
pub struct MigrateOptions {
    /// Skip live-runtime pre-flights (the CLI `--allow-live-runtimes` flag),
    /// including exclusive-window checks and minimum runtime-version floors.
    pub allow_live_runtimes: bool,
}

/// All migrations in order. SQL lives in `awa-model/migrations/*.sql`
/// for easy inspection by users who run their own migration tooling.
///
/// ## Migration policy
///
/// Migrations MUST be **additive only**:
/// - Add tables, columns (with defaults), indexes, functions
/// - Never drop columns, change types, or tighten constraints
///
/// This ensures running workers are not broken by a schema upgrade.
/// Representation changes require a release-specific compatibility and
/// authority-transition procedure.
///
/// A step that loops over queue-storage schemas selects them with
/// `awa.queue_storage_schemas()`. Its discovery bootstrap is included in
/// `V23_UP` and prepended to standalone discovery steps, including SQL exports.
/// This hardens pending historical steps before they can evaluate untrusted
/// objects; an appended migration would run too late. Applied versions are
/// never replayed automatically, and the runner does not store checksums.
///
/// **v043 (#371) stays additive.** The ring cursors move to append-only
/// `{ring}_ring_rotations` ledgers, but v043 is the *expand* phase of a
/// staged rolling upgrade: it seeds the ledgers and **keeps** the compat
/// `current_slot` / `generation` singleton columns (and the per-slot
/// `generation` column), selecting the authoritative representation per
/// schema via `{schema}.ring_cursor_authority` (`columns` on upgrade,
/// `ledger` on fresh install). A mixed 0.6.2/0.7 fleet remains operable while
/// authority is `columns`. The one-way `columns -> ledger` flip
/// (`awa.flip_ring_authority`, or the maintenance auto-flip) retires the
/// columns' authority once the fleet is fully 0.7; the 0.8 contract
/// migration drops them (that DROP will be the documented exception). See
/// the 0.7 upgrade notes in CHANGELOG.md, docs/upgrade-0.6-to-0.7.md, and
/// ADR-040.
const MIGRATIONS: &[(i32, &str, &[&str])] = &[
    (1, "Canonical schema with UI indexes", &[V1_UP]),
    (2, "Runtime observability snapshots", &[V2_UP]),
    (3, "Maintenance loop health in runtime snapshots", &[V3_UP]),
    (4, "Admin metadata cache tables", &[V4_UP]),
    (5, "Statement-level admin metadata triggers", &[V5_UP]),
    (
        6,
        "Dirty-key statement triggers for deadlock-free admin metadata",
        &[V6_UP],
    ),
    (
        7,
        "Backoff interval creation avoids scientific-notation parse failures",
        &[V7_UP],
    ),
    // v008 is reserved for the dead-letter-queue migration on a parallel
    // branch; leave the slot open so both PRs can land without renumbering.
    (9, "Queue and job-kind descriptor catalogs", &[V9_UP]),
    (
        10,
        "Storage transition metadata and canonical compat routing",
        &[V10_UP],
    ),
    (
        11,
        "Storage transition self-heal: NULL-safe engine resolution and singleton re-seed",
        &[V11_UP],
    ),
    (
        12,
        "Queue storage compatibility layer and active backend selection",
        &[V12_UP],
    ),
    (
        13,
        "Storage auto-finalize and queue-storage count maintenance",
        &[V13_UP],
    ),
    (
        14,
        "Storage transition role tracking and tightened mixed-transition gate",
        &[V14_UP],
    ),
    (15, "Cron missed-fire policy", &[V15_UP]),
    (
        16,
        "Drop redundant queue_lanes.available_count cache; reader derives from heads",
        &[V16_UP],
    ),
    (
        17,
        "Shard queue_enqueue_heads/queue_claim_heads/ready_entries by enqueue_shard",
        &[V17_UP],
    ),
    (
        18,
        "Thread ordering_key through insert_job_compat for queue-storage producers",
        &[V18_UP],
    ),
    (
        19,
        "Make queue-storage jobs compatibility view shard-aware",
        &[V19_UP],
    ),
    (
        20,
        "Derive active queue-storage schema from transition state",
        &[V20_UP],
    ),
    (
        21,
        "Shard-aware lane indexes on ready_entries/done_entries/leases",
        &[V21_UP],
    ),
    (
        22,
        "delete_job_compat decrements queue_terminal_live_counts for done_entries deletes",
        &[V22_UP],
    ),
    (
        23,
        "Install default awa queue-storage substrate via SQL helper",
        &[V23_UP, V23_DEFAULT_UP],
    ),
    (
        24,
        "Lower fillfactor to 50 on leases and lease_claims partitions",
        &[SCHEMA_DISCOVERY_UP, V24_UP],
    ),
    (
        25,
        "Drop idx_<schema>_leases_<slot>_state_hb on all AWA substrates",
        &[SCHEMA_DISCOVERY_UP, V25_UP],
    ),
    (
        26,
        "Add paused_at + paused_by to cron_jobs for per-schedule pause",
        &[V26_UP],
    ),
    (
        27,
        "Move lane cursors to sequences and stripe terminal counters",
        &[V23_UP, V23_DEFAULT_UP, V22_UP, V27_UP],
    ),
    (
        28,
        "Add ready_tombstones ledger and compatibility filters (#295)",
        &[V23_UP, V23_DEFAULT_UP, V22_UP, V28_UP],
    ),
    (29, "Add durable batch operations control table", &[V29_UP]),
    (
        30,
        "Add terminal-count delta ledger and async rollup",
        &[V23_UP, V23_DEFAULT_UP, V30_UP],
    ),
    (
        31,
        "Backfill failed done-entry metric indexes for queue storage",
        &[SCHEMA_DISCOVERY_UP, V31_UP],
    ),
    (
        32,
        "Add pruned_failed_count to queue_terminal_rollups for the failed terminal retention floor",
        &[SCHEMA_DISCOVERY_UP, V32_UP],
    ),
    (
        33,
        "Add per-slot receipt-rescue cursors for queue storage",
        &[V23_UP, V23_DEFAULT_UP, V33_UP],
    ),
    (
        34,
        "Materialize receipt closures before terminal compatibility deletes",
        &[V34_UP],
    ),
    (
        35,
        "Add per-slot receipt deadline-rescue cursors for queue storage",
        &[SCHEMA_DISCOVERY_UP, V35_UP],
    ),
    (
        36,
        "Compact successful receipt completions into batch terminal history",
        &[V18_UP, V23_UP, V23_DEFAULT_UP, V36_UP],
    ),
    (
        37,
        "Add ready_segments claim-routing ledger for queue storage",
        &[V18_UP, V23_UP, V23_DEFAULT_UP, V37_UP],
    ),
    (
        38,
        "Add compact receipt claim batch ledger for queue storage",
        &[V23_UP, V23_DEFAULT_UP, V38_UP],
    ),
    (
        39,
        "Refresh claim_ready_runtime to cache-free ready-segment routing",
        &[V23_UP, V23_DEFAULT_UP, V39_UP],
    ),
    (
        40,
        "Allow queue-storage finalization with live canonical drain-only runtimes",
        &[V40_UP],
    ),
    (41, "Per-queue runtime overrides on queue_meta", &[V41_UP]),
    (
        42,
        "Compact deadline receipt claims and batch deadline-rescue cursors (#246)",
        &[V23_UP, V23_DEFAULT_UP, V42_UP],
    ),
    (
        43,
        "Append-only ring-rotation ledgers and terminal-rollup deltas (#371)",
        &[V18_UP, V23_UP, V23_DEFAULT_UP, V43_UP],
    ),
    (
        44,
        "Refresh jobs_compat(): materialized claim cursors and receipt-plane running rows (#422)",
        &[V44_UP],
    ),
    (45, "Owner-scoped periodic reconciliation (#481)", &[V45_UP]),
    (46, "Wait-free admin dirty-key marks", &[V46_UP]),
    (
        47,
        "Replica identity for tables without a primary key",
        &[V23_UP, V23_DEFAULT_UP, V47_UP],
    ),
    (
        48,
        "Claim cursor catch-up inside the claim",
        &[V23_UP, V23_DEFAULT_UP, V48_UP],
    ),
    (
        49,
        "Use provisioned lane sequences without runtime DDL",
        &[V23_UP, V49_UP],
    ),
    (
        50,
        "Drop the redundant lane index on ready_entries partitions",
        &[V23_UP, V50_UP],
    ),
    (51, "Per-slot claim functions", &[V23_UP, V51_UP]),
    (52, "Retained job output", &[V23_UP, V52_UP]),
    (
        53,
        "Create queue lanes as the schema owner",
        &[V23_UP, V53_UP],
    ),
    (
        54,
        "Index compact claim batches by job id",
        &[V23_UP, V54_UP],
    ),
    (
        55,
        "Batch producer insert with a short enqueue lane lock window",
        &[V23_UP, V55_UP],
    ),
    (
        56,
        "Recognise only a full job_ids index as the claim batch index",
        &[V23_UP, V56_UP],
    ),
    (
        57,
        "Batch producer insert that gives way instead of deadlocking",
        &[V23_UP, V57_UP],
    ),
    (
        58,
        "Provision a lane's row before its lock",
        &[V23_UP, V58_UP],
    ),
    (
        59,
        "Spread retry backoff over half to one and a half times the base delay",
        &[V59_UP],
    ),
    (
        60,
        "Keep claim tombstone checks correlated",
        &[V23_UP, V60_UP],
    ),
    (
        61,
        "Let a claim cross rolled-back reservations ahead of spent rows",
        &[V23_UP, V61_UP],
    ),
    (
        62,
        "Keep a lane's ring generations in order under REPEATABLE READ producers",
        &[V23_UP, V62_UP],
    ),
    (
        63,
        "Let batch operations retry, cancel, discard and dead-letter jobs",
        &[V63_UP],
    ),
    (
        64,
        "Bound a claim's read of its target slot",
        &[V23_UP, V64_UP],
    ),
    (
        65,
        "Runtimes report the long-running attempts they hold",
        &[V65_UP],
    ),
    (
        66,
        "Optional compact routing for receipt claims",
        &[V23_UP, V66_UP],
    ),
    (
        67,
        "Operators can halt maintenance pruning, and runtimes can opt out of leading it",
        &[V67_UP],
    ),
    (
        68,
        "Keep aged running jobs visible in jobs_compat()",
        &[V68_UP],
    ),
    (
        69,
        "Fleet rate limit overrides with audit and revision",
        &[V69_UP],
    ),
    (
        70,
        "Installing over a current schema locks no table a fleet writes",
        &[V23_UP, V70_UP],
    ),
    (
        71,
        "Optional parked slots for lanes that pin the queue ring",
        &[V23_UP, V71_UP],
    ),
    (
        73,
        "Let only roles that write the lane tables create lanes",
        &[V23_UP, V73_UP],
    ),
    (
        74,
        "Wake-ups for queue names longer than 59 bytes",
        &[V74_UP],
    ),
    (75, "Start new databases on queue storage", &[V75_UP]),
    (
        76,
        "Use compact claim routing and parked slots together",
        &[V23_UP, V66_UP, V71_UP, V76_UP],
    ),
    (77, "Keep awa.jobs reads linear in retained jobs", &[V77_UP]),
    (
        78,
        "Attempt guard: <schema>.assert_attempt",
        &[V23_UP, V78_UP],
    ),
    (
        79,
        "Start new databases with parked slots and compact claim routing",
        &[V23_UP, V66_UP, V79_UP],
    ),
    (
        80,
        "awa.insert_job: the public SQL function for adding a job",
        &[V80_UP],
    ),
    (
        81,
        "awa.insert_jobs: the public SQL function for adding many jobs",
        &[V81_UP],
    ),
];

const V1_UP: &str = include_str!("../migrations/v001_canonical_schema.sql");
const V2_UP: &str = include_str!("../migrations/v002_runtime_instances.sql");
const V3_UP: &str = include_str!("../migrations/v003_maintenance_health.sql");
const V4_UP: &str = include_str!("../migrations/v004_admin_metadata.sql");
const V5_UP: &str = include_str!("../migrations/v005_admin_metadata_stmt_triggers.sql");
const V6_UP: &str = include_str!("../migrations/v006_remove_hot_table_triggers.sql");
const V7_UP: &str = include_str!("../migrations/v007_backoff_interval_fix.sql");
const V9_UP: &str = include_str!("../migrations/v009_descriptors.sql");
const V10_UP: &str = include_str!("../migrations/v010_storage_transition_prep.sql");
const V11_UP: &str = include_str!("../migrations/v011_storage_transition_self_heal.sql");
const V12_UP: &str = include_str!("../migrations/v012_queue_storage_compat.sql");
const V13_UP: &str = include_str!("../migrations/v013_storage_auto_finalize.sql");
const V14_UP: &str = include_str!("../migrations/v014_storage_transition_role.sql");
const V15_UP: &str = include_str!("../migrations/v015_cron_missed_fire_policy.sql");
const V16_UP: &str = include_str!("../migrations/v016_drop_queue_lanes_available_count.sql");
const V17_UP: &str = include_str!("../migrations/v017_shard_queue_enqueue_heads.sql");
const V18_UP: &str = include_str!("../migrations/v018_insert_job_compat_ordering_key.sql");
const V19_UP: &str = include_str!("../migrations/v019_queue_storage_jobs_compat_shard_joins.sql");
const V20_UP: &str = include_str!("../migrations/v020_active_queue_storage_schema_fallback.sql");
const V21_UP: &str = include_str!("../migrations/v021_shard_aware_lane_indexes.sql");
const V22_UP: &str = include_str!("../migrations/v022_delete_compat_terminal_counter.sql");
const SEARCH_PATH_EPILOGUE: &str = include_str!("../migrations/search_path_epilogue.sql");
const SCHEMA_DISCOVERY_UP: &str = include_str!("../migrations/queue_storage_schema_discovery.sql");
const V23_UP: &str = concat!(
    include_str!("../migrations/queue_storage_schema_discovery.sql"),
    "\n",
    include_str!("../migrations/v023_install_queue_storage_substrate.sql"),
);
const V23_DEFAULT_UP: &str =
    include_str!("../migrations/v023_install_default_queue_storage_substrate.sql");
const V24_UP: &str = include_str!("../migrations/v024_receipt_plane_fillfactor.sql");
const V25_UP: &str = include_str!("../migrations/v025_drop_leases_state_hb_index.sql");
const V26_UP: &str = include_str!("../migrations/v026_cron_jobs_pause.sql");
const V27_UP: &str = include_str!("../migrations/v027_sequence_lane_cursors.sql");
const V28_UP: &str = include_str!("../migrations/v028_ready_tombstones.sql");
const V29_UP: &str = include_str!("../migrations/v029_batch_operations.sql");
const V30_UP: &str = include_str!("../migrations/v030_terminal_count_deltas.sql");
const V31_UP: &str = include_str!("../migrations/v031_queue_storage_failed_done_indexes.sql");
const V32_UP: &str = include_str!("../migrations/v032_failed_terminal_retention.sql");
const V33_UP: &str = include_str!("../migrations/v033_receipt_rescue_cursors.sql");
const V34_UP: &str = include_str!("../migrations/v034_receipt_terminal_delete_closures.sql");
const V35_UP: &str = include_str!("../migrations/v035_receipt_deadline_rescue_cursors.sql");
const V36_UP: &str = include_str!("../migrations/v036_compact_receipt_completions.sql");
const V37_UP: &str = include_str!("../migrations/v037_ready_segments.sql");
const V38_UP: &str = include_str!("../migrations/v038_compact_claim_batches.sql");
const V39_UP: &str = include_str!("../migrations/v039_claim_head_cold_routing.sql");
const V40_UP: &str = include_str!("../migrations/v040_finalize_with_drain_runtimes.sql");
const V41_UP: &str = include_str!("../migrations/v041_queue_runtime_overrides.sql");
const V42_UP: &str = include_str!("../migrations/v042_compact_deadline_claims.sql");
const V43_UP: &str = include_str!("../migrations/v043_ring_rotation_ledger.sql");
const V44_UP: &str = include_str!("../migrations/v044_jobs_compat_receipt_running.sql");
const V45_UP: &str = include_str!("../migrations/v045_cron_reconciliation.sql");
const V46_UP: &str = include_str!("../migrations/v046_wait_free_dirty_marks.sql");
const V47_UP: &str = include_str!("../migrations/v047_replica_identity.sql");
const V48_UP: &str = include_str!("../migrations/v048_claim_cursor_catch_up.sql");
const V49_UP: &str = include_str!("../migrations/v049_prepared_lane_sequences.sql");
const V50_UP: &str = include_str!("../migrations/v050_drop_ready_lane_shard_index.sql");
const V51_UP: &str = include_str!("../migrations/v051_claim_slot_functions.sql");
const V52_UP: &str = include_str!("../migrations/v052_retained_job_output.sql");
const V53_UP: &str = include_str!("../migrations/v053_definer_lane_provisioning.sql");
const V54_UP: &str = include_str!("../migrations/v054_claim_batch_job_index.sql");
const V55_UP: &str = include_str!("../migrations/v055_insert_jobs_compat_batch.sql");
const V56_UP: &str = include_str!("../migrations/v056_claim_batch_job_index_shape.sql");
const V57_UP: &str = include_str!("../migrations/v057_insert_jobs_compat_batch_bounded_wait.sql");
const V58_UP: &str = include_str!("../migrations/v058_provision_lane_row_first.sql");
const V59_UP: &str = include_str!("../migrations/v059_backoff_wider_jitter.sql");
const V60_UP: &str = include_str!("../migrations/v060_correlated_claim_tombstones.sql");
const V61_UP: &str = include_str!("../migrations/v061_claim_spent_prefix_gaps.sql");
const V62_UP: &str = include_str!("../migrations/v062_queue_ring_generation_floor.sql");
const V63_UP: &str = include_str!("../migrations/v063_batch_operation_bulk_actions.sql");
const V64_UP: &str = include_str!("../migrations/v064_claim_target_bound.sql");
const V65_UP: &str = include_str!("../migrations/v065_runtime_attempts.sql");
const V66_UP: &str = include_str!("../migrations/v066_claim_routes.sql");
const V67_UP: &str = include_str!("../migrations/v067_runtime_controls.sql");
const V68_UP: &str = include_str!("../migrations/v068_jobs_compat_priority_aging.sql");
const V69_UP: &str = include_str!("../migrations/v069_fleet_rate_limit_overrides.sql");
const V70_UP: &str = include_str!("../migrations/v070_installer_locks_only_changes.sql");
const V71_UP: &str = include_str!("../migrations/v071_ring_parking.sql");
const V73_UP: &str = include_str!("../migrations/v073_restrict_lane_provisioning.sql");
const V74_UP: &str = include_str!("../migrations/v074_long_queue_notify_channel.sql");
const V75_UP: &str = include_str!("../migrations/v075_new_databases_use_queue_storage.sql");
const V76_UP: &str = include_str!("../migrations/v076_route_parked_slots.sql");
const V77_UP: &str = include_str!("../migrations/v077_jobs_compat_linear_reads.sql");
const V78_UP: &str = include_str!("../migrations/v078_attempt_guard.sql");
const V79_UP: &str = include_str!("../migrations/v079_new_databases_park_and_route.sql");
const V80_UP: &str = include_str!("../migrations/v080_insert_job.sql");
const V81_UP: &str = include_str!("../migrations/v081_insert_jobs.sql");

/// Old version numbers from pre-0.4 releases that used V3/V4/V5 numbering.
/// Also tolerates the unreleased inline-V6 branch numbering used during review.
/// Maps old max version → equivalent new version.
fn normalize_legacy_version(old_version: i32) -> i32 {
    match old_version {
        v if v >= 6 => 4, // legacy/unreleased V6 admin metadata = V4 (new)
        5 => 3,           // V5 (0.3.x) = V3 (new)
        4 => 2,           // V4 = V2 (new)
        3 => 1,           // V3 = V1 (new)
        _ => 0,           // Pre-canonical or fresh
    }
}

/// Run all pending migrations against the database.
///
/// Applies only migrations newer than the current schema version. Every
/// migration is guarded (`IF NOT EXISTS`, `CREATE OR REPLACE`,
/// `DROP TRIGGER IF EXISTS` before `CREATE TRIGGER`, and
/// `ON CONFLICT DO NOTHING` on its `schema_version` row), so replaying one —
/// or the whole set — converges instead of erroring. Legacy `schema_version`
/// rows from pre-0.4 releases are normalized to the new numbering in
/// [`current_version`] before the pending set is computed.
///
/// Safe to call concurrently from any number of processes against the same
/// database: a transaction-scoped advisory lock serializes runners, and every
/// step is idempotent, so concurrent runs converge on a single application.
///
/// Takes `&PgPool` for ergonomic use from Rust.
pub async fn run(pool: &PgPool) -> Result<(), AwaError> {
    run_with_options(pool, MigrateOptions::default()).await
}

/// Run all pending migrations with explicit [`MigrateOptions`].
///
/// Identical to [`run`] except the caller can relax live-runtime compatibility
/// pre-flights (`allow_live_runtimes`). The CLI wires this to
/// `--allow-live-runtimes`; the default [`run`] never overrides the checks.
pub async fn run_with_options(pool: &PgPool, options: MigrateOptions) -> Result<(), AwaError> {
    let lock_key: i64 = MIGRATION_LOCK_KEY;

    // Run the version check, ADR-037 finalize gate, and every migration step
    // inside a single transaction guarded by a *transaction-scoped* advisory
    // lock. `pg_advisory_xact_lock` gives us two properties a session-scoped
    // `pg_advisory_lock` did not:
    //
    //   1. Serialization: concurrent runners on the same database block on the
    //      lock, then re-read `schema_version` inside it and no-op. Advisory
    //      locks are per-database, so runners against different databases never
    //      contend — the correct semantics on both counts.
    //
    //   2. Cancellation safety: the lock is released automatically when the
    //      transaction ends. If this future is dropped mid-migration (e.g. a
    //      Rust caller wraps `run` in `tokio::time::timeout`), the transaction
    //      rolls back and the lock is freed immediately. A session-scoped lock
    //      would instead ride the pooled connection back into the pool still
    //      held — sqlx does not `DISCARD ALL` on release — and every later
    //      migrate in any process would block until that connection happened
    //      to close.
    //
    // Wrapping the steps in one transaction also makes a partial upgrade
    // atomic: a failed or cancelled run leaves no half-applied step. This is
    // only sound because every migration is transaction-safe (no
    // `CREATE INDEX CONCURRENTLY`, `VACUUM`, or explicit transaction control).
    let mut retry = 0;
    let version_before = loop {
        match run_migration_transaction(pool, &options, lock_key).await {
            Ok(version_before) => break version_before,
            Err(error) if is_migration_deadlock(&error) && retry < MIGRATION_DEADLOCK_RETRIES => {
                retry += 1;
                let delay = std::time::Duration::from_millis(50 * (1 << (retry - 1)));
                warn!(
                    retry,
                    max_retries = MIGRATION_DEADLOCK_RETRIES,
                    delay_ms = delay.as_millis(),
                    "Migration deadlocked with live traffic; retrying the atomic transaction"
                );
                tokio::time::sleep(delay).await;
            }
            Err(error) => return Err(error),
        }
    };

    if version_before < LANE_PROVISIONING_VERSION {
        repair_lane_sequences_after_migration(pool).await;
    }

    // Best-effort admin-metadata cache warmup, deliberately outside the
    // migration transaction: it must not extend the lock hold, and a slow or
    // timed-out refresh must not roll back the committed schema.
    warm_admin_metadata_cache(pool).await;
    index_empty_tag_partitions(pool).await;

    Ok(())
}

/// Best-effort: give every empty, owned queue-storage partition its tag
/// index (ADR-049), which is instant on an empty table. Populated ones are
/// left to `awa storage build-tag-index`. Closes its connection the same way
/// as [`warm_admin_metadata_cache`].
async fn index_empty_tag_partitions(pool: &PgPool) {
    let Ok(mut conn) = pool.acquire().await else {
        return;
    };
    match crate::tag_index::index_empty_partitions(&mut conn).await {
        Ok(0) => {}
        Ok(built) => info!(
            built,
            "Created tag indexes on empty queue-storage partitions"
        ),
        Err(error) => warn!(%error, "Skipped creating tag indexes after migration"),
    }
    let _ = conn.close().await;
}

/// Returns the schema version the transaction started from.
async fn run_migration_transaction(
    pool: &PgPool,
    options: &MigrateOptions,
    lock_key: i64,
) -> Result<i32, AwaError> {
    // Runs on a pool connection that is closed afterwards instead of
    // returned; the pool permit is held until the close completes.
    let mut conn = pool.acquire().await?;
    let result: Result<i32, AwaError> = async {
        let mut tx = crate::isolation::begin_read_committed_on(&mut conn).await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(lock_key)
            .execute(&mut *tx)
            .await?;
        let version_before = apply_migrations(&mut tx, options).await?;
        tx.commit().await?;
        Ok(version_before)
    }
    .await;
    let _ = conn.close().await;
    result
}

/// The migration that makes lane sequences belong to the schema owner.
const LANE_PROVISIONING_VERSION: i32 = 53;

/// Repair existing lane sequences once v053 has committed.
///
/// `ALTER SEQUENCE ... OWNER` takes the sequence's ACCESS EXCLUSIVE lock until
/// its transaction ends, so it cannot run inside the migration transaction
/// without stalling every enqueue and claim on those lanes until the whole
/// upgrade commits. Each sequence is repaired in its own short transaction
/// with a bounded lock wait instead. Best-effort: the schema is committed, and
/// whatever is left is reported with the command that finishes it.
///
/// Closes its connection the same way as [`warm_admin_metadata_cache`].
async fn repair_lane_sequences_after_migration(pool: &PgPool) {
    let mut conn = match pool.acquire().await {
        Ok(conn) => conn,
        Err(error) => {
            warn!(%error, "Could not connect to repair lane sequences; run `awa storage lane-sequences --repair`");
            return;
        }
    };
    match crate::storage::repair_lane_sequences_in_every_schema(&mut conn).await {
        Ok(repairs) => {
            let repaired = repairs
                .iter()
                .filter(|repair| repair.outcome == crate::storage::LaneSequenceOutcome::Repaired)
                .count();
            if repaired > 0 {
                info!(repaired, "Gave lane sequences to the schema owner");
            }
            for next_step in crate::storage::lane_sequence_repair_next_steps(&repairs) {
                warn!("{next_step}");
            }
        }
        Err(error) => {
            warn!(%error, "Could not repair lane sequences; run `awa storage lane-sequences --repair`");
        }
    }
    let _ = conn.close().await;
}

fn is_migration_deadlock(error: &AwaError) -> bool {
    error.is_deadlock()
}

/// Returns the schema version before this run.
async fn apply_migrations(
    conn: &mut PgConnection,
    options: &MigrateOptions,
) -> Result<i32, AwaError> {
    let has_schema: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'awa')")
            .fetch_one(&mut *conn)
            .await?;

    // Fail safe on a schema newer than this binary *before* any legacy
    // normalization runs. `current_version_conn` rewrites `schema_version`
    // when its legacy heuristic fires, and that heuristic also matched a
    // schema newer than the binary — an older binary against a v>CURRENT_VERSION
    // schema would delete the version history and re-apply migrations onto the
    // newer physical layout, crashing mid-way and leaving split-brain metadata
    // (#392). Refuse loudly here with the raw max version, before touching a row.
    // This protects forward skews (e.g. a 0.7 binary against a future 0.8
    // schema); it cannot retroactively fix binaries that predate this guard.
    if has_schema {
        if let Some(newer) = schema_newer_than_binary(conn).await? {
            return Err(newer);
        }
    }

    let current = if has_schema {
        current_version_conn(conn).await?
    } else {
        0
    };

    if has_schema && current < CURRENT_VERSION {
        check_storage_finalized_gate(conn).await?;
    }

    // Live-runtime pre-flights run before any migration SQL. An exclusive
    // migration rejects every fresh runtime. An additive migration with a
    // version floor only rejects fresh runtimes that cannot operate its
    // compatibility shape. `--allow-live-runtimes` skips both checks.
    if has_schema && !options.allow_live_runtimes {
        if let Some(exclusive) = exclusive_window_in_range(current) {
            check_live_runtimes_gate(conn, exclusive).await?;
        }
        for (migration_version, minimum_version) in runtime_version_floors_in_range(current) {
            check_runtime_version_floor(conn, migration_version, minimum_version).await?;
        }
    }

    if !(has_schema && current == CURRENT_VERSION) {
        // v045 alters cron_jobs. Released atomic enqueue locks cron_jobs first,
        // then reads job/storage relations that earlier pending migrations alter.
        // Drain it before ANY pending DDL: acquiring this lock only inside v045
        // reverses that order when upgrading from released v040 (#481).
        if current < 45 && relation_exists(conn, "cron_jobs").await? {
            sqlx::query("LOCK TABLE awa.cron_jobs IN ACCESS EXCLUSIVE MODE")
                .execute(&mut *conn)
                .await?;
        }
        let pending: Vec<i32> = MIGRATIONS
            .iter()
            .filter(|&&(v, _, _)| v > current)
            .map(|&(v, _, _)| v)
            .collect();
        // One up-front plan line so an operator sees the whole range before the
        // first (possibly multi-second) step — some v0.7 migrations reinstall
        // the queue-storage substrate and run ~8s each, which look like hangs
        // without a plan and per-step timing (rehearsal finding).
        if let (Some(&first), Some(&last)) = (pending.first(), pending.last()) {
            info!(
                current_version = current,
                target_version = last,
                pending_count = pending.len(),
                first_pending = first,
                "Applying pending migrations v{first}..v{last} ({} migration{})",
                pending.len(),
                if pending.len() == 1 { "" } else { "s" },
            );
        }
        for &(version, description, steps) in MIGRATIONS {
            if version <= current {
                continue;
            }
            info!(version, description, "Applying migration v{version}");
            let started = std::time::Instant::now();
            for step in migration_steps(steps) {
                sqlx::raw_sql(step).execute(&mut *conn).await?;
            }
            let elapsed_ms = started.elapsed().as_millis();
            info!(
                version,
                elapsed_ms, "Migration v{version} applied in {elapsed_ms}ms"
            );
        }
    } else {
        info!(version = current, "Schema is up to date");
    }
    restore_prune_control_row(conn).await?;

    Ok(current)
}

/// Put back a deleted `maintenance.prune` row in `awa.runtime_controls`.
///
/// v067 seeds the row and does not run again, and runtimes stop pruning while
/// the row is missing. Does nothing while the row exists, or when this role may
/// not read and insert it, so a restricted role can still run an up-to-date
/// `migrate`.
async fn restore_prune_control_row(conn: &mut PgConnection) -> Result<(), AwaError> {
    let writable: bool = sqlx::query_scalar(
        "SELECT COALESCE(has_table_privilege(to_regclass('awa.runtime_controls'), 'SELECT') \
             AND has_table_privilege(to_regclass('awa.runtime_controls'), 'INSERT'), false)",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !writable {
        return Ok(());
    }
    let present: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM awa.runtime_controls WHERE scope = 'maintenance.prune')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !present {
        warn!("Restoring the missing maintenance.prune control row; pruning can resume");
        sqlx::query(
            "INSERT INTO awa.runtime_controls (scope) VALUES ('maintenance.prune') \
             ON CONFLICT DO NOTHING",
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Warm the admin-metadata cache after migrations commit.
///
/// Since v006 removed the synchronous triggers on `jobs_hot`, the cache is
/// only updated by the maintenance leader. Refreshing here guarantees
/// `queue_stats()` and `state_counts()` return accurate data immediately after
/// `migrate()`. Best-effort: any failure is swallowed, since the schema is
/// already committed and the leader will refresh the cache anyway.
///
/// Runs outside the migration transaction, so it neither holds the migration
/// advisory lock nor risks rolling back committed schema on a slow refresh.
///
/// ## Why the connection is closed, not returned to the pool
///
/// `migrations::run` may be driven on a short-lived runtime that is dropped the
/// instant it returns — the Python bridge builds a throwaway `current_thread`
/// runtime and `block_on`s the whole migration on it (see awa-python's
/// `run_migrations_offthread`). A *pooled* connection returns to the pool via
/// an async step on its owning runtime; if that runtime is torn down before the
/// return completes, the return is guillotined and the connection's pool
/// semaphore permit is leaked — one leaked permit eventually deadlocks every
/// later `acquire`, poisoning the client's whole pool. (This was #408's
/// regression: the warmup's `pool.begin()` was the last pool op before the
/// throwaway runtime dropped.)
///
/// `PoolConnection::close().await` closes the backend inline and releases the
/// pool permit when the close completes, with no return-to-pool step to race.
/// Unlike `detach()`, it keeps the permit while the connection is in use, so
/// the pool stays within `max_connections`. The pool re-opens a replacement
/// lazily on the next `acquire`. This runs once per `migrate()`, so the extra
/// connect is negligible.
async fn warm_admin_metadata_cache(pool: &PgPool) {
    let Ok(mut conn) = pool.acquire().await else {
        return;
    };

    let has_refresh: Result<bool, _> = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE proname = 'refresh_admin_metadata' AND pronamespace = (SELECT oid FROM pg_namespace WHERE nspname = 'awa'))",
    )
    .fetch_one(&mut *conn)
    .await;

    if matches!(has_refresh, Ok(true)) {
        // Managed transaction (not raw `BEGIN; … COMMIT;`): the SET LOCAL scopes
        // a short statement timeout so a maintenance leader still holding the
        // cache advisory lock during a slow shutdown can't block us — but if
        // that timeout fires the batch aborts and a raw trailing COMMIT would
        // never run, leaving the connection "idle in transaction (aborted)". A
        // managed transaction's guard rolls back on drop, keeping it clean.
        if let Ok(mut tx) = crate::isolation::begin_read_committed_on(&mut conn).await {
            let refreshed = sqlx::raw_sql(
                "SET LOCAL statement_timeout = '5s'; SELECT awa.refresh_admin_metadata();",
            )
            .execute(&mut *tx)
            .await;
            match refreshed {
                Ok(_) => {
                    let _ = tx.commit().await;
                }
                Err(_) => {
                    let _ = tx.rollback().await;
                }
            }
        }
    }

    // Closed inline, before any short-lived runtime is dropped.
    let _ = conn.close().await;
}

/// The 0.7 migrate gate (#370 / ADR-037).
///
/// The canonical engine is deprecated in 0.7 and its code paths are removed
/// in 0.8, so pending migrations are only applied when the cluster can never
/// again route work to it: the storage transition must be finalized
/// (`state = 'active'`), or the install must be fresh. "Fresh" mirrors what
/// `awa.storage_auto_finalize_if_fresh` accepts at worker startup — an
/// unprepared canonical state with no jobs and no recently-live runtimes —
/// so the two doors admit exactly the same clusters. Anything else is a
/// cluster that must complete the staged 0.6 transition before upgrading.
///
/// Runs against any schema age: pre-v010 schemas (no transition machinery)
/// are treated as unprepared canonical, and each probe guards for tables
/// that don't exist yet at old versions.
async fn check_storage_finalized_gate(conn: &mut PgConnection) -> Result<(), AwaError> {
    let transition: Option<(String, Option<String>)> =
        if relation_exists(conn, "storage_transition_state").await? {
            sqlx::query_as(
                "SELECT state, prepared_engine FROM awa.storage_transition_state WHERE singleton",
            )
            .fetch_optional(&mut *conn)
            .await?
        } else {
            None
        };

    let (state, prepared_engine) = match transition {
        Some((state, prepared_engine)) => (state, prepared_engine),
        None => ("canonical".to_string(), None),
    };

    if state == "active" {
        return Ok(());
    }

    let effectively_fresh = state == "canonical"
        && prepared_engine.is_none()
        && !canonical_jobs_exist(conn).await?
        && !recently_live_runtimes_exist(conn).await?;

    if effectively_fresh {
        return Ok(());
    }

    Err(AwaError::StorageNotFinalized { state })
}

/// Relation existence probe covering both tables and views — `awa.jobs` is
/// a view over `jobs_hot` on current schemas.
async fn relation_exists(conn: &mut PgConnection, relation: &str) -> Result<bool, AwaError> {
    let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("awa.{relation}"))
        .fetch_one(&mut *conn)
        .await?;
    Ok(exists)
}

async fn canonical_jobs_exist(conn: &mut PgConnection) -> Result<bool, AwaError> {
    if !relation_exists(conn, "jobs").await? {
        return Ok(false);
    }
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM awa.jobs)")
        .fetch_one(&mut *conn)
        .await?;
    Ok(exists)
}

async fn recently_live_runtimes_exist(conn: &mut PgConnection) -> Result<bool, AwaError> {
    if !relation_exists(conn, "runtime_instances").await? {
        return Ok(false);
    }
    // The 90-second window matches the heartbeat-staleness gate used by
    // awa.storage_auto_finalize_if_fresh and storage_enter_mixed_transition.
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM awa.runtime_instances WHERE last_seen_at + make_interval(secs => 90) >= now())",
    )
    .fetch_one(&mut *conn)
    .await?;
    Ok(exists)
}

/// If the raw `MAX(version)` recorded in `awa.schema_version` is greater than
/// [`CURRENT_VERSION`], return the [`AwaError::SchemaNewerThanBinary`] that a
/// migrate path should surface; otherwise `None`. Pure read — no writes.
///
/// `conn` must already have the `awa` schema (callers probe `has_schema`
/// first); a missing `schema_version` table reads as version 0.
async fn schema_newer_than_binary(conn: &mut PgConnection) -> Result<Option<AwaError>, AwaError> {
    let has_table: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = 'awa' AND table_name = 'schema_version')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !has_table {
        return Ok(None);
    }
    let raw: Option<i32> = sqlx::query_scalar("SELECT MAX(version) FROM awa.schema_version")
        .fetch_one(&mut *conn)
        .await?;
    let raw = raw.unwrap_or(0);
    if raw > CURRENT_VERSION {
        return Ok(Some(AwaError::SchemaNewerThanBinary {
            found: raw,
            supported: CURRENT_VERSION,
        }));
    }
    Ok(None)
}

/// The lowest [`EXCLUSIVE_WINDOW_MIGRATIONS`] version in the pending range
/// `(current, CURRENT_VERSION]`, or `None` if the range crosses no flagged
/// migration. Used to decide whether the live-runtime pre-flight applies and,
/// if so, which migration to name in the refusal.
fn exclusive_window_in_range(current: i32) -> Option<i32> {
    EXCLUSIVE_WINDOW_MIGRATIONS
        .iter()
        .copied()
        .filter(|&v| v > current && v <= CURRENT_VERSION)
        .min()
}

/// Every minimum-runtime-version floor crossed by the pending range.
fn runtime_version_floors_in_range(current: i32) -> impl Iterator<Item = (i32, &'static str)> {
    MIGRATION_RUNTIME_VERSION_FLOORS
        .iter()
        .copied()
        .filter(move |&(v, _)| v > current && v <= CURRENT_VERSION)
}

/// Refuse an additive migration while a fresh runtime reports a version below
/// its compatibility floor. Unknown and non-semver values fail closed.
async fn check_runtime_version_floor(
    conn: &mut PgConnection,
    migration_version: i32,
    minimum_version: &'static str,
) -> Result<(), AwaError> {
    if !relation_exists(conn, "runtime_instances").await? {
        return Ok(());
    }

    // Close the scan-to-migrate race: runtime registration and heartbeat both
    // write this table. Holding SHARE through the migration transaction lets
    // readers continue but prevents an old runtime from appearing after the
    // version scan and before the expanded schema commits. Existing compatible
    // heartbeats wait briefly, then resume after commit.
    sqlx::query("LOCK TABLE awa.runtime_instances IN SHARE MODE")
        .execute(&mut *conn)
        .await?;

    #[expect(
        clippy::expect_used,
        reason = "floors are compile-time constants valid semver"
    )]
    let minimum = Version::parse(minimum_version)
        .expect("migration runtime version floors must be valid semver");
    let live: Vec<(String, Option<String>, i32, String, i64)> = sqlx::query_as(
        "SELECT instance_id::text, hostname, pid, version, \
                floor(extract(epoch FROM (now() - last_seen_at)))::bigint AS age_secs \
         FROM awa.runtime_instances \
         WHERE last_seen_at + make_interval(secs => $1) >= now() \
         ORDER BY last_seen_at DESC",
    )
    .bind(LIVE_RUNTIME_WINDOW_SECS)
    .fetch_all(&mut *conn)
    .await?;

    let below_floor: Vec<_> = live
        .into_iter()
        .filter(|(_, _, _, version, _)| {
            Version::parse(version)
                .map(|reported| reported.cmp(&minimum).is_lt())
                .unwrap_or(true)
        })
        .collect();
    if below_floor.is_empty() {
        return Ok(());
    }

    const SHOWN: usize = 5;
    let count = below_floor.len() as i64;
    let mut listed: Vec<String> = below_floor
        .iter()
        .take(SHOWN)
        .map(|(id, host, pid, version, age)| {
            let host = host.as_deref().unwrap_or("?");
            format!("{id} @ {host} pid {pid}: {version:?} ({age}s ago)")
        })
        .collect();
    if below_floor.len() > SHOWN {
        listed.push(format!("… and {} more", below_floor.len() - SHOWN));
    }

    Err(AwaError::RuntimeVersionFloorNotMet {
        migration_version,
        minimum_version,
        count,
        instances: format!(" Incompatible runtimes: {}.", listed.join(", ")),
    })
}

/// Pre-flight gate for a migration that requires an exclusive upgrade window:
/// refuse if any worker is heartbeating within [`LIVE_RUNTIME_WINDOW_SECS`].
/// `migration_version` is the flagged migration being crossed (named in the
/// error for the operator).
///
/// Liveness is measured by `last_seen_at` staleness, deliberately **not** the
/// `runtime_instances.healthy` flag: a hard-killed (`kill -9`) worker never
/// clears `healthy`, so it stays `true` forever and would let a live fleet
/// slip through. `runtime_instances` may be absent on a pre-v0.6 schema, so
/// guard with `to_regclass`.
async fn check_live_runtimes_gate(
    conn: &mut PgConnection,
    migration_version: i32,
) -> Result<(), AwaError> {
    if !relation_exists(conn, "runtime_instances").await? {
        return Ok(());
    }

    // One scan: the live runtimes with their heartbeat age, host, and pid for
    // the operator. `instance_id`/`hostname`/`pid` are present since v002.
    let live: Vec<(String, Option<String>, i32, i64)> = sqlx::query_as(
        "SELECT instance_id::text, hostname, pid, \
                floor(extract(epoch FROM (now() - last_seen_at)))::bigint AS age_secs \
         FROM awa.runtime_instances \
         WHERE last_seen_at + make_interval(secs => $1) >= now() \
         ORDER BY last_seen_at DESC",
    )
    .bind(LIVE_RUNTIME_WINDOW_SECS)
    .fetch_all(&mut *conn)
    .await?;

    if live.is_empty() {
        return Ok(());
    }

    let count = live.len() as i64;
    let newest_secs = live.first().map(|(_, _, _, age)| *age).unwrap_or(0);
    // Name up to a few instances so the operator can find them; summarize the rest.
    const SHOWN: usize = 5;
    let mut listed: Vec<String> = live
        .iter()
        .take(SHOWN)
        .map(|(id, host, pid, age)| {
            let host = host.as_deref().unwrap_or("?");
            format!("{id} @ {host} pid {pid} ({age}s ago)")
        })
        .collect();
    if live.len() > SHOWN {
        listed.push(format!("… and {} more", live.len() - SHOWN));
    }
    let instances = format!(" Live runtimes: {}.", listed.join(", "));

    Err(AwaError::LiveRuntimesRequireExclusiveWindow {
        migration_version,
        count,
        plural: if count == 1 { "" } else { "s" },
        newest_secs,
        instances,
    })
}

/// Read-only schema version probe: the raw `MAX(version)` with no legacy
/// normalization and **no writes**.
///
/// Health probes and other read paths must use this instead of
/// [`current_version`]: that helper rewrites `schema_version` rows when its
/// legacy-numbering heuristic fires, and the heuristic also matches a schema
/// *newer* than this binary (any version outside the known range with a
/// row at 6 or above) — exactly the supported rolling-deploy skew, which a
/// probe must observe without mutating.
pub async fn current_version_readonly(pool: &PgPool) -> Result<i32, AwaError> {
    let mut conn = pool.acquire().await?;
    let has_schema: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'awa')")
            .fetch_one(&mut *conn)
            .await?;
    if !has_schema {
        return Ok(0);
    }
    let has_table: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = 'awa' AND table_name = 'schema_version')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !has_table {
        return Ok(0);
    }
    let version: Option<i32> = sqlx::query_scalar("SELECT MAX(version) FROM awa.schema_version")
        .fetch_one(&mut *conn)
        .await?;
    Ok(version.unwrap_or(0))
}

/// Run the live-runtime pre-flight for a specific migration version, as if that
/// version were flagged as requiring an exclusive window.
///
/// This is the same check `run` applies internally when the pending range
/// includes an [`EXCLUSIVE_WINDOW_MIGRATIONS`] version. This entry point lets
/// the mechanism be exercised directly (tests, or tooling that
/// wants to assert an exclusive window before a manual migration) with an
/// arbitrary version. Read-only: no writes, no lock. Returns `Ok(())` when no
/// worker has heartbeated within the staleness window.
pub async fn check_exclusive_window_preflight(
    pool: &PgPool,
    migration_version: i32,
) -> Result<(), AwaError> {
    let mut conn = pool.acquire().await?;
    check_live_runtimes_gate(&mut conn, migration_version).await
}

/// Get the current schema version.
pub async fn current_version(pool: &PgPool) -> Result<i32, AwaError> {
    let mut conn = pool.acquire().await?;
    current_version_conn(&mut conn).await
}

async fn current_version_conn(conn: &mut PgConnection) -> Result<i32, AwaError> {
    let has_schema: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'awa')")
            .fetch_one(&mut *conn)
            .await?;

    if !has_schema {
        return Ok(0);
    }

    let has_table: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = 'awa' AND table_name = 'schema_version')",
    )
    .fetch_one(&mut *conn)
    .await?;

    if !has_table {
        return Ok(0);
    }

    let version: Option<i32> = sqlx::query_scalar("SELECT MAX(version) FROM awa.schema_version")
        .fetch_one(&mut *conn)
        .await?;

    let raw_version = version.unwrap_or(0);

    // A schema newer than this binary must never be treated as legacy
    // numbering: `normalize_legacy_version` would map e.g. v42 → 4 and the
    // block below would destructively rewrite the version history (#392).
    // Return the raw version untouched — no writes — and let the migrate path
    // refuse loudly (see `schema_newer_than_binary`).
    if raw_version > CURRENT_VERSION {
        return Ok(raw_version);
    }

    // If max version is within the current MIGRATIONS range and the expected
    // tables exist, this is a current install — skip legacy detection.
    if (1..=CURRENT_VERSION).contains(&raw_version) {
        // Quick check: does the schema match what we expect at this version?
        // If queue_state_counts exists, we're past v4 in the current numbering.
        let has_admin_tables: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = 'awa' AND table_name = 'queue_state_counts')",
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap_or(false);

        // Current v4+ has queue_state_counts. If we're at v4+ and have
        // the table, this is definitely a current install.
        if raw_version >= 4 && has_admin_tables {
            return Ok(raw_version);
        }
        // Current v1-v3 don't have queue_state_counts.
        if raw_version <= 3 {
            let has_runtime: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = 'awa' AND table_name = 'runtime_instances')",
            )
            .fetch_one(&mut *conn)
            .await
            .unwrap_or(false);
            // v2+ has runtime_instances. If present, current install.
            if (raw_version >= 2 && has_runtime) || raw_version == 1 {
                return Ok(raw_version);
            }
        }
    }

    // Detect legacy version numbering from pre-0.4 releases.
    // Legacy installs used a different numbering scheme where v3-v6 mapped
    // to what is now v1-v4.
    let has_legacy_high: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM awa.schema_version WHERE version >= 6)")
            .fetch_one(&mut *conn)
            .await
            .unwrap_or(false);

    let has_admin_metadata: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = 'awa' AND table_name = 'queue_state_counts')",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap_or(false);

    let is_legacy_v5_only = raw_version == 5 && !has_legacy_high && !has_admin_metadata;
    let is_legacy_v4_only = raw_version == 4 && !has_legacy_high && !has_admin_metadata;

    // Also detect a single legacy V3 row (0.3.0 with only canonical schema)
    // by checking if runtime_instances exists — if not, this is legacy V3.
    let is_legacy_v3_only = raw_version == 3
        && !has_legacy_high
        && {
            let has_runtime: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = 'awa' AND table_name = 'runtime_instances')",
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap_or(false);
            !has_runtime
        };

    if has_legacy_high || is_legacy_v5_only || is_legacy_v4_only || is_legacy_v3_only {
        let normalized = normalize_legacy_version(raw_version);
        info!(
            old_version = raw_version,
            new_version = normalized,
            "Normalizing legacy version numbering"
        );
        // Replace legacy rows so future calls return the new numbering.
        sqlx::query("DELETE FROM awa.schema_version WHERE version >= 3")
            .execute(&mut *conn)
            .await?;
        for &(v, desc, _) in MIGRATIONS {
            if v <= normalized {
                sqlx::query(
                    "INSERT INTO awa.schema_version (version, description) VALUES ($1, $2) ON CONFLICT (version) DO NOTHING",
                )
                .bind(v)
                .bind(desc)
                .execute(&mut *conn)
                .await?;
            }
        }
        return Ok(normalized);
    }

    Ok(raw_version)
}

/// Get the raw SQL for all migrations (for extraction / external tooling).
pub fn migration_sql() -> Vec<(i32, &'static str, String)> {
    MIGRATIONS
        .iter()
        .map(|&(v, d, steps)| (v, d, migration_steps(steps).collect::<Vec<_>>().join("\n")))
        .collect()
}

/// Get migration SQL for a version range `(from, to]` — `from` is exclusive,
/// `to` is inclusive. Returns only migrations where `from < version <= to`.
pub fn migration_sql_range(from: i32, to: i32) -> Vec<(i32, &'static str, String)> {
    MIGRATIONS
        .iter()
        .filter(|&&(v, _, _)| v > from && v <= to)
        .map(|&(v, d, steps)| (v, d, migration_steps(steps).collect::<Vec<_>>().join("\n")))
        .collect()
}

/// A migration's SQL as it runs: its listed steps, then, for a migration that
/// refreshes the queue-storage helpers (it includes `V23_UP`), the epilogue
/// that pins the search_path of every function it created or replaced.
fn migration_steps(steps: &'static [&'static str]) -> impl Iterator<Item = &'static str> {
    let epilogue = steps.contains(&V23_UP).then_some(SEARCH_PATH_EPILOGUE);
    steps.iter().copied().chain(epilogue)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovery_bundles_bootstrap_before_discovery_and_default_installation() {
        for (version, _, sql) in migration_sql() {
            let Some(discovery) = sql.find("FROM awa.queue_storage_schemas() AS discovered") else {
                continue;
            };
            let bootstrap = sql
                .find("CREATE OR REPLACE FUNCTION awa.queue_storage_schemas()")
                .unwrap_or_else(|| panic!("migration {version} needs its discovery bootstrap"));
            let preflight = sql.find("DO $preflight$").unwrap_or_else(|| {
                panic!("migration {version} needs its default-schema preflight")
            });
            assert!(bootstrap < discovery, "migration {version}");
            assert!(preflight < discovery, "migration {version}");
            if let Some(default_install) = sql.find("SELECT awa.install_queue_storage_substrate(") {
                assert!(preflight < default_install, "migration {version}");
            }
        }
    }

    /// Strip SQL line comments, block comments, single-quoted literals, and
    /// dollar-quoted bodies, leaving only top-level statement text.
    ///
    /// The lints below distinguish "what this migration executes directly"
    /// from "what lives inside a function body". A plpgsql body legitimately
    /// contains `BEGIN`/`END` and builds DDL with `format()`, so scanning the
    /// raw text for transaction control would be all false positives.
    fn strip_to_top_level(sql: &str) -> String {
        let bytes = sql.as_bytes();
        let mut out = String::with_capacity(sql.len());
        let mut i = 0;
        while i < bytes.len() {
            if sql[i..].starts_with("--") {
                i = sql[i..].find('\n').map_or(bytes.len(), |j| i + j);
            } else if sql[i..].starts_with("/*") {
                i = sql[i..].find("*/").map_or(bytes.len(), |j| i + j + 2);
            } else if bytes[i] == b'\'' {
                let mut j = i + 1;
                while j < bytes.len() {
                    if bytes[j] == b'\'' {
                        if bytes.get(j + 1) == Some(&b'\'') {
                            j += 2;
                            continue;
                        }
                        break;
                    }
                    j += 1;
                }
                i = (j + 1).min(bytes.len());
            } else if bytes[i] == b'$' {
                match dollar_tag(&sql[i..]) {
                    Some(tag) => {
                        let after = i + tag.len();
                        i = sql[after..]
                            .find(tag)
                            .map_or(bytes.len(), |j| after + j + tag.len());
                    }
                    None => {
                        out.push('$');
                        i += 1;
                    }
                }
            } else {
                // SQL keywords are ASCII; migrations are ASCII-only SQL, but
                // step by char boundary anyway so a stray UTF-8 comment body
                // outside a stripped region can never panic.
                let ch = sql[i..].chars().next().expect("in-bounds char boundary");
                out.push(ch);
                i += ch.len_utf8();
            }
        }
        out
    }

    /// `$tag$` / `$$` opening delimiter at the start of `rest`, if any.
    fn dollar_tag(rest: &str) -> Option<&str> {
        let mut end = 1;
        for (offset, ch) in rest[1..].char_indices() {
            if ch == '$' {
                end = 1 + offset + 1;
                return Some(&rest[..end]);
            }
            if !ch.is_ascii_alphanumeric() && ch != '_' {
                return None;
            }
            end = 1 + offset + ch.len_utf8();
        }
        let _ = end;
        None
    }

    /// Case-insensitive whitespace-tolerant scan for a keyword sequence at
    /// statement position.
    ///
    /// Both ends are checked for a word boundary. The leading check keeps
    /// `autovacuum_vacuum_cost_delay` from reading as `VACUUM` and
    /// `awa.create_x` from reading as `CREATE`; the trailing check keeps
    /// `CREATE TABLESPACE` from reading as `CREATE TABLE` and the real
    /// `vacuum_truncate` storage parameter from reading as `VACUUM`.
    fn find_statements(haystack: &str, keywords: &[&str]) -> Vec<usize> {
        let lower = haystack.to_ascii_lowercase();
        let bytes = lower.as_bytes();
        let mut hits = Vec::new();
        let first = keywords[0];
        let mut from = 0;
        while let Some(rel) = lower[from..].find(first) {
            let start = from + rel;
            from = start + 1;
            let prev = start.checked_sub(1).map(|p| bytes[p]);
            if matches!(prev, Some(c) if c.is_ascii_alphanumeric() || c == b'_' || c == b'.') {
                continue;
            }
            let mut cursor = start + first.len();
            let mut matched = true;
            for keyword in &keywords[1..] {
                let rest = &lower[cursor..];
                let trimmed = rest.trim_start();
                if trimmed.starts_with(keyword) {
                    cursor = cursor + (rest.len() - trimmed.len()) + keyword.len();
                } else {
                    matched = false;
                    break;
                }
            }
            // Trailing boundary: the keyword sequence must not run into a
            // longer identifier.
            if matched
                && matches!(bytes.get(cursor), Some(c) if c.is_ascii_alphanumeric() || *c == b'_')
            {
                matched = false;
            }
            if matched {
                hits.push(start);
            }
        }
        hits
    }

    /// The scanner must not fire on longer identifiers that merely start with a
    /// keyword, and must still fire on the real thing.
    #[test]
    fn find_statements_requires_word_boundaries_at_both_ends() {
        // Leading boundary.
        assert!(
            find_statements("WITH (autovacuum_vacuum_cost_delay = 10)", &["vacuum"]).is_empty()
        );
        assert!(find_statements("SELECT awa.create_thing()", &["create", "thing"]).is_empty());
        // Trailing boundary: `TABLESPACE` is not `TABLE`, and `vacuum_truncate`
        // is a storage parameter, not a VACUUM.
        assert!(
            find_statements("CREATE TABLESPACE fast LOCATION '/x'", &["create", "table"])
                .is_empty()
        );
        assert!(
            find_statements("ALTER TABLE t SET (vacuum_truncate = false)", &["vacuum"]).is_empty()
        );
        assert!(find_statements("CREATE INDEXES_LATER", &["create", "index"]).is_empty());
        // True positives still match, including across newlines and extra space.
        assert_eq!(
            find_statements("CREATE TABLE awa.t (x INT)", &["create", "table"]),
            vec![0]
        );
        assert_eq!(
            find_statements("create\n   table awa.t", &["create", "table"]),
            vec![0]
        );
        assert_eq!(
            find_statements("VACUUM ANALYZE awa.t", &["vacuum"]),
            vec![0]
        );
        assert_eq!(
            find_statements(
                "CREATE INDEX IF NOT EXISTS i ON t (c)",
                &["create", "index"]
            ),
            vec![0]
        );
    }

    /// The transaction-control scan must catch every spelling that would end or
    /// nest the runner's transaction, and every statement PostgreSQL refuses
    /// inside one — without rejecting a legal top-level `CASE … END`.
    #[test]
    fn transaction_control_scan_covers_synonyms_and_non_transactional_ddl() {
        // Does any top-level statement of `sql` start with `control`?
        fn flags(sql: &str, control: &[&str]) -> bool {
            top_level_statements(sql)
                .iter()
                .any(|statement| statement_starts_with(statement, control))
        }

        // `END` starts a statement only as transaction control. The `END` of a
        // `CASE` is always mid-statement — including the *unparenthesized* form
        // that ends the statement, which an earlier `["end", ";"]` pattern
        // wrongly flagged. A parenthesized `END))` did not exercise that, which
        // is why the earlier test passed while the lint was wrong.
        assert!(flags("END;", &["end"]));
        assert!(flags("END WORK;", &["end"]));
        assert!(flags("END TRANSACTION;", &["end"]));
        for sql in [
            "CREATE OR REPLACE VIEW awa.v AS SELECT CASE WHEN enabled THEN 1 ELSE 0 END;",
            "UPDATE awa.t SET x = CASE WHEN a THEN 1 ELSE 2 END;",
            "CREATE INDEX IF NOT EXISTS i ON t ((CASE WHEN a THEN 1 ELSE 2 END));",
        ] {
            assert!(
                !flags(sql, &["end"]),
                "a CASE … END expression must not read as transaction control: {sql}"
            );
        }

        // Likewise `VACUUM` starts a statement; `vacuum_truncate` is a storage
        // parameter in the middle of an ALTER.
        assert!(flags("VACUUM ANALYZE awa.t;", &["vacuum"]));
        assert!(!flags(
            "ALTER TABLE awa.t SET (vacuum_truncate = false);",
            &["vacuum"]
        ));

        // COMMIT/ROLLBACK PREPARED are covered by the plain forms.
        assert!(flags("COMMIT PREPARED 'x';", &["commit"]));
        assert!(flags("ROLLBACK PREPARED 'x';", &["rollback"]));

        // Other synonyms and nesting forms.
        assert!(flags("ABORT;", &["abort"]));
        assert!(flags("RELEASE my_savepoint;", &["release"]));
        assert!(flags(
            "PREPARE TRANSACTION 'x';",
            &["prepare", "transaction"]
        ));
        // A prepared *statement* is fine and must not match.
        assert!(!flags(
            "PREPARE s AS SELECT 1;",
            &["prepare", "transaction"]
        ));

        // Statements PostgreSQL refuses inside a transaction block.
        assert!(flags("CREATE DATABASE d;", &["create", "database"]));
        assert!(flags(
            "ALTER SYSTEM SET work_mem = '5MB';",
            &["alter", "system"]
        ));
        assert!(flags("REINDEX DATABASE d;", &["reindex", "database"]));
        assert!(flags("CLUSTER;", &["cluster"]));
        assert!(flags("DISCARD ALL;", &["discard"]));
        assert!(flags(
            "CREATE TABLESPACE ts LOCATION '/x';",
            &["create", "tablespace"]
        ));
        // ...but a normal CREATE TABLE is not a TABLESPACE, and vice versa.
        assert!(!flags(
            "CREATE TABLE IF NOT EXISTS t (x INT);",
            &["create", "tablespace"]
        ));
        assert!(!flags(
            "CREATE TABLESPACE ts LOCATION '/x';",
            &["create", "table"]
        ));

        // Control words appearing mid-statement are not statement starts.
        assert!(!flags("COMMENT ON TABLE awa.t IS 'begin';", &["begin"]));
        assert!(!flags(
            "SELECT awa.f() FROM awa.t WHERE release_id = 1;",
            &["release"]
        ));
    }

    /// Statement splitting must ignore semicolons inside comments, string
    /// literals, and dollar-quoted bodies.
    #[test]
    fn top_level_statements_splits_only_on_real_separators() {
        let sql = "SELECT 'a;b'; -- c;d\n\
                   CREATE OR REPLACE FUNCTION f() RETURNS void AS $fn$ \
                   BEGIN PERFORM 1; END $fn$ LANGUAGE plpgsql; \
                   CREATE TABLE IF NOT EXISTS awa.t (x INT);";
        let statements = top_level_statements(sql);
        assert_eq!(
            statements.len(),
            3,
            "expected 3 statements, got {statements:?}"
        );
        assert!(statement_starts_with(&statements[0], &["select"]));
        assert!(statement_starts_with(
            &statements[1],
            &["create", "or", "replace", "function"]
        ));
        assert!(statement_starts_with(
            &statements[2],
            &["create", "table", "if", "not", "exists"]
        ));
        // The function body's own BEGIN/END never becomes a statement.
        assert!(!statements
            .iter()
            .any(|st| statement_starts_with(st, &["begin"])));
        assert!(!statements
            .iter()
            .any(|st| statement_starts_with(st, &["end"])));
    }

    /// Dollar-quoted bodies and quoted literals are invisible to the top-level
    /// scan, so a plpgsql `BEGIN`/`END` block is not transaction control.
    #[test]
    fn strip_to_top_level_removes_bodies_comments_and_literals() {
        let sql = "CREATE OR REPLACE FUNCTION f() RETURNS void AS $fn$ \
                   BEGIN COMMIT; END $fn$ LANGUAGE plpgsql; \
                   -- COMMIT; in a comment \n \
                   SELECT 'COMMIT;'; \
                   /* COMMIT; in a block comment */ \
                   CREATE TABLE IF NOT EXISTS awa.t (x INT);";
        let top = strip_to_top_level(sql);
        assert!(
            find_statements(&top, &["commit"]).is_empty(),
            "COMMIT inside a body, comment, or literal is not statement-level: {top}"
        );
        assert_eq!(find_statements(&top, &["create", "table"]).len(), 1);
    }

    /// The top-level statements of a migration step, `;`-delimited.
    ///
    /// Semicolons inside comments, string literals, and dollar-quoted bodies are
    /// removed by [`strip_to_top_level`] first, so the remaining ones are real
    /// statement separators.
    fn top_level_statements(sql: &str) -> Vec<String> {
        strip_to_top_level(sql)
            .split(';')
            .map(|statement| statement.trim().to_string())
            .filter(|statement| !statement.is_empty())
            .collect()
    }

    /// Whether a statement *begins* with a keyword sequence.
    ///
    /// This is the distinction the transaction-control lint needs: `END` starts
    /// a statement only when it is transaction control, whereas the `END` of a
    /// `CASE` expression is always mid-statement. Matching anywhere in the text
    /// flagged `SELECT CASE WHEN a THEN 1 ELSE 0 END;` as a transaction end.
    fn statement_starts_with(statement: &str, keywords: &[&str]) -> bool {
        find_statements(statement, keywords).first() == Some(&0)
    }

    /// Every migration version paired with the SQL file that defines it.
    ///
    /// A migration's step list may replay earlier files first (v027 re-runs
    /// V23/V22 before its own step); the version's own file is always last.
    fn own_step_per_version() -> Vec<(i32, &'static str)> {
        MIGRATIONS
            .iter()
            .map(|&(version, _, steps)| {
                (
                    version,
                    *steps.last().expect("every migration has at least one step"),
                )
            })
            .collect()
    }

    // ── Atomicity: the whole run is one transaction, so every step must be
    //    transaction-safe. A single `CREATE INDEX CONCURRENTLY` would make
    //    `run()` fail outright ("cannot run inside a transaction block") and,
    //    if ever worked around, would silently break all-or-nothing recovery.

    #[test]
    fn every_migration_step_is_transaction_safe() {
        for &(version, _, steps) in MIGRATIONS {
            for step in migration_steps(steps) {
                if let Some(violation) = transaction_safety_violation(step) {
                    panic!("migration v{version}: {violation}");
                }
            }
        }
    }

    /// Why `step` cannot run inside the runner's single transaction, or `None`.
    ///
    /// Extracted from the corpus test so the rules themselves are testable: a
    /// test that pokes `find_statements` proves the *scanner* works, not that
    /// this lint applies it. Both bugs found in review were of that shape — the
    /// test exercised a helper while the rule was wrong.
    fn transaction_safety_violation(step: &str) -> Option<String> {
        // Checked against the *raw* text, dollar-quoted bodies included: these
        // are never valid here, and this repo routinely builds DDL with
        // `EXECUTE format(...)` inside plpgsql, so a body-built `VACUUM` breaks
        // the transaction just as surely as a direct one. Both are matched as
        // whole words, so the real `vacuum_truncate` / `autovacuum_vacuum_*`
        // storage parameters do not trip them.
        //
        // `CONCURRENTLY` is a modifier rather than a statement start, so the raw
        // check is the only one that can see it at all.
        for banned in ["concurrently", "vacuum"] {
            if !find_statements(step, &[banned]).is_empty() {
                return Some(format!(
                    "runs `{banned}`, which cannot execute inside the single \
                     migration transaction"
                ));
            }
        }

        // Explicit transaction control, and the statements PostgreSQL refuses
        // inside a transaction block at all.
        //
        // Matched at *statement start* only. That is what separates a
        // transaction `END` from the `END` of a `CASE` expression. plpgsql
        // bodies are stripped before splitting, so their `BEGIN`/`END` blocks
        // are invisible here — which is why the non-transactional statements
        // above also get the raw check.
        //
        // Every entry in the second group was verified against PostgreSQL 16 to
        // fail with "cannot run inside a transaction block". `COMMIT PREPARED` /
        // `ROLLBACK PREPARED` need no entry because `commit` / `rollback`
        // already match them, and `END WORK` / `END TRANSACTION` by `end`.
        const CONTROL: &[&[&str]] = &[
            // Transaction control.
            &["begin"],
            &["commit"],
            &["rollback"],
            &["abort"],
            &["end"],
            &["savepoint"],
            &["release"],
            &["start", "transaction"],
            &["prepare", "transaction"],
            // Statements PostgreSQL cannot run inside a transaction.
            &["create", "database"],
            &["drop", "database"],
            &["create", "tablespace"],
            &["drop", "tablespace"],
            &["alter", "system"],
            &["reindex", "database"],
            &["reindex", "system"],
            &["cluster"],
            &["discard"],
            &["create", "subscription"],
            &["alter", "subscription"],
            &["drop", "subscription"],
        ];
        for statement in top_level_statements(step) {
            for control in CONTROL {
                if statement_starts_with(&statement, control) {
                    return Some(format!(
                        "issues `{}`; it cannot run inside the single transaction \
                         the runner owns",
                        control.join(" ")
                    ));
                }
            }
        }
        None
    }

    /// The rule must reject every hazard and accept every legitimate shape.
    ///
    /// Drives `transaction_safety_violation` directly — the same function the
    /// corpus test uses — so a rule that stops rejecting something fails here.
    #[test]
    fn transaction_safety_rule_rejects_hazards_and_accepts_valid_sql() {
        let rejected = |sql: &str| transaction_safety_violation(sql).is_some();

        // Direct statements.
        for hazard in [
            "VACUUM ANALYZE awa.jobs_hot;",
            "CREATE INDEX CONCURRENTLY i ON awa.jobs_hot (id);",
            "BEGIN;",
            "COMMIT;",
            "END;",
            "ABORT;",
            "ROLLBACK PREPARED 'x';",
            "SAVEPOINT s;",
            "RELEASE s;",
            "START TRANSACTION;",
            "PREPARE TRANSACTION 'x';",
            "CREATE DATABASE d;",
            "DROP TABLESPACE ts;",
            "ALTER SYSTEM SET work_mem = '5MB';",
            "REINDEX DATABASE awa_test;",
            "CLUSTER awa.jobs_hot USING i;",
            "DISCARD ALL;",
            "CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION p;",
        ] {
            assert!(rejected(hazard), "should be rejected: {hazard}");
        }

        // Built inside a plpgsql body and executed by the migration — the body
        // is stripped, so only the raw check can see these.
        assert!(rejected(
            "CREATE OR REPLACE FUNCTION awa.f() RETURNS void LANGUAGE plpgsql AS $fn$ \
             BEGIN EXECUTE format('VACUUM (ANALYZE) %I.jobs_hot', 'awa'); END $fn$;"
        ));
        assert!(rejected(
            "CREATE OR REPLACE FUNCTION awa.f() RETURNS void LANGUAGE plpgsql AS $fn$ \
             BEGIN EXECUTE 'CREATE INDEX CONCURRENTLY i ON awa.jobs_hot (id)'; END $fn$;"
        ));

        // Legitimate migration SQL must pass.
        for benign in [
            "CREATE TABLE IF NOT EXISTS awa.t (x INT);",
            "ALTER TABLE awa.t SET (vacuum_truncate = false);",
            "ALTER TABLE awa.t SET (autovacuum_vacuum_scale_factor = 0.05);",
            "CREATE INDEX IF NOT EXISTS i ON awa.t ((CASE WHEN a THEN 1 ELSE 2 END));",
            "CREATE OR REPLACE VIEW awa.v AS SELECT CASE WHEN a THEN 1 ELSE 0 END;",
            "UPDATE awa.t SET x = CASE WHEN a THEN 1 ELSE 2 END;",
            "CREATE TABLESPACE_LOOKALIKE_NOT_A_STATEMENT",
            // A plpgsql body's own BEGIN/END block is not transaction control.
            "CREATE OR REPLACE FUNCTION awa.f() RETURNS void LANGUAGE plpgsql AS $fn$ \
             BEGIN PERFORM 1; END $fn$;",
            "COMMENT ON TABLE awa.t IS 'begin; commit;';",
        ] {
            assert_eq!(
                transaction_safety_violation(benign),
                None,
                "should be accepted: {benign}"
            );
        }
    }

    // ── Idempotency: `run()` replays a version's own file whenever an older
    //    schema catches up, external runners may retry a file after a crash,
    //    and several migrations deliberately re-run earlier files (v027 →
    //    V23/V22). Unguarded DDL would make any of those a hard error.

    #[test]
    fn every_migration_guards_its_ddl() {
        for &(version, _, steps) in MIGRATIONS {
            for step in migration_steps(steps) {
                let top = strip_to_top_level(step);

                for (keywords, label) in [
                    (vec!["create", "table"], "CREATE TABLE"),
                    (vec!["create", "sequence"], "CREATE SEQUENCE"),
                    (vec!["create", "index"], "CREATE INDEX"),
                    (vec!["create", "unique", "index"], "CREATE UNIQUE INDEX"),
                ] {
                    for at in find_statements(&top, &keywords) {
                        let tail = &top[at..];
                        let mut guarded = keywords.clone();
                        guarded.extend_from_slice(&["if", "not", "exists"]);
                        assert!(
                            find_statements(tail, &guarded).first() == Some(&0),
                            "migration v{version} has an unguarded `{label}` \
                             (needs IF NOT EXISTS to stay re-runnable): …{}…",
                            tail[..tail.len().min(80)].replace('\n', " ")
                        );
                    }
                }

                // `CREATE FUNCTION` / `CREATE VIEW` must be replaceable.
                for (keywords, label) in [
                    (vec!["create", "function"], "CREATE FUNCTION"),
                    (vec!["create", "view"], "CREATE VIEW"),
                ] {
                    if let Some(&at) = find_statements(&top, &keywords).first() {
                        panic!(
                            "migration v{version} has a bare `{label}` (needs OR REPLACE \
                             to stay re-runnable): …{}…",
                            top[at..(at + 80).min(top.len())].replace('\n', " ")
                        );
                    }
                }

                // `CREATE TRIGGER` has no IF NOT EXISTS, so each one must be
                // preceded by a `DROP TRIGGER IF EXISTS` for the same name.
                for at in find_statements(&top, &["create", "trigger"]) {
                    let name: String = top[at..]
                        .split_whitespace()
                        .nth(2)
                        .unwrap_or_default()
                        .to_string();
                    let preceding = top[..at].to_ascii_lowercase();
                    let dropped = find_statements(
                        &preceding,
                        &[
                            "drop",
                            "trigger",
                            "if",
                            "exists",
                            &name.to_ascii_lowercase(),
                        ],
                    );
                    assert!(
                        !dropped.is_empty(),
                        "migration v{version} creates trigger `{name}` without a preceding \
                         `DROP TRIGGER IF EXISTS {name}`, so re-running the file fails"
                    );
                }
            }
        }
    }

    /// Each migration records exactly its own version, and records it in a way
    /// that survives a replay. Without `ON CONFLICT DO NOTHING`, re-running a
    /// file would abort the whole migration transaction on the primary key.
    #[test]
    fn every_migration_records_its_version_idempotently() {
        for (version, own) in own_step_per_version() {
            let top = strip_to_top_level(own);
            let inserts = find_statements(&top, &["insert", "into", "awa.schema_version"]);
            assert_eq!(
                inserts.len(),
                1,
                "migration v{version} should record its version exactly once, found {}",
                inserts.len()
            );
            let statement = &top[inserts[0]..];
            let statement = &statement[..statement.find(';').map_or(statement.len(), |e| e + 1)];
            // Stripping the quoted description leaves `values ( 43, )`, so
            // collapse whitespace *and* the space after the opening paren.
            let normalized = statement
                .to_ascii_lowercase()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .replace("( ", "(");
            assert!(
                normalized.contains(&format!("values ({version},")),
                "migration v{version} records a different version: {normalized}"
            );
            assert!(
                normalized.contains("on conflict (version) do nothing"),
                "migration v{version} must record its version with \
                 `ON CONFLICT (version) DO NOTHING` so a replay is a no-op"
            );
        }
    }

    /// The version a migration records must match the key it is listed under,
    /// and every listed version must be unique and ordered.
    #[test]
    fn migration_versions_are_unique_and_ordered() {
        let mut previous = 0;
        for &(version, _, _) in MIGRATIONS {
            assert!(
                version > previous,
                "migration versions must strictly increase: v{version} follows v{previous}"
            );
            previous = version;
        }
        assert_eq!(
            previous, CURRENT_VERSION,
            "CURRENT_VERSION must match the highest listed migration"
        );
    }

    #[test]
    fn migration_sql_range_all() {
        let all = migration_sql_range(0, CURRENT_VERSION);
        assert_eq!(all.len(), MIGRATIONS.len());
        assert_eq!(all.first().unwrap().0, 1);
        assert_eq!(all.last().unwrap().0, CURRENT_VERSION);
    }

    #[test]
    fn migration_sql_range_subset() {
        let subset = migration_sql_range(2, CURRENT_VERSION);
        assert!(subset.iter().all(|(v, _, _)| *v > 2));
        let expected = MIGRATIONS.iter().filter(|&&(v, _, _)| v > 2).count();
        assert_eq!(subset.len(), expected);
    }

    #[test]
    fn migration_sql_range_single() {
        let single = migration_sql_range(2, 3);
        assert_eq!(single.len(), 1);
        assert_eq!(single[0].0, 3);
        assert!(!single[0].2.is_empty());
    }

    #[test]
    fn migration_sql_range_empty_when_equal() {
        let empty = migration_sql_range(CURRENT_VERSION, CURRENT_VERSION);
        assert!(empty.is_empty());
    }

    #[test]
    fn migration_sql_range_empty_when_inverted() {
        let empty = migration_sql_range(3, 1);
        assert!(empty.is_empty());
    }

    #[test]
    fn migration_sql_range_matches_full() {
        let full = migration_sql();
        let ranged = migration_sql_range(0, CURRENT_VERSION);
        assert_eq!(full.len(), ranged.len());
        for (f, r) in full.iter().zip(ranged.iter()) {
            assert_eq!(f.0, r.0);
            assert_eq!(f.1, r.1);
            assert_eq!(f.2, r.2);
        }
    }
}
