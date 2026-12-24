//! Schema and model reads for runtime long-running attempt lists (ADR-055,
//! migration v065).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::admin::{self, RuntimeSnapshotInput, StorageCapability};
use awa_model::{audited_sql, migrations, QueueStorage, QueueStorageConfig};
use chrono::{TimeDelta, Utc};
use sqlx::PgPool;
use std::collections::HashMap;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

async fn apply(pool: &PgPool, from: i32, to: i32) -> TestResult {
    for (_, _, sql) in migrations::migration_sql_range(from, to) {
        sqlx::raw_sql(audited_sql(sql)).execute(pool).await?;
    }
    Ok(())
}

fn snapshot(instance_id: Uuid) -> RuntimeSnapshotInput {
    RuntimeSnapshotInput {
        instance_id,
        hostname: Some("host".into()),
        pid: 1,
        version: "0.7.0".into(),
        storage_capability: StorageCapability::QueueStorage,
        transition_role: Default::default(),
        started_at: Utc::now(),
        snapshot_interval_ms: 10_000,
        healthy: true,
        postgres_connected: true,
        poll_loop_alive: true,
        heartbeat_alive: true,
        maintenance_alive: true,
        shutting_down: false,
        leader: false,
        maintenance_leader: true,
        global_max_workers: None,
        queues: Vec::<admin::QueueRuntimeSnapshot>::new(),
        queue_descriptor_hashes: HashMap::new(),
        job_kind_descriptor_hashes: HashMap::new(),
    }
}

async fn publish(
    pool: &PgPool,
    instance_id: Uuid,
    schema: Option<&str>,
    published_ago: TimeDelta,
    attempts: &[(i64, i64)],
) -> TestResult {
    let (job_ids, run_leases): (Vec<i64>, Vec<i64>) = attempts.iter().copied().unzip();
    sqlx::query(
        "INSERT INTO awa.runtime_attempts
             (instance_id, storage_schema, published_at, held_total, job_ids, run_leases)
         VALUES ($1, $2, now() - make_interval(secs => $3), $4, $5, $6)",
    )
    .bind(instance_id)
    .bind(schema)
    .bind(published_ago.num_seconds() as f64)
    .bind(attempts.len() as i32)
    .bind(&job_ids)
    .bind(&run_leases)
    .execute(pool)
    .await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn reads_report_nothing_before_v065_and_v065_replays(pool: PgPool) -> TestResult {
    apply(&pool, 0, 64).await?;
    let instance = Uuid::new_v4();
    admin::upsert_runtime_snapshot(&pool, &snapshot(instance)).await?;

    let listed = admin::list_runtime_instances(&pool).await?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].attempts_unpublished_since, None);
    assert!(admin::attempt_instances(&pool, &[(1, 1)]).await?.is_empty());
    assert_eq!(admin::runtime_attempts(&pool, instance).await?, None);
    assert_eq!(
        admin::cleanup_runtime_attempts(&pool, TimeDelta::hours(24)).await?,
        0
    );

    apply(&pool, 64, 65).await?;
    apply(&pool, 64, 65).await?;
    let version: i32 = sqlx::query_scalar("SELECT max(version) FROM awa.schema_version")
        .fetch_one(&pool)
        .await?;
    assert_eq!(version, 65);

    // A snapshot written by a binary that does not know the column still
    // works and leaves it null.
    admin::upsert_runtime_snapshot(&pool, &snapshot(instance)).await?;
    sqlx::query(
        "UPDATE awa.runtime_instances
         SET attempts_unpublished_since = now() - interval '5 minutes'
         WHERE instance_id = $1",
    )
    .bind(instance)
    .execute(&pool)
    .await?;
    let listed = admin::list_runtime_instances(&pool).await?;
    let since = listed[0]
        .attempts_unpublished_since
        .ok_or("attempts_unpublished_since should be read once the column exists")?;
    assert!(since < Utc::now() - TimeDelta::minutes(4));
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn table_matches_the_adr(pool: PgPool) -> TestResult {
    migrations::run(&pool).await?;
    let options: Vec<String> = sqlx::query_scalar(
        "SELECT unnest(reloptions) FROM pg_class WHERE oid = 'awa.runtime_attempts'::regclass",
    )
    .fetch_all(&pool)
    .await?;
    for expected in [
        "fillfactor=50",
        "autovacuum_vacuum_scale_factor=0",
        "autovacuum_vacuum_threshold=50",
    ] {
        assert!(
            options.iter().any(|option| option == expected),
            "missing {expected} in {options:?}"
        );
    }
    let triggers: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_trigger
         WHERE tgrelid = 'awa.runtime_attempts'::regclass AND NOT tgisinternal",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(triggers, 0, "writing the list must not take the cron lock");

    let instance = Uuid::new_v4();
    let mismatched = sqlx::query(
        "INSERT INTO awa.runtime_attempts
             (instance_id, published_at, held_total, job_ids, run_leases)
         VALUES ($1, now(), 2, ARRAY[1, 2]::bigint[], ARRAY[1]::bigint[])",
    )
    .bind(instance)
    .execute(&pool)
    .await;
    assert!(mismatched.is_err(), "job ids and run leases must pair up");
    let undercounted = sqlx::query(
        "INSERT INTO awa.runtime_attempts
             (instance_id, published_at, held_total, job_ids, run_leases)
         VALUES ($1, now(), 1, ARRAY[1, 2]::bigint[], ARRAY[1, 1]::bigint[])",
    )
    .bind(instance)
    .execute(&pool)
    .await;
    assert!(
        undercounted.is_err(),
        "held_total counts every listed attempt"
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn attempt_instances_match_the_run_lease_and_the_active_storage(pool: PgPool) -> TestResult {
    migrations::run(&pool).await?;
    let active = QueueStorage::active_schema(&pool).await?;
    let here = Uuid::new_v4();
    let other_schema = Uuid::new_v4();
    let older = Uuid::new_v4();
    publish(
        &pool,
        here,
        active.as_deref(),
        TimeDelta::seconds(5),
        &[(10, 1), (11, 2)],
    )
    .await?;
    publish(
        &pool,
        other_schema,
        Some("some_other_schema"),
        TimeDelta::zero(),
        &[(12, 1)],
    )
    .await?;
    // A stale list naming an attempt a newer list also names.
    publish(
        &pool,
        older,
        active.as_deref(),
        TimeDelta::minutes(10),
        &[(11, 2)],
    )
    .await?;

    let found = admin::attempt_instances(&pool, &[(10, 1), (11, 2), (11, 3), (12, 1)]).await?;
    assert_eq!(found.len(), 2, "{found:?}");
    assert_eq!(found[&(10, 1)].instance_id, here);
    assert_eq!(found[&(11, 2)].instance_id, here);
    assert!(
        !found.contains_key(&(11, 3)),
        "a newer attempt of the same job is not the listed one"
    );
    assert!(
        !found.contains_key(&(12, 1)),
        "another schema's job ids are not this storage's"
    );

    let list = admin::runtime_attempts(&pool, here)
        .await?
        .ok_or("the instance published a list")?;
    assert_eq!(list.attempts, vec![(10, 1), (11, 2)]);
    assert_eq!(list.held_total, 2);
    assert_eq!(list.storage_schema, active);
    assert_eq!(admin::runtime_attempts(&pool, Uuid::new_v4()).await?, None);
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn cleanup_keeps_lists_while_their_snapshot_or_age_says_so(pool: PgPool) -> TestResult {
    migrations::run(&pool).await?;
    let live_unchanged = Uuid::new_v4();
    let dead_recent = Uuid::new_v4();
    let dead_old = Uuid::new_v4();
    admin::upsert_runtime_snapshot(&pool, &snapshot(live_unchanged)).await?;
    for (instance, ago) in [
        (live_unchanged, TimeDelta::hours(30)),
        (dead_recent, TimeDelta::hours(1)),
        (dead_old, TimeDelta::hours(30)),
    ] {
        publish(&pool, instance, None, ago, &[(1, 1)]).await?;
    }

    let deleted = admin::cleanup_runtime_attempts(&pool, TimeDelta::hours(24)).await?;
    assert_eq!(deleted, 1);
    let left: Vec<Uuid> =
        sqlx::query_scalar("SELECT instance_id FROM awa.runtime_attempts ORDER BY instance_id")
            .fetch_all(&pool)
            .await?;
    let mut expected = vec![live_unchanged, dead_recent];
    expected.sort();
    assert_eq!(left, expected);
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn attempt_instances_follow_the_active_schema_without_the_backend_marker(
    pool: PgPool,
) -> TestResult {
    migrations::run(&pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: "attempts_qs".into(),
        ..Default::default()
    })?;
    store.install(&pool).await?;
    store.activate_backend(&pool).await?;
    let instance = Uuid::new_v4();
    publish(
        &pool,
        instance,
        Some("attempts_qs"),
        TimeDelta::zero(),
        &[(7, 1)],
    )
    .await?;
    publish(&pool, Uuid::new_v4(), None, TimeDelta::zero(), &[(7, 1)]).await?;

    sqlx::query("DELETE FROM awa.runtime_storage_backends WHERE backend = 'queue_storage'")
        .execute(&pool)
        .await?;
    let found = admin::attempt_instances(&pool, &[(7, 1)]).await?;
    assert_eq!(
        found.get(&(7, 1)).map(|attempt| attempt.instance_id),
        Some(instance),
        "the transition state names the active schema when the marker row is gone"
    );
    Ok(())
}
