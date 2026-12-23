#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use awa_model::{migrations, QueueStorage, QueueStorageConfig};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Executor, PgPool};
use std::str::FromStr;
use std::time::Duration;

type TestResult = Result<(), Box<dyn std::error::Error>>;
const SCHEMAS: [&str; 3] = ["awa", "custom_lanes", "custom_legacy"];

#[tokio::test]
async fn runtime_uses_prepared_lane_sequences_without_schema_create() -> TestResult {
    let url = std::env::var("DATABASE_URL")?;
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let owner = format!("lane_owner_{suffix}");
    let runtime = format!("lane_runtime_{suffix}");
    let database = format!("lane_db_{suffix}");
    admin.execute(sqlx::raw_sql(awa_model::audited_sql(format!("CREATE ROLE {owner} LOGIN PASSWORD 'lane_test'; CREATE ROLE {runtime} LOGIN PASSWORD 'lane_test';")))).await?;
    admin
        .execute(sqlx::raw_sql(awa_model::audited_sql(format!(
            "CREATE DATABASE {database} OWNER {owner}"
        ))))
        .await?;
    let options = PgConnectOptions::from_str(&url)?
        .database(&database)
        .password("lane_test");
    let result = exercise(options, &owner, &runtime).await;
    admin
        .execute(sqlx::raw_sql(awa_model::audited_sql(format!(
            "DROP DATABASE {database} WITH (FORCE)"
        ))))
        .await?;
    admin
        .execute(sqlx::raw_sql(awa_model::audited_sql(format!(
            "DROP ROLE {runtime}; DROP ROLE {owner};"
        ))))
        .await?;
    admin.close().await;
    result
}

async fn exercise(options: PgConnectOptions, owner: &str, runtime: &str) -> TestResult {
    let owner_pool = PgPoolOptions::new()
        .max_connections(3)
        .connect_with(options.clone().username(owner))
        .await?;
    for (_, _, statement) in migrations::migration_sql_range(0, 48) {
        owner_pool
            .execute(sqlx::raw_sql(awa_model::audited_sql(statement)))
            .await?;
    }
    let mut schema_shapes_before = Vec::new();
    for schema in SCHEMAS {
        if schema != "awa" {
            QueueStorage::new(QueueStorageConfig {
                schema: schema.into(),
                queue_slot_count: 6,
                lease_slot_count: 4,
                claim_slot_count: 3,
                lease_claim_receipts: schema != "custom_legacy",
                ..Default::default()
            })?
            .prepare_schema(&owner_pool)
            .await?;
        }
        schema_shapes_before.push(schema_snapshot(&owner_pool, schema).await?);
        let legacy_helper =
            include_str!("fixtures/v046_ensure_lane_sequences.sql").replace("__schema__", schema);
        owner_pool
            .execute(sqlx::raw_sql(awa_model::audited_sql(legacy_helper)))
            .await?;
        owner_pool.execute(sqlx::raw_sql(awa_model::audited_sql(format!(r#"
            GRANT USAGE ON SCHEMA {schema} TO {runtime};
            GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA {schema} TO {runtime};
            GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA {schema} TO {runtime};
            GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {schema} TO {runtime};
            ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO {runtime};
            SELECT {schema}.ensure_lane_sequences('prepared_queue', 2::smallint, 0::smallint);
        "#)))).await?;
    }
    for schema in SCHEMAS {
        let store = QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            queue_stripe_count: 2,
            ..Default::default()
        })?;
        store.prepare_queue(&owner_pool, "striped_queue", 2).await?;
        store.prepare_queue(&owner_pool, "striped_queue", 2).await?;
        let lane_count: i64 = sqlx::query_scalar(awa_model::audited_sql(format!(
            "SELECT count(*) FROM {schema}.queue_enqueue_heads WHERE queue LIKE 'striped_queue%'"
        )))
        .fetch_one(&owner_pool)
        .await?;
        // The unstriped queue and two stripes, four priorities, two shards.
        assert_eq!(lane_count, 24);
        assert!(store
            .prepare_queue(&owner_pool, "invalid", 0)
            .await
            .is_err());
        assert!(store
            .prepare_queue(&owner_pool, "invalid", 65)
            .await
            .is_err());
    }
    assert_preparation_lock_order(&owner_pool).await?;
    let wide_lane_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM awa.queue_enqueue_heads WHERE queue LIKE 'wide_queue#%'",
    )
    .fetch_one(&owner_pool)
    .await?;
    assert_eq!(wide_lane_count, 96);
    let runtime_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.username(runtime))
        .await?;
    for schema in SCHEMAS {
        let error = runtime_pool
            .execute(sqlx::raw_sql(awa_model::audited_sql(format!(
                "SELECT {schema}.ensure_lane_sequences('prepared_queue', 2::smallint, 0::smallint)"
            ))))
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("42501")
        );
    }
    migrations::run(&owner_pool).await?;
    for (schema, shape_before) in SCHEMAS.into_iter().zip(schema_shapes_before) {
        assert_eq!(schema_snapshot(&owner_pool, schema).await?, shape_before);
        check_runtime(&runtime_pool, schema).await?;
        let cursor_sql = format!("SELECT {schema}.sequence_next_value(seq_name) FROM {schema}.queue_enqueue_heads WHERE queue='prepared_queue' AND priority=2 AND enqueue_shard=0");
        let before: i64 = sqlx::query_scalar(awa_model::audited_sql(cursor_sql.clone()))
            .fetch_one(&runtime_pool)
            .await?;
        QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            ..Default::default()
        })?
        .prepare_queue(&owner_pool, "prepared_queue", 1)
        .await?;
        let after: i64 = sqlx::query_scalar(awa_model::audited_sql(cursor_sql))
            .fetch_one(&runtime_pool)
            .await?;
        assert_eq!(before, after);
    }
    assert_no_head_table_ddl_locks(&owner_pool).await?;
    owner_pool
        .execute(sqlx::raw_sql(awa_model::audited_sql(format!(
            "BEGIN;
         SELECT awa.configure_claim_routes('custom_lanes',true);
         GRANT SELECT, INSERT, DELETE ON custom_lanes.route_ends TO {runtime};
         GRANT SELECT, UPDATE ON custom_lanes.route_slots TO {runtime};
         GRANT EXECUTE ON FUNCTION custom_lanes.sync_route_guards(boolean) TO {runtime};
         COMMIT;"
        ))))
        .await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: "custom_lanes".into(),
        queue_slot_count: 6,
        lease_slot_count: 4,
        claim_slot_count: 3,
        lease_claim_receipts: true,
        ..Default::default()
    })?;
    store.enqueue_batch(&runtime_pool, "routed", 2, 2).await?;
    let jobs = store
        .claim_runtime_batch(&runtime_pool, "routed", 2, Duration::ZERO)
        .await?;
    assert_eq!(jobs.len(), 2);
    assert_eq!(
        store
            .complete_runtime_batch(&runtime_pool, &jobs)
            .await?
            .len(),
        2
    );
    store.rotate(&runtime_pool).await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT next_lane_seq FROM custom_lanes.route_ends WHERE queue='routed'"
        )
        .fetch_one(&runtime_pool)
        .await?,
        3
    );
    let invalid = sqlx::query("INSERT INTO custom_lanes.route_ends VALUES ('routed',2,0,3,6)")
        .execute(&runtime_pool)
        .await
        .unwrap_err();
    assert_eq!(
        invalid.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
    owner_pool
        .execute(sqlx::raw_sql(awa_model::audited_sql(format!(
            "REVOKE INSERT ON custom_lanes.route_ends FROM {runtime}"
        ))))
        .await?;
    let denied = sqlx::query("INSERT INTO custom_lanes.route_ends VALUES ('routed',2,0,3,0)")
        .execute(&runtime_pool)
        .await
        .unwrap_err();
    assert_eq!(
        denied.as_database_error().unwrap().code().as_deref(),
        Some("42501")
    );
    sqlx::query(
        "INSERT INTO custom_lanes.ready_segments
         (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
         VALUES (0,0,'late_routed',2,1,2,now())",
    )
    .execute(&runtime_pool)
    .await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT next_lane_seq FROM custom_lanes.route_ends WHERE queue='late_routed'"
        )
        .fetch_one(&runtime_pool)
        .await?,
        2
    );
    owner_pool
        .execute(sqlx::raw_sql(awa_model::audited_sql(format!(
            "GRANT EXECUTE ON FUNCTION custom_lanes.record_late_segment() TO {runtime}"
        ))))
        .await?;
    let mut producer = runtime_pool.acquire().await?;
    sqlx::raw_sql(
        "CREATE TEMP TABLE ready_segments_0 (LIKE custom_lanes.ready_segments INCLUDING DEFAULTS);
         CREATE TRIGGER record_late_segment AFTER INSERT ON pg_temp.ready_segments_0
         FOR EACH ROW EXECUTE FUNCTION custom_lanes.record_late_segment()",
    )
    .execute(&mut *producer)
    .await?;
    let forged = sqlx::query(
        "INSERT INTO pg_temp.ready_segments_0
            (ready_slot, ready_generation, queue, priority, enqueue_shard, first_lane_seq, next_lane_seq, first_run_at)
         VALUES (0, 0, 'routed', 2, 0, 1, 2, now())"
    ).execute(&mut *producer).await.unwrap_err();
    assert!(
        forged
            .to_string()
            .contains("unexpected segment trigger source"),
        "{forged}"
    );
    drop(producer);
    runtime_pool.close().await;
    owner_pool.close().await;
    Ok(())
}

async fn assert_preparation_lock_order(pool: &PgPool) -> TestResult {
    let mut blocker = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind("awa:wide_queue#10:1:0")
        .execute(blocker.as_mut())
        .await?;

    let prepare_pool = pool.clone();
    let preparation = tokio::spawn(async move {
        QueueStorage::new(QueueStorageConfig {
            queue_stripe_count: 12,
            ..Default::default()
        })?
        .prepare_queue(&prepare_pool, "wide_queue", 2)
        .await
    });

    let mut waiting_on_stripe_ten = false;
    for _ in 0..100 {
        waiting_on_stripe_ten = sqlx::query_scalar(
            r#"SELECT EXISTS (
                SELECT 1 FROM pg_locks
                WHERE locktype = 'advisory' AND NOT granted
                  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
            )"#,
        )
        .fetch_one(pool)
        .await?;
        if waiting_on_stripe_ten {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let stripe_two_is_unlocked: bool =
        sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))")
            .bind("awa:wide_queue#2:1:0")
            .fetch_one(pool)
            .await?;
    blocker.rollback().await?;
    preparation.await??;
    assert!(waiting_on_stripe_ten);
    assert!(stripe_two_is_unlocked);
    Ok(())
}

async fn schema_snapshot(
    pool: &PgPool,
    schema: &str,
) -> Result<(i32, i32, i32, String), sqlx::Error> {
    sqlx::query_as(awa_model::audited_sql(format!(
        "SELECT \
            (SELECT slot_count FROM {schema}.queue_ring_state WHERE singleton), \
            (SELECT slot_count FROM {schema}.lease_ring_state WHERE singleton), \
            (SELECT slot_count FROM {schema}.claim_ring_state WHERE singleton), \
            pg_get_functiondef('{schema}.claim_ready_runtime(text,bigint,double precision,double precision)'::regprocedure)"
    )))
    .fetch_one(pool)
    .await
}

async fn assert_no_head_table_ddl_locks(pool: &PgPool) -> TestResult {
    let mut transaction = pool.begin().await?;
    for (_, _, statement) in migrations::migration_sql_range(48, 49) {
        transaction
            .execute(sqlx::raw_sql(awa_model::audited_sql(statement)))
            .await?;
    }
    let exclusive_locks: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_locks \
         WHERE pid = pg_backend_pid() AND mode = 'AccessExclusiveLock' \
           AND relation IN ( \
             'awa.queue_enqueue_heads'::regclass, 'awa.queue_claim_heads'::regclass, \
             'custom_lanes.queue_enqueue_heads'::regclass, 'custom_lanes.queue_claim_heads'::regclass, \
             'custom_legacy.queue_enqueue_heads'::regclass, 'custom_legacy.queue_claim_heads'::regclass \
           )",
    )
    .fetch_one(transaction.as_mut())
    .await?;
    assert_eq!(exclusive_locks, 0);
    transaction.rollback().await?;
    Ok(())
}

async fn check_runtime(pool: &PgPool, schema: &str) -> TestResult {
    let can_create: bool =
        sqlx::query_scalar("SELECT has_schema_privilege(current_user, $1, 'CREATE')")
            .bind(schema)
            .fetch_one(pool)
            .await?;
    assert!(!can_create);
    pool.execute(sqlx::raw_sql(awa_model::audited_sql(format!(r#"
        SELECT {schema}.ensure_lane_sequences('prepared_queue', 2::smallint, 0::smallint);
        INSERT INTO {schema}.queue_lanes(queue, priority) VALUES ('prepared_queue', 2) ON CONFLICT DO NOTHING;
        INSERT INTO {schema}.queue_enqueue_heads(queue, priority, enqueue_shard) VALUES ('prepared_queue', 2, 0) ON CONFLICT DO NOTHING;
        INSERT INTO {schema}.queue_claim_heads(queue, priority, enqueue_shard) VALUES ('prepared_queue', 2, 0) ON CONFLICT DO NOTHING;
        SELECT {schema}.reserve_enqueue_seq('prepared_queue', 2::smallint, 0::smallint, 3);
    "#)))).await?;
    // An unprepared lane is created through the schema owner's provisioning
    // function, so the runtime still issues no DDL of its own.
    pool.execute(sqlx::raw_sql(awa_model::audited_sql(format!(
        "SELECT {schema}.ensure_lane_sequences('unprepared_queue', 2::smallint, 0::smallint); \
         SELECT {schema}.provision_lane('unprepared_queue', 2::smallint, 0::smallint);"
    ))))
    .await?;
    let foreign_owned: i64 = sqlx::query_scalar(awa_model::audited_sql(format!(
        "SELECT count(*) FROM pg_class \
         WHERE relnamespace = '{schema}'::regnamespace AND relkind = 'S' \
           AND relowner <> (SELECT nspowner FROM pg_namespace WHERE nspname = '{schema}')"
    )))
    .fetch_one(pool)
    .await?;
    assert_eq!(foreign_owned, 0);
    sqlx::query_scalar::<_, i64>(awa_model::audited_sql(format!(
        "SELECT {schema}.reserve_enqueue_seq('unprepared_queue', 2::smallint, 0::smallint, 1)"
    )))
    .fetch_one(pool)
    .await?;
    let error = pool
        .execute(sqlx::raw_sql(awa_model::audited_sql(format!(
            "CREATE TABLE {schema}.must_not_create(id integer)"
        ))))
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("42501")
    );
    Ok(())
}

async fn run_sql(pool: &PgPool, sql: impl AsRef<str>) -> Result<(), sqlx::Error> {
    pool.execute(sqlx::raw_sql(awa_model::audited_sql(
        sql.as_ref().to_string(),
    )))
    .await?;
    Ok(())
}

/// A runtime with schema CREATE (a working 0.6 deployment) creates lane
/// sequences it owns. Provisioning that queue as the owner, the first step of
/// revoking runtime CREATE, must not touch those sequences or their cursors.
#[tokio::test]
async fn owner_provisions_a_lane_whose_sequences_the_runtime_created() -> TestResult {
    let url = std::env::var("DATABASE_URL")?;
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let owner = format!("lazy_owner_{suffix}");
    let runtime = format!("lazy_runtime_{suffix}");
    let database = format!("lazy_lane_db_{suffix}");
    run_sql(
        &admin,
        format!(
            "CREATE ROLE {owner} LOGIN PASSWORD 'lane_test'; \
             CREATE ROLE {runtime} LOGIN PASSWORD 'lane_test';"
        ),
    )
    .await?;
    run_sql(&admin, format!("CREATE DATABASE {database} OWNER {owner}")).await?;
    let options = PgConnectOptions::from_str(&url)?
        .database(&database)
        .password("lane_test");
    let result = exercise_lazy_lane(options, &owner, &runtime).await;
    run_sql(&admin, format!("DROP DATABASE {database} WITH (FORCE)")).await?;
    run_sql(&admin, format!("DROP ROLE {runtime}; DROP ROLE {owner};")).await?;
    admin.close().await;
    result
}

async fn exercise_lazy_lane(options: PgConnectOptions, owner: &str, runtime: &str) -> TestResult {
    let owner_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone().username(owner))
        .await?;
    migrations::run(&owner_pool).await?;
    run_sql(
        &owner_pool,
        format!(
            "GRANT USAGE, CREATE ON SCHEMA awa TO {runtime}; \
             GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA awa TO {runtime}; \
             GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA awa TO {runtime}; \
             GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA awa TO {runtime}; \
             REVOKE EXECUTE ON FUNCTION awa.provision_lane_sequences(text, smallint, smallint) \
               FROM PUBLIC, {runtime};"
        ),
    )
    .await?;
    // Without the provisioning function the runtime creates the lane's
    // sequences itself and owns them, as a 0.6 runtime with CREATE did.
    let runtime_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.username(runtime))
        .await?;
    run_sql(
        &runtime_pool,
        r#"
        INSERT INTO awa.queue_lanes(queue, priority) VALUES ('lazy_queue', 2) ON CONFLICT DO NOTHING;
        INSERT INTO awa.queue_enqueue_heads(queue, priority, enqueue_shard) VALUES ('lazy_queue', 2, 0) ON CONFLICT DO NOTHING;
        INSERT INTO awa.queue_claim_heads(queue, priority, enqueue_shard) VALUES ('lazy_queue', 2, 0) ON CONFLICT DO NOTHING;
        SELECT awa.reserve_enqueue_seq('lazy_queue', 2::smallint, 0::smallint, 5);
        "#,
    )
    .await?;
    let lane_owners: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT pg_get_userbyid(c.relowner)::text FROM awa.queue_enqueue_heads AS h \
         JOIN pg_class AS c ON c.relname = h.seq_name \
         WHERE h.queue = 'lazy_queue'",
    )
    .fetch_all(&owner_pool)
    .await?;
    assert_eq!(lane_owners, vec![runtime.to_string()]);
    let cursor_sql = "SELECT awa.sequence_next_value(seq_name) FROM awa.queue_enqueue_heads \
                      WHERE queue = 'lazy_queue' AND priority = 2 AND enqueue_shard = 0";
    let before: i64 = sqlx::query_scalar(cursor_sql)
        .fetch_one(&runtime_pool)
        .await?;

    QueueStorage::new(QueueStorageConfig::default())?
        .prepare_queue(&owner_pool, "lazy_queue", 1)
        .await?;

    let after: i64 = sqlx::query_scalar(cursor_sql)
        .fetch_one(&runtime_pool)
        .await?;
    assert_eq!(before, after);
    let provisioned: i64 =
        sqlx::query_scalar("SELECT count(*) FROM awa.queue_claim_heads WHERE queue = 'lazy_queue'")
            .fetch_one(&owner_pool)
            .await?;
    assert_eq!(provisioned, 4, "every priority is provisioned");
    runtime_pool.close().await;
    owner_pool.close().await;
    Ok(())
}
