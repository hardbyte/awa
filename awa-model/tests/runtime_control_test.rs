#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::{audited_sql, migrations, runtime_control};
use sqlx::{Executor, PgPool};
use uuid::Uuid;

/// The migration that installs the control.
const CONTROLS: i32 = 67;

fn sql_of(version: i32) -> String {
    migrations::migration_sql_range(version - 1, version)
        .remove(0)
        .2
}

async fn apply(pool: &PgPool, sql: String) {
    pool.execute(sqlx::raw_sql(audited_sql(sql))).await.unwrap();
}

async fn install_before_controls(pool: &PgPool) {
    for (_, _, sql) in migrations::migration_sql_range(0, CONTROLS - 1) {
        apply(pool, sql).await;
    }
}

#[sqlx::test(migrations = false)]
async fn halt_resume_is_durable_cas_and_the_migration_replays_without_clearing_it(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    let first = runtime_control::halt(
        &pool,
        runtime_control::PRUNE_SCOPE,
        "lock pressure",
        "drain",
    )
    .await
    .unwrap();
    let second =
        runtime_control::halt(&pool, runtime_control::PRUNE_SCOPE, "new decision", "drain")
            .await
            .unwrap();
    assert_ne!(first.halt_id, second.halt_id);
    assert!(second.revision > first.revision);
    assert!(
        runtime_control::resume(&pool, runtime_control::PRUNE_SCOPE, first.halt_id.unwrap())
            .await
            .is_err()
    );
    apply(&pool, sql_of(CONTROLS)).await;
    let observed = runtime_control::read(&mut pool.acquire().await.unwrap())
        .await
        .unwrap();
    assert_eq!(observed.halt_id, second.halt_id);
    assert_eq!(observed.revision, second.revision);
    // No runtime acknowledgments or participant table are involved in drain resume.
    let resumed =
        runtime_control::resume(&pool, runtime_control::PRUNE_SCOPE, second.halt_id.unwrap())
            .await
            .unwrap();
    assert!(resumed.halt_id.is_none());
    assert!(resumed.revision > second.revision);
    assert!(
        runtime_control::resume(&pool, runtime_control::PRUNE_SCOPE, second.halt_id.unwrap())
            .await
            .is_err()
    );
    for scope in [
        "dispatch",
        "cron",
        "maintenance.promote",
        "maintenance.rescue",
        "all",
    ] {
        assert!(runtime_control::halt(&pool, scope, "unsupported", "drain")
            .await
            .is_err());
    }
    assert!(
        runtime_control::halt(&pool, runtime_control::PRUNE_SCOPE, "unsupported", "cancel")
            .await
            .is_err()
    );
}

#[sqlx::test(migrations = false)]
async fn operator_boundary_survives_broad_default_privileges_and_replay(pool: PgPool) {
    install_before_controls(&pool).await;
    // Unique cluster roles allow PG17/18 runs and parallel scratch databases.
    let suffix = Uuid::new_v4().simple().to_string();
    let producer = format!("control_producer_{suffix}");
    let operator = format!("control_operator_{suffix}");
    pool.execute(sqlx::raw_sql(audited_sql(format!("CREATE ROLE {producer}; CREATE ROLE {operator}; ALTER DEFAULT PRIVILEGES GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO {producer}; ALTER DEFAULT PRIVILEGES GRANT EXECUTE ON FUNCTIONS TO {producer};")))).await.unwrap();
    migrations::run(&pool).await.unwrap();
    pool.execute(sqlx::raw_sql(audited_sql(format!("GRANT USAGE ON SCHEMA awa TO {producer}, {operator}; GRANT SELECT ON awa.runtime_controls TO {producer}; GRANT EXECUTE ON FUNCTION awa.halt_runtime_scope(text,text,text), awa.resume_runtime_scope(text,uuid) TO {operator};")))).await.unwrap();
    apply(&pool, sql_of(CONTROLS)).await;
    let mut conn = pool.acquire().await.unwrap();
    conn.execute(sqlx::raw_sql(audited_sql(format!("SET ROLE {producer}"))))
        .await
        .unwrap();
    for sql in [
        "SELECT * FROM awa.halt_runtime_scope('maintenance.prune','no','drain')",
        "SELECT * FROM awa.resume_runtime_scope('maintenance.prune',gen_random_uuid())",
        "UPDATE awa.runtime_controls SET halt_id = NULL",
        "DELETE FROM awa.runtime_controls",
        "TRUNCATE awa.runtime_controls",
        "INSERT INTO awa.runtime_controls(scope) VALUES ('maintenance.prune')",
    ] {
        let err = conn.execute(sql).await.unwrap_err();
        assert_eq!(
            err.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("42501"),
            "{sql}: {err}"
        );
    }
    conn.execute(sqlx::raw_sql(audited_sql(format!("SET ROLE {operator}"))))
        .await
        .unwrap();
    let halt: runtime_control::RuntimeControl = sqlx::query_as(
        "SELECT * FROM awa.halt_runtime_scope('maintenance.prune','allowed','drain')",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert!(halt.halt_id.is_some());
    conn.execute("RESET ROLE").await.unwrap();
    // Remove ACL dependencies before dropping cluster-global test roles.
    pool.execute(sqlx::raw_sql(audited_sql(format!(
        "DROP OWNED BY {producer}, {operator}; DROP ROLE {producer}, {operator};"
    ))))
    .await
    .unwrap();
}

#[sqlx::test(migrations = false)]
async fn migration_installs_without_waiting_for_runtime_heartbeats(pool: PgPool) {
    install_before_controls(&pool).await;
    let columns_before: Vec<String> = sqlx::query_scalar("SELECT attname::text FROM pg_attribute WHERE attrelid='awa.runtime_instances'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum")
        .fetch_all(&pool).await.unwrap();
    let mut heartbeat = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE awa.runtime_instances IN ROW EXCLUSIVE MODE")
        .execute(heartbeat.as_mut())
        .await
        .unwrap();
    let mut install = pool.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(install.as_mut())
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        sqlx::raw_sql(audited_sql(sql_of(CONTROLS))).execute(install.as_mut()),
    )
    .await
    .expect("installation must not queue behind a heartbeat")
    .unwrap();
    let lock_query = "SELECT format('%s.%s %s', n.nspname, c.relname, l.mode) FROM pg_locks l JOIN pg_class c ON c.oid=l.relation JOIN pg_namespace n ON n.oid=c.relnamespace WHERE l.pid=$1 AND l.locktype='relation' AND n.nspname='awa' AND c.relname NOT LIKE 'schema\\_version%'";
    let locked: Vec<String> = sqlx::query_scalar(lock_query)
        .bind(pid)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(
        locked.is_empty(),
        "the migration locked pre-existing relations: {locked:?}"
    );
    sqlx::query("SELECT instance_id FROM awa.runtime_instances LIMIT 0")
        .execute(install.as_mut())
        .await
        .unwrap();
    let sentinel: Vec<String> = sqlx::query_scalar(lock_query)
        .bind(pid)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(
        sentinel
            .iter()
            .any(|lock| lock == "awa.runtime_instances AccessShareLock"),
        "the audit must detect even a read lock on an existing table"
    );
    install.commit().await.unwrap();
    let columns_after: Vec<String> = sqlx::query_scalar("SELECT attname::text FROM pg_attribute WHERE attrelid='awa.runtime_instances'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum")
        .fetch_all(&pool).await.unwrap();
    assert_eq!(columns_before, columns_after);
    let observations_exist: bool =
        sqlx::query_scalar("SELECT to_regclass('awa.runtime_control_observations') IS NOT NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(observations_exist);
    heartbeat.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn migrate_restores_a_deleted_control_row_and_leaves_a_halt_alone(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    let halt = runtime_control::halt(&pool, runtime_control::PRUNE_SCOPE, "kept", "drain")
        .await
        .unwrap();
    migrations::run(&pool).await.unwrap();
    let kept = runtime_control::read(&mut pool.acquire().await.unwrap())
        .await
        .unwrap();
    assert_eq!(kept.halt_id, halt.halt_id);
    assert_eq!(kept.revision, halt.revision);

    pool.execute("DELETE FROM awa.runtime_controls")
        .await
        .unwrap();
    migrations::run(&pool).await.unwrap();
    let restored = runtime_control::read(&mut pool.acquire().await.unwrap())
        .await
        .unwrap();
    assert_eq!(restored.scope, runtime_control::PRUNE_SCOPE);
    assert!(restored.halt_id.is_none());
}

/// Every table, column, constraint, index, function and trigger the control
/// and the eligibility record consist of, with table and function privileges.
async fn inventory(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar(
        r#"
        WITH tables AS (
            SELECT oid, relname, relacl, reloptions FROM pg_class
            WHERE relnamespace = 'awa'::regnamespace AND relkind = 'r'
              AND relname IN ('runtime_controls', 'runtime_control_observations',
                              'runtime_maintenance_eligibility')
        )
        SELECT line FROM (
            SELECT format('table %s %s %s', relname, relacl, reloptions) AS line FROM tables
            UNION ALL
            SELECT format('column %s.%s %s %s %s %s', relname, attnum, attname,
                          format_type(atttypid, atttypmod), attnotnull,
                          pg_get_expr(adbin, adrelid))
            FROM tables
            JOIN pg_attribute ON attrelid = tables.oid AND attnum > 0 AND NOT attisdropped
            LEFT JOIN pg_attrdef ON adrelid = attrelid AND adnum = attnum
            UNION ALL
            SELECT format('constraint %s.%s %s', relname, conname, pg_get_constraintdef(c.oid))
            FROM tables JOIN pg_constraint c ON conrelid = tables.oid
            UNION ALL
            SELECT pg_get_indexdef(indexrelid) FROM tables JOIN pg_index ON indrelid = tables.oid
            UNION ALL
            SELECT format('trigger %s', pg_get_triggerdef(t.oid))
            FROM tables JOIN pg_trigger t ON tgrelid = tables.oid
            UNION ALL
            SELECT format('function %s %s', pg_get_functiondef(p.oid), proacl) FROM pg_proc p
            WHERE pronamespace = 'awa'::regnamespace
              AND proname IN ('halt_runtime_scope', 'resume_runtime_scope',
                              'prune_controls_protocol_version')
        ) lines ORDER BY line
        "#,
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

/// A database that ran 0.6.20 already has these objects from its schema
/// patches. Upgrading it keeps the operator's halt and the recorded opt-outs,
/// and ends with the objects a fresh install has.
#[sqlx::test(migrations = false)]
async fn a_patched_0_6_database_upgrades_to_a_fresh_installs_objects(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    let fresh = inventory(&pool).await;
    assert!(
        fresh.len() > 15,
        "the inventory found the objects: {fresh:?}"
    );
    pool.execute("DROP SCHEMA awa CASCADE").await.unwrap();

    for (_, _, sql) in migrations::migration_sql_range(0, 40) {
        apply(&pool, sql).await;
    }
    for patch in [
        include_str!("fixtures/v0620_prune_controls.sql"),
        include_str!("fixtures/v0620_runtime_maintenance_eligibility.sql"),
    ] {
        pool.execute(sqlx::raw_sql(patch)).await.unwrap();
    }
    let halt = runtime_control::halt(
        &pool,
        runtime_control::PRUNE_SCOPE,
        "halted before the upgrade",
        "drain",
    )
    .await
    .unwrap();
    let opted_out = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO awa.runtime_maintenance_eligibility (instance_id, maintenance_leader) \
         VALUES ($1, false)",
    )
    .bind(opted_out)
    .execute(&pool)
    .await
    .unwrap();

    migrations::run(&pool).await.unwrap();
    assert_eq!(inventory(&pool).await, fresh);
    let kept = runtime_control::read(&mut pool.acquire().await.unwrap())
        .await
        .unwrap();
    assert_eq!(kept.halt_id, halt.halt_id);
    assert_eq!(kept.revision, halt.revision);
    let recorded: Vec<Uuid> =
        sqlx::query_scalar("SELECT instance_id FROM awa.runtime_maintenance_eligibility")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(recorded, [opted_out]);
}
