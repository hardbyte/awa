//! #1026: a claim takes a ready job however long it has waited.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::{audited_sql, migrations, QueueStorage, QueueStorageConfig};
use sqlx::PgPool;
use std::time::Duration;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const AGING: Duration = Duration::from_secs(60);
const DAY: i64 = 86_400;

fn store(schema: &str) -> QueueStorage {
    QueueStorage::new(QueueStorageConfig {
        schema: schema.into(),
        ..Default::default()
    })
    .unwrap()
}

/// The default schema, which starts with parked slots and claim routing, and
/// a custom one with neither.
async fn stores(pool: &PgPool) -> Result<[QueueStorage; 2], Box<dyn std::error::Error>> {
    migrations::run(pool).await?;
    let custom = store("old_jobs_custom");
    custom.install(pool).await?;
    Ok([store("awa"), custom])
}

async fn claim_functions(pool: &PgPool) -> Result<Vec<(String, String)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT p.oid::regprocedure::text, pg_get_functiondef(p.oid)
         FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
         WHERE p.proname ~ '^claim_ready_(runtime|slot_[0-9]+)$'
         ORDER BY 1",
    )
    .fetch_all(pool)
    .await
}

/// The claim functions as v080 left them.
fn without_the_limit(definition: &str) -> String {
    definition
        .replace("LEAST(GREATEST(FLOOR(", "FLOOR(")
        .replace("), 0), 4)::smallint", ")::smallint")
}

async fn run_v081(pool: &PgPool) -> TestResult {
    for (_, _, sql) in migrations::migration_sql_range(80, 81) {
        sqlx::raw_sql(audited_sql(sql)).execute(pool).await?;
    }
    Ok(())
}

/// Adds a job that became ready `age_secs` ago.
async fn add_job(
    pool: &PgPool,
    store: &QueueStorage,
    queue: &str,
    priority: i16,
    age_secs: i64,
) -> TestResult {
    let schema = store.schema();
    store.enqueue_batch(pool, queue, priority, 1).await?;
    for (table, column) in [
        ("ready_entries", "run_at"),
        ("ready_segments", "first_run_at"),
    ] {
        sqlx::query(audited_sql(format!(
            "UPDATE {schema}.{table} SET {column} = clock_timestamp() - make_interval(secs => $3)
             WHERE queue = $1 AND priority = $2"
        )))
        .bind(queue)
        .bind(priority)
        .bind(age_secs as f64)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// The lane priority and the aged priority of the next job.
async fn claim(
    pool: &PgPool,
    store: &QueueStorage,
    queue: &str,
) -> Result<Option<(i16, i16)>, awa_model::AwaError> {
    let claimed = store
        .claim_runtime_batch_with_aging(pool, queue, 1, Duration::from_secs(30), AGING)
        .await?;
    Ok(claimed
        .first()
        .map(|job| (job.claim.priority, job.job.priority)))
}

#[sqlx::test(migrations = false)]
async fn a_job_of_any_age_is_claimed_at_its_aged_priority(pool: PgPool) -> TestResult {
    for store in stores(&pool).await? {
        for (case, (age_secs, aged)) in [
            (-30 * DAY, 4),
            (0, 4),
            (90, 3),
            (150, 2),
            (210, 1),
            (22 * DAY, 1),
            (23 * DAY, 1),
            (5_000 * DAY, 1),
        ]
        .into_iter()
        .enumerate()
        {
            let queue = format!("age_{case}");
            add_job(&pool, &store, &queue, 4, age_secs).await?;
            assert_eq!(
                claim(&pool, &store, &queue).await?,
                Some((4, aged)),
                "{}: a job that became ready {age_secs} s ago",
                store.schema()
            );
        }

        // The dispatcher's function orders lanes by the same aged priority.
        add_job(&pool, &store, "lanes", 1, 10).await?;
        add_job(&pool, &store, "lanes", 3, 23 * DAY).await?;
        add_job(&pool, &store, "lanes", 2, -23 * DAY).await?;
        let mut order = Vec::new();
        while let Some((lane, _)) = claim(&pool, &store, "lanes").await? {
            order.push(lane);
        }
        assert_eq!(order, [3, 1, 2], "{}", store.schema());
    }
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn v081_changes_the_installed_claim_functions_in_place(pool: PgPool) -> TestResult {
    let stores = stores(&pool).await?;
    let installed = claim_functions(&pool).await?;
    // Each schema has the dispatcher's function and one for each of 16 ring
    // slots, and the default one two more for its parked slots.
    assert_eq!(installed.len(), 17 + 2 + 17);

    for (name, definition) in &installed {
        let released = without_the_limit(definition);
        assert_ne!(
            &released, definition,
            "{name}: the installer limits the age"
        );
        sqlx::raw_sql(audited_sql(released)).execute(&pool).await?;
    }
    for store in &stores {
        add_job(&pool, store, "old", 2, 23 * DAY).await?;
        let error = claim(&pool, store, "old").await.unwrap_err().to_string();
        assert!(error.contains("smallint out of range"), "{error}");
    }

    run_v081(&pool).await?;
    assert_eq!(
        claim_functions(&pool).await?,
        installed,
        "v081 leaves the installer's text"
    );
    run_v081(&pool).await?;
    assert_eq!(claim_functions(&pool).await?, installed, "a replay");
    for store in &stores {
        assert_eq!(claim(&pool, store, "old").await?, Some((2, 1)));
    }
    Ok(())
}

/// A claim function someone changed is left as it is, and the others are
/// still fixed.
#[sqlx::test(migrations = false)]
async fn v081_leaves_an_edited_claim_function_alone(pool: PgPool) -> TestResult {
    migrations::run(&pool).await?;
    let installed = claim_functions(&pool).await?;
    for (name, definition) in &installed {
        let mut released = without_the_limit(definition);
        if name.starts_with("awa.claim_ready_runtime(") {
            released = released.replace("/ p_aging_secs", "/ p_aging_secs /* edited */");
        }
        sqlx::raw_sql(audited_sql(released)).execute(&pool).await?;
    }
    run_v081(&pool).await?;
    for ((name, before), (_, after)) in installed.iter().zip(claim_functions(&pool).await?) {
        if name.starts_with("awa.claim_ready_runtime(") {
            assert!(after.contains("/* edited */") && !after.contains("LEAST(GREATEST(FLOOR("));
        } else {
            assert_eq!(before, &after, "{name}");
        }
    }
    Ok(())
}
