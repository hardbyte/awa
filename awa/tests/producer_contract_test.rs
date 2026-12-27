//! The SQL producer contract, as `docs/reference/sql-producer-contract.md` describes it to clients in
//! other languages. It runs the statements that page shows, with every value sent as text.
//!
//! A failure here means a released client in another language would break.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_testing::setup::TestDatabase;
use sqlx::PgPool;

const INSERT_JOB: &str = include_str!("../../awa-model/tests/fixtures/insert_job.sql");
const INSERT_JOBS: &str = include_str!("../../awa-model/tests/fixtures/insert_jobs.sql");
const ORDERING_KEYS: &str =
    include_str!("../../awa-model/tests/fixtures/ordering_key_vectors.jsonl");

type Inserted = (i64, String, chrono::DateTime<chrono::Utc>);

/// Every parameter of one job, as text.
#[derive(Clone)]
struct Job {
    kind: Option<String>,
    queue: Option<String>,
    args: Option<String>,
    state: Option<String>,
    priority: Option<String>,
    max_attempts: Option<String>,
    run_at: Option<String>,
    metadata: Option<String>,
    tags: Option<Vec<String>>,
    unique_key: Option<String>,
    unique_states: Option<String>,
    ordering_key: Option<String>,
    ordering_hash: Option<String>,
}

fn some(text: &str) -> Option<String> {
    Some(text.into())
}

fn job(queue: &str, args: &str) -> Job {
    Job {
        kind: some("contract"),
        queue: some(queue),
        args: some(args),
        state: some("available"),
        priority: some("2"),
        max_attempts: some("25"),
        run_at: None,
        metadata: some("{}"),
        tags: Some(vec![]),
        unique_key: None,
        unique_states: None,
        ordering_key: None,
        ordering_hash: None,
    }
}

fn unique(job: Job, key: &str) -> Job {
    Job {
        unique_key: Some(format!("\\x{key}")),
        unique_states: some("11111000"),
        ..job
    }
}

async fn insert_one(pool: &PgPool, job: &Job) -> Result<Inserted, sqlx::Error> {
    sqlx::query_as(INSERT_JOB)
        .bind(&job.kind)
        .bind(&job.queue)
        .bind(&job.args)
        .bind(&job.state)
        .bind(&job.priority)
        .bind(&job.max_attempts)
        .bind(&job.run_at)
        .bind(&job.metadata)
        .bind(&job.tags)
        .bind(&job.unique_key)
        .bind(&job.unique_states)
        .bind(&job.ordering_key)
        .fetch_one(pool)
        .await
}

async fn insert_batch(
    pool: &PgPool,
    jobs: &[Job],
    skip_duplicates: bool,
) -> Result<Vec<Inserted>, sqlx::Error> {
    let column = |field: fn(&Job) -> Option<String>| jobs.iter().map(field).collect::<Vec<_>>();
    sqlx::query_as(INSERT_JOBS)
        .bind(column(|job| job.kind.clone()))
        .bind(column(|job| job.queue.clone()))
        .bind(column(|job| job.args.clone()))
        .bind(column(|job| job.state.clone()))
        .bind(column(|job| job.priority.clone()))
        .bind(column(|job| job.max_attempts.clone()))
        .bind(column(|job| job.run_at.clone()))
        .bind(column(|job| job.metadata.clone()))
        .bind(column(|job| {
            job.tags.as_ref().map(|t| serde_json::json!(t).to_string())
        }))
        .bind(column(|job| job.unique_key.clone()))
        .bind(column(|job| job.unique_states.clone()))
        .bind(column(|job| job.ordering_hash.clone()))
        .bind(skip_duplicates)
        .fetch_all(pool)
        .await
}

fn sqlstate<T: std::fmt::Debug>(result: Result<T, sqlx::Error>) -> String {
    match result {
        Err(sqlx::Error::Database(err)) => err.code().expect("a SQLSTATE").into_owned(),
        other => panic!("expected a database error, got {other:?}"),
    }
}

#[tokio::test]
async fn the_functions_keep_their_signatures() {
    let db = TestDatabase::queue_storage().await;
    let signatures: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT proname::text, pg_get_function_arguments(oid), pg_get_function_result(oid) \
         FROM pg_proc WHERE pronamespace = 'awa'::regnamespace \
           AND proname IN ('insert_job_compat', 'insert_jobs_compat_batch') ORDER BY proname",
    )
    .fetch_all(db.pool())
    .await
    .unwrap();
    let expected = [
        (
            "insert_job_compat",
            "p_kind text, p_queue text DEFAULT 'default'::text, p_args jsonb DEFAULT '{}'::jsonb, \
             p_state awa.job_state DEFAULT 'available'::awa.job_state, p_priority smallint DEFAULT 2, \
             p_max_attempts smallint DEFAULT 25, p_run_at timestamp with time zone DEFAULT NULL::timestamp with time zone, \
             p_metadata jsonb DEFAULT '{}'::jsonb, p_tags text[] DEFAULT ARRAY[]::text[], \
             p_unique_key bytea DEFAULT NULL::bytea, p_unique_states bit DEFAULT NULL::\"bit\", \
             p_ordering_key bytea DEFAULT NULL::bytea",
            "awa.jobs",
        ),
        (
            "insert_jobs_compat_batch",
            "p_kind text[], p_queue text[], p_args jsonb[], p_state text[], p_priority smallint[], \
             p_max_attempts smallint[], p_run_at timestamp with time zone[], p_metadata jsonb[], \
             p_tags jsonb[], p_unique_key bytea[], p_unique_states text[], p_ordering_hash text[], \
             p_skip_unique_conflicts boolean DEFAULT false",
            "SETOF awa.jobs",
        ),
    ];
    let actual: Vec<_> = signatures
        .iter()
        .map(|(name, args, result)| (name.as_str(), args.as_str(), result.as_str()))
        .collect();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn a_batch_answers_in_the_order_given() {
    let db = TestDatabase::queue_storage().await;
    let jobs: Vec<Job> = (0..40)
        .map(|i| {
            let mut job = job(["b", "a"][i % 2], &format!("{{\"n\": {i}}}"));
            job.priority = Some((4 - i % 4).to_string());
            job.tags = Some(vec!["a,b".into(), "\"é\"".into()]);
            if i % 5 == 0 {
                job.state = some("scheduled");
                job.run_at = some("2100-01-02T03:04:05.123456Z");
            }
            job
        })
        .collect();
    let rows = insert_batch(db.pool(), &jobs, false).await.unwrap();
    assert_eq!(rows.len(), jobs.len());
    for (i, (id, state, run_at)) in rows.iter().enumerate() {
        let (n, priority, tags): (i32, i16, Vec<String>) =
            sqlx::query_as("SELECT (args->>'n')::int, priority, tags FROM awa.jobs WHERE id = $1")
                .bind(id)
                .fetch_one(db.pool())
                .await
                .unwrap();
        assert_eq!((n as usize, priority as usize), (i, 4 - i % 4));
        assert_eq!(tags, ["a,b", "\"é\""]);
        assert_eq!(state, if i % 5 == 0 { "scheduled" } else { "available" });
        if i % 5 == 0 {
            assert_eq!(run_at.to_rfc3339(), "2100-01-02T03:04:05.123456+00:00");
        }
    }
    assert!(insert_batch(db.pool(), &[], false)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_taken_key_refuses_the_batch_or_leaves_the_job_out() {
    let db = TestDatabase::queue_storage().await;
    let (a, b) = ("aa".repeat(16), "bb".repeat(16));
    insert_one(db.pool(), &unique(job("q", "{}"), &a))
        .await
        .unwrap();
    assert_eq!(
        sqlstate(insert_one(db.pool(), &unique(job("q", "{}"), &a)).await),
        "23505"
    );

    let batch = [
        unique(job("q", "{\"n\": 1}"), &b),
        unique(job("q", "{\"n\": 2}"), &a),
        unique(job("q", "{\"n\": 3}"), &b),
        job("q", "{\"n\": 4}"),
    ];
    assert_eq!(
        sqlstate(insert_batch(db.pool(), &batch, false).await),
        "23505"
    );
    let count = "SELECT count(*) FROM awa.jobs WHERE args ? 'n'";
    let stored: i64 = sqlx::query_scalar(count)
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(stored, 0, "a refused batch stores nothing");

    let rows = insert_batch(db.pool(), &batch, true).await.unwrap();
    let ids: Vec<i64> = rows.iter().map(|row| row.0).collect();
    let stored: Vec<i32> = sqlx::query_scalar(
        "SELECT (args->>'n')::int FROM awa.jobs WHERE id = ANY($1) ORDER BY array_position($1, id)",
    )
    .bind(&ids)
    .fetch_all(db.pool())
    .await
    .unwrap();
    assert_eq!(stored, [1, 4]);
}

#[tokio::test]
async fn refusals_have_fixed_sqlstates() {
    let db = TestDatabase::queue_storage().await;
    let base = job("q", "{}");
    let cases = [
        (
            "23514",
            Job {
                kind: Some("é".repeat(201)),
                ..base.clone()
            },
        ),
        (
            "23514",
            Job {
                queue: Some("é".repeat(201)),
                ..base.clone()
            },
        ),
        (
            "23514",
            Job {
                priority: some("5"),
                ..base.clone()
            },
        ),
        (
            "23514",
            Job {
                max_attempts: some("0"),
                ..base.clone()
            },
        ),
        (
            "23514",
            Job {
                max_attempts: some("1001"),
                ..base.clone()
            },
        ),
        (
            "23514",
            Job {
                tags: Some(vec!["t".into(); 21]),
                ..base.clone()
            },
        ),
        (
            "22023",
            Job {
                state: some("running"),
                ..base.clone()
            },
        ),
        (
            "22P05",
            Job {
                args: some("{\"a\": \"\\u0000\"}"),
                ..base.clone()
            },
        ),
        (
            "22P02",
            Job {
                args: some("{"),
                ..base.clone()
            },
        ),
    ];
    for (expected, refused) in &cases {
        assert_eq!(&sqlstate(insert_one(db.pool(), refused).await), expected);
        let batch = [base.clone(), refused.clone()];
        assert_eq!(
            &sqlstate(insert_batch(db.pool(), &batch, false).await),
            expected
        );
    }
    let longest = Job {
        kind: Some("é".repeat(200)),
        queue: Some("é".repeat(200)),
        ..base.clone()
    };
    insert_one(db.pool(), &longest).await.unwrap();
    insert_batch(db.pool(), &[longest], false).await.unwrap();

    for refused in [
        Job {
            kind: None,
            ..base.clone()
        },
        Job {
            args: None,
            ..base.clone()
        },
        Job {
            metadata: None,
            ..base.clone()
        },
        Job {
            tags: None,
            ..base.clone()
        },
    ] {
        assert_eq!(
            sqlstate(insert_batch(db.pool(), &[refused], false).await),
            "22004"
        );
    }
    let uneven = "SELECT * FROM awa.insert_jobs_compat_batch(ARRAY['k', 'k'], ARRAY['q'], \
         ARRAY['{}']::jsonb[], ARRAY['available'], ARRAY[2]::smallint[], ARRAY[25]::smallint[], \
         ARRAY[NULL]::timestamptz[], ARRAY['{}']::jsonb[], ARRAY['[]']::jsonb[], \
         ARRAY[NULL]::bytea[], ARRAY[NULL]::text[], ARRAY[NULL]::text[])";
    assert_eq!(
        sqlstate(sqlx::query(uneven).fetch_all(db.pool()).await),
        "22023"
    );
}

/// Two jobs with one ordering key must share a shard, whichever function added them.
#[tokio::test]
async fn an_ordering_key_picks_the_shard_in_the_shared_vectors() {
    let db = TestDatabase::queue_storage().await;
    sqlx::query("INSERT INTO awa.queue_meta (queue, enqueue_shards) VALUES ('q', 64)")
        .execute(db.pool())
        .await
        .unwrap();
    let mut expected = Vec::new();
    let mut batch = Vec::new();
    for (n, line) in ORDERING_KEYS.lines().enumerate() {
        let vector: serde_json::Value = serde_json::from_str(line).unwrap();
        let mut job = job("q", &format!("{{\"n\": {n}}}"));
        job.ordering_key = Some(format!("\\x{}", vector["key"].as_str().unwrap()));
        job.ordering_hash = some(vector["hash"].as_str().unwrap());
        insert_one(db.pool(), &job).await.unwrap();
        batch.push(job);
        let shard = vector["shard"].as_i64().unwrap() as i16;
        expected.extend([(n as i32, shard), (n as i32, shard)]);
    }
    insert_batch(db.pool(), &batch, false).await.unwrap();

    let schema: String = sqlx::query_scalar("SELECT awa.active_queue_storage_schema()")
        .fetch_one(db.pool())
        .await
        .unwrap();
    let shards: Vec<(i32, i16)> = sqlx::query_as(awa::audited_sql(format!(
        "SELECT (args->>'n')::int, enqueue_shard FROM {schema}.ready_entries ORDER BY 1"
    )))
    .fetch_all(db.pool())
    .await
    .unwrap();
    assert_eq!(shards, expected);
}
