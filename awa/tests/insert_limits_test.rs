//! Every way to insert a job holds it to the same limits, and stores what it
//! accepts unchanged.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::model::insert::{params_with, prepare_raw_job_insert};
use awa::model::{insert_many_copy, QueueStorage, QueueStorageConfig};
use awa::*;
use awa_testing::setup::TestDatabase;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{json, Value};
use sqlx::PgPool;

/// Batches of this many rows go through COPY.
const COPY_MIN_ROWS: usize = 2048;

#[derive(Debug, Clone, Serialize)]
#[serde(transparent)]
struct AnyArgs(Value);

impl JobArgs for AnyArgs {
    fn kind() -> &'static str {
        "any_args"
    }
}

#[derive(Debug, Clone, Copy)]
enum Path {
    Single,
    Many,
    CopyBelowThreshold,
    Copy,
    StoreBatch,
    StoreCopy,
}

const PATHS: [Path; 6] = [
    Path::Single,
    Path::Many,
    Path::CopyBelowThreshold,
    Path::Copy,
    Path::StoreBatch,
    Path::StoreCopy,
];

/// Insert `args` through `path`, and return how many jobs it reports.
async fn insert_through(
    path: Path,
    pool: &PgPool,
    args: &Value,
    opts: InsertOpts,
) -> Result<usize, AwaError> {
    let args = AnyArgs(args.clone());
    let store = QueueStorage::new(QueueStorageConfig::default())?;
    let copies = match path {
        Path::Copy | Path::StoreCopy => COPY_MIN_ROWS,
        _ => 1,
    };
    let params = vec![params_with(&args, opts.clone())?; copies];
    match path {
        Path::Single => insert_with(pool, &args, opts).await.map(|_| 1),
        Path::Many => insert_many(pool, &params).await.map(|jobs| jobs.len()),
        // On a connection with no transaction open, which must work too.
        Path::CopyBelowThreshold | Path::Copy => {
            let mut conn = pool.acquire().await?;
            insert_many_copy(&mut conn, &params)
                .await
                .map(|jobs| jobs.len())
        }
        Path::StoreBatch => store.enqueue_params_batch(pool, &params).await,
        Path::StoreCopy => store.enqueue_params_copy(pool, &params).await,
    }
}

fn nested(levels: usize) -> Value {
    (0..levels).fold(json!(1), |value, _| json!([value]))
}

fn opts(change: impl FnOnce(&mut InsertOpts)) -> InsertOpts {
    let mut opts = InsertOpts {
        queue: "limits".into(),
        ..Default::default()
    };
    change(&mut opts);
    opts
}

async fn stored_jobs(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM awa.jobs")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn every_path_refuses_a_job_outside_the_limits() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let args = json!({ "n": 1 });
    let cases = [
        ("priority", args.clone(), opts(|o| o.priority = 0)),
        ("priority", args.clone(), opts(|o| o.priority = 5)),
        ("max_attempts", args.clone(), opts(|o| o.max_attempts = 0)),
        (
            "max_attempts",
            args.clone(),
            opts(|o| o.max_attempts = 1001),
        ),
        (
            "queue name",
            args.clone(),
            opts(|o| o.queue = "q".repeat(201)),
        ),
        (
            "queue name",
            args.clone(),
            opts(|o| o.queue = "a\0b".into()),
        ),
        (
            "20 tags",
            args.clone(),
            opts(|o| o.tags = vec!["t".into(); 21]),
        ),
        ("tags", args.clone(), opts(|o| o.tags = vec!["a\0b".into()])),
        ("metadata", args.clone(), opts(|o| o.metadata = json!([1]))),
        (
            "metadata",
            args.clone(),
            opts(|o| o.metadata = json!({ "d": nested(100) })),
        ),
        ("args", nested(101), opts(|_| {})),
        ("null byte", json!({ "a": "b\0" }), opts(|_| {})),
        (
            "run_at",
            args.clone(),
            opts(|o| o.run_at = Some(DateTime::<Utc>::MIN_UTC)),
        ),
    ];
    for (named, args, opts) in cases {
        for path in PATHS {
            let shown = format!("{named} through {path:?}");
            match insert_through(path, pool, &args, opts.clone()).await {
                Err(AwaError::Validation(message)) => {
                    assert!(message.contains(named), "{shown}: {message}")
                }
                other => panic!("{shown}: {other:?}"),
            }
        }
    }
    assert_eq!(stored_jobs(pool).await, 0);
}

#[tokio::test]
async fn every_path_stores_what_it_accepts_unchanged() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    // PostgreSQL keeps microseconds, and rounding up would pass chrono's end.
    let latest: DateTime<Utc> = "+262142-12-31T23:59:59.999999Z".parse().unwrap();
    let far: DateTime<Utc> = "+12000-01-01T00:00:00Z".parse().unwrap();
    let tags: Vec<String> = [
        "\ttab\n",
        "",
        "NULL",
        "\u{b}vertical",
        "\u{a0}wide",
        "a\"\\{},b",
        " space ",
    ]
    .map(String::from)
    .to_vec();
    let cases = [
        (nested(100), opts(|_| {})),
        (json!(null), opts(|o| o.metadata = json!(null))),
        (json!({ "n": 1 }), opts(|o| o.tags = tags)),
        (json!({ "n": 1 }), opts(|o| o.queue = "é".repeat(200))),
        (json!({ "n": 1 }), opts(|o| o.run_at = Some(far))),
        (
            json!({ "n": 1 }),
            opts(|o| o.run_at = Some(DateTime::<Utc>::MAX_UTC)),
        ),
    ];
    for (args, opts) in cases {
        for path in PATHS {
            let before = stored_jobs(pool).await;
            let reported = insert_through(path, pool, &args, opts.clone())
                .await
                .unwrap_or_else(|err| panic!("{path:?}: {err}"));
            let stored = stored_jobs(pool).await - before;
            assert_eq!(reported as i64, stored, "{path:?}");
            assert!(stored > 0, "{path:?} stored nothing");

            let newest: i64 = sqlx::query_scalar("SELECT max(id) FROM awa.jobs")
                .fetch_one(pool)
                .await
                .unwrap();
            let job = admin::get_job(pool, newest).await.unwrap();
            assert_eq!(job.args, args, "{path:?}");
            assert_eq!(job.queue, opts.queue, "{path:?}");
            assert_eq!(job.tags, opts.tags, "{path:?}");
            assert!(job.metadata.is_object(), "{path:?}: {}", job.metadata);
            if let Some(run_at) = opts.run_at {
                assert_eq!(job.run_at, run_at.min(latest), "{path:?}");
            }
        }
    }
}

#[test]
fn preparing_a_job_holds_its_kind_to_the_limits() {
    for kind in ["k".repeat(201), "a\0b".into()] {
        let refused = prepare_raw_job_insert(kind, json!({}), InsertOpts::default());
        assert!(matches!(refused, Err(AwaError::Validation(_))));
    }
}
