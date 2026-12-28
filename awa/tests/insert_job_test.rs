//! `awa.insert_job` and `awa.insert_jobs`, the SQL functions for adding jobs,
//! against their contract in `docs/add-jobs-from-sql.md` and against the Rust client.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::model::insert::prepare_raw_job_insert;
use awa::model::unique::compute_unique_key;
use awa::*;
use awa_testing::setup::TestDatabase;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sqlx::{Connection, PgPool};
use std::time::Duration;

/// The cases any producer can be checked against, with
/// `scripts/sql-producer-conformance/check.py`.
const CASES: &str = include_str!("../../scripts/sql-producer-conformance/cases.json");

const INSERT_JOB: &str =
    "SELECT id, state, run_at, encode(unique_key, 'hex') FROM awa.insert_job($1, $2, $3, $4)";

const INSERT_JOBS: &str = "SELECT position, id, state, run_at, encode(unique_key, 'hex')
     FROM awa.insert_jobs($1, $2)";

type Inserted = (i64, String, DateTime<Utc>, Option<String>);

async fn insert_job(pool: &PgPool, job: &Value) -> Result<Inserted, String> {
    sqlx::query_as(INSERT_JOB)
        .bind(job["kind"].as_str())
        .bind(job["queue"].as_str())
        .bind(&job["args"])
        .bind(job.get("opts").cloned().unwrap_or_else(|| json!({})))
        .fetch_one(pool)
        .await
        .map_err(|err| {
            let err = err.into_database_error().expect("a database error");
            err.code().unwrap().into_owned()
        })
}

type Placed = (
    i64,
    Option<i64>,
    Option<String>,
    Option<DateTime<Utc>>,
    Option<String>,
);

async fn insert_jobs(pool: &PgPool, jobs: &Value, opts: Value) -> Result<Vec<Placed>, String> {
    sqlx::query_as(INSERT_JOBS)
        .bind(jobs)
        .bind(opts)
        .fetch_all(pool)
        .await
        .map_err(|err| {
            let err = err.into_database_error().expect("a database error");
            format!("{} {}", err.code().unwrap(), err.message())
        })
}

/// One job through the batch function, answered as `insert_job` answers.
async fn insert_batch_of_one(pool: &PgPool, job: &Value) -> Result<Inserted, String> {
    let rows = insert_jobs(pool, &json!([job]), json!({}))
        .await
        .map_err(|err| err[..5].to_string())?;
    let [(1, Some(id), Some(state), Some(run_at), key)] = &rows[..] else {
        panic!("{rows:?}");
    };
    Ok((*id, state.clone(), *run_at, key.clone()))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// What a worker or an operator sees of a job, apart from its id and times
/// the database chose.
async fn stored(pool: &PgPool, id: i64) -> Value {
    sqlx::query_scalar(
        "SELECT to_jsonb(jobs) - ARRAY['id', 'created_at']
                || CASE WHEN state = 'available' THEN '{\"run_at\": null}' ELSE '{}' END::jsonb
         FROM awa.jobs WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn holds_the_contract(pool: &PgPool, in_a_batch: bool) {
    let insert_job = async |pool: &PgPool, job: &Value| {
        if in_a_batch {
            insert_batch_of_one(pool, job).await
        } else {
            insert_job(pool, job).await
        }
    };
    let cases: Vec<Value> = serde_json::from_str(CASES).unwrap();
    assert!(cases.len() > 30);
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let outcome = insert_job(pool, &case["job"]).await;
        if let Some(code) = case.get("error") {
            assert_eq!(outcome.expect_err(name), code.as_str().unwrap(), "{name}");
            continue;
        }
        let (id, state, run_at, unique_key) = outcome.unwrap_or_else(|err| panic!("{name}: {err}"));
        let expected = &case["result"];
        assert_eq!(state, expected["state"].as_str().unwrap(), "{name}");
        if let Some(expected) = expected.get("run_at") {
            let expected: DateTime<Utc> = expected.as_str().unwrap().parse().unwrap();
            assert_eq!(run_at, expected, "{name}");
        }
        if let Some(expected) = expected.get("unique_key") {
            assert_eq!(unique_key.as_deref(), expected.as_str(), "{name}");
        }
        let stored = stored(pool, id).await;
        for (field, value) in case
            .get("stored")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
        {
            assert_eq!(&stored[field], value, "{name}: {field}");
        }
        if let Some(code) = case.get("again") {
            let again = insert_job(pool, &case["job"]).await;
            assert_eq!(again.expect_err(name), code.as_str().unwrap(), "{name}");
        }
    }
}

#[tokio::test]
async fn insert_job_holds_the_contract_on_queue_storage() {
    let db = TestDatabase::queue_storage().await;
    holds_the_contract(db.pool(), false).await;
}

#[tokio::test]
async fn insert_job_holds_the_contract_on_canonical_storage() {
    let db = TestDatabase::canonical().await;
    holds_the_contract(db.pool(), false).await;
}

#[tokio::test]
async fn insert_jobs_holds_the_contract_on_queue_storage() {
    let db = TestDatabase::queue_storage().await;
    holds_the_contract(db.pool(), true).await;
}

#[tokio::test]
async fn insert_jobs_holds_the_contract_on_canonical_storage() {
    let db = TestDatabase::canonical().await;
    holds_the_contract(db.pool(), true).await;
}

async fn count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM awa.jobs")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Every job has its own row, in order, with the id of that very job. A
/// duplicate's row has no id.
async fn answers_for_every_job(pool: &PgPool) {
    let unique = |n: u32| json!({"kind": "u", "args": {"n": n}, "opts": {"unique": {}}});
    insert_job(pool, &unique(1)).await.unwrap();
    // The same key as job 1's, but not held while the job is available.
    let mut unclaimed = unique(1);
    unclaimed["opts"]["unique"] = json!({"states": ["running"]});
    // The key of the first job in the batch, held in fewer states.
    let mut other_states = unique(2);
    other_states["opts"]["unique"] = json!({"states": ["available"]});
    let mut jobs = json!([
        unique(2),
        {"kind": "plain"},
        unique(1),
        unique(2),
        unclaimed,
        {"kind": "later", "queue": "q", "opts": {"run_at": "2099-05-01T00:00:00Z"}},
        unique(3),
        unclaimed,
        {"kind": "plain"},
        other_states,
    ]);
    // Tells apart jobs that are otherwise the same.
    for (index, job) in jobs.as_array_mut().unwrap().iter_mut().enumerate() {
        job["opts"]["metadata"] = json!({"position": index + 1});
    }

    let before = count(pool).await;
    let err = insert_jobs(pool, &jobs, json!({})).await.unwrap_err();
    assert!(err.starts_with("23505"), "{err}");
    assert_eq!(count(pool).await, before);

    let rows = insert_jobs(pool, &jobs, json!({"skip_duplicates": true}))
        .await
        .unwrap();
    let positions: Vec<_> = rows.iter().map(|row| row.0).collect();
    assert_eq!(positions, (1..=10).collect::<Vec<_>>());
    for (position, id, state, run_at, key) in &rows {
        let job = &jobs[*position as usize - 1];
        let is_unique = job["kind"] == "u";
        assert_eq!(key.is_some(), is_unique, "{position}");
        if [3, 4, 10].contains(position) {
            assert_eq!((id, state, run_at), (&None, &None, &None), "{position}");
            continue;
        }
        let stored = stored(pool, id.unwrap()).await;
        assert_eq!(stored["metadata"], job["opts"]["metadata"], "{position}");
        assert_eq!(stored["kind"], job["kind"], "{position}");
        assert_eq!(stored["state"], json!(state), "{position}");
        if is_unique {
            assert_eq!(stored["args"], job["args"], "{position}");
            let states = if [5, 8].contains(position) {
                "00100000"
            } else {
                "11111000"
            };
            assert_eq!(stored["unique_states"], states, "{position}");
        }
    }
    assert_eq!(rows[5].2.as_deref(), Some("scheduled"));
    assert_eq!(count(pool).await, before + 7);
    assert_eq!(rows[0].4, rows[3].4);
}

#[tokio::test]
async fn insert_jobs_answers_for_every_job_on_queue_storage() {
    let db = TestDatabase::queue_storage().await;
    answers_for_every_job(db.pool()).await;
}

#[tokio::test]
async fn insert_jobs_answers_for_every_job_on_canonical_storage() {
    let db = TestDatabase::canonical().await;
    answers_for_every_job(db.pool()).await;
}

/// Another transaction releases a key after the batch has tried it for one job.
/// An id must still stand beside the job that has it. The trigger holds the
/// batch's second try, for whichever key it is, until the first key is free.
async fn answers_when_a_key_is_released_midway(pool: &PgPool) {
    let job = |kind: &str, n: u32| {
        json!({
            "kind": kind,
            "args": {"n": n},
            "opts": {"unique": {"by_args": false}},
        })
    };
    let (holder, .., key) = insert_job(pool, &job("u", 0)).await.unwrap();
    // Queue storage takes keys in their order, so this one comes after.
    let later_key = |n: &u32| {
        let bytes = compute_unique_key(&format!("v{n}"), None, None, None);
        Some(hex(&bytes)) > key
    };
    let later = format!("v{}", (0..).find(later_key).unwrap());
    sqlx::raw_sql(awa::audited_sql(format!(
        "CREATE SEQUENCE public.tries;
         CREATE FUNCTION public.hold_the_second_try() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF nextval('public.tries') = 2 THEN
                 WHILE EXISTS (
                     SELECT FROM awa.job_unique_claims WHERE job_id = {holder}
                 ) LOOP
                     PERFORM pg_sleep(0.01);
                 END LOOP;
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER hold_the_second_try BEFORE INSERT ON awa.job_unique_claims
             FOR EACH ROW EXECUTE FUNCTION public.hold_the_second_try();"
    )))
    .execute(pool)
    .await
    .unwrap();

    let jobs = json!([job("u", 1), job(&later, 2), job("u", 3), job("u", 4)]);
    let batch = tokio::spawn({
        let (pool, jobs) = (pool.clone(), jobs.clone());
        async move { insert_jobs(&pool, &jobs, json!({"skip_duplicates": true})).await }
    });
    let second_try = async {
        while !sqlx::query_scalar::<_, bool>("SELECT last_value >= 2 FROM public.tries")
            .fetch_one(pool)
            .await
            .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), second_try)
        .await
        .expect("the batch should try a second key");
    awa::model::admin::cancel(pool, holder).await.unwrap();

    let rows = tokio::time::timeout(Duration::from_secs(20), batch)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rows.len(), 4);
    for (position, id, ..) in &rows {
        if let Some(id) = id {
            let job = &jobs[*position as usize - 1];
            let stored = stored(pool, *id).await;
            assert_eq!(stored["kind"], job["kind"], "{position}");
            assert_eq!(stored["args"], job["args"], "{position}");
        }
    }
    // The holder is still in `awa.jobs`, cancelled.
    let added = rows.iter().filter(|row| row.1.is_some()).count() as i64;
    assert_eq!(count(pool).await, added + 1);
    // The key was taken when the first of its three jobs asked, so the others don't get it.
    let skipped: Vec<_> = rows.iter().map(|row| row.1.is_none()).collect();
    assert_eq!(skipped, [true, false, true, true]);
}

#[tokio::test]
async fn insert_jobs_answers_when_a_key_is_released_midway_on_queue_storage() {
    let db = TestDatabase::queue_storage().await;
    answers_when_a_key_is_released_midway(db.pool()).await;
}

#[tokio::test]
async fn insert_jobs_answers_when_a_key_is_released_midway_on_canonical_storage() {
    let db = TestDatabase::canonical().await;
    answers_when_a_key_is_released_midway(db.pool()).await;
}

#[tokio::test]
async fn insert_jobs_names_the_job_it_refuses() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let good = json!({"kind": "k"});
    for (bad, message) in [
        (json!(1), "22023 job 2: a job must be a JSON object"),
        (json!({}), "22023 job 2: kind must not be null"),
        (json!({"kind": 1}), "22023 job 2: kind must be a string"),
        (
            json!({"kind": "k", "queue": []}),
            "22023 job 2: queue must be a string",
        ),
        (
            json!({"kind": "k", "priority": 1}),
            "22023 job 2: unknown key \"priority\"",
        ),
        (
            json!({"kind": "k", "opts": {"tag": []}}),
            "22023 job 2: opts has an unknown key \"tag\"",
        ),
        (
            json!({"kind": "k", "opts": {"run_at": "2027-02-30T00:00:00Z"}}),
            "22008 job 2: ",
        ),
    ] {
        let err = insert_jobs(pool, &json!([good, bad, good]), json!({}))
            .await
            .unwrap_err();
        assert!(err.starts_with(message), "{bad}: {err}");
    }
    for (jobs, opts) in [
        (Value::Null, json!({})),
        (json!({"kind": "k"}), json!({})),
        (json!([good]), json!([])),
        (json!([good]), json!({"skip_duplicate": true})),
        (json!([good]), json!({"skip_duplicates": 1})),
    ] {
        let err = insert_jobs(pool, &jobs, opts.clone()).await.unwrap_err();
        assert!(err.starts_with("22023"), "{jobs} {opts}: {err}");
    }
    assert_eq!(count(pool).await, 0);
    let none = insert_jobs(pool, &json!([]), json!({})).await.unwrap();
    assert!(none.is_empty());
}

/// Both functions send a key to the shard every other client sends it to.
#[tokio::test]
async fn an_ordering_key_picks_the_same_shard_from_either_function() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    for line in include_str!("../../awa-model/tests/fixtures/ordering_key_vectors.jsonl").lines() {
        let vector: Value = serde_json::from_str(line).unwrap();
        let hash: String =
            sqlx::query_scalar("SELECT awa.ordering_key_hash(decode($1, 'hex'))::text")
                .bind(vector["key"].as_str().unwrap())
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(hash, vector["hash"].as_str().unwrap(), "{line}");
    }
    sqlx::query("INSERT INTO awa.queue_meta (queue, enqueue_shards) VALUES ('sharded', 8)")
        .execute(pool)
        .await
        .unwrap();
    let schema: String = sqlx::query_scalar("SELECT awa.active_queue_storage_schema()")
        .fetch_one(pool)
        .await
        .unwrap();
    let jobs: Vec<Value> = (0..20)
        .map(|n| {
            json!({
                "kind": "k", "queue": "sharded", "opts": {"ordering_key": format!("customer {n}")},
            })
        })
        .collect();
    let rows = insert_jobs(pool, &json!(jobs), json!({})).await.unwrap();
    let mut shards = std::collections::BTreeSet::new();
    for (job, row) in jobs.iter().zip(rows) {
        let single = insert_job(pool, job).await.unwrap().0;
        let pair: Vec<i16> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT enqueue_shard FROM {schema}.ready_entries WHERE job_id IN ($1, $2)"
        )))
        .bind(single)
        .bind(row.1)
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(pair.len(), 2);
        assert_eq!(pair[0], pair[1], "{job}");
        shards.insert(pair[0]);
    }
    assert!(shards.len() > 3, "{shards:?}");
}

/// SplitMix64, so every run makes the same cases.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn text(&mut self) -> String {
        const PIECES: [&str; 16] = [
            "a", "B", "z", "0", " ", "\"", "\\", "/", "\n", "\t", "\u{1}", "\u{1f}", "\u{7f}", "é",
            "\u{2028}", "🩸",
        ];
        (0..self.below(6))
            .map(|_| PIECES[self.below(16) as usize])
            .collect()
    }

    /// Any finite double, or a decimal of the kind people write.
    fn float(&mut self) -> f64 {
        let float = match self.below(5) {
            0 => f64::from_bits(self.next()),
            1 => (self.next() as i32) as f64 / 10f64.powi(self.below(12) as i32),
            2 => (self.below(1000) as f64) * 10f64.powi(self.below(40) as i32 - 20),
            // Many of these lie halfway between a short decimal's neighbours,
            // where PostgreSQL prints 17 digits and serde_json a few.
            3 => (self.below(100_000) as f64) * 10f64.powi(self.below(6) as i32 + 18),
            // All of these are halfway: an odd number of 54 bits, and so one
            // too many for a double, with enough fives to end in zeros.
            _ => {
                let fives = 12 + self.below(11) as i32;
                let least = (1 << 53) / 5u64.pow(fives as u32);
                let odd = (least + 1 + self.below(least - 1)) | 1;
                (odd * 5u64.pow(fives as u32)) as f64 * 2f64.powi(fives + self.below(8) as i32)
            }
        };
        if float.is_finite() && !lost_by_jsonb(float) {
            float
        } else {
            0.5
        }
    }

    fn json(&mut self, depth: u64) -> Value {
        match self.below(if depth == 0 { 7 } else { 9 }) {
            0 => Value::Null,
            1 => Value::Bool(self.below(2) == 0),
            2 => (self.next() as i64).into(),
            3 => self.next().into(),
            4 | 5 => self.float().into(),
            6 => self.text().into(),
            7 => (0..self.below(4)).map(|_| self.json(depth - 1)).collect(),
            _ => Value::Object(
                (0..self.below(5))
                    .map(|_| (self.text(), self.json(depth - 1)))
                    .collect::<Map<_, _>>(),
            ),
        }
    }
}

/// A double that `serde_json` prints with an exponent, but that `jsonb` holds
/// as an integer, or whose sign `jsonb` drops. The contract names both.
fn lost_by_jsonb(float: f64) -> bool {
    (float.abs() >= 1e16 && float > -9.3e18 && float < 1.85e19)
        || (float == 0.0 && float.is_sign_negative())
}

#[tokio::test]
async fn sql_computes_the_keys_the_rust_client_does() {
    let db = TestDatabase::queue_storage().await;
    let mut rng = Rng(342);
    let mut cases = Vec::new();
    for _ in 0..3000 {
        let kind = rng.text();
        let queue = (rng.below(2) == 0).then(|| rng.text());
        let args = (rng.below(8) != 0).then(|| rng.json(3));
        let bucket = (rng.below(2) == 0).then(|| rng.next() as i64);
        cases.push((kind, queue, args, bucket));
    }
    for float in [
        4.79e21,
        1.924e22,
        2.5e22,
        1e23,
        // PostgreSQL's 17 digits end in 5, and the shorter number is below.
        5.283909285707776e31,
        4.059877966086144e31,
        // The same, above.
        1.850037989751424e19,
        5e-324,
        f64::MAX,
        f64::MIN_POSITIVE,
    ] {
        cases.push(("k".into(), None, Some(json!([float, -float])), None));
    }
    // Around each size where BLAKE3's blocks, chunks and tree change shape.
    for length in [
        0, 55, 56, 64, 1023, 1024, 1025, 2047, 2049, 3073, 5121, 31_744, 102_400,
    ] {
        for extra in 0..4 {
            cases.push((
                "k".into(),
                None,
                Some("x".repeat(length + extra).into()),
                None,
            ));
        }
    }
    let mut conn = db.pool().acquire().await.unwrap();
    for (kind, queue, args, bucket) in cases {
        let sql: Vec<u8> = sqlx::query_scalar("SELECT awa.compute_unique_key($1, $2, $3, $4)")
            .bind(&kind)
            .bind(&queue)
            .bind(&args)
            .bind(bucket)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        let rust = compute_unique_key(&kind, queue.as_deref(), args.as_ref(), bucket);
        assert_eq!(sql, rust, "{kind:?} {queue:?} {args:?} {bucket:?}");
    }
}

/// Half the smallest double, 2^-1075, is where a number starts to round to it
/// rather than to zero.
#[tokio::test]
async fn numbers_too_small_for_a_double_round_as_rust_rounds_them() {
    let db = TestDatabase::queue_storage().await;
    let half: String =
        sqlx::query_scalar("SELECT '0.' || lpad(trunc(5::numeric ^ 1075)::text, 1075, '0')")
            .fetch_one(db.pool())
            .await
            .unwrap();
    for (number, expected) in [
        ("1e-400".to_owned(), "0.0"),
        ("2.4703282292062327e-324".into(), "0.0"),
        (half.clone(), "0.0"),
        (format!("{half}1"), "5e-324"),
        ("2.47032822920623275e-324".into(), "5e-324"),
        ("7.4e-324".into(), "5e-324"),
        ("7.5e-324".into(), "1e-323"),
    ] {
        for (number, expected) in [
            (format!("-{number}"), format!("-{expected}")),
            (number, expected.to_owned()),
        ] {
            let rust: Value = serde_json::from_str(&number).unwrap();
            assert_eq!(rust.to_string(), expected, "{number}");
            let sql: String = sqlx::query_scalar("SELECT awa.unique_key_json($1::text::jsonb)")
                .bind(&number)
                .fetch_one(db.pool())
                .await
                .unwrap();
            assert_eq!(sql, expected, "{number}");
        }
    }
}

/// SQL's key is the one Rust computes from the arguments as PostgreSQL returns
/// them, and so the shared vector's, unless `jsonb` changed how a number reads.
#[tokio::test]
async fn sql_matches_the_shared_vectors() {
    let db = TestDatabase::queue_storage().await;
    let from_text = include_str!("../../awa-model/tests/fixtures/unique_key_vectors.jsonl")
        .lines()
        .chain(include_str!("../../awa-model/tests/fixtures/unique_key_edge_cases.jsonl").lines())
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    let typed = include_str!("../../awa-model/tests/fixtures/typed_args_vectors.jsonl")
        .lines()
        .map(|line| {
            let vector: Value = serde_json::from_str(line).unwrap();
            json!({
                "kind": "typed_args", "queue": null, "bucket": null, "by_args": true,
                "args": vector["canonical"], "key": vector["key"],
            })
        });
    let (mut same, mut changed) = (0, 0);
    for vector in from_text.chain(typed) {
        let args = vector["by_args"]
            .as_bool()
            .unwrap()
            .then(|| vector["args"].as_str().unwrap());
        let (kind, queue) = (vector["kind"].as_str().unwrap(), vector["queue"].as_str());
        let bucket = vector["bucket"].as_i64();
        let (key, read_back): (Vec<u8>, Option<Value>) = sqlx::query_as(
            "SELECT awa.compute_unique_key($1, $2, $3::text::jsonb, $4), $3::text::jsonb",
        )
        .bind(kind)
        .bind(queue)
        .bind(args)
        .bind(bucket)
        .fetch_one(db.pool())
        .await
        .unwrap();
        let rust = compute_unique_key(kind, queue, read_back.as_ref(), bucket);
        assert_eq!(key, rust, "{vector}");
        // Compared as text, because -0.0 and 0.0 are equal as numbers.
        let sent = args.map(|args| serde_json::from_str::<Value>(args).unwrap().to_string());
        if sent == read_back.map(|args| args.to_string()) {
            assert_eq!(hex(&key), vector["key"].as_str().unwrap(), "{vector}");
            same += 1;
        } else {
            changed += 1;
        }
    }
    assert!(
        same > 300 && changed > 5,
        "{same} the same, {changed} changed"
    );
}

/// The same request through Rust and through SQL stores the same row, and each
/// refuses the other's duplicate.
#[tokio::test]
async fn sql_and_rust_store_the_same_job() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    // Long enough that no run crosses into the next one.
    let century = Duration::from_secs(3_155_760_000);
    let unique = |by_args, by_queue, states| UniqueOpts {
        by_args,
        by_queue,
        states,
        ..Default::default()
    };
    let requests = [
        (InsertOpts::default(), json!({})),
        (
            InsertOpts {
                queue: "q".into(),
                priority: 4,
                max_attempts: 1000,
                run_at: Some("2099-05-01T00:00:00Z".parse().unwrap()),
                metadata: json!({"a": {"b": [1]}}),
                tags: vec!["x".into(), "y".into()],
                ordering_key: Some(b"customer".to_vec()),
                ..Default::default()
            },
            json!({
                "priority": 4, "max_attempts": 1000, "run_at": "2099-05-01T02:00:00+02:00",
                "metadata": {"a": {"b": [1]}}, "tags": ["x", "y"], "ordering_key": "customer",
            }),
        ),
        (
            InsertOpts {
                unique: Some(UniqueOpts::default()),
                ..Default::default()
            },
            json!({"unique": {}}),
        ),
        (
            InsertOpts {
                queue: "q".into(),
                unique: Some(unique(false, true, 0b1110_0001)),
                run_at: Some("2099-05-01T00:00:00Z".parse().unwrap()),
                ..Default::default()
            },
            json!({
                "run_at": "2099-05-01 00:00:00Z",
                "unique": {
                    "by_args": false, "by_queue": true,
                    "states": ["waiting_external", "cancelled", "failed", "scheduled"],
                },
            }),
        ),
        (
            InsertOpts {
                metadata: json!({"mine": 1, "awa:unique_until": 5}),
                ..Default::default()
            }
            .unique_for_period(UniqueOpts::default(), century),
            json!({
                "metadata": {"mine": 1, "awa:unique_until": 5},
                "unique": {"period_seconds": 3_155_760_000_i64},
            }),
        ),
    ];
    for (number, (rust_opts, sql_opts)) in requests.into_iter().enumerate() {
        let is_unique = rust_opts.unique.is_some();
        let job = json!({
            "kind": format!("kind_{number}"), "queue": &rust_opts.queue,
            "args": {"n": number, "f": 1.5}, "opts": sql_opts,
        });
        let rust = prepare_raw_job_insert(
            job["kind"].as_str().unwrap(),
            job["args"].clone(),
            rust_opts,
        )
        .unwrap();
        let from_rust = awa::model::insert_prepared(pool, &rust).await.unwrap();
        let mut expected = stored(pool, from_rust.id).await;
        // Only the Rust client adds the caller's trace.
        expected["metadata"]
            .as_object_mut()
            .unwrap()
            .remove("awa:traceparent");
        if is_unique {
            assert_eq!(insert_job(pool, &job).await.unwrap_err(), "23505", "{job}");
            sqlx::query("DELETE FROM awa.jobs WHERE id = $1")
                .bind(from_rust.id)
                .execute(pool)
                .await
                .unwrap();
        }
        let (id, ..) = insert_job(pool, &job).await.unwrap();
        assert_eq!(stored(pool, id).await, expected, "{job}");
        if is_unique {
            assert!(matches!(
                awa::model::insert_prepared(pool, &rust).await,
                Err(AwaError::UniqueConflict { .. })
            ));
        }
    }
}

/// The number of the current period is part of the key, and the key is held
/// until that period ends. The other tests use periods so long that the number
/// is always zero.
#[tokio::test]
async fn a_period_is_the_one_the_database_clock_is_in() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let clock = || async {
        sqlx::query_scalar::<_, i64>("SELECT floor(extract(epoch FROM clock_timestamp()))::bigint")
            .fetch_one(pool)
            .await
            .unwrap()
    };
    for period in [1, 60, 3600, 604_800] {
        let job = json!({
            "kind": "k", "queue": "q", "args": {"period": period},
            "opts": {"unique": {"period_seconds": period}},
        });
        let before = clock().await;
        let (id, _, _, key) = insert_job(pool, &job).await.unwrap();
        let after = clock().await;

        let metadata = &stored(pool, id).await["metadata"];
        let until = metadata["awa:unique_until"].as_i64().unwrap();
        assert_eq!(until % period, 0, "{period}: {until}");
        let number = until / period - 1;
        assert!(
            (before / period..=after / period).contains(&number),
            "{period}: {until} doesn't end the period of {before} to {after}"
        );
        let expected = compute_unique_key("k", None, Some(&job["args"]), Some(number));
        assert_eq!(key.unwrap(), hex(&expected), "{period}");
    }
}

/// An ordering key, as text or as hex, picks the enqueue shard that the shared
/// vectors give it, and so the one the Rust client picks.
#[tokio::test]
async fn an_ordering_key_picks_the_shard_in_the_shared_vectors() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    sqlx::query("INSERT INTO awa.queue_meta (queue, enqueue_shards) VALUES ('q', 64)")
        .execute(pool)
        .await
        .unwrap();
    let schema: String = sqlx::query_scalar("SELECT awa.active_queue_storage_schema()")
        .fetch_one(pool)
        .await
        .unwrap();
    let mut as_text = 0;
    for line in include_str!("../../awa-model/tests/fixtures/ordering_key_vectors.jsonl").lines() {
        let vector: Value = serde_json::from_str(line).unwrap();
        let key_hex = vector["key"].as_str().unwrap();
        let mut options = vec![json!({"ordering_key_hex": key_hex})];
        let bytes = (0..key_hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&key_hex[at..at + 2], 16).unwrap())
            .collect();
        // PostgreSQL has no text with a zero byte.
        if let Some(text) = String::from_utf8(bytes)
            .ok()
            .filter(|text| !text.contains('\0'))
        {
            options.push(json!({"ordering_key": text}));
            as_text += 1;
        }
        for opts in options {
            let job = json!({"kind": "k", "queue": "q", "args": {}, "opts": opts});
            let (id, ..) = insert_job(pool, &job).await.unwrap();
            let shard: i16 = sqlx::query_scalar(audited_sql(format!(
                "SELECT enqueue_shard FROM {schema}.ready_entries WHERE job_id = $1"
            )))
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap();
            assert_eq!(Some(shard.into()), vector["shard"].as_i64(), "{job}");
        }
    }
    assert!(as_text > 3);
}

/// A producer's session settings change neither the key nor the time stored,
/// and a role named `awa` reads the result like any other.
#[tokio::test]
async fn a_session_s_settings_do_not_change_the_job() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let args = json!({"f": 0.123_456_789_012_345_68});
    let expected = compute_unique_key("k", None, Some(&args), None);
    let mut conn = pool.acquire().await.unwrap();
    for setting in [
        "SET search_path = ''",
        "SET search_path = awa",
        "SET extra_float_digits = -15",
        "SET TimeZone = 'Australia/Sydney'",
        "SET DateStyle = 'German, DMY'",
        "SET IntervalStyle = 'iso_8601'",
        "SET bytea_output = 'escape'",
        "CREATE TEMP TABLE queue_meta (queue text, enqueue_shards smallint)",
    ] {
        let mut tx = conn.begin().await.unwrap();
        sqlx::raw_sql(setting).execute(&mut *tx).await.unwrap();
        let (state, run_at, key): (String, DateTime<Utc>, Vec<u8>) = sqlx::query_as(
            "SELECT state, run_at, unique_key FROM awa.insert_job('k', args => $1, opts =>
                 '{\"run_at\": \"2099-02-03T04:05:06Z\", \"unique\": {}}')",
        )
        .bind(&args)
        .fetch_one(&mut *tx)
        .await
        .unwrap_or_else(|err| panic!("{setting}: {err}"));
        assert_eq!(state, "scheduled", "{setting}");
        assert_eq!(
            run_at.to_rfc3339(),
            "2099-02-03T04:05:06+00:00",
            "{setting}"
        );
        assert_eq!(key, expected, "{setting}");
        tx.rollback().await.unwrap();
    }
}

/// JSON a worker can't read back would fail its job, so it is refused at the
/// limits the Rust client has.
#[tokio::test]
async fn json_a_worker_cannot_read_is_refused() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let insert = |args: String| async move {
        sqlx::query("SELECT * FROM awa.insert_job('k', args => $1::text::jsonb)")
            .bind(&args)
            .execute(pool)
            .await
            .map(|_| ())
    };
    let nest = |open: &str, core: &str, close: &str, levels: usize| {
        format!("{}{core}{}", open.repeat(levels), close.repeat(levels))
    };
    let accepted = [
        nest("[", "1", "]", 100),
        nest("[", "{}", "]", 99),
        nest("{\"a\":", "1", "}", 100),
        "1.7976931348623157e308".into(),
        "[-1.7976931348623157e308, 1e-400]".into(),
    ];
    for args in accepted {
        let value: Value = serde_json::from_str(&args).unwrap();
        prepare_raw_job_insert("k", value, InsertOpts::default()).unwrap();
        insert(args).await.unwrap();
    }
    let refused = [
        nest("[", "[]", "]", 100),
        nest("[", "{}", "]", 100),
        nest("{\"a\":", "[]", "}", 100),
        nest("[", "1", "]", 3000),
        "{\"n\": [1e400]}".into(),
        "-1.8e308".into(),
    ];
    for args in refused {
        let err = insert(args.clone()).await.unwrap_err();
        let err = err.into_database_error().unwrap();
        assert_eq!(err.code().as_deref(), Some("22023"), "{args:.40}: {err}");
    }
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct Greet {
    name: String,
}

struct GreetWorker;

#[async_trait::async_trait]
impl Worker for GreetWorker {
    fn kind(&self) -> &'static str {
        Greet::kind()
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let greet: Greet = serde_json::from_value(ctx.job.args.clone()).unwrap();
        assert_eq!(greet.name, "Ada");
        Ok(JobResult::Completed)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_runs_what_sql_inserted() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let client = Client::builder(pool.clone())
        .queue("greetings", QueueConfig::default())
        .register_worker(GreetWorker)
        .promote_interval(Duration::from_millis(50))
        .build()
        .unwrap();
    client.start().await.unwrap();

    let mut ids = Vec::new();
    let soon = Utc::now() + chrono::Duration::milliseconds(300);
    for opts in [
        json!({}),
        json!({"unique": {"period_seconds": 60}}),
        json!({"run_at": soon.to_rfc3339(), "ordering_key": "a"}),
    ] {
        let job =
            json!({"kind": "greet", "queue": "greetings", "args": {"name": "Ada"}, "opts": opts});
        ids.push(insert_job(pool, &job).await.unwrap().0);
    }
    // A job added in a transaction that rolls back never runs.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SELECT * FROM awa.insert_job('greet', 'greetings', '{\"name\": \"nobody\"}')")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();

    tokio::time::timeout(Duration::from_secs(30), async {
        for id in &ids {
            loop {
                let job = admin::get_job(pool, *id).await.unwrap();
                if job.state == JobState::Completed {
                    break;
                }
                assert_ne!(job.state, JobState::Failed);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    })
    .await
    .unwrap();
    client.shutdown(Duration::from_secs(5)).await;
}
