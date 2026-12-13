//! Opt-in #721 experiment. Only rewrite functions in the disposable sqlx database.
use awa_model::{audited_sql, migrations, QueueStorage, QueueStorageConfig};
use sqlx::{Connection, PgConnection, PgPool};

type TestResult = Result<(), Box<dyn std::error::Error>>;
const SLOTS: usize = 16;
const CLAIM: &str = "SELECT ready_slot, lane_seq FROM routing.claim_ready_runtime($1, 8, 0, 0)";

async fn install(pool: &PgPool) -> Result<QueueStorage, Box<dyn std::error::Error>> {
    migrations::run(pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: "routing".into(),
        queue_slot_count: SLOTS,
        lease_slot_count: 2,
        claim_slot_count: 2,
        lease_claim_receipts: true,
        ..Default::default()
    })?;
    store.install(pool).await?;
    Ok(store)
}

async fn definition(pool: &PgPool, name: &str) -> Result<String, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT pg_get_functiondef(oid) FROM pg_proc
         WHERE pronamespace = 'routing'::regnamespace AND proname = $1",
    )
    .bind(name)
    .fetch_one(pool)
    .await
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Routes {
    Mirror,
    Runs,
}

// STABLE keeps the timestamp lookup in the lane selection snapshot.
fn segment_time_function() -> String {
    let mut sql = String::from(
        "CREATE FUNCTION routing.segment_time(slot integer, generation bigint, lane text,
             pri smallint, shard smallint, pos bigint) RETURNS timestamptz
         LANGUAGE plpgsql STABLE AS $$
         BEGIN
             CASE slot\n",
    );
    for slot in 0..SLOTS {
        sql.push_str(&format!(
            "WHEN {slot} THEN RETURN (
                SELECT first_run_at FROM routing.ready_segments_{slot}
                WHERE queue = lane AND priority = pri AND enqueue_shard = shard
                  AND ready_generation = generation AND next_lane_seq > pos
                ORDER BY next_lane_seq LIMIT 1
             );\n"
        ));
    }
    sql.push_str("END CASE; END $$;\n");
    sql
}

async fn route(pool: &PgPool, layout: Routes) -> TestResult {
    let mut sql = match layout {
        Routes::Mirror => include_str!("fixtures/claim_routes.sql").to_owned(),
        Routes::Runs => {
            include_str!("fixtures/compact_claim_routes.sql").to_owned() + &segment_time_function()
        }
    };
    for slot in 0..SLOTS {
        sql.push_str(&format!(
            "CREATE TRIGGER retire_routes AFTER TRUNCATE ON routing.ready_segments_{slot}
             FOR EACH STATEMENT EXECUTE FUNCTION routing.retire_routes('{slot}');\n"
        ));
    }
    for (name, probes) in std::iter::once(("claim_ready_runtime".to_string(), 9))
        .chain((0..SLOTS).map(|slot| (format!("claim_ready_slot_{slot}"), 1)))
    {
        let mut body = definition(pool, &name).await?;
        if layout == Routes::Runs && name == "claim_ready_runtime" {
            let timestamp = "segment.first_run_at";
            assert!(body.contains(timestamp));
            body = body.replacen(
                timestamp,
                "routing.segment_time(segment.ready_slot, segment.ready_generation, p_queue,
                 claims.priority, claims.enqueue_shard, cursors.claim_seq) AS first_run_at",
                1,
            );
        }
        assert_eq!(
            body.matches("routing.ready_segments AS").count(),
            probes,
            "{name}"
        );
        sql.push_str(&body.replace("routing.ready_segments AS", "routing.routes AS"));
        sql.push_str(";\n");
    }
    sqlx::raw_sql(audited_sql(sql)).execute(pool).await?;
    Ok(())
}

async fn claim(connection: &mut PgConnection, queue: &str) -> Result<Vec<(i32, i64)>, sqlx::Error> {
    sqlx::query_as(CLAIM)
        .bind(queue)
        .fetch_all(connection)
        .await
}

// Keep each probe in its original statement and snapshot. Evidence can
// advance the cursor into a different slot before the head is read.
async fn specialize(pool: &PgPool) -> TestResult {
    let mut body = definition(pool, "claim_ready_runtime").await?;
    // Only receipts mode has slot-local evidence. Omit the two unreachable
    // legacy scans before expanding the dispatcher for each slot.
    for (start, end) in [
        (
            "IF NOT v_head_attempt_spent AND NOT 't'::boolean THEN",
            "IF COALESCE(v_head_attempt_spent, FALSE) THEN",
        ),
        (
            "OR (\n                            NOT 't'::boolean",
            "                    ) AS attempt_spent",
        ),
    ] {
        let first = body.find(start).unwrap();
        let last = first + body[first..].find(end).unwrap();
        body.replace_range(first..last, "");
    }
    for (start, end) in [
        (
            "SELECT max(attempts.next_lane_seq)",
            "IF v_evidence_next_seq IS NOT NULL",
        ),
        (
            "SELECT\n                ready.job_id,",
            "RETURN QUERY EXECUTE format(",
        ),
    ] {
        let first = body.find(start).unwrap();
        let last = first + body[first..].find(end).unwrap();
        let block = &body[first..last];
        let mut branches = String::from("CASE v_target_slot\n");
        for slot in 0..SLOTS {
            let mut child = block.to_owned();
            for table in [
                "ready_entries",
                "ready_tombstones",
                "ready_claim_attempt_batches",
            ] {
                child = child.replace(
                    &format!("routing.{table} AS"),
                    &format!("routing.{table}_{slot} AS"),
                );
            }
            branches.push_str(&format!("WHEN {slot} THEN\n{child}\n"));
        }
        branches.push_str("END CASE;\n");
        body.replace_range(first..last, &branches);
    }
    sqlx::raw_sql(audited_sql(body)).execute(pool).await?;
    Ok(())
}

const SEAL: &str = "LOCK TABLE routing.ready_segments_0, routing.ready_entries_0,
      routing.ready_claim_attempt_batches_0, routing.done_entries_0, routing.ready_tombstones_0,
      routing.receipt_completion_batches_0, routing.receipt_completion_tombstones_0,
      routing.queue_terminal_count_deltas_0 IN ACCESS EXCLUSIVE MODE";

const MODES: [&str; 3] = ["force_generic_plan", "force_custom_plan", "auto"];

async fn set_mode(connection: &mut PgConnection, mode: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "SELECT set_config('plan_cache_mode', $1, true), set_config('lock_timeout','250ms',true)",
    )
    .bind(mode)
    .execute(connection)
    .await?;
    Ok(())
}

async fn footprint(pool: &PgPool, mode: &str) -> Result<Vec<String>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    set_mode(&mut tx, mode).await?;
    assert_eq!(claim(&mut tx, "current").await?, [(1, 2)]);
    let children = sqlx::query_scalar(
        "SELECT DISTINCT c.relname::text FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
         WHERE l.pid = pg_backend_pid() AND l.granted AND c.relnamespace = 'routing'::regnamespace
           AND c.relkind = 'r' AND c.relname ~ '^(ready_|done_|receipt_completion_|queue_terminal_).*_0$'
         ORDER BY 1"
    ).fetch_all(&mut *tx).await?;
    tx.rollback().await?;
    Ok(children)
}

async fn expect_blocked(pool: &PgPool, lock: &'static str) -> TestResult {
    let mut seal = pool.begin().await?;
    sqlx::query(lock).execute(&mut *seal).await?;
    let mut tx = pool.begin().await?;
    set_mode(&mut tx, "force_generic_plan").await?;
    let error = claim(&mut tx, "current").await.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("55P03"),
        "{error}"
    );
    tx.rollback().await?;
    seal.rollback().await?;
    Ok(())
}

async fn held_slot(pool: &PgPool, store: &QueueStorage) -> TestResult {
    let mut seal = pool.begin().await?;
    sqlx::query(SEAL).execute(&mut *seal).await?;
    for mode in MODES {
        // Include locks taken while first planning the claim on a new backend.
        let mut worker = PgConnection::connect_with(&pool.connect_options()).await?;
        let mut tx = worker.begin().await?;
        set_mode(&mut tx, mode).await?;
        assert_eq!(claim(&mut tx, "current").await?, [(1, 2)]);
        assert!(claim(&mut tx, "empty").await?.is_empty());
        assert!(claim(&mut tx, mode).await?.is_empty());
        assert_eq!(claim(&mut tx, mode).await?, [(1, 3)]);
        tx.rollback().await?;
    }
    let claimed = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        store.claim_runtime_batch(pool, "current", 8, std::time::Duration::ZERO),
    )
    .await??;
    assert_eq!(claimed.len(), 1);
    assert_eq!(
        (claimed[0].claim.ready_slot, claimed[0].claim.lane_seq),
        (1, 2)
    );
    seal.rollback().await?;
    Ok(())
}

async fn leave_gap(pool: &PgPool, queue: &str) -> TestResult {
    sqlx::query("SELECT routing.provision_lane($1,2::smallint,0::smallint)")
        .bind(queue)
        .execute(pool)
        .await?;
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT routing.reserve_enqueue_seq($1,2::smallint,0::smallint,1)")
        .bind(queue)
        .execute(&mut *tx)
        .await?;
    tx.rollback().await?;
    Ok(())
}

async fn gap_before_tombstone(pool: &PgPool, store: &QueueStorage, queue: &str) -> TestResult {
    leave_gap(pool, queue).await?;
    store.enqueue_batch(pool, queue, 2, 2).await?;
    sqlx::query("INSERT INTO routing.ready_tombstones
                (ready_slot, ready_generation, queue, priority, enqueue_shard, lane_seq, job_id)
                SELECT ready_slot, ready_generation, queue, priority, enqueue_shard, lane_seq, job_id
                FROM routing.ready_entries WHERE queue = $1 AND lane_seq = 2")
        .bind(queue).execute(pool).await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "experimental claim routing"]
async fn sealed_slot(pool: PgPool) -> TestResult {
    check_sealed_slot(pool, Routes::Mirror).await
}

#[sqlx::test(migrations = false)]
#[ignore = "experimental claim routing"]
async fn compact_sealed_slot(pool: PgPool) -> TestResult {
    check_sealed_slot(pool, Routes::Runs).await
}

async fn check_sealed_slot(pool: PgPool, layout: Routes) -> TestResult {
    let store = install(&pool).await?;
    store.enqueue_batch(&pool, "current", 2, 1).await?;
    let old = store
        .claim_runtime_batch(&pool, "current", 8, std::time::Duration::ZERO)
        .await?;
    assert_eq!(store.complete_runtime_batch(&pool, &old).await?.len(), 1);
    store.rotate(&pool).await?;
    store.enqueue_batch(&pool, "current", 2, 1).await?;
    expect_blocked(
        &pool,
        "LOCK TABLE routing.ready_segments_0 IN ACCESS EXCLUSIVE MODE",
    )
    .await?;
    for mode in MODES {
        let locked = footprint(&pool, mode).await?;
        eprintln!("stock {mode} {locked:?}");
        assert!(locked.iter().any(|name| name == "ready_segments_0"));
    }
    route(&pool, layout).await?;
    expect_blocked(
        &pool,
        "LOCK TABLE routing.ready_entries_0 IN ACCESS EXCLUSIVE MODE",
    )
    .await?;
    for mode in MODES {
        let locked = footprint(&pool, mode).await?;
        eprintln!("routes {mode} {locked:?}");
        assert!(!locked.iter().any(|name| name == "ready_segments_0"));
    }
    specialize(&pool).await?;
    for mode in MODES {
        gap_before_tombstone(&pool, &store, mode).await?;
    }
    for mode in MODES {
        let locked = footprint(&pool, mode).await?;
        eprintln!("specialized {mode} {locked:?}");
        assert!(locked.is_empty());
    }
    leave_gap(&pool, "empty").await?;
    held_slot(&pool, &store).await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "experimental claim routing"]
async fn late_commit(pool: PgPool) -> TestResult {
    check_late_commit(pool, Routes::Mirror).await
}

#[sqlx::test(migrations = false)]
#[ignore = "experimental claim routing"]
async fn compact_late_commit(pool: PgPool) -> TestResult {
    check_late_commit(pool, Routes::Runs).await
}

async fn check_late_commit(pool: PgPool, layout: Routes) -> TestResult {
    let store = install(&pool).await?;
    route(&pool, layout).await?;
    specialize(&pool).await?;
    store.enqueue_batch(&pool, "anchor", 2, 1).await?;
    sqlx::query("SELECT routing.provision_lane('late',2::smallint,0::smallint)")
        .execute(&pool)
        .await?;
    let mut producer = pool.begin().await?;
    sqlx::raw_sql(
        "WITH reserved AS (
             SELECT routing.reserve_enqueue_seq('late',2::smallint,0::smallint,1) AS pos
         ), inserted AS (
             INSERT INTO routing.ready_entries
                 (ready_slot,ready_generation,queue,priority,lane_seq,job_id,kind)
             SELECT slot,generation,'late',2,pos,nextval('routing.job_id_seq'),'bench_job'
             FROM reserved CROSS JOIN routing.ring_cursor('queue')
             RETURNING *
         )
         INSERT INTO routing.ready_segments
             (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
         SELECT ready_slot,ready_generation,queue,priority,lane_seq,lane_seq+1,run_at FROM inserted"
    ).execute(&mut *producer).await?;
    store.rotate(&pool).await?;
    let mut worker = pool.acquire().await?;
    assert!(claim(&mut worker, "late").await?.is_empty());
    let cursor: i64 = sqlx::query_scalar(
        "SELECT routing.sequence_next_value(seq_name) FROM routing.queue_claim_heads WHERE queue='late'"
    ).fetch_one(&mut *worker).await?;
    assert_eq!(cursor, 1);
    producer.commit().await?;
    store.enqueue_batch(&pool, "late", 2, 2).await?;
    // No post-commit advance. The second claim must re-target after
    // reading committed attempt evidence from slot zero.
    assert_eq!(claim(&mut worker, "late").await?, [(0, 1)]);
    assert_eq!(claim(&mut worker, "late").await?, [(1, 2), (1, 3)]);
    assert!(claim(&mut worker, "late").await?.is_empty());
    Ok(())
}

// WAL positions are cluster-wide. Run this case alone on a quiet instance.
#[sqlx::test(migrations = false)]
#[ignore = "isolated cluster required for WAL deltas"]
async fn segment_cost(pool: PgPool) -> TestResult {
    check_segment_cost(pool, Routes::Mirror).await
}

#[sqlx::test(migrations = false)]
#[ignore = "isolated cluster required for WAL deltas"]
async fn compact_segment_cost(pool: PgPool) -> TestResult {
    check_segment_cost(pool, Routes::Runs).await
}

async fn check_segment_cost(pool: PgPool, layout: Routes) -> TestResult {
    install(&pool).await?;
    let mut connection = pool.acquire().await?;
    for variant in ["stock", "routes"] {
        if variant == "routes" {
            route(&pool, layout).await?;
        }
        let start: String = sqlx::query_scalar("SELECT pg_current_wal_insert_lsn()::text")
            .fetch_one(&mut *connection)
            .await?;
        let inserted = sqlx::query(
            "INSERT INTO routing.ready_segments
             (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
             SELECT 0,0,'bench',2,pos,pos+1,clock_timestamp() FROM generate_series(1,50000) pos",
        )
        .execute(&mut *connection)
        .await?
        .rows_affected();
        assert_eq!(inserted, 50000);
        let wal: i64 =
            sqlx::query_scalar("SELECT (pg_current_wal_insert_lsn()-$1::text::pg_lsn)::bigint")
                .bind(start)
                .fetch_one(&mut *connection)
                .await?;
        if variant == "routes" {
            let (relation, expected) = match layout {
                Routes::Mirror => ("routing.routes", 50000),
                Routes::Runs => ("routing.route_runs", 1),
            };
            let (rows, size): (i64, i64) = sqlx::query_as(
                "SELECT count(*),pg_total_relation_size($1::text::regclass) FROM routing.routes",
            )
            .bind(relation)
            .fetch_one(&mut *connection)
            .await?;
            assert_eq!(rows, expected);
            eprintln!("{layout:?} rows {rows}, heap and indexes {size} bytes");
        }
        let before = std::time::Instant::now();
        sqlx::query("TRUNCATE routing.ready_segments_0")
            .execute(&mut *connection)
            .await?;
        eprintln!(
            "{variant} WAL bytes per segment {}, truncate {:?}",
            wal / 50000,
            before.elapsed()
        );
        if variant == "routes" {
            let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM routing.routes")
                .fetch_one(&mut *connection)
                .await?;
            assert_eq!(remaining, 0);
        }
    }
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "experimental claim routing"]
async fn route_publication_witness(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    for _ in 0..3 {
        store.enqueue_batch(&pool, "interleaved", 2, 1).await?;
    }
    sqlx::raw_sql(
        "UPDATE routing.ready_entries SET ready_slot=1, ready_generation=1 WHERE lane_seq=2;
         UPDATE routing.ready_segments SET ready_slot=1, ready_generation=1 WHERE first_lane_seq=2;"
    ).execute(&pool).await?;
    route(&pool, Routes::Mirror).await?;
    specialize(&pool).await?;
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM routing.routes WHERE first_lane_seq >= 2")
        .execute(&mut *tx)
        .await?;
    // AwaClaimRoutePublicationLagging. Roll back the broken claim and
    // its evidence together with the deliberately hidden route suffix.
    assert_eq!(claim(&mut tx, "interleaved").await?, [(0, 1), (0, 3)]);
    tx.rollback().await?;
    let mut worker = pool.acquire().await?;
    for expected in [(0, 1), (1, 2), (0, 3)] {
        assert_eq!(claim(&mut worker, "interleaved").await?, [expected]);
    }
    assert!(claim(&mut worker, "interleaved").await?.is_empty());
    Ok(())
}

// Time only the SQL round trip. Roll back each batch so every call sees
// the same eight rows and no committed attempt evidence.
#[sqlx::test(migrations = false)]
#[ignore = "diagnostic timings on an isolated cluster"]
async fn claim_cost(pool: PgPool) -> TestResult {
    check_claim_cost(pool, Routes::Mirror).await
}

#[sqlx::test(migrations = false)]
#[ignore = "diagnostic timings on an isolated cluster"]
async fn compact_claim_cost(pool: PgPool) -> TestResult {
    check_claim_cost(pool, Routes::Runs).await
}

async fn check_claim_cost(pool: PgPool, layout: Routes) -> TestResult {
    let store = install(&pool).await?;
    store.enqueue_batch(&pool, "bench", 2, 8).await?;
    let expected: Vec<_> = (1..=8).map(|pos| (0, pos)).collect();
    for variant in ["stock", "specialized"] {
        if variant == "specialized" {
            route(&pool, layout).await?;
            specialize(&pool).await?;
        }
        let mut cold = Vec::new();
        let mut warm = Vec::new();
        for _ in 0..20 {
            let mut worker = PgConnection::connect_with(&pool.connect_options()).await?;
            for call in 0..31 {
                let mut tx = worker.begin().await?;
                let start = std::time::Instant::now();
                let rows = claim(&mut tx, "bench").await?;
                let elapsed = start.elapsed();
                assert_eq!(rows, expected);
                if call == 0 {
                    cold.push(elapsed);
                } else if call > 10 {
                    warm.push(elapsed);
                }
                tx.rollback().await?;
            }
        }
        for (phase, mut samples) in [("cold", cold), ("warm", warm)] {
            samples.sort_unstable();
            let count = samples.len();
            eprintln!(
                "{variant} {phase} n={count} p50={:?} p95={:?}",
                samples[count / 2 - 1],
                samples[count * 95 / 100 - 1]
            );
        }
    }
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "experimental claim routing"]
async fn compact_run_boundaries(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    for queue in ["aba", "spent"] {
        for _ in 0..3 {
            store.enqueue_batch(&pool, queue, 2, 1).await?;
        }
    }
    sqlx::raw_sql(
        "UPDATE routing.ready_entries SET ready_slot=1, ready_generation=1 WHERE lane_seq=2;
         UPDATE routing.ready_segments SET ready_slot=1, ready_generation=1 WHERE first_lane_seq=2;
         INSERT INTO routing.ready_tombstones
             (ready_slot,ready_generation,queue,priority,enqueue_shard,lane_seq,job_id)
         SELECT ready_slot,ready_generation,queue,priority,enqueue_shard,lane_seq,job_id
         FROM routing.ready_entries WHERE queue='spent' AND ready_slot=0;",
    )
    .execute(&pool)
    .await?;
    route(&pool, Routes::Runs).await?;
    specialize(&pool).await?;
    let mut worker = pool.acquire().await?;
    for expected in [(0, 1), (1, 2), (0, 3)] {
        assert_eq!(claim(&mut worker, "aba").await?, [expected]);
    }
    assert!(claim(&mut worker, "spent").await?.is_empty());
    assert_eq!(claim(&mut worker, "spent").await?, [(1, 2)]);

    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "experimental claim routing"]
async fn compact_gap_at_rotation(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    route(&pool, Routes::Runs).await?;
    specialize(&pool).await?;
    store.enqueue_batch(&pool, "current", 2, 1).await?;
    let old = store
        .claim_runtime_batch(&pool, "current", 8, std::time::Duration::ZERO)
        .await?;
    assert_eq!(store.complete_runtime_batch(&pool, &old).await?.len(), 1);
    store.rotate(&pool).await?;
    leave_gap(&pool, "current").await?;

    // An open run with only an aborted reservation beyond its last row
    // still consults its old segment child until the next run is visible.
    expect_blocked(
        &pool,
        "LOCK TABLE routing.ready_segments_0 IN ACCESS EXCLUSIVE MODE",
    )
    .await?;
    store.enqueue_batch(&pool, "current", 2, 1).await?;
    let mut seal = pool.begin().await?;
    sqlx::query(SEAL).execute(&mut *seal).await?;
    let mut tx = pool.begin().await?;
    set_mode(&mut tx, "force_generic_plan").await?;
    assert_eq!(claim(&mut tx, "current").await?, [(1, 3)]);
    tx.commit().await?;
    seal.rollback().await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "experimental claim routing"]
async fn compact_timestamp_and_reuse(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    route(&pool, Routes::Runs).await?;
    specialize(&pool).await?;
    for _ in 0..2 {
        store.enqueue_batch(&pool, "aging", 2, 1).await?;
    }
    store.enqueue_batch(&pool, "aging", 3, 1).await?;
    sqlx::raw_sql(
        "UPDATE routing.ready_segments
         SET first_run_at = now() - CASE WHEN priority=3 THEN interval '30 minutes'
                                          WHEN first_lane_seq=1 THEN interval '1 hour'
                                          ELSE interval '1 minute' END;
         UPDATE routing.ready_entries r SET run_at=s.first_run_at FROM routing.ready_segments s
         WHERE r.priority=s.priority AND r.lane_seq=s.first_lane_seq;",
    )
    .execute(&pool)
    .await?;
    for expected in [2_i16, 3, 2] {
        let batch = store
            .claim_runtime_batch_with_aging(
                &pool,
                "aging",
                1,
                std::time::Duration::ZERO,
                std::time::Duration::from_secs(60),
            )
            .await?;
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].claim.priority, expected);
        assert_eq!(store.complete_runtime_batch(&pool, &batch).await?.len(), 1);
    }
    // Exercise the directory lifecycle in isolation, including abort.
    let mut tx = pool.begin().await?;
    sqlx::query("TRUNCATE routing.ready_segments_0")
        .execute(&mut *tx)
        .await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM routing.routes")
            .fetch_one(&mut *tx)
            .await?,
        0
    );
    tx.rollback().await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM routing.routes")
            .fetch_one(&pool)
            .await?,
        2
    );
    sqlx::raw_sql(
        "TRUNCATE routing.ready_segments_0;
         INSERT INTO routing.ready_segments
           (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
         VALUES (0,16,'aging',2,3,4,now())",
    )
    .execute(&pool)
    .await?;
    for expected in [1_i64, 1, 0] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT routing.sweep_runs(0,1)")
                .fetch_one(&pool)
                .await?,
            expected
        );
        let live: Vec<i64> = sqlx::query_scalar("SELECT ready_generation FROM routing.routes")
            .fetch_all(&pool)
            .await?;
        assert_eq!(live, [16]);
    }
    Ok(())
}

// Exercise the two extremes across statements, independent of backfill.
#[sqlx::test(migrations = false)]
#[ignore = "experimental claim routing"]
async fn compact_fragmentation(pool: PgPool) -> TestResult {
    install(&pool).await?;
    route(&pool, Routes::Runs).await?;
    for (queue, slots, expected) in [("steady", 1, 1_i64), ("alternating", 2, 1000)] {
        let mut tx = pool.begin().await?;
        let before = std::time::Instant::now();
        for pos in 1..=1000_i64 {
            sqlx::query(
                "INSERT INTO routing.ready_segments
                 (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
                 VALUES ($1,$1::integer::bigint,$2,2,$3,$3+1,clock_timestamp())"
            )
            .bind((pos as i32 - 1) % slots)
            .bind(queue)
            .bind(pos)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        let elapsed = before.elapsed();
        let runs: i64 = sqlx::query_scalar("SELECT count(*) FROM routing.routes WHERE queue=$1")
            .bind(queue)
            .fetch_one(&pool)
            .await?;
        assert_eq!(runs, expected);
        eprintln!("{queue} 1000 inserts, directory rows={runs}, {elapsed:?}");
    }
    Ok(())
}
