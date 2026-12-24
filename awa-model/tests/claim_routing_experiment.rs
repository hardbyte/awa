//! Receipt claim lock probes. Only the full mirror control uses test-only DDL.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use awa_model::{audited_sql, migrations, QueueStorage, QueueStorageConfig};
use sqlx::{Connection, PgConnection, PgPool};

#[path = "claim_routing_experiment/soak.rs"]
mod soak;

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
    Compact,
}

async fn enable_routes(pool: &PgPool) -> TestResult {
    sqlx::query("SELECT awa.configure_claim_routes('routing', true)")
        .execute(pool)
        .await?;
    refresh_routes(pool).await?;
    Ok(())
}

async fn refresh_routes(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT routing.sync_route_guards()")
        .execute(pool)
        .await?;
    sqlx::query("SELECT routing.summarize_routes()")
        .execute(pool)
        .await?;
    Ok(())
}

async fn route(pool: &PgPool, layout: Routes) -> TestResult {
    if layout == Routes::Compact {
        return enable_routes(pool).await;
    }
    let mut sql = include_str!("fixtures/claim_routes.sql").to_owned();
    for slot in 0..SLOTS {
        sql.push_str(&format!(
            "CREATE TRIGGER retire_routes AFTER TRUNCATE ON routing.ready_segments_{slot}
             FOR EACH STATEMENT EXECUTE FUNCTION routing.retire_routes('{slot}');\n"
        ));
    }
    for (name, probes) in std::iter::once(("claim_ready_runtime".to_string(), 9))
        .chain((0..SLOTS).map(|slot| (format!("claim_ready_slot_{slot}"), 1)))
    {
        let body = definition(pool, &name).await?;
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
        ("SELECT\n                ready.job_id,", "IF NOT FOUND THEN"),
        (
            "SELECT EXISTS (\n                SELECT 1 FROM routing.ready_tombstones AS tomb",
            "IF COALESCE(v_head_attempt_spent, FALSE) THEN",
        ),
        ("WITH selected AS", "IF v_spent_next_seq IS NOT NULL THEN"),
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
async fn sealed_slot(pool: PgPool) -> TestResult {
    check_sealed_slot(pool, Routes::Mirror).await
}

#[sqlx::test(migrations = false)]
async fn compact_sealed_slot(pool: PgPool) -> TestResult {
    check_sealed_slot(pool, Routes::Compact).await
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
    if layout == Routes::Mirror {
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
    }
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
async fn late_commit(pool: PgPool) -> TestResult {
    check_late_commit(pool, Routes::Mirror).await
}

#[sqlx::test(migrations = false)]
async fn compact_late_commit(pool: PgPool) -> TestResult {
    check_late_commit(pool, Routes::Compact).await
}

async fn check_late_commit(pool: PgPool, layout: Routes) -> TestResult {
    let store = install(&pool).await?;
    route(&pool, layout).await?;
    if layout == Routes::Mirror {
        specialize(&pool).await?;
    }
    store.enqueue_batch(&pool, "anchor", 2, 1).await?;
    sqlx::query("SELECT routing.provision_lane('late',2::smallint,0::smallint)")
        .execute(&pool)
        .await?;
    let mut producer = pool.begin().await?;
    insert_late(&mut producer, 0, 0).await?;
    store.rotate(&pool).await?;
    if layout == Routes::Compact {
        assert!(
            !refresh_and_check_coverage(&pool, 0).await?,
            "a child writer still holds RowExclusiveLock"
        );
    }
    let mut worker = pool.acquire().await?;
    assert!(claim(&mut worker, "late").await?.is_empty());
    let cursor: i64 = sqlx::query_scalar(
        "SELECT routing.sequence_next_value(seq_name) FROM routing.queue_claim_heads WHERE queue='late'"
    ).fetch_one(&mut *worker).await?;
    assert_eq!(cursor, 1);
    producer.commit().await?;
    if layout == Routes::Compact {
        assert!(
            !sqlx::query_scalar::<_, bool>("SELECT covered FROM routing.route_slots WHERE slot=0")
                .fetch_one(&pool)
                .await?
        );
    }
    store.enqueue_batch(&pool, "late", 2, 2).await?;
    // No post-commit advance. The second claim must re-target after
    // reading committed attempt evidence from slot zero.
    assert_eq!(claim(&mut worker, "late").await?, [(0, 1)]);
    if layout == Routes::Compact {
        assert!(refresh_and_check_coverage(&pool, 0).await?);
    }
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
    check_segment_cost(pool, Routes::Compact).await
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
                Routes::Compact => ("routing.route_ends", 0),
            };
            let (rows, size): (i64, i64) = sqlx::query_as(audited_sql(format!(
                "SELECT count(*),pg_total_relation_size($1::text::regclass) FROM {relation}"
            )))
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
        if variant == "routes" && layout == Routes::Mirror {
            let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM routing.routes")
                .fetch_one(&mut *connection)
                .await?;
            assert_eq!(remaining, 0);
        }
    }
    Ok(())
}

#[sqlx::test(migrations = false)]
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
    check_claim_cost(pool, Routes::Compact).await
}

async fn check_claim_cost(pool: PgPool, layout: Routes) -> TestResult {
    let store = install(&pool).await?;
    store.enqueue_batch(&pool, "bench", 2, 8).await?;
    let expected: Vec<_> = (1..=8).map(|pos| (0, pos)).collect();
    for variant in ["stock", "specialized"] {
        if variant == "specialized" {
            route(&pool, layout).await?;
            if layout == Routes::Mirror {
                specialize(&pool).await?;
            }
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
    enable_routes(&pool).await?;
    let mut worker = pool.acquire().await?;
    for expected in [(0, 1), (1, 2), (0, 3)] {
        assert_eq!(claim(&mut worker, "aba").await?, [expected]);
    }
    assert!(claim(&mut worker, "spent").await?.is_empty());
    assert_eq!(claim(&mut worker, "spent").await?, [(1, 2)]);

    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_gap_at_rotation(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "current", 2, 1).await?;
    let old = store
        .claim_runtime_batch(&pool, "current", 8, std::time::Duration::ZERO)
        .await?;
    assert_eq!(store.complete_runtime_batch(&pool, &old).await?.len(), 1);
    rotate_without_sealing(&pool, &store).await?;
    leave_gap(&pool, "current").await?;

    let mut stale = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *stale)
        .await?;
    let error = sqlx::query("SELECT routing.summarize_routes()")
        .execute(&mut *stale)
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().message(),
        "routing maintenance requires READ COMMITTED"
    );
    stale.rollback().await?;

    sqlx::query("SELECT routing.sync_route_guards()")
        .execute(&pool)
        .await?;
    let mut aborted = pool.begin().await?;
    sqlx::query("SELECT routing.summarize_routes()")
        .execute(&mut *aborted)
        .await?;
    aborted.rollback().await?;
    let mut before_seal = pool.begin().await?;
    sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SELECT pg_current_snapshot()")
        .execute(&mut *before_seal)
        .await?;
    set_mode(&mut before_seal, "force_generic_plan").await?;
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT NOT covered FROM routing.route_slots WHERE slot=0")
            .fetch_one(&mut *before_seal)
            .await?
    );
    assert!(refresh_and_check_coverage(&pool, 0).await?);
    assert!(refresh_and_check_coverage(&pool, 0).await?);
    let mut seal = pool.begin().await?;
    sqlx::query(SEAL).execute(&mut *seal).await?;
    assert!(claim(&mut before_seal, "current").await?.is_empty());
    before_seal.rollback().await?;
    for mode in MODES {
        let mut worker = PgConnection::connect_with(&pool.connect_options()).await?;
        for _ in 0..2 {
            let mut tx = worker.begin().await?;
            set_mode(&mut tx, mode).await?;
            assert!(claim(&mut tx, "current").await?.is_empty());
            tx.rollback().await?;
        }
    }
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        store.enqueue_batch(&pool, "current", 2, 1),
    )
    .await??;
    let mut tx = pool.begin().await?;
    set_mode(&mut tx, "force_generic_plan").await?;
    assert_eq!(claim(&mut tx, "current").await?, [(1, 3)]);
    tx.commit().await?;
    seal.rollback().await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_timestamp_and_reuse(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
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
    enable_routes(&pool).await?;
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
    store.rotate(&pool).await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM routing.route_ends")
            .fetch_one(&pool)
            .await?,
        2
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_fragmentation(pool: PgPool) -> TestResult {
    install(&pool).await?;
    sqlx::query(
        "INSERT INTO routing.ready_segments
         (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
         SELECT 1+(pos-1) % slots, 1+(pos-1) % slots, 'fragment_' || slots, 2, pos, pos+1, now()
         FROM generate_series(1,1000) pos CROSS JOIN generate_series(1,2) slots",
    )
    .execute(&pool)
    .await?;
    enable_routes(&pool).await?;
    let summaries: Vec<(String, i64)> = sqlx::query_as(
        "SELECT queue,count(*) FROM routing.route_ends GROUP BY queue ORDER BY queue",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        summaries,
        [("fragment_1".into(), 1), ("fragment_2".into(), 2)]
    );
    Ok(())
}

async fn rotate_without_sealing(pool: &PgPool, store: &QueueStorage) -> TestResult {
    let mut writer = pool.begin().await?;
    sqlx::query("LOCK TABLE routing.ready_segments_0 IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await?;
    store.rotate(pool).await?;
    writer.rollback().await?;
    Ok(())
}

async fn refresh_and_check_coverage(pool: &PgPool, generation: i64) -> Result<bool, sqlx::Error> {
    refresh_routes(pool).await?;
    sqlx::query_scalar("SELECT covered FROM routing.route_slots WHERE slot=$1")
        .bind((generation % SLOTS as i64) as i32)
        .fetch_one(pool)
        .await
}

async fn insert_late(producer: &mut PgConnection, slot: i32, generation: i64) -> TestResult {
    sqlx::query(
        "WITH reserved AS (
             SELECT routing.reserve_enqueue_seq('late',2::smallint,0::smallint,1) AS pos
         ), inserted AS (
             INSERT INTO routing.ready_entries
                 (ready_slot,ready_generation,queue,priority,lane_seq,job_id,kind)
             SELECT $1,$2,'late',2,pos,nextval('routing.job_id_seq'),'bench_job' FROM reserved
             RETURNING *
         )
         INSERT INTO routing.ready_segments
             (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
         SELECT ready_slot,ready_generation,queue,priority,lane_seq,lane_seq+1,run_at FROM inserted"
    )
    .bind(slot)
    .bind(generation)
    .execute(producer)
    .await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_stale_target_after_seal(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    let mut writer = pool.begin().await?;
    let (slot, generation): (i32, i64) =
        sqlx::query_as("SELECT slot,generation FROM routing.ring_cursor('queue')")
            .fetch_one(&mut *writer)
            .await?;
    store.rotate(&pool).await?;
    assert!(refresh_and_check_coverage(&pool, generation).await?);
    insert_late(&mut writer, slot, generation).await?;
    writer.commit().await?;
    let ends: Vec<i64> = sqlx::query_scalar(
        "SELECT next_lane_seq FROM routing.route_ends WHERE queue='late' ORDER BY 1",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(ends, [2, 3]);
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    let mut worker = pool.acquire().await?;
    assert_eq!(claim(&mut worker, "late").await?, [(0, 1), (0, 2)]);
    assert_eq!(claim(&mut worker, "late").await?, [(1, 3)]);
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_unsealed_gap(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    let mut worker = pool.acquire().await?;
    assert_eq!(claim(&mut worker, "late").await?, [(0, 1)]);
    leave_gap(&pool, "late").await?;
    rotate_without_sealing(&pool, &store).await?;
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    insert_late(&mut worker, 0, 0).await?;
    // Recovery moves to position 2. The later A segment at 4 must not
    // satisfy the probe for A's first run ahead of position 3 in B.
    assert_eq!(claim(&mut worker, "late").await?, [(1, 3)]);
    assert_eq!(claim(&mut worker, "late").await?, [(0, 4)]);
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_writer_during_seal(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    rotate_without_sealing(&pool, &store).await?;

    sqlx::query("SELECT routing.sync_route_guards()")
        .execute(&pool)
        .await?;
    let mut maintenance = pool.begin().await?;
    sqlx::query("SELECT routing.summarize_routes()")
        .execute(&mut *maintenance)
        .await?;

    // Both writers commit after the scan but before the summary transaction commits.
    let mut writer = pool.begin().await?;
    set_mode(&mut writer, "force_generic_plan").await?;
    insert_late(&mut writer, 0, 0).await?;
    writer.commit().await?;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        store.enqueue_batch(&pool, "late", 2, 1),
    )
    .await??;
    maintenance.commit().await?;
    let mut worker = pool.acquire().await?;
    for sequence in [1, 2] {
        let row: Vec<(i32, i64)> = sqlx::query_as(
            "SELECT ready_slot,lane_seq FROM routing.claim_ready_runtime('late',1,0,0)",
        )
        .fetch_all(&mut *worker)
        .await?;
        assert_eq!(row, [(0, sequence)]);
    }
    assert_eq!(claim(&mut worker, "late").await?, [(1, 3)]);
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_producer_snapshot_before_reuse(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    let rows = store
        .claim_runtime_batch(&pool, "late", 8, std::time::Duration::ZERO)
        .await?;
    assert_eq!(store.complete_runtime_batch(&pool, &rows).await?.len(), 1);

    let mut writer = pool.begin().await?;
    sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SELECT pg_current_snapshot()")
        .execute(&mut *writer)
        .await?;
    for generation in 1..=SLOTS as i64 {
        if generation == SLOTS as i64 {
            assert!(matches!(
                store.prune_oldest(&pool, std::time::Duration::ZERO).await?,
                awa_model::PruneOutcome::Pruned { slot: 0, .. }
            ));
        }
        assert!(
            matches!(store.rotate(&pool).await?, awa_model::RotateOutcome::Rotated { generation: actual, .. } if actual == generation)
        );
        assert!(refresh_and_check_coverage(&pool, generation - 1).await?);
        if generation < SLOTS as i64 {
            store.enqueue_batch(&pool, "anchor", 2, 1).await?;
        }
    }
    let (slot, generation): (i32, i64) =
        sqlx::query_as("SELECT slot,generation FROM routing.enqueue_ring_cursor()")
            .fetch_one(&mut *writer)
            .await?;
    assert_eq!((slot, generation), (0, SLOTS as i64));
    insert_late(&mut writer, slot, generation).await?;
    writer.commit().await?;
    let mut worker = pool.acquire().await?;
    assert_eq!(claim(&mut worker, "late").await?, [(0, 2)]);
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_lock_conflict_preserves_live_predecessor(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "current", 2, 1).await?;
    let rows = store
        .claim_runtime_batch(&pool, "current", 8, std::time::Duration::ZERO)
        .await?;
    assert_eq!(store.complete_runtime_batch(&pool, &rows).await?.len(), 1);
    leave_gap(&pool, "current").await?;
    store.enqueue_batch(&pool, "current", 2, 1).await?;
    rotate_without_sealing(&pool, &store).await?;
    store.enqueue_batch(&pool, "current", 2, 1).await?;
    let mut holder = pool.begin().await?;
    sqlx::query(SEAL).execute(&mut *holder).await?;
    let mut worker = pool.begin().await?;
    set_mode(&mut worker, "force_generic_plan").await?;
    assert!(claim(&mut worker, "current").await?.is_empty());
    worker.commit().await?;
    holder.rollback().await?;
    let mut worker = pool.acquire().await?;
    assert_eq!(claim(&mut worker, "current").await?, [(0, 3)]);
    assert_eq!(claim(&mut worker, "current").await?, [(1, 4)]);
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_bounded_maintenance(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    sqlx::query(
        "INSERT INTO routing.ready_segments
         (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
         SELECT 0,0,'lane_' || lane,2,pos,pos+1,now()
         FROM generate_series(1,1025) lane CROSS JOIN generate_series(1,17,2) pos
         ORDER BY pos DESC, lane DESC",
    )
    .execute(&pool)
    .await?;
    rotate_without_sealing(&pool, &store).await?;
    assert!(refresh_and_check_coverage(&pool, 0).await?);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM routing.route_ends WHERE next_lane_seq = 18"
        )
        .fetch_one(&pool)
        .await?,
        1025
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_move_during_claim(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    for _ in 0..4 {
        store.enqueue_batch(&pool, "moving", 2, 1).await?;
    }
    store.rotate(&pool).await?;
    let mut mover = pool.begin().await?;
    let mover_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *mover)
        .await?;
    // Pin the first statement's snapshot before moving the prefix, as
    // in claim_target_bound_test. The lane has no prior claim evidence.
    sqlx::raw_sql(
        "SELECT pg_advisory_xact_lock(hashtextextended(format('%I.%I','routing',seq_name),0))
         FROM routing.queue_enqueue_heads WHERE queue = 'moving';
         SELECT FROM routing.queue_claim_heads WHERE queue = 'moving' FOR UPDATE;
         DO $$ DECLARE seq text; BEGIN
           SELECT seq_name INTO STRICT seq FROM routing.queue_claim_heads WHERE queue='moving';
           EXECUTE format('ALTER SEQUENCE routing.%I OWNER TO CURRENT_USER',seq);
         END $$;",
    )
    .execute(&mut *mover)
    .await?;
    let mut worker = pool.acquire().await?;
    let worker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *worker)
        .await?;
    let first = tokio::spawn(async move { claim(&mut worker, "moving").await });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !sqlx::query_scalar::<_, bool>("SELECT $1 = ANY(pg_blocking_pids($2))")
            .bind(mover_pid)
            .bind(worker_pid)
            .fetch_one(&pool)
            .await?
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        Ok::<_, sqlx::Error>(())
    })
    .await??;
    sqlx::raw_sql(
        "UPDATE routing.ready_entries SET ready_slot=1, ready_generation=1
         WHERE queue='moving' AND lane_seq IN (1,3);
         UPDATE routing.ready_segments SET ready_slot=1, ready_generation=1
         WHERE queue='moving' AND first_lane_seq IN (1,3);
         ",
    )
    .execute(&mut *mover)
    .await?;
    mover.commit().await?;
    assert_eq!(first.await??, [(1, 1)]);
    store.enqueue_batch(&pool, "moving", 2, 1).await?;
    let mut worker = pool.acquire().await?;
    for expected in [(0, 2), (1, 3), (0, 4), (1, 5)] {
        assert_eq!(claim(&mut worker, "moving").await?, [expected]);
    }
    assert!(claim(&mut worker, "moving").await?.is_empty());
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "requires access to pg_backend_memory_contexts"]
async fn compact_plan_memory(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    for slot in 0..SLOTS {
        if slot > 0 {
            assert!(matches!(
                store.rotate(&pool).await?,
                awa_model::RotateOutcome::Rotated { .. }
            ));
        }
        store
            .enqueue_batch(&pool, &format!("slot{slot}"), 2, 8)
            .await?;
    }
    for compact in [false, true] {
        if compact {
            enable_routes(&pool).await?;
        }
        let mut worker = PgConnection::connect_with(&pool.connect_options()).await?;
        for pass in 0..=12 {
            if pass > 0 {
                for slot in 0..SLOTS {
                    let mut tx = worker.begin().await?;
                    let rows = claim(&mut tx, &format!("slot{slot}")).await?;
                    assert_eq!(rows.len(), 8);
                    assert!(rows.iter().all(|(target, _)| *target == slot as i32));
                    tx.rollback().await?;
                }
            }
            let (used, plans): (i64, i64) = sqlx::query_as(
                "SELECT sum(used_bytes)::bigint,
                 coalesce(sum(used_bytes) FILTER (WHERE name LIKE 'CachedPlan%'),0)::bigint
                 FROM pg_backend_memory_contexts",
            )
            .fetch_one(&mut worker)
            .await?;
            eprintln!("compact={compact} pass={pass} used={used} cached_plans={plans}");
        }
    }
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_mixed_statement_keeps_disjoint_runs(pool: PgPool) -> TestResult {
    install(&pool).await?;
    enable_routes(&pool).await?;
    sqlx::query(
        "INSERT INTO routing.ready_segments
         (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
         VALUES (0,0,'a',2,7,8,now()), (0,0,'b',2,1,2,now()),
                (1,1,'a',2,5,6,now()), (0,0,'a',2,1,2,now()), (0,0,'a',2,3,4,now())",
    )
    .execute(&pool)
    .await?;
    for (pos, stop) in [(1_i64, 5_i64), (3, 5), (5, 7)] {
        let target = if pos == 5 { 1 } else { 0 };
        let bound: i64 = sqlx::query_scalar(
            "SELECT start_pos FROM routing.next_run('a',2::smallint,0::smallint,$1,$2,$2::int::bigint,8)"
        ).bind(pos).bind(target).fetch_one(&pool).await?;
        assert_eq!(bound, stop);
    }
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_rollout(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    store.enqueue_batch(&pool, "rolling", 2, 1).await?;
    sqlx::query(
        "INSERT INTO awa.runtime_instances
        (instance_id,pid,version,started_at,snapshot_interval_ms,healthy,postgres_connected,
         poll_loop_alive,heartbeat_alive,maintenance_alive,shutting_down,leader)
        VALUES (gen_random_uuid(),1,'0.6.20',now(),10000,true,true,true,true,true,false,false)",
    )
    .execute(&pool)
    .await?;
    for version in [
        None,
        Some("unknown"),
        Some("0.6.20"),
        Some("0.6.1000"),
        Some("00.7.0"),
        Some("0.07.0"),
        Some("0.7.00"),
        Some("18446744073709551616.0.0"),
        Some("0.7.18446744073709551616"),
        Some("0.7.0-alpha.2"),
    ] {
        sqlx::query("UPDATE awa.runtime_instances SET binary_version=$1")
            .bind(version)
            .execute(&pool)
            .await?;
        let error = sqlx::query("SELECT awa.configure_claim_routes('routing',true)")
            .execute(&pool)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("lacks compact routing capability"),
            "{error}"
        );
        assert!(
            sqlx::query_scalar::<_, bool>("SELECT to_regclass('routing.route_ends') IS NULL")
                .fetch_one(&pool)
                .await?
        );
    }
    sqlx::query("UPDATE awa.runtime_instances SET binary_version='0.7.0'")
        .execute(&pool)
        .await?;
    let mut writer = pool.begin().await?;
    sqlx::query("LOCK TABLE routing.ready_segments IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await?;
    let mut activation = pool.begin().await?;
    set_mode(&mut activation, "auto").await?;
    sqlx::query("SELECT awa.configure_claim_routes('routing', true)")
        .execute(&mut *activation)
        .await?;
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM pg_locks l JOIN pg_class c ON c.oid=l.relation
         WHERE l.pid=pg_backend_pid() AND c.relname LIKE 'ready_segments%'
           AND l.mode <> 'AccessShareLock')"
        )
        .fetch_one(&mut *activation)
        .await?
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        store.enqueue_batch(&pool, "during", 2, 1),
    )
    .await??;
    activation.commit().await?;
    writer.commit().await?;
    let mut worker = pool.acquire().await?;
    assert_eq!(claim(&mut worker, "during").await?, [(0, 1)]);
    refresh_routes(&pool).await?;
    let violations: Vec<String> = sqlx::query_scalar(
        "SELECT object FROM awa.queue_storage_schema_trust_violations('routing')",
    )
    .fetch_all(&pool)
    .await?;
    assert!(violations.is_empty(), "{violations:?}");
    let mut altered = pool.begin().await?;
    sqlx::raw_sql(
        "DROP TRIGGER record_late_segment ON routing.ready_segments_1;
         CREATE TRIGGER record_late_segment AFTER INSERT ON routing.ready_segments_1
         FOR EACH ROW EXECUTE FUNCTION routing.record_late_segment();",
    )
    .execute(&mut *altered)
    .await?;
    let trusted: bool = sqlx::query_scalar("SELECT awa.queue_storage_schema_is_trusted('routing')")
        .fetch_one(&mut *altered)
        .await?;
    assert!(!trusted, "unexpected publication trigger");
    altered.rollback().await?;
    store.prepare_schema(&pool).await?;
    assert!(definition(&pool, "claim_ready_runtime")
        .await?
        .contains("routing.next_run"));
    assert_eq!(claim(&mut worker, "rolling").await?, [(0, 1)]);
    sqlx::query("SELECT awa.configure_claim_routes('routing', false)")
        .execute(&pool)
        .await?;
    assert!(!definition(&pool, "claim_ready_runtime")
        .await?
        .contains("routing.next_run"));
    store.enqueue_batch(&pool, "rolling", 2, 1).await?;
    assert_eq!(claim(&mut worker, "rolling").await?, [(0, 2)]);

    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "rolling", 2, 1).await?;
    assert_eq!(claim(&mut worker, "rolling").await?, [(0, 3)]);
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_default_and_legacy(pool: PgPool) -> TestResult {
    migrations::run(&pool).await?;
    let store = QueueStorage::new(QueueStorageConfig::default())?;
    store.enqueue_batch(&pool, "default_route", 2, 1).await?;
    sqlx::query("SELECT awa.configure_claim_routes('awa',true)")
        .execute(&pool)
        .await?;
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT awa.queue_storage_schema_is_trusted('awa')")
            .fetch_one(&pool)
            .await?
    );
    let batch = store
        .claim_runtime_batch(&pool, "default_route", 8, std::time::Duration::ZERO)
        .await?;
    assert_eq!(batch.len(), 1);
    assert_eq!(store.complete_runtime_batch(&pool, &batch).await?.len(), 1);
    let legacy = QueueStorage::new(QueueStorageConfig {
        schema: "old_leases".into(),
        lease_claim_receipts: false,
        ..Default::default()
    })?;
    legacy.install(&pool).await?;
    let error = sqlx::query("SELECT awa.configure_claim_routes('old_leases',true)")
        .execute(&pool)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("requires receipt mode"),
        "{error}"
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_prune_recovers_partial_seal(pool: PgPool) -> TestResult {
    use awa_model::PruneOutcome;
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "recovery", 2, 1).await?;
    let rows = store
        .claim_runtime_batch(&pool, "recovery", 8, std::time::Duration::ZERO)
        .await?;
    assert_eq!(store.complete_runtime_batch(&pool, &rows).await?.len(), 1);
    let mut writer = pool.begin().await?;
    sqlx::query("LOCK TABLE routing.ready_segments_0 IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await?;
    store.rotate(&pool).await?;
    for _ in 2..SLOTS {
        store.enqueue_batch(&pool, "other", 2, 1).await?;
        store.rotate(&pool).await?;
    }
    writer.rollback().await?;
    assert!(matches!(
        store.prune_oldest(&pool, std::time::Duration::ZERO).await?,
        PruneOutcome::Blocked { slot: 0 }
    ));
    assert!(matches!(
        store.prune_oldest(&pool, std::time::Duration::ZERO).await?,
        PruneOutcome::Pruned { slot: 0, .. }
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT next_lane_seq FROM routing.route_ends WHERE queue='recovery'"
        )
        .fetch_one(&pool)
        .await?,
        2
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "isolated cluster required for producer timings"]
async fn compact_producer_cost(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    for compact in [false, true] {
        if compact {
            enable_routes(&pool).await?;
        }
        for size in [1_i64, 8, 64] {
            let mut timings = Vec::new();
            let queue = format!("writer_{compact}_{size}");
            for index in 0..550 {
                let start = std::time::Instant::now();
                assert_eq!(store.enqueue_batch(&pool, &queue, 2, size).await?, size);
                if index >= 50 {
                    timings.push(start.elapsed());
                }
            }
            timings.sort_unstable();
            eprintln!(
                "compact={compact} batch={size} enqueue n=500 p50={:?} p95={:?} p99={:?}",
                timings[249], timings[474], timings[494]
            );
            if compact {
                assert_eq!(
                    sqlx::query_scalar::<_, i64>(
                        "SELECT count(*) FROM routing.route_ends WHERE queue=$1"
                    )
                    .bind(queue)
                    .fetch_one(&pool)
                    .await?,
                    0
                );
            }
        }
    }
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_active_producer_never_opens_directory(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    for generation in 0..3 {
        let mut holder = pool.begin().await?;
        sqlx::query("LOCK TABLE routing.route_slots, routing.route_ends IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *holder)
            .await?;
        let inserted = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            store.enqueue_batch(&pool, "online", 2, 8),
        )
        .await??;
        assert_eq!(inserted, 8);
        holder.rollback().await?;
        assert!(matches!(store.rotate(&pool).await?,
            awa_model::RotateOutcome::Rotated { generation: actual, .. } if actual == generation + 1));
    }
    let mut worker = pool.acquire().await?;
    for slot in 0..3 {
        let first = i64::from(slot) * 8 + 1;
        let expected: Vec<_> = (first..first + 8).map(|pos| (slot, pos)).collect();
        assert_eq!(claim(&mut worker, "online").await?, expected);
    }
    drop(worker);
    store.reset(&pool).await?;
    store.enqueue_batch(&pool, "after_reset", 2, 1).await?;
    let mut worker = pool.acquire().await?;
    assert_eq!(claim(&mut worker, "after_reset").await?, [(0, 1)]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM routing.route_ends")
            .fetch_one(&mut *worker)
            .await?,
        0
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_busy_summary_retries_on_filling_tick(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    let mut summary = pool.begin().await?;
    sqlx::query("UPDATE routing.route_slots SET covered=false WHERE slot=1")
        .execute(&mut *summary)
        .await?;
    sqlx::query("SELECT routing.summarize_routes()")
        .execute(&mut *summary)
        .await?;
    assert!(matches!(
        store.rotate(&pool).await?,
        awa_model::RotateOutcome::Rotated { slot: 1, .. }
    ));
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    summary.commit().await?;
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT guarded AND covered FROM routing.route_slots WHERE slot=1"
        )
        .fetch_one(&pool)
        .await?
    );
    let mut worker = pool.acquire().await?;
    assert_eq!(claim(&mut worker, "late").await?, [(0, 1)]);
    assert_eq!(claim(&mut worker, "late").await?, [(1, 2)]);
    assert!(matches!(
        store
            .rotate_with_cadence(&pool, awa_model::RingRotationCadence::DEFAULT)
            .await?,
        awa_model::RotateOutcome::SkippedFilling { slot: 1, .. }
    ));
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT NOT guarded AND NOT covered FROM routing.route_slots WHERE slot=1"
        )
        .fetch_one(&pool)
        .await?
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_busy_reopen_preserves_late_writes(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    let mut writer = pool.begin().await?;
    sqlx::query("LOCK TABLE routing.ready_segments_1 IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await?;
    assert!(matches!(
        store.rotate(&pool).await?,
        awa_model::RotateOutcome::Rotated { slot: 1, .. }
    ));
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT guarded FROM routing.route_slots WHERE slot=1")
            .fetch_one(&pool)
            .await?
    );
    let mut worker = pool.acquire().await?;
    assert_eq!(claim(&mut worker, "late").await?, [(0, 1)]);
    assert_eq!(claim(&mut worker, "late").await?, [(1, 2)]);
    writer.rollback().await?;
    assert!(matches!(
        store
            .rotate_with_cadence(&pool, awa_model::RingRotationCadence::DEFAULT)
            .await?,
        awa_model::RotateOutcome::SkippedFilling { slot: 1, .. }
    ));
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT NOT guarded AND NOT covered FROM routing.route_slots WHERE slot=1"
        )
        .fetch_one(&pool)
        .await?
    );
    store.enqueue_batch(&pool, "late", 2, 1).await?;
    assert_eq!(claim(&mut worker, "late").await?, [(1, 3)]);
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_snapshot_predating_activation(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    store.enqueue_batch(&pool, "predates", 2, 1).await?;
    store.rotate(&pool).await?;
    store.enqueue_batch(&pool, "predates", 2, 1).await?;
    let mut reader = pool.begin().await?;
    sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SELECT pg_current_snapshot()")
        .execute(&mut *reader)
        .await?;
    enable_routes(&pool).await?;
    assert_eq!(claim(&mut reader, "predates").await?, [(0, 1)]);
    assert_eq!(claim(&mut reader, "predates").await?, [(1, 2)]);
    reader.rollback().await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn compact_directory_rejects_slot_count_change(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    let mut inconsistent = pool.begin().await?;
    sqlx::query("INSERT INTO routing.queue_ring_slots(slot) VALUES(99)")
        .execute(&mut *inconsistent)
        .await?;
    let error = sqlx::query("SELECT awa.configure_claim_routes('routing',true)")
        .execute(&mut *inconsistent)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("queue slot count"), "{error}");
    inconsistent.rollback().await?;
    enable_routes(&pool).await?;
    store.enqueue_batch(&pool, "same_ring", 2, 1).await?;
    let changed = QueueStorage::new(QueueStorageConfig {
        schema: "routing".into(),
        queue_slot_count: SLOTS + 1,
        claim_slot_count: 2,
        lease_slot_count: 2,
        lease_claim_receipts: true,
        ..Default::default()
    })?;
    for enabled in [true, false] {
        if !enabled {
            sqlx::query("SELECT awa.configure_claim_routes('routing', false)")
                .execute(&pool)
                .await?;
        }
        for error in [
            changed.reset(&pool).await.unwrap_err(),
            changed.prepare_schema(&pool).await.unwrap_err(),
        ] {
            let message = error.to_string().replace('_', " ");
            assert!(message.contains("queue slot count"), "{error}");
        }
    }
    let mut worker = pool.acquire().await?;
    assert_eq!(claim(&mut worker, "same_ring").await?, [(0, 1)]);
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "single-statement insert cost on a dedicated cluster"]
async fn compact_single_segment_cost(pool: PgPool) -> TestResult {
    let store = install(&pool).await?;
    let mut connection = pool.acquire().await?;
    sqlx::query(
        "CREATE FUNCTION pg_temp.time_segments(slot integer) RETURNS double precision
         LANGUAGE plpgsql AS $$
         DECLARE started timestamptz := clock_timestamp();
         BEGIN
             FOR pos IN 1..10000 LOOP
                 INSERT INTO routing.ready_segments
                     (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
                 VALUES (slot,slot,'cost',2,pos,pos+1,now());
             END LOOP;
             RETURN extract(epoch FROM clock_timestamp() - started) * 100;
         END $$"
    ).execute(&mut *connection).await?;
    store.enqueue_batch(&pool, "anchor", 2, 1).await?;
    for (phase, slot) in [("stock", 0), ("active", 1), ("late", 0)] {
        if phase == "active" {
            enable_routes(&pool).await?;
            store.rotate(&pool).await?;
        }
        let mut samples = Vec::new();
        for _ in 0..7 {
            let mut tx = connection.begin().await?;
            let micros: f64 = sqlx::query_scalar("SELECT pg_temp.time_segments($1)")
                .bind(slot)
                .fetch_one(&mut *tx)
                .await?;
            if phase != "stock" {
                let markers: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM routing.route_ends WHERE queue='cost'",
                )
                .fetch_one(&mut *tx)
                .await?;
                assert_eq!(markers, if phase == "late" { 10000 } else { 0 });
            }
            samples.push(micros);
            tx.rollback().await?;
        }
        samples.sort_by(f64::total_cmp);
        eprintln!("phase={phase} single-segment median={} us", samples[3]);
    }
    Ok(())
}
