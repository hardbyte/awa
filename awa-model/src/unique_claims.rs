//! How long `awa.job_unique_claims` keeps a unique key.
//!
//! A claim belongs to a job: it lasts while the job is retained in a state
//! its `unique_states` names. Queue prune removes finished jobs, so it
//! removes their claims in the same transaction.
//!
//! A job inserted with [`InsertOpts::unique_for_period`] keeps its key until
//! the period ends, even when the job is pruned sooner. The end travels with
//! the job as [`UNIQUE_UNTIL_METADATA_KEY`]. When prune removes the job
//! first, the claim's `job_id` becomes minus that epoch second. Job ids are
//! positive, so every enqueue path, in any version, sees such a claim as held
//! by another job.
//!
//! [`release_stale_unique_claims`] deletes held claims whose period has ended
//! and claims whose job no longer exists. Versions before this module left
//! one of the latter behind for each pruned job whose mask named its final
//! state.
//!
//! [`InsertOpts::unique_for_period`]: crate::InsertOpts::unique_for_period

use crate::audited_sql;
use crate::error::{map_sqlx_error, AwaError};
use crate::isolation::BeginReadCommitted;
use sqlx::{PgPool, Postgres, Transaction};

/// Reserved metadata key: the epoch second until which the job's unique key
/// stays claimed after the job is pruned.
pub const UNIQUE_UNTIL_METADATA_KEY: &str = "awa:unique_until";

/// The relations that prove a queue-storage job exists.
///
/// A running or completed receipt-mode job is proved by its ready row, which
/// prune keeps for as long as the receipt.
const JOB_RELATIONS: [&str; 5] = [
    "ready_entries",
    "done_entries",
    "leases",
    "deferred_jobs",
    "dlq_entries",
];

/// `metadata["awa:unique_until"]` of `alias.payload` as a bigint, or NULL
/// when it is absent or not a number.
fn unique_until_sql(alias: &str) -> String {
    let value = format!("{alias}.payload -> 'metadata' -> '{UNIQUE_UNTIL_METADATA_KEY}'");
    format!(
        "CASE WHEN jsonb_typeof({value}) = 'number' \
         THEN GREATEST(LEAST(({value})::numeric, 253402300799), 0)::bigint END"
    )
}

/// The children of the queue-ring slot being pruned.
pub(crate) struct PrunedSlot<'a> {
    pub ready: &'a str,
    pub done: &'a str,
    pub receipt_batches: &'a str,
    pub receipt_tombstones: &'a str,
}

/// Release the claims of the finished jobs a queue prune is about to remove,
/// or hold them until their period ends. Failed jobs finalized within
/// `failed_retention_secs` are carried to the live slot and keep theirs; `0`
/// carries none. Returns how many claims were `(released, held)`.
///
/// Runs under the prune's write freeze and `lock_timeout`: a claim another
/// transaction has locked blocks the prune, which retries later, so prune
/// never waits for long behind a transaction that waits for its table locks.
pub(crate) async fn release_pruned_claims_tx(
    tx: &mut Transaction<'_, Postgres>,
    slot: PrunedSlot<'_>,
    failed_retention_secs: i64,
) -> Result<(i64, i64), AwaError> {
    let PrunedSlot {
        ready,
        done,
        receipt_batches,
        receipt_tombstones,
    } = slot;
    // Reading every finished job takes a while, and the slot's writers wait
    // meanwhile. Most slots hold no keyed job, which reading the bodies once
    // settles. The key claims' index settles it for a database without unique
    // jobs before that.
    let has_keyed_jobs: bool = sqlx::query_scalar(audited_sql(format!(
        r#"
        SELECT EXISTS (SELECT 1 FROM awa.job_unique_claims)
           AND (EXISTS (SELECT 1 FROM {ready} WHERE unique_key IS NOT NULL)
                OR EXISTS (SELECT 1 FROM {done} WHERE unique_key IS NOT NULL))
        "#
    )))
    .fetch_one(tx.as_mut())
    .await
    .map_err(map_sqlx_error)?;
    if !has_keyed_jobs {
        return Ok((0, 0));
    }
    let ready_until = unique_until_sql("ready");
    let done_until = unique_until_sql("done");
    // The slot is usually newer than any statistics, so the planner can take
    // `finished` for a few rows when it holds a hundred thousand, and rescan
    // the whole of it for every row it joins to: 18 s for 50,000 jobs. So
    // `keyed` finds the finished jobs that have a key by grouping, which costs
    // one pass whatever the estimates say. The key can be in the job's ready
    // row or its done row. `FOR UPDATE` keeps the planner from flattening the
    // lateral subquery, so each key costs one index probe.
    sqlx::query_as(audited_sql(format!(
        r#"
        WITH completed AS (
            SELECT item.job_id
            FROM {receipt_batches} AS batch
            CROSS JOIN LATERAL unnest(batch.job_ids, batch.run_leases)
                AS item(job_id, run_lease)
            WHERE NOT EXISTS (
                SELECT 1
                FROM {receipt_tombstones} AS tomb
                WHERE tomb.ready_generation = batch.ready_generation
                  AND tomb.job_id = item.job_id
                  AND tomb.run_lease = item.run_lease
            )
        ),
        finished AS (
            SELECT done.job_id, done.unique_key, {done_until} AS held_until
            FROM {done} AS done
            WHERE done.state <> 'failed'
               OR $1::bigint = 0
               OR done.finalized_at < now() - make_interval(secs => $1::bigint)
            UNION ALL
            SELECT completed.job_id, NULL::bytea, NULL::bigint
            FROM completed
        ),
        keyed AS (
            SELECT job_id,
                   (array_agg(unique_key) FILTER (WHERE unique_key IS NOT NULL))[1]
                       AS unique_key,
                   max(held_until) AS held_until
            FROM (
                SELECT job_id, unique_key, held_until, TRUE AS is_finished
                FROM finished
                UNION ALL
                SELECT ready.job_id, ready.unique_key, {ready_until}, FALSE
                FROM {ready} AS ready
                WHERE ready.unique_key IS NOT NULL
            ) AS evidence
            GROUP BY job_id
            HAVING bool_or(is_finished) AND bool_or(unique_key IS NOT NULL)
        ),
        ending AS MATERIALIZED (
            SELECT unique_key, job_id, held_until
            FROM keyed
            ORDER BY unique_key
        ),
        locked AS MATERIALIZED (
            SELECT claims.unique_key,
                   COALESCE(ending.held_until > extract(epoch FROM now()), FALSE) AS held,
                   ending.held_until
            FROM ending
            CROSS JOIN LATERAL (
                SELECT owned.unique_key
                FROM awa.job_unique_claims AS owned
                WHERE owned.unique_key = ending.unique_key
                  AND owned.job_id = ending.job_id
                FOR UPDATE
            ) AS claims
        ),
        held AS (
            UPDATE awa.job_unique_claims AS claims
            SET job_id = -locked.held_until
            FROM locked
            WHERE claims.unique_key = locked.unique_key
              AND locked.held
            RETURNING 1
        ),
        released AS (
            DELETE FROM awa.job_unique_claims AS claims
            USING locked
            WHERE claims.unique_key = locked.unique_key
              AND NOT locked.held
            RETURNING 1
        )
        SELECT (SELECT count(*) FROM released), (SELECT count(*) FROM held)
        "#
    )))
    .bind(failed_retention_secs)
    .fetch_one(tx.as_mut())
    .await
    .map_err(map_sqlx_error)
}

/// What one [`release_stale_unique_claims`] batch found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StaleUniqueClaims {
    /// Claims read.
    pub scanned: i64,
    /// Claims whose job no longer exists.
    pub orphaned: i64,
    /// Claims held for a period that has ended.
    pub expired: i64,
    /// Where the next batch starts, or `None` when this one reached the end.
    pub next: Option<Vec<u8>>,
}

/// Quote `name` as an SQL identifier.
fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Every relation in the database that can prove a job exists, as
/// `(qualified name, job id column)`.
///
/// Unique claims are shared by every queue-storage schema, so a schema left
/// out would make its live jobs look gone. One this session should not read,
/// because someone else owns its tables, is an error for that reason.
async fn job_relations_tx(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<Vec<(String, &'static str)>, AwaError> {
    let found: Vec<(String, String, bool)> = sqlx::query_as(
        r#"
        SELECT namespace.nspname::text, relation.relname::text,
               relation.relkind IN ('r', 'p')
               AND relation.relowner IN (
                   SELECT nspowner FROM pg_namespace WHERE nspname = 'awa'
                   UNION ALL
                   SELECT relowner FROM pg_class
                   WHERE oid = 'awa.job_unique_claims'::regclass
                   UNION ALL
                   SELECT oid FROM pg_roles WHERE rolname = current_user
               )
        FROM pg_class AS relation
        JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
        WHERE relation.relname = ANY($1)
          AND relation.relkind IN ('r', 'p', 'v', 'm', 'f')
          AND EXISTS (
              SELECT 1 FROM pg_class AS ring
              WHERE ring.relnamespace = namespace.oid
                AND ring.relname = 'queue_ring_state'
          )
        UNION ALL
        SELECT 'awa', relation.relname::text, TRUE
        FROM pg_class AS relation
        WHERE relation.relnamespace = 'awa'::regnamespace
          AND relation.relname IN ('jobs_hot', 'scheduled_jobs')
          AND relation.relkind IN ('r', 'p')
        ORDER BY 1, 2
        "#,
    )
    .bind(JOB_RELATIONS.as_slice())
    .fetch_all(tx.as_mut())
    .await
    .map_err(map_sqlx_error)?;
    found
        .into_iter()
        .map(|(schema, relation, trusted)| {
            let name = format!("{}.{}", quote_ident(&schema), quote_ident(&relation));
            if !trusted {
                return Err(AwaError::Validation(format!(
                    "cannot tell which unique claims are stale: {name} is not a table owned by \
                     the owner of the awa schema or the current role"
                )));
            }
            let column = match relation.as_str() {
                "jobs_hot" | "scheduled_jobs" => "id",
                _ => "job_id",
            };
            Ok((name, column))
        })
        .collect()
}

/// Delete up to `limit` keys' worth of stale claims after `after`, in key
/// order: held claims whose period has ended, and claims whose job no longer
/// exists in any storage. With `dry_run` it counts them and deletes nothing.
/// Pass each result's `next` as the following call's `after`.
///
/// Safe on a live fleet. A claim commits together with its job, and each
/// later move of a job is one transaction, so a statement that sees the claim
/// also sees the job. `TRUNCATE` breaks that rule, because a snapshot taken
/// before a prune finds the pruned slot empty without finding the failed jobs
/// it carried forward. The batch therefore share-locks the job tables before
/// its snapshot, which holds prune off while it runs. A claim that has
/// changed hands, or that another transaction holds locked, is left for a
/// later pass.
#[tracing::instrument(skip(pool, after), name = "unique_claims.release_stale")]
pub async fn release_stale_unique_claims(
    pool: &PgPool,
    after: Option<&[u8]>,
    limit: i64,
    dry_run: bool,
) -> Result<StaleUniqueClaims, AwaError> {
    let mut tx = pool.begin_read_committed().await.map_err(map_sqlx_error)?;
    let rings: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_class
         WHERE relname = 'queue_ring_state' AND relkind IN ('r', 'p')",
    )
    .fetch_one(tx.as_mut())
    .await
    .map_err(map_sqlx_error)?;
    let relations = job_relations_tx(&mut tx).await?;
    if relations.is_empty() {
        return Err(AwaError::Validation(
            "cannot tell which unique claims are stale: no job tables found".to_string(),
        ));
    }
    // Queueing behind a prune's exclusive request would hold up nothing but
    // this batch; queueing for long would delay the caller's other work.
    sqlx::query("SELECT set_config('lock_timeout', '250ms', true)")
        .execute(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
    let tables: Vec<&str> = relations.iter().map(|(name, _)| name.as_str()).collect();
    sqlx::query(audited_sql(format!(
        "LOCK TABLE {} IN ACCESS SHARE MODE",
        tables.join(", ")
    )))
    .persistent(false)
    .execute(tx.as_mut())
    .await
    .map_err(map_sqlx_error)?;

    let job_is_gone: String = relations
        .iter()
        .map(|(name, column)| {
            format!(
                " AND NOT EXISTS (SELECT 1 FROM {name} AS job WHERE job.{column} = batch.job_id)"
            )
        })
        .collect();
    // Job id 0 is a batch insert's placeholder and never commits.
    //
    // A schema installed since the tables were listed is not among them, and
    // this statement could see claims of its jobs. The same snapshot then also
    // counts its ring, and the batch deletes no orphans.
    let stale = format!(
        r#"
        WITH batch AS MATERIALIZED (
            SELECT unique_key, job_id
            FROM awa.job_unique_claims
            WHERE $1::bytea IS NULL OR unique_key > $1::bytea
            ORDER BY unique_key
            LIMIT $2
        ),
        stale AS MATERIALIZED (
            SELECT unique_key, job_id
            FROM batch
            WHERE job_id < 0 AND -job_id <= extract(epoch FROM clock_timestamp())
            UNION ALL
            SELECT unique_key, job_id
            FROM batch
            WHERE job_id > 0
              AND (
                  SELECT count(*) FROM pg_class
                  WHERE relname = 'queue_ring_state' AND relkind IN ('r', 'p')
              ) = $3{job_is_gone}
        ),
        "#
    );
    let removed = if dry_run {
        "removed AS (SELECT job_id FROM stale)"
    } else {
        r#"
        locked AS MATERIALIZED (
            SELECT claims.unique_key, claims.job_id
            FROM stale
            JOIN awa.job_unique_claims AS claims
              ON claims.unique_key = stale.unique_key
             AND claims.job_id = stale.job_id
            ORDER BY claims.unique_key
            FOR UPDATE OF claims SKIP LOCKED
        ),
        removed AS (
            DELETE FROM awa.job_unique_claims AS claims
            USING locked
            WHERE claims.unique_key = locked.unique_key
              AND claims.job_id = locked.job_id
            RETURNING claims.job_id
        )
        "#
    };
    let (scanned, orphaned, expired, last): (i64, i64, i64, Option<Vec<u8>>) =
        sqlx::query_as(audited_sql(format!(
            r#"{stale}{removed}
            SELECT
                (SELECT count(*) FROM batch),
                (SELECT count(*) FROM removed WHERE job_id > 0),
                (SELECT count(*) FROM removed WHERE job_id < 0),
                (SELECT unique_key FROM batch ORDER BY unique_key DESC LIMIT 1)
            "#
        )))
        .persistent(false)
        .bind(after)
        .bind(limit)
        .bind(rings)
        .fetch_one(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
    tx.commit().await.map_err(map_sqlx_error)?;
    Ok(StaleUniqueClaims {
        scanned,
        orphaned,
        expired,
        next: last.filter(|_| scanned == limit),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrations;
    use crate::queue_storage::{QueueStorage, QueueStorageConfig};
    use sqlx::PgPool;

    /// A slot that has been analyzed once, then truncated and filled again,
    /// misleads the planner until it is analyzed once more. The release must
    /// not compare every key with every finished job then, nor when the planner
    /// takes a nested loop for every join.
    #[sqlx::test(migrations = false)]
    async fn releasing_a_large_slot_with_stale_statistics_stays_linear(
        pool: PgPool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        migrations::run(&pool).await?;
        let schema = "unique_release_plan";
        QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            ..Default::default()
        })?
        .install(&pool)
        .await?;
        // 50,000 finished jobs, one in five with a key, and one key that
        // belongs to a job outside the slot.
        let fill = format!(
            "INSERT INTO {schema}.ready_entries
                 (ready_slot, ready_generation, job_id, kind, queue, priority, lane_seq, unique_key)
             SELECT 0, 0, id, 'k', 'q', 2, id,
                    CASE WHEN id % 5 = 0 THEN decode(md5(id::text), 'hex') END
             FROM generate_series(1, 50000) AS id;
             INSERT INTO awa.job_unique_claims (unique_key, job_id)
             SELECT unique_key, job_id FROM {schema}.ready_entries WHERE unique_key IS NOT NULL
             UNION ALL SELECT decode(md5('other'), 'hex'), 60000;
             INSERT INTO {schema}.receipt_completion_batches
                 (ready_slot, ready_generation, claim_slot, queue, priority, completed_count,
                  job_ids, run_leases, lane_seqs, attempts, attempted_ats)
             SELECT 0, 0, 0, 'q', 2, count(*), array_agg(id), array_agg(1::bigint),
                    array_agg(id), array_agg(1::smallint), array_agg(now())
             FROM generate_series(1, 50000) AS id GROUP BY id / 50;"
        );
        sqlx::raw_sql(audited_sql(format!(
            "{fill}
             ANALYZE {schema}.ready_entries_0;
             ANALYZE {schema}.receipt_completion_batches_0;
             ANALYZE awa.job_unique_claims;
             TRUNCATE {schema}.ready_entries, {schema}.receipt_completion_batches,
                      awa.job_unique_claims;
             {fill}"
        )))
        .execute(&pool)
        .await?;

        let child = |table: &str| format!("{schema}.{table}_0");
        for planner in [
            "",
            "SET LOCAL enable_hashjoin = off; SET LOCAL enable_mergejoin = off;",
        ] {
            let mut tx = pool.begin().await?;
            // A linear plan takes a fraction of a second, a quadratic one
            // tens of seconds.
            sqlx::raw_sql(audited_sql(format!(
                "{planner} SET LOCAL statement_timeout = '8s'"
            )))
            .execute(&mut *tx)
            .await?;
            let released = release_pruned_claims_tx(
                &mut tx,
                PrunedSlot {
                    ready: &child("ready_entries"),
                    done: &child("done_entries"),
                    receipt_batches: &child("receipt_completion_batches"),
                    receipt_tombstones: &child("receipt_completion_tombstones"),
                },
                0,
            )
            .await?;
            assert_eq!(released, (10_000, 0), "planner settings: {planner:?}");
            let left: Vec<i64> = sqlx::query_scalar("SELECT job_id FROM awa.job_unique_claims")
                .fetch_all(&mut *tx)
                .await?;
            assert_eq!(left, [60_000]);
            tx.rollback().await?;
        }
        Ok(())
    }
}
