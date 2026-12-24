//! Durable evidence for returned eventful jobs and the NO_EVENTS sample.
//! Handler returns are not commits; lifecycle hooks are best-effort notifications.

use super::config::Persona;
use super::ledger::{expect, flag, samples_terminal_proof, JobRecord, TERMINAL_PROOF_STRIDE};
use super::shared::Shared;
use super::stop::Stop;
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;

const MAX_ROWS: usize = 100_000;

pub async fn run(shared: Arc<Shared>, pool: PgPool, stop: Stop) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = stop.wait() => return,
            _ = tick.tick() => observe(&shared, &pool).await,
        }
    }
}

/// Every slot that holds queue rows: the queue ring's and, where installed, those of
/// parked lanes, which `queue_ring_slots` leaves out.
pub async fn queue_slots(
    executor: impl sqlx::PgExecutor<'_>,
    schema: &str,
) -> Result<Vec<i32>, sqlx::Error> {
    let slots: Vec<i32> = sqlx::query_scalar(
        "SELECT substring(child.relname FROM '[0-9]+$')::int
         FROM pg_inherits
         JOIN pg_class AS child ON child.oid = inhrelid
         WHERE inhparent = to_regclass(format('%I.done_entries', $1::text))
         ORDER BY 1",
    )
    .bind(schema)
    .fetch_all(executor)
    .await?;
    if slots.is_empty() {
        return Err(sqlx::Error::RowNotFound);
    }
    Ok(slots)
}

/// Reads one queue slot's partitions per statement: naming the parents would hold every
/// slot of the queue ring, and prune with it, for as long as the read takes. The dead-letter
/// table comes last, so an attempt that moves there meanwhile is still seen.
///
/// Explicit attempts have bounded input/result counts and a two-second timeout per
/// statement. They are the returned eventful jobs and the returned part of the NO_EVENTS
/// sample: a query that times out for more than the 30-second window would otherwise miss a
/// sampled job for good, and its rows can be pruned before the final check. Neither a
/// returned handler nor a missed query proves a commit.
pub async fn observe(shared: &Shared, pool: &PgPool) {
    if shared.gate_proof.get().is_some() {
        super::gate_proof::observe(shared).await;
        return;
    }
    let schema = shared.info.queue_storage_schema.as_deref().unwrap_or("awa");
    let mut pending = Vec::new();
    shared.ledger.for_each(|id, record| {
        if record.has(flag::RETURNED_COMPLETED)
            && (!record.has(flag::NO_EVENTS) || samples_terminal_proof(id))
            && !record.has_durable_terminal()
            && !record.has(flag::OPERATOR_REMOVED)
            && !record.has(flag::DLQ_PURGED)
            && pending.len() <= MAX_ROWS
        {
            pending.push((id, record.latest_run_lease));
        }
    });
    if pending.len() > MAX_ROWS {
        shared.incomplete(
            "durable terminal observer exceeded its pending job cap",
            vec![],
        );
        return;
    }
    let (pending_ids, pending_leases): (Vec<_>, Vec<_>) = pending.into_iter().unzip();
    let result = async {
        let slots = queue_slots(pool, schema).await?;
        let sources = slots
            .into_iter()
            .map(|slot| slot_terminals(schema, slot))
            .chain([dlq_terminals(schema)]);
        let mut rows: Vec<(i64, i64, String)> = Vec::new();
        for source in sources {
            let mut tx = pool.begin().await?;
            sqlx::query("SET LOCAL statement_timeout = '2s'")
                .execute(tx.as_mut())
                .await?;
            rows.extend(
                sqlx::query_as::<_, (i64, i64, String)>(awa::audited_sql(format!(
                    "WITH pending AS (
                         SELECT * FROM unnest($3::bigint[], $4::bigint[]) AS p(job_id, run_lease)
                     )
                     {source}
                     LIMIT $2"
                )))
                .bind(TERMINAL_PROOF_STRIDE)
                .bind((MAX_ROWS + 1 - rows.len()) as i64)
                .bind(&pending_ids)
                .bind(&pending_leases)
                .fetch_all(tx.as_mut())
                .await?,
            );
            tx.commit().await?;
            if rows.len() > MAX_ROWS {
                break;
            }
        }
        Ok::<_, sqlx::Error>(rows)
    }
    .await;
    let rows = match result {
        Ok(rows) if rows.len() <= MAX_ROWS => rows,
        Ok(_) => {
            shared.incomplete("durable terminal observer exceeded its row cap", vec![]);
            return;
        }
        Err(error) => {
            shared.incomplete(
                format!("durable terminal observer query failed: {error}"),
                vec![],
            );
            return;
        }
    };
    shared
        .run
        .add("terminal_proof_observer_rows", rows.len() as i64);
    let now = shared.now_ms() as u32;
    for (id, run_lease, state) in rows {
        shared.ledger.with(
            id,
            || JobRecord::new(Persona::Chaos, u32::MAX, now, expect::ANY_TERMINAL, 0),
            |record| {
                record.note_observed_terminal(run_lease, &state);
            },
        );
    }
}

/// The terminal rows of one queue slot that match `pending` or fall in the recent sample.
fn slot_terminals(schema: &str, slot: i32) -> String {
    format!(
        "SELECT done.job_id, done.run_lease, done.state::text
         FROM {schema}.done_entries_{slot} AS done
         JOIN pending USING (job_id, run_lease)
         UNION ALL
         SELECT item.job_id, item.run_lease, 'completed'
         FROM {schema}.receipt_completion_batches_{slot} AS batch
         CROSS JOIN LATERAL unnest(batch.job_ids, batch.run_leases) AS item(job_id, run_lease)
         JOIN pending USING (job_id, run_lease)
         WHERE batch.job_ids && $3
         UNION ALL
         SELECT job_id, run_lease, state::text FROM {schema}.done_entries_{slot}
         WHERE job_id % $1 = 0 AND finalized_at >= now() - interval '30 seconds'
         UNION ALL
         SELECT item.job_id, item.run_lease, 'completed'
         FROM {schema}.receipt_completion_batches_{slot} AS batch
         CROSS JOIN LATERAL unnest(batch.job_ids, batch.run_leases) AS item(job_id, run_lease)
         WHERE item.job_id % $1 = 0 AND batch.finalized_at >= now() - interval '30 seconds'"
    )
}

fn dlq_terminals(schema: &str) -> String {
    format!(
        "SELECT dlq.job_id, dlq.run_lease, 'failed'
         FROM {schema}.dlq_entries AS dlq
         JOIN pending USING (job_id, run_lease)
         UNION ALL
         SELECT job_id, run_lease, 'failed' FROM {schema}.dlq_entries
         WHERE job_id % $1 = 0 AND dlq_at >= now() - interval '30 seconds'"
    )
}
