/**
 * Adds jobs to an Awa queue. It doesn't work them: that takes a Rust or Python worker on the same
 * database.
 *
 * Every call runs one statement on the connection you pass, so a job added inside a transaction
 * commits or rolls back with the rest of it.
 */
import { DuplicateJobError } from "./errors.ts";
import { encodeJob, type Job, type JobOptions } from "./job.ts";

export { float, type Float } from "./canonical.ts";
export { DuplicateJobError, InvalidJobError } from "./errors.ts";
export type { Job, JobOptions, JobState, Unique } from "./job.ts";

/**
 * What the client needs of a database connection. A `Client`, `PoolClient` or `Pool` from `pg` fits
 * as it is. The one value is always a string.
 */
export interface Queryable {
  query(text: string, values: string[]): Promise<{ rows: any[] }>;
}

/** The job Awa stored. */
export interface InsertedJob {
  id: bigint;
  /** `scheduled` when the job has a `runAt`. */
  state: "available" | "scheduled";
  runAt: Date;
}

/**
 * The jobs travel as one JSON text, and the results come back as text, so nothing here depends on how
 * a driver maps types.
 *
 * `awa.insert_jobs_compat_batch` takes every unique key before it locks a lane, which
 * `awa.insert_job_compat` called row by row can't do. It returns rows in input order.
 *
 * `json_to_recordset` turns a JSON null into an SQL NULL, which the function refuses as `args`.
 */
const INSERT_SQL = `
SELECT inserted.id::text AS id,
       inserted.state::text AS state,
       (extract(epoch FROM inserted.run_at) * 1000)::text AS run_at_ms
FROM (
    SELECT array_agg(kind ORDER BY ord) AS kinds,
           array_agg(queue ORDER BY ord) AS queues,
           array_agg(coalesce(args, 'null') ORDER BY ord) AS args,
           array_agg(state ORDER BY ord) AS states,
           array_agg(priority ORDER BY ord) AS priorities,
           array_agg(max_attempts ORDER BY ord) AS max_attempts,
           array_agg(run_at ORDER BY ord) AS run_ats,
           array_agg(metadata ORDER BY ord) AS metadata,
           array_agg(tags ORDER BY ord) AS tags,
           array_agg(decode(unique_key, 'hex') ORDER BY ord) AS unique_keys,
           array_agg(unique_states ORDER BY ord) AS unique_states,
           array_agg(ordering_hash ORDER BY ord) AS ordering_hashes
    FROM ROWS FROM (
        json_to_recordset($1::text::json) AS (
            kind text, queue text, args jsonb, state text, priority smallint, max_attempts smallint,
            run_at timestamptz, metadata jsonb, tags jsonb, unique_key text, unique_states text,
            ordering_hash text
        )
    ) WITH ORDINALITY AS job(
        kind, queue, args, state, priority, max_attempts, run_at, metadata, tags, unique_key,
        unique_states, ordering_hash, ord
    )
) AS jobs
CROSS JOIN LATERAL awa.insert_jobs_compat_batch(
    jobs.kinds, jobs.queues, jobs.args, jobs.states, jobs.priorities, jobs.max_attempts, jobs.run_ats,
    jobs.metadata, jobs.tags, jobs.unique_keys, jobs.unique_states, jobs.ordering_hashes, false
) AS inserted`;

/** Adds one job. Throws `DuplicateJobError` when its unique key is taken. */
export async function insert(
  db: Queryable,
  kind: string,
  args: unknown,
  options: JobOptions = {},
): Promise<InsertedJob> {
  const [job] = await insertAll(db, [{ ...options, kind, args }]);
  return job!;
}

/** Adds every job in one statement, all or none, and returns them in the order given. */
export async function insertAll(db: Queryable, jobs: readonly Job[]): Promise<InsertedJob[]> {
  if (jobs.length === 0) return [];
  const payload = `[${jobs.map(encodeJob).join(",")}]`;
  let rows: any[];
  try {
    ({ rows } = await db.query(INSERT_SQL, [payload]));
  } catch (error) {
    // unique_violation
    if ((error as { code?: unknown } | null)?.code === "23505") {
      throw new DuplicateJobError("a job with the same unique key already exists", { cause: error });
    }
    throw error;
  }
  return rows.map((row) => ({ id: BigInt(row.id), state: row.state, runAt: new Date(Number(row.run_at_ms)) }));
}
