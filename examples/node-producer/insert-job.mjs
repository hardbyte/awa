/**
 * Add one job through awa.insert_job. `client` is a connected `pg` client, so
 * the job commits or rolls back with the rest of its transaction.
 *
 * The contract: docs/add-jobs-from-sql.md
 */
export async function insertJob(client, { kind, queue = "default", args = {}, opts = {} }) {
  const { rows } = await client.query(
    "SELECT id, state, run_at, unique_key FROM awa.insert_job($1, $2, $3, $4)",
    // `pg` would send a JavaScript array as a PostgreSQL array, so encode both.
    [kind, queue, JSON.stringify(args), JSON.stringify(opts)],
  );
  return rows[0];
}
