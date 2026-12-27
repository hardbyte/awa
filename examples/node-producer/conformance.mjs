// The producer that scripts/sql-producer-conformance/check.py talks to: one
// job per line in, one answer per line out.
import { createInterface } from "node:readline";
import pg from "pg";
import { insertJob } from "./insert-job.mjs";

const client = new pg.Client(process.env.DATABASE_URL);
await client.connect();
for await (const line of createInterface({ input: process.stdin })) {
  let answer;
  try {
    const job = await insertJob(client, JSON.parse(line));
    answer = {
      id: Number(job.id),
      state: job.state,
      run_at: job.run_at.toISOString(),
      unique_key: job.unique_key?.toString("hex") ?? null,
    };
  } catch (error) {
    if (!error.code) throw error;
    answer = { error: error.code };
  }
  console.log(JSON.stringify(answer));
}
await client.end();
