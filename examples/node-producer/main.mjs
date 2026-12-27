// An order and the job that follows it, in one transaction.
import pg from "pg";
import { insertJob } from "./insert-job.mjs";

const client = new pg.Client(process.env.DATABASE_URL);
await client.connect();
await client.query("CREATE TABLE IF NOT EXISTS example_orders (id bigint GENERATED ALWAYS AS IDENTITY, email text)");

await client.query("BEGIN");
try {
  const { rows } = await client.query("INSERT INTO example_orders (email) VALUES ($1) RETURNING id", ["ada@example.com"]);
  const job = await insertJob(client, {
    kind: "send_email",
    queue: "email",
    args: { order_id: Number(rows[0].id), to: "ada@example.com" },
    opts: { tags: ["receipt"], unique: {} },
  });
  await client.query("COMMIT");
  console.log(`job ${job.id} is ${job.state}`);
} catch (error) {
  await client.query("ROLLBACK");
  throw error;
} finally {
  await client.end();
}
