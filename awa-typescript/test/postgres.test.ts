/**
 * Checks against a real Awa schema. `DATABASE_URL` must name a throwaway database that Awa has
 * migrated: the tests leave their jobs behind.
 */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, test } from "node:test";
import pg from "pg";
import postgres from "postgres";
import { DuplicateJobError, insert, insertAll, type Queryable } from "../src/index.ts";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL is not set");

let db: pg.Client;
before(async () => {
  db = new pg.Client(url);
  await db.connect();
});
after(() => db.end());

/** A queue no other test or run uses. */
const freshQueue = () => `ts_${randomUUID()}`;
const count = async (queue: string) =>
  Number((await db.query("SELECT count(*) FROM awa.jobs WHERE queue = $1", [queue])).rows[0].count);

test("every option reaches the stored job", async () => {
  const queue = freshQueue();
  const job = await insert(db, "send_email", { to: "ada@example.com", big: 2n ** 64n - 1n, none: null }, {
    queue, priority: 1, maxAttempts: 3, tags: ["a,b", '"quoted"', "é\\"], metadata: { source: "ts" }, orderingKey: "o",
  });
  assert.equal(job.state, "available");
  assert.ok(Math.abs(job.runAt.getTime() - Date.now()) < 60_000);
  const { rows } = await db.query(
    "SELECT id, kind, args::text, priority, max_attempts, metadata, tags FROM awa.jobs WHERE queue = $1", [queue]);
  assert.deepEqual(rows, [{
    id: String(job.id), kind: "send_email", args: '{"to": "ada@example.com", "big": 18446744073709551615, "none": null}',
    priority: 1, max_attempts: 3, metadata: { source: "ts" }, tags: ["a,b", '"quoted"', "é\\"],
  }]);
});

test("a runAt makes the job scheduled", async () => {
  const runAt = new Date("2100-01-02T03:04:05.678Z");
  const job = await insert(db, "later", {}, { queue: freshQueue(), runAt });
  assert.equal(job.state, "scheduled");
  assert.deepEqual(job.runAt, runAt);
});

test("a job commits or rolls back with the caller's own rows", async () => {
  const queue = freshQueue();
  await db.query("BEGIN");
  await insert(db, "k", {}, { queue });
  await db.query("ROLLBACK");
  assert.equal(await count(queue), 0);
  await db.query("BEGIN");
  await insert(db, "k", {}, { queue });
  await db.query("COMMIT");
  assert.equal(await count(queue), 1);
});

test("a duplicate is refused, and a savepoint keeps the transaction usable", async () => {
  const queue = freshQueue();
  const options = { queue, unique: { byQueue: true } };
  await db.query("BEGIN");
  await insert(db, "k", { n: 1 }, options);
  await db.query("SAVEPOINT job");
  await assert.rejects(insert(db, "k", { n: 1 }, options), DuplicateJobError);
  await db.query("ROLLBACK TO SAVEPOINT job");
  await insert(db, "k", { n: 2 }, options);
  await db.query("COMMIT");
  assert.equal(await count(queue), 2);
});

test("a batch is all or none, and answers in the order asked", async () => {
  const queue = freshQueue();
  const jobs = Array.from({ length: 1000 }, (_, n) => ({ kind: "k", args: { n }, queue, priority: 4 - (n % 4) }));
  const inserted = await insertAll(db, jobs);
  const { rows } = await db.query("SELECT id, args FROM awa.jobs WHERE queue = $1", [queue]);
  const stored = new Map(rows.map((row) => [BigInt(row.id), row.args.n]));
  assert.deepEqual(inserted.map((job) => stored.get(job.id)), jobs.map((job) => job.args.n));

  const clash = freshQueue();
  const twin = { kind: "k", args: {}, queue: clash, unique: { byQueue: true } };
  await assert.rejects(insertAll(db, [{ ...twin, args: { other: 1 } }, twin, twin]), DuplicateJobError);
  assert.equal(await count(clash), 0);
  assert.deepEqual(await insertAll(db, []), []);
});

test("null arguments are stored as JSON null", async () => {
  const queue = freshQueue();
  await insertAll(db, [{ kind: "k", args: null, queue }, { kind: "k", args: {}, queue }]);
  const { rows } = await db.query("SELECT args::text FROM awa.jobs WHERE queue = $1 ORDER BY id", [queue]);
  assert.deepEqual(rows, [{ args: "null" }, { args: "{}" }]);
});

test("an ordering key picks the shard that PostgreSQL picks for it", async () => {
  // insert_job_compat hashes the key itself, so the two agree only if this client's hash is right.
  const schema = (await db.query("SELECT awa.active_queue_storage_schema() AS name")).rows[0].name;
  for (const key of ["a", "customer-42", "é🩸", ""]) {
    const queue = freshQueue();
    await db.query("INSERT INTO awa.queue_meta (queue, enqueue_shards) VALUES ($1, 16)", [queue]);
    await insert(db, "k", {}, { queue, orderingKey: key });
    await db.query("SELECT awa.insert_job_compat($1, $2, p_ordering_key => $3)", ["k", queue, Buffer.from(key)]);
    const { rows } = await db.query(
      `SELECT count(*) AS jobs, count(DISTINCT enqueue_shard) AS shards FROM ${schema}.ready_entries WHERE queue = $1`,
      [queue]);
    assert.deepEqual(rows, [{ jobs: "2", shards: "1" }]);
  }
});

test("two inserts in a transaction don't deadlock with a single insert", async () => {
  const other = new pg.Client(url);
  await other.connect();
  try {
    const queue = freshQueue();
    const options = { queue, unique: { byQueue: true } };
    await db.query("BEGIN");
    // Holds the lane.
    await insert(db, "k", { n: 0 }, { queue });
    // Takes the key, then waits for the lane. It has to let go of the key for the next insert to finish.
    const waiting = insert(other, "k", { n: 1 }, options).then(() => "added", (error) => error);
    await new Promise((resolve) => setTimeout(resolve, 100));
    await insert(db, "k", { n: 1 }, options);
    await db.query("COMMIT");
    assert.ok((await waiting) instanceof DuplicateJobError);
    assert.equal(await count(queue), 2);
  } finally {
    await other.end();
  }
});

test("postgres.js works through a one-line adapter", async () => {
  const sql = postgres(url, { max: 1 });
  try {
    const queue = freshQueue();
    const options = { queue, unique: { byQueue: true } };
    await sql.begin(async (tx) => {
      const db: Queryable = { query: async (text, values) => ({ rows: await tx.unsafe(text, values) }) };
      const job = await insert(db, "k", { text: 'a "b"' }, options);
      assert.equal(typeof job.id, "bigint");
      await assert.rejects(tx.savepoint(async (sp) => {
        await insert({ query: async (text, values) => ({ rows: await sp.unsafe(text, values) }) }, "k", { text: 'a "b"' }, options);
      }), DuplicateJobError);
    });
    const { rows } = await db.query("SELECT args FROM awa.jobs WHERE queue = $1", [queue]);
    assert.deepEqual(rows, [{ args: { text: 'a "b"' } }]);
  } finally {
    await sql.end();
  }
});
