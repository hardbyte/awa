#!/usr/bin/env node
/**
 * `DATABASE_URL=... node example/enqueue.ts QUEUE` puts 13 jobs on QUEUE and rolls one more back.
 *
 * A Rust test runs this against a real Awa worker and expects exactly these jobs.
 */
import pg from "pg";
import { insert, insertAll } from "../src/index.ts";

interface SendEmail {
  to: string;
  template: string;
}
const email = (to: string): SendEmail => ({ to, template: "welcome" });

const queue = process.argv[2];
if (!queue) throw new Error("usage: enqueue.ts QUEUE");
const db = new pg.Client(process.env.DATABASE_URL);
await db.connect();
try {
  // The job commits with whatever else the transaction writes.
  await db.query("BEGIN");
  await insert(db, "send_email", email("committed@example.com"), { queue, priority: 1, tags: ["typescript"] });
  await db.query("COMMIT");

  // And it goes away when the transaction does.
  await db.query("BEGIN");
  await insert(db, "send_email", email("rolled-back@example.com"), { queue });
  await db.query("ROLLBACK");

  // Until this job is finished and pruned, the same insert from any client is a duplicate.
  await insert(db, "send_email", email("unique@example.com"), { queue, unique: { byQueue: true } });

  await insert(db, "send_email", email("scheduled@example.com"), { queue, runAt: new Date(Date.now() + 2000) });

  // One statement, all or none.
  await insertAll(db, Array.from({ length: 10 }, (_, i) => (
    { kind: "send_email", args: email(`batch${i}@example.com`), queue, priority: 1 + (i % 4) }
  )));
} finally {
  await db.end();
}
