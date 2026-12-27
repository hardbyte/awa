> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# TypeScript Getting Started (early preview)

This guide adds a job to an AWA queue from TypeScript or JavaScript, in the same transaction as a row of your own.

!!! warning "Early preview"

    The TypeScript client only adds jobs, and it may change or be removed in any release: the [stability policy](../stability/index.md) doesn't cover it. It isn't on npm. [ADR-059](../adr/059-clients-in-other-languages/index.md) explains the terms for every preview client.

## Prerequisites

- PostgreSQL 15 or newer, and a database URL exported as `DATABASE_URL`
- Node.js 22.18 or newer
- The AWA schema, from [`awa migrate`](../start/cli/index.md) or a Rust or Python application
- A [Rust](../getting-started-rust/index.md) or [Python](../getting-started-python/index.md) worker to run the jobs

## 1. Install

Build the package from the tag of an AWA release from 0.7.0 on, the same one your workers run:

```bash
git clone --depth 1 --branch v0.7.0 https://github.com/hardbyte/awa.git
(cd awa/awa-typescript && npm ci && npm pack)
```

Then add it to your project, with the [`pg`](https://node-postgres.com) driver. Keep the `.tgz` file in your repository, because `package.json` refers to it by path:

```bash
mkdir shop && cd shop
npm init -y
mv ../awa/awa-typescript/awa-client-0.0.0.tgz .
npm install ./awa-client-0.0.0.tgz pg
```

## 2. Add a job

Create `main.mts`:

```typescript
import { insert } from "awa-client";
import pg from "pg";

const db = new pg.Client(process.env.DATABASE_URL);
await db.connect();
await db.query("CREATE TABLE IF NOT EXISTS orders (id bigint PRIMARY KEY)");

// The order and its job commit together, or neither does.
try {
  await db.query("BEGIN");
  await db.query("INSERT INTO orders VALUES (42)");
  // The kind picks the handler, so it must match the worker's name for the job.
  const job = await insert(db, "send_email", { to: "ada@example.com", template: "receipt" }, { queue: "email" });
  await db.query("COMMIT");
  console.log(`job ${job.id} is ${job.state}`);
} catch (error) {
  await db.query("ROLLBACK");
  throw error;
} finally {
  await db.end();
}
```

```bash
node main.mts
# job 1 is available
```

A worker that handles `send_email` on the `email` queue picks the job up. Without one, see it with `awa job list --queue email`.

`insert` runs on whatever connection you pass. Inside a transaction that must be the transaction's own client: a `pg.Pool` works too, but it picks any free connection, so the job commits by itself.

## Options

The defaults are those of Rust's `InsertOpts`:

| Option | Meaning |
| --- | --- |
| `queue`, `priority`, `maxAttempts` | `"default"`, 2 and 25 when unset |
| `runAt` | A `Date` that schedules the job |
| `metadata`, `tags` | An object, and up to 20 tags |
| `unique` | Refuses a job while an equal one holds its key, and can hold the key until a period ends. See [Unique jobs](#unique-jobs). |
| `orderingKey` | Keeps order when the queue has several [enqueue shards](../configuration/index.md). A job that is scheduled or retried loses it. |

`insertAll(db, jobs)` adds many jobs in one statement, all or none. Each job is an object with `kind`, `args` and any of these options.

## Unique jobs

```typescript
await insert(db, "send_email", args, { queue: "email", unique: { byQueue: true } });
```

A refused duplicate throws `DuplicateJobError`. PostgreSQL then aborts the transaction it was in, so to carry on, run `SAVEPOINT` before the insert and `ROLLBACK TO SAVEPOINT` when it throws.

Rust and TypeScript compute the same key when the arguments have the same JSON, so either one refuses the other's duplicate. A difference that looks harmless gives another key, and the same job sent from both languages is then stored twice without an error. Match what the worker's type writes:

| In the Rust type | Pass |
| --- | --- |
| `f64` | `float(x)`, from `awa-client`. Rust writes 5 as `5.0`, and JavaScript can't tell the two apart. |
| `f32` | `float(Math.fround(x))` |
| `i64`, `u64` | A number, or a `bigint` from 2<sup>53</sup> up |
| `Vec<u8>` | An array of numbers |
| `Option` | `null` for `None`. Leave the field out only if the type has `skip_serializing_if`. |
| `chrono::DateTime<Utc>` | The string it writes, without a zero fraction: `2026-01-01T00:00:00Z`, not `.000Z` |

The client refuses arguments it can see would go wrong, with an `InvalidJobError`: a `Date` or other object that isn't plain data, `NaN`, and a whole number too large for JavaScript to hold exactly. This applies to every job, not only unique ones. It can't see a missing `float`.

## Other drivers

The client needs an object with a `query(text, values)` method that resolves to `{ rows }`. For [postgres.js](https://github.com/porsager/postgres), wrap the transaction:

```typescript
await sql.begin(async (tx) => {
  const db = { query: async (text: string, values: string[]) => ({ rows: await tx.unsafe(text, values) }) };
  await insert(db, "send_email", args);
});
```

## Retry deadlocks

An insert locks its queue and priority until the transaction ends. Two transactions that each insert into several queues, in opposite orders, can deadlock, and PostgreSQL aborts one of them with the code `40P01`. Run that whole transaction again, your own statements included. One `insertAll` for all the jobs makes this rare, because it takes its locks in a fixed order.

## What it doesn't do

- Work jobs, or read, cancel or retry them.
- Skip duplicates in a batch. One duplicate refuses the whole `insertAll`.
- Link a job to the caller's trace by itself. Set `awa:traceparent` in `metadata` to a W3C `traceparent` to do that.
- Match unique keys with every build of a Rust application. `serde_json`'s `preserve_order` feature changes the keys, and so does a version before 1.0.147 for floats of 10<sup>16</sup> and up. The [contract page](../reference/sql-producer-contract/index.md#canonical-json) has the details.

It is tested on Node.js 22 with `pg` and postgres.js. Bun, Deno and other drivers aren't tested.
