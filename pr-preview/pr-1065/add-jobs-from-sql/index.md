> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Add jobs from SQL

`awa.insert_job` adds one job. Any language with a PostgreSQL driver can call it, on its own connection and in its own transaction, and a Rust or Python worker runs the job. The function works out everything about how a job is stored, so a producer has no rules of its own to follow.

```sql
SELECT id, state
FROM awa.insert_job(
    'send_email',
    'email',
    '{"to": "ada@example.com"}',
    '{"priority": 1, "unique": {"period_seconds": 3600}}'
);
```

It is available from schema version 80, which AWA 0.7.0 installs. AWA 0.6 and the 0.7.0 pre-releases up to rc.1 don't have it, and calling it there fails with `42883`. To add several jobs at once, use [`awa.insert_jobs`](#add-many-jobs), from schema version 81, which AWA 0.8.0 installs. This page is the contract of both, and the [stability policy](../stability/index.md#surfaces) covers what it says. The Rust and Python clients don't need them: they have the same options and store the same jobs.

## Signature

```sql
awa.insert_job(
    kind  text,
    queue text  DEFAULT 'default',
    args  jsonb DEFAULT '{}',
    opts  jsonb DEFAULT '{}'
) → (id bigint, state text, run_at timestamptz, unique_key bytea)
```

There is only this one signature. New options may appear in `opts` in a later minor release; the arguments stay as they are. `NULL` for `queue`, `args` or `opts` means the default.

- **`kind`** picks the handler, so it must match the name the worker registered: at most 200 characters.
- **`queue`** is at most 200 characters.
- **`args`** is any JSON value the handler expects, at most 100 levels deep.

Pass the values as bind parameters. If your driver turns a list into a PostgreSQL array, as `node-postgres` does, encode `args` as JSON text first.

## Options

A key that isn't in this table is an error, so a misspelled option never passes unnoticed. A `null` counts as not given.

| Key | Value | When it isn't given |
| --- | --- | --- |
| `priority` | 1 (first) to 4 | 2 |
| `max_attempts` | 1 to 1000 | 25 |
| `run_at` | An RFC 3339 time with its offset, such as `"2027-01-31T09:00:00Z"` | The job can run at once |
| `metadata` | An object, at most 100 levels deep. Keys that start with `awa:` are [reserved](../stability/index.md#surfaces) | `{}` |
| `tags` | Up to 20 strings | None |
| `unique` | An object, below. `{}` takes its defaults | The job isn't unique |
| `ordering_key` | Text. Jobs with the same key and priority are claimed in the order they were added, also when the queue has several [enqueue shards](../configuration/index.md#sharding-the-enqueue-head-per-queue) | No order across shards |
| `ordering_key_hex` | The same for a key that isn't text, as hex digits | |

An ordering key has no effect on a job with `run_at`, and a retried job doesn't keep it. It orders when jobs start, not when they finish: two workers can run jobs with the same key at once.

### Unique jobs

A unique job is refused while another job holds its key. A job only takes or checks its key in the states it names, so with `states` that leave out its starting state, it is added even if the key is taken.

| Key in `unique` | Value | When it isn't given |
| --- | --- | --- |
| `by_args` | Whether jobs with different `args` are different | `true` |
| `by_queue` | Whether jobs in different queues are different | `false` |
| `period_seconds` | Allow one job in each period of this length, counted from the Unix epoch by the database's clock. The key is held until the period ends, even if the job finishes sooner | The key is held as long as the job is kept |
| `states` | The states in which a job holds its key, from `scheduled`, `available`, `running`, `completed`, `retryable`, `failed`, `cancelled` and `waiting_external` | The first five |

The `kind` is always part of the key. The function computes the same key as the Rust and Python clients, so a job added from SQL and one added from Rust refuse each other. Their `args` must be the same JSON, though: JavaScript writes a time as `2026-01-01T00:00:00.000Z` where Rust writes `2026-01-01T00:00:00Z`. [This table](../reference/sql-producer-contract/index.md#canonical-json) shows what Rust's types print. With `period_seconds`, Rust and Python take the period from the application's clock. Near the end of a period, or when the clocks disagree, they and SQL can pick different periods, and both jobs are stored. [ADR-057](../adr/057-unique-claim-lifetime/index.md) says how long a key is held.

A key holds an integer from -2⁶³ to 2⁶⁴ - 1 exactly, and any other number as the nearest 64-bit float, as Rust reads it. So two larger ids, or two decimals that differ only after the 15th digit, can have the same key, and the second job is refused. `args` still stores every digit. If numbers like these tell jobs apart, send them as text.

Computing a key takes the database about 0.2 ms for 200 bytes of arguments, and 0.6 ms for each KB. For large arguments, consider `by_args: false`.

## Result

One row:

| Column | Meaning |
| --- | --- |
| `id` | The job's id |
| `state` | `scheduled` if `run_at` was given, otherwise `available` |
| `run_at` | When the job can run |
| `unique_key` | The key of a unique job, otherwise `NULL` |

Call it in `FROM`, as above. PostgreSQL expands `SELECT (awa.insert_job(...)).*` into one call per column, and each call adds a job.

The job exists once your transaction commits, and that commit also wakes the workers. If the transaction rolls back, there was no job.

In a long transaction, add the job near the end. From the call until the transaction ends, other producers that add a job to the same queue and priority wait for it, whichever client they use. Jobs with `run_at` neither wait nor make others wait. With several [enqueue shards](../configuration/index.md#sharding-the-enqueue-head-per-queue), only jobs on the same shard wait, with one exception: while the first job ever in a queue and priority is being added, jobs on every shard wait.

## Add many jobs

`awa.insert_jobs` takes a JSON array of jobs and adds them all, or none:

```sql
SELECT position, id, state
FROM awa.insert_jobs('[
    {"kind": "send_email", "queue": "email", "args": {"to": "ada@example.com"}},
    {"kind": "send_email", "queue": "email", "args": {"to": "bob@example.com"},
     "opts": {"unique": {"period_seconds": 3600}}}
]');
```

```sql
awa.insert_jobs(
    jobs jsonb,
    opts jsonb DEFAULT '{}'
) → setof (position bigint, id bigint, state text, run_at timestamptz, unique_key bytea)
```

Each job is an object with the keys `kind`, `queue`, `args` and `opts`. They mean what they mean to `awa.insert_job`, with the same defaults, and only `kind` is required. An `args` of `null` is the JSON value `null`. An empty array adds nothing.

The function's own `opts` has one key:

| Key | Value | When it isn't given |
| --- | --- | --- |
| `skip_duplicates` | `true` leaves out a job whose unique key is taken by a stored job, or that an earlier job in the array asks for, and adds the rest | A duplicate is an error, `23505`, and no job is added |

The result has one row for each job in the array, in the same order. `position` counts from 1. A job that was skipped has its `unique_key`, and `NULL` for its `id`, `state` and `run_at`.

Prefer this function whenever a transaction adds more than one job. It is one round trip, and it takes every unique key before it locks a queue, which avoids most [deadlocks](#deadlocks).

## Errors

An error adds no job, and like any PostgreSQL error it aborts your transaction. To carry on after one, call the function inside a savepoint.

| SQLSTATE | Meaning | What to do |
| --- | --- | --- |
| `23505` | Another job holds the unique key | After `awa.insert_job`, treat the job as already added. After `awa.insert_jobs`, no job was added: see [below](#a-duplicate-in-a-batch) |
| `22023`, or another code in class `22` | The request is wrong: an unknown option, a value out of range, a date that doesn't exist, or JSON a worker couldn't read | Fix the request. A retry fails the same way |
| `40P01` | PostgreSQL ended a [deadlock](#deadlocks) | Run the whole transaction again |
| `42883` | No function takes these arguments. It isn't there, or an argument is `json`, not `jsonb` | Upgrade to 0.7.0 or later, or 0.8.0 or later for `awa.insert_jobs`, and run `awa migrate`. For `json`, cast it, or build it with `jsonb_build_object` or `to_jsonb` |
| `42501` | The role lacks a privilege | See [Privileges](#privileges) |

`awa.insert_jobs` starts the message of a wrong request with the job it is about, such as `job 3:`. The text of a message may change between releases. Handle any other code as you do for your own statements.

### A duplicate in a batch

One duplicate makes `awa.insert_jobs` fail with `23505`, and then none of the batch's jobs is added. The other holder of the key can even be a job in the same array, which isn't added either. So don't count the batch as done. Either:

- call it again with `skip_duplicates`, and read each row: one with an `id` was added, and one without was a duplicate; or
- take the duplicates out, and add the rest.

## Privileges

Both functions run as their caller, who needs the [runtime grants](../security/database-roles/index.md#runtime-grants). Those also let a role read, change and delete every job, so give them only to an application you would trust to run workers. AWA has no narrower role for producers yet. For one you can't trust that far, such as a public callback service, let a trusted service of yours add the jobs.

## Deadlocks

Two transactions that each add several jobs can wait for each other's unique keys and queues, until PostgreSQL ends one of them with `40P01`.

- Add all of a transaction's jobs in one call to `awa.insert_jobs`. It gives way to another transaction that holds a key or a queue it needs. A few deadlocks [remain possible](../migration-notes-0.7/index.md#v057-batch-inserts-give-way-to-per-row-producers), above all if your transaction holds other locks.
- If you must call `awa.insert_job` several times, add the jobs in the same order everywhere, for example by queue, priority and then arguments.

Either way, be ready to run the whole transaction again, your own statements included.

## Check your producer

`scripts/sql-producer-conformance` in the [repository](https://github.com/hardbyte/awa/tree/main/scripts/sql-producer-conformance) holds the cases AWA's own tests run, and a script that runs them through your code. It finds mistakes between your application and the function, such as a time that lost its offset. [Its README](https://github.com/hardbyte/awa/blob/main/scripts/sql-producer-conformance/README.md) says how to connect your program.

## An example: Node

This isn't a supported client. It is all a producer in another language needs:

```js
import pg from "pg";

/** Add one job, on a client whose transaction you control. */
export async function insertJob(client, { kind, queue = "default", args = {}, opts = {} }) {
  const { rows } = await client.query(
    "SELECT id, state, run_at, unique_key FROM awa.insert_job($1, $2, $3, $4)",
    [kind, queue, JSON.stringify(args), JSON.stringify(opts)],
  );
  return rows[0];
}

const client = new pg.Client(process.env.DATABASE_URL);
await client.connect();
try {
  await client.query("BEGIN");
  await client.query("INSERT INTO orders (id) VALUES ($1)", [42]);
  await insertJob(client, {
    kind: "send_email",
    queue: "email",
    args: { to: "ada@example.com" },
    opts: { unique: { period_seconds: 3600 } },
  });
  await client.query("COMMIT");
} finally {
  // Closing the connection also rolls back a transaction that didn't commit.
  await client.end();
}
```

## How a unique key is made

You only need this to compute a key yourself, for example to look a job up by it.

The key is the first 16 bytes of the BLAKE3 hash of these parts, joined by a zero byte. A part that doesn't apply is left out along with its zero byte.

1. The `kind`, in UTF-8.
2. The `queue`, in UTF-8, with `by_queue`.
3. The `args`, with `by_args`, as [canonical JSON](../reference/sql-producer-contract/index.md#canonical-json).
4. The number of the period, counted from the Unix epoch, as eight bytes with the lowest first.

`jsonb` keeps a number's value but not how it was written, and SQL makes the key from that value, [rounded as Rust rounds it](#unique-jobs). The Rust and Python clients see the number first. So their key differs from SQL's for a whole number written with an exponent, which Python and Rust do with floats from 10¹⁶ up and Java from 10⁷ up, and for `-0.0`. A 32-bit float in a Rust type is another such value, because Rust widens `0.1` to `0.10000000149011612`. If a value like these has to be unique across clients, send it as text or as an integer.

## Moving from `insert_job_compat`

[`awa.insert_job_compat`](../reference/sql-producer-contract/index.md) still works and stays covered by the stability policy. Move a producer when it suits you, and use `awa.insert_job` in new code.

| `insert_job_compat` | `insert_job` |
| --- | --- |
| `p_kind`, `p_queue`, `p_args` | `kind`, `queue`, `args` |
| `p_state` | Leave it out. `run_at` decides |
| `p_priority`, `p_max_attempts`, `p_run_at`, `p_metadata`, `p_tags` | The option of the same name |
| `p_unique_key`, `p_unique_states` | `unique`. If your keys aren't AWA's own, stay on `insert_job_compat` for now |
| `awa:unique_until` in `p_metadata` | `unique.period_seconds` |
| `p_ordering_key` | `ordering_key` or `ordering_key_hex` |
| `insert_jobs_compat_batch` | `insert_jobs`. The shard hash in `p_ordering_hash` is worked out from the key, and `p_skip_unique_conflicts` is `skip_duplicates` |

Both can run side by side, and they refuse each other's duplicates when the keys were made as described above. An out-of-range value was `23514` and is now `22023`.
