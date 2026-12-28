> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Blood Getting Started (early preview)

This guide adds a job to an AWA queue from [Blood](https://github.com/anomalyco/blood), in the same transaction as a row of your own.

!!! warning "Early preview"

    The Blood client only adds jobs, and it may change or be removed in any release: the [stability policy](../stability/index.md) doesn't cover it. Blood is pre-alpha, and its cryptography, which signs in to PostgreSQL, is unaudited. Decide for yourself whether that suits what you're building. [ADR-059](../adr/059-clients-in-other-languages/index.md) explains the terms for every preview client.

## Prerequisites

- PostgreSQL 15 or newer, and a database URL exported as `DATABASE_URL`
- Blood 0.0.23, the one release the client is tested with, and Clang 16 or newer
- The AWA schema, at version 81 or later, from [`awa migrate`](../start/cli/index.md) or a Rust or Python application
- A [Rust](../getting-started-rust/index.md) or [Python](../getting-started-python/index.md) worker to run the jobs

## 1. Create a project

```bash
blood new shop
cd shop
```

Replace `package.blood`. Use the tag of an AWA release from 0.8.0 on, the same one your workers run:

```blood
Package {
    name: "shop"
    entry: "shop.main"
    deps: [
        Dep {
            name: "awa"
            source: .Git { url: "https://github.com/hardbyte/awa.git", tag: "v0.8.0", path: "awa-blood" }
            caps: [.Clock, .Fs, .Net, .Random]
        }
        Dep { name: "pg", source: .Blood, caps: [.Clock, .Fs, .Net, .Random] }
    ]
    grants: [
        Grant { via: ["pg", "tls"], caps: [.Fs] }
        Grant { via: ["pg", "tls.io"], caps: [.Fs, .Net] }
    ]
}
```

Blood packages must be granted the host access they use. `pg` is Blood's own PostgreSQL driver, and it needs the file system to read root certificates for TLS.

```bash
blood pkg lock
```

## 2. Add a job

Replace `main.blood`:

```blood
namespace shop

@derive(std.Json)
struct SendEmail { to: str, template: str }

// The kind picks the handler, so it must match the worker's name for the job.
impl awa.Job for SendEmail { fn kind() -> str { "send_email" } }

pub fn main() fails { awa.Error, pg.Error, std.NotFound } {
    provide { std.sys.Host } {
        let conn = pg.connect(pg.Config.from_url(std.os.env("DATABASE_URL")?)?)?
        defer pg.Conn.close(move conn)
        let _ = conn.simple_query("CREATE TABLE IF NOT EXISTS orders (id bigint PRIMARY KEY)")?

        // The order and its job commit together, or neither does.
        conn.tx { mut c =>
            let _ = c.simple_query("INSERT INTO orders VALUES (42)")?
            let job = awa.insert(mut c, SendEmail { to: "ada@example.com", template: "receipt" }, awa.Options { queue: "email" })?
            std.sys.Stdio.write_out("job ${job.id} is ${job.state}\n") ?? ()
        }?
    }
}
```

```bash
blood run
# job 1 is available
```

A worker that handles `send_email` on the `email` queue picks the job up. Without one, see it with `awa job list --queue email`.

## Options

`awa.Options` has the same defaults as Rust's `InsertOpts`:

| Field | Meaning |
| --- | --- |
| `queue`, `priority`, `max_attempts` | `"default"`, 2 and 25 when unset |
| `run_at` | Schedules the job |
| `metadata`, `tags` | A JSON object, and up to 20 tags |
| `unique` | Refuses a job while an equal one holds its key, and can hold the key until a period ends. See [Unique jobs](#unique-jobs). |
| `ordering_key` | Keeps order when the queue has several [enqueue shards](../configuration/index.md). A scheduled or retried job doesn't keep it. |

`awa.insert_all` adds jobs made with `awa.prepare` in one statement, all or none.

PostgreSQL checks each job. One outside [AWA's limits](../add-jobs-from-sql/index.md#options) fails with `awa.Error.Invalid`, which says what is wrong with it.

## Unique jobs

PostgreSQL computes the key that Rust computes for the same arguments, so either one refuses the other's duplicate. The exceptions are `-0.0` and floats of 10¹⁶ and more, [which `jsonb` changes](../add-jobs-from-sql/index.md#how-a-unique-key-is-made).

!!! warning "Use `f64`, not `f32`, in the arguments of a unique job"

    Rust widens an `f32` before it hashes the arguments, so `0.1` becomes `0.10000000149011612`. Blood sends `0.1`. The keys then differ, and the same job sent from both languages is stored twice without an error. Use `f64` in the job's Rust type too.

A refused duplicate fails with `awa.Error.Duplicate`. From `insert_all`, that means none of its jobs was added, even if only one was a duplicate. PostgreSQL then aborts the transaction it was in, as it does for `Invalid`, so wrap the insert in `conn.savepoint` to carry on.

### Upgrade from 0.7

The 0.7 client computed the key itself, from the arguments before `jsonb` changed them. From 0.8, a unique job whose arguments hold `-0.0` or a float of 10¹⁶ or more gets a different key. A job that the old client added keeps its old key, so the new client can add the same job again. The same happens if you go back to 0.7, and while both versions run. Other jobs keep their keys.

If a duplicate of such a job would do harm:

1. Stop the producers that add it.
2. Wait until the jobs they added no longer hold their keys. By default a job holds its key until it fails for good, is cancelled, or is [deleted after it completes](../configuration/index.md#retention-and-cleanup). With `period_seconds`, wait for the period to end.
3. Start the producers with the other version.

This doesn't make Blood agree with Rust or Python about these numbers. If they add the same jobs, send the number as text or as an integer from all of them.

## Retry deadlocks

Two transactions that each add several jobs can wait for each other's unique keys and queues, until PostgreSQL aborts one of them. To make that rare, add all of a transaction's jobs with one `insert_all`. It takes every unique key before it locks a queue, and gives way to another transaction that holds one. Several `insert` calls in one transaction don't, and can deadlock even with a single `insert` from another client.

Retry when this happens. The abort undoes everything in the transaction, so run all of it again, your own statements included, and not only the insert. Here `place_order` is a function that holds the whole `conn.tx` block:

```blood
for attempt in 1..4u32 {
    let again = try { place_order(mut conn)?; false } catch {
        awa.Error.Postgres(.Server(e)) if e.is_deadlock() && attempt < 3 => true
        _ => ?
    }
    if !again { break }
}
```

The retry can fail with `Duplicate`, if the other transaction added the same unique job.

## What it doesn't do

- Work jobs, or read, cancel or retry them.
- Link a job to the caller's trace. It never writes `awa:traceparent`.
- Connect over TLS to a server whose certificate your system doesn't trust, whatever the `sslmode`. Blood's `pg` checks the certificate even for `prefer`, its default, so install a private CA in the system's store or set `sslmode=disable`.
- Connect over IPv6, which Blood's `pg` doesn't support.
