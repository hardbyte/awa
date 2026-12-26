> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Blood Getting Started (early preview)

This guide adds a job to an AWA queue from [Blood](https://github.com/anomalyco/blood), in the same transaction as a row of your own.

!!! warning "Early preview"

    The Blood client only adds jobs, and it may change or be removed in any release: the [stability policy](../stability/index.md) doesn't cover it. Blood is pre-alpha, and its cryptography, which signs in to PostgreSQL, is unaudited. Decide for yourself whether that suits what you're building. [ADR-059](../adr/059-clients-in-other-languages/index.md) explains the terms for every preview client.

## Prerequisites

- PostgreSQL 15 or newer, and a database URL exported as `DATABASE_URL`
- Blood 0.0.23, the one release the client is tested with, and Clang 16 or newer
- The AWA schema, from [`awa migrate`](../start/cli/index.md) or a Rust or Python application
- A [Rust](../getting-started-rust/index.md) or [Python](../getting-started-python/index.md) worker to run the jobs

## 1. Create a project

```bash
blood new shop
cd shop
```

Replace `package.blood`. Use the tag of an AWA release from 0.7.0 on, the same one your workers run:

```blood
Package {
    name: "shop"
    entry: "shop.main"
    deps: [
        Dep {
            name: "awa"
            source: .Git { url: "https://github.com/hardbyte/awa.git", tag: "v0.7.0", path: "awa-blood" }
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
| `unique` | Refuses a job while an equal one holds its key, and can hold the key until a period ends. Rust and Blood compute the same key. |
| `ordering_key` | Keeps order when the queue has several [enqueue shards](../configuration/index.md) |

A refused duplicate fails with `awa.Error.Duplicate`. PostgreSQL then aborts the transaction it was in, so wrap the insert in `conn.savepoint` to carry on.

`awa.insert_all` adds jobs made with `awa.prepare` in one round trip, all or none. It locks queues and priorities in a fixed order, but not unique keys or shards. Two batches that share those can deadlock, and PostgreSQL aborts one of them.

## What it doesn't do

- Work jobs, or read, cancel or retry them.
- Link a job to the caller's trace. It never writes `awa:traceparent`.
- Match unique keys with a Rust application whose build turns on `serde_json`'s `preserve_order` feature, which changes the keys that application computes.
- Connect over IPv6, which Blood's `pg` doesn't support.

TLS connections and queues with more than one enqueue shard should work but aren't tested.
