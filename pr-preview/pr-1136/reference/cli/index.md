> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# CLI command map

The CLI is the migration and operations surface for AWA. The command itself is the exact reference for the installed version:

```bash
awa --help
awa <command> --help
```

| Command | Purpose |
| --- | --- |
| `migrate` | Apply AWA schema migrations |
| `health` | Check database and runtime health |
| `job` | List, inspect, dump, retry, cancel, or discard jobs |
| `queue` | Inspect queue statistics and runtime overrides |
| `dlq` | Inspect, redrive, or purge retained terminal failures |
| `batch-ops` | Operate on a selected set of jobs |
| `cron` | Inspect and manage periodic jobs |
| `storage` | Inspect or administer queue-storage transitions |
| `callbacks` | Run the callback receiver and administer callback state |
| `serve` | Host the web dashboard and admin API |
| `context` | Print shell or agent-oriented operational context |

## Connection options

Use `--database-url` or `DATABASE_URL`. Commands that mutate state can require stronger privileges than read-only inspection; use the [security guide](../../security/index.md) to split migration, runtime, maintenance, and observer roles.

```bash
awa --database-url "$DATABASE_URL" job list --queue payments
awa --database-url "$DATABASE_URL" job dump 42
awa --database-url "$DATABASE_URL" queue stats
```

The web UI started by `awa serve` is read-only when PostgreSQL reports a read-only transaction or when the command receives `--read-only`.

## Waiting for running jobs to finish

`awa queue await-drain` waits until no job is running and then exits 0, for a deploy or an upgrade window. Pause the queues or stop the producers first; the command only watches.

```bash
awa queue pause payments
awa queue await-drain --queue payments --timeout 600
```

| Option | Effect |
|---|---|
| `--queue <name>` | Watch only this queue. Repeat it for several. Default: every queue. |
| `--timeout <seconds>` | Exit 2 if watched jobs are left after this long. Default: no limit. |
| `--ready` | Also wait until no job is ready to run or waiting for a retry. |
| `--waiting-external` | Also wait until no job is waiting for an external callback. |
| `--poll-interval <seconds>` | Time between two readings. Default: 2. |

It reports what is left on stderr each time the counts change, and prints `drained` once two readings in a row show nothing left. Scheduled jobs never hold it.

A name given to `--queue` also covers that queue's stripes (`payments#1`). It doesn't cover the partitions of a `PartitionedQueue`, which are queues of their own: name each one (`--queue payments --queue payments__p1`). A queue that doesn't exist counts as drained, with a warning on stderr.
