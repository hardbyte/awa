> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# Batching

Every statement AWA sends costs a round trip, and every transaction that commits costs a WAL flush. At thousands of jobs a second those fixed costs dominate, so AWA handles jobs in groups at the three points where a job touches the database most.

<div class="awa-diagram" markdown>
![Enqueue writes many jobs in one statement, a claim takes up to 512 jobs with one shared receipt row, and completions are written in one statement per shard batch](../../assets/how-it-works/batching.svg)
</div>

Batching changes how many jobs share a statement, not what happens to each one. Every job in a batch still gets its own lane position, its own `run_lease` and its own outcome, and every write for an attempt is still checked against that attempt's `run_lease`.

## Enqueue: many jobs, one statement

A batch insert writes all its jobs in one statement, so they commit or roll back together. Whether that is the caller's transaction depends on the API: the compatibility functions run in a transaction you pass them, while the direct queue-storage path opens and commits its own. It reserves each [lane](../lanes-and-claiming/index.md) it touches once for the whole batch, in a fixed lane order, so two batches that share lanes cannot lock them in opposite orders.

| API | Path | Transaction | Use it for |
| --- | --- | --- | --- |
| `QueueStorage::enqueue_params_copy` (Rust), `enqueue_many_copy` (Python) | writes straight into queue storage; array insert below 2,048 rows, `COPY` from there up | its own, committed before it returns | bulk producers that do not need to commit with other writes |
| `insert_many_copy`, `insert_many_skip_unique_conflicts` | the batch insert function, skipping unique-key conflicts in the same statement | the caller's | batches that commit with the business write |
| `insert_many` (Rust), `Transaction.insert_many` (Python) | the batch insert function; a unique-key conflict fails the batch | the caller's | batches that must land whole |

To enqueue in the same transaction as a business write, use an API that takes your transaction; see [transactional enqueue](../transactional-enqueue/index.md). The lane locks a batch takes are held until its transaction commits. A large batch in a long transaction holds every lane it touched for that long, and other producers on those lanes wait behind it. Commit large batches promptly, or split them.

`insert_many` and `insert_many_skip_unique_conflicts` send the whole batch in one message, so its payloads must total less than 1 GB. A larger batch fails with a validation error before anything is sent.

Memory runs out sooner than that. While the batch runs, the PostgreSQL backend needs 10 to 20 times the payload (1 to 2 GB for a 100 MB batch), and the client about four times. A PostgreSQL server that runs out of memory can restart, which breaks every connection. Keep one batch to tens of megabytes. For more, use `insert_many_copy`: with 10,000 or 100,000 rows and the same 100 MB, the backend needed under 150 MB.

On Linux with glibc, a Python client returns the memory that a batch of 500 jobs or more used to the system soon after the batch ends: after one second, or after 100 times as long as it took the last time if that is longer. Between batches that follow each other closely, some of it stays in the process. Returning memory can pause the whole program, for longer the more memory it holds itself: 56 ms with 1 GB and 167 ms with 3 GB in one test. After a pass that takes more than 100 ms of CPU time, awa stops doing this for the life of the process. Rust programs choose their own allocator, and awa leaves it alone.

Direct producers must use the same queue-storage settings as the workers; see [Producer path choice](../../configuration/index.md#producer-path-choice).

## Claim: one round trip per batch

Before it claims, a dispatcher takes worker permits: one for each job it is prepared to run, up to `claim_batch_size` (512 by default). It then claims that many jobs in one transaction and writes one receipt row that lists them all. Every claimed job already has a worker waiting for it, so no claimed job sits in memory without capacity to run.

The jobs in one claim share a claim time, and therefore a deadline. A queue whose workers are mostly busy claims small batches, because it only has a few permits free; a queue with idle workers and a backlog claims in large ones.

A claim costs the database about the same for one job as for hundreds, so a dispatcher that is working through a backlog waits a moment for more of its workers to finish. It waits only after a claim that got every job it asked for, for up to about half the time that claim took and no more than about 2 ms, and not at all once every worker is free. A queue that keeps up with its jobs, or whose jobs run for longer than a claim takes, claims without this wait.

Lower `claim_batch_size` for a small queue where latency matters more than throughput. Each runtime also limits how many claims run at once (`max_concurrent_claims`, a quarter of the pool by default), so many queues polling together do not open hundreds of transactions.

## Complete: one write per shard batch

A finished attempt goes to completion shard `job_id mod AWA_COMPLETION_SHARDS`. Each shard collects attempts until 512 are waiting (`AWA_COMPLETION_BATCH_SIZE`) or 1 ms has passed since the first of them arrived (`AWA_COMPLETION_FLUSH_MS`), then writes them in one statement. For successful short jobs that statement closes their receipts and appends one compact terminal row for the whole batch.

The worker slot is freed when the handler returns, not when its completion commits, so a slow commit does not hold a worker. To bound memory, a runtime lets at most the larger of its worker capacity and `2 × batch size × shards` finished attempts wait to be written; beyond that, a handler that returns keeps its worker until a completion commits. A runtime whose completions fall behind therefore claims more slowly instead of piling up results.

If the database is unreachable, a finished attempt keeps its result and retries the write for up to two minutes; see [claims, receipts and leases](../claims-receipts-and-leases/index.md#when-a-worker-loses-the-database).

## Tuning

The defaults suit most workloads. Measure durable completions per second, end-to-end p99 and WAL bytes per completed job before and after any change.

| Setting | Default | Raise when | Lower when |
| --- | --- | --- | --- |
| `claim_batch_size` | 512 | rarely needed | a small queue needs low latency |
| `max_concurrent_claims` | a quarter of the pool, 4 to 64 | many hot queues share one runtime | the database shows lock-manager contention |
| `AWA_COMPLETION_SHARDS` | 1, or 4 at 512+ workers | one runtime has very high worker capacity | completions from many runtimes contend |
| `AWA_COMPLETION_BATCH_SIZE` | 512 | rarely needed | payloads are large and memory matters |
| `AWA_COMPLETION_FLUSH_MS` | 1 | rarely needed | rarely needed |

## Related

- [Scaling a hot queue](../scaling-a-hot-queue/index.md): when batching is not enough for one queue.
- [Configuration: queue storage tuning](../../configuration/index.md#queue-storage-tuning): every setting in detail.
