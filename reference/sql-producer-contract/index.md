> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# SQL producer contract

To add one job from an application, call [`awa.insert_job`](../../add-jobs-from-sql/index.md). It works out the state, the unique key and the limits for you. AWA 0.7.0 adds it, with schema version 80; 0.6 and rc.1 don't have it.

This page describes the two functions beneath it, which leave those to the caller. Use them to add many jobs at once, to support an older schema, or to compute keys in your own client. The [stability policy](../../stability/index.md#surfaces) covers them, and AWA's [clients for other languages](../../start/index.md) are built on them.

Both functions run in the caller's transaction, so a job commits or rolls back with the rest of it. Workers are woken when it commits.

## Add one job

```sql
SELECT id, state::text, run_at
FROM awa.insert_job_compat(
    $1::text,                   -- kind
    $2::text,                   -- queue
    $3::jsonb,                  -- args
    $4::text::awa.job_state,    -- state: 'available', or 'scheduled' with a run_at
    $5::smallint,               -- priority
    $6::smallint,               -- max_attempts
    $7::timestamptz,            -- run_at, or NULL
    $8::jsonb,                  -- metadata
    $9::text[],                 -- tags
    $10::bytea,                 -- unique_key, or NULL
    $11::text::bit(8),          -- unique_states, or NULL
    $12::bytea                  -- ordering_key, or NULL
)
```

## Add many jobs

```sql
SELECT id, state::text, run_at
FROM awa.insert_jobs_compat_batch(
    $1::text[],                 -- kind
    $2::text[],                 -- queue
    $3::jsonb[],                -- args
    $4::text[],                 -- state: 'available', or 'scheduled' with a run_at
    $5::smallint[],             -- priority
    $6::smallint[],             -- max_attempts
    $7::timestamptz[],          -- run_at, or NULL
    $8::jsonb[],                -- metadata
    $9::jsonb[],                -- tags: one JSON array of strings per job
    $10::bytea[],               -- unique_key, or NULL
    $11::text[],                -- unique_states, or NULL
    $12::text[],                -- hash of the ordering_key, or NULL
    $13::boolean                -- true leaves out jobs whose unique_key is taken
)
```

Each array has one element per job. Rows come back in the order given.

Prefer this function to several single inserts, `awa.insert_job` included, whenever a transaction adds more than one job. It takes every unique key before it locks a queue, and gives way to a transaction that holds one of them. Separate calls in one transaction hold a queue while they wait for the next key, which can deadlock with a single insert elsewhere. A few [deadlocks remain possible](../../migration-notes-0.7/index.md#v057-batch-inserts-give-way-to-per-row-producers), so still retry the whole transaction on `40P01`.

It is covered from schema version 57, or AWA 0.6.16 on the 0.6 line. The function is older, but gives way only from there. Before version 74, either function fails for a queue name longer than 59 bytes, and a batch then adds none of its jobs.

The casts let a driver send every value as text. Both functions return a row of `awa.jobs`, so select the columns you need: drivers often can't read `awa.job_state` unless it is cast.

## Values

| Value | Rule |
| --- | --- |
| kind, queue | At most 200 characters. The kind must match the worker's name for the job. |
| priority | 1 (first) to 4. AWA's clients default to 2. |
| max_attempts | 1 to 1000. AWA's clients default to 25. |
| state, run_at | `scheduled` with a `run_at` for a later job. Otherwise `available` and NULL. |
| tags | At most 20 |
| args, metadata | No `\u0000`. **SQL doesn't check the next two, so the client must:** metadata is an object, and neither nests more than 100 levels deep. From about 128 levels a worker can't read the JSON, and fails the job. Before 0.6.22 and 0.7.0, the job stopped its whole queue. |
| unique_key, unique_states | [Below](#unique-keys). Set both or neither. |
| ordering_key | Any bytes. Available jobs that share it and a priority are claimed in the order they were added, though workers can run them at the same time and finish them in another. This also holds on a queue with several [enqueue shards](../../configuration/index.md#sharding-the-enqueue-head-per-queue). A scheduled or retried job doesn't keep its key, so it can join another shard when it falls due. The batch function takes [its hash](#ordering-keys) instead. |

Metadata keys that start with `awa:` are [reserved](../../stability/index.md).

## Errors

| SQLSTATE | Meaning |
| --- | --- |
| `23505` | The unique key is taken. A batch then adds nothing, unless its last argument is true. |
| `23514` | A value is outside the limits above |
| `22023` | The state isn't allowed, or the arrays differ in length. An empty kind array adds nothing, whatever the others hold. |
| `22004` | A required array element is NULL |
| `22P02`, `22P05` | The JSON is malformed, or has a `\u0000` |
| `40P01` | Deadlock. Run the whole transaction again. |

Any error aborts the caller's transaction. To carry on after a duplicate, insert inside a savepoint.

## Unique keys

`unique_key` is the first 16 bytes of a BLAKE3 hash over these parts, in this order:

1. The kind
2. A zero byte and the queue, if the key covers the queue
3. A zero byte and the arguments as [canonical JSON](#canonical-json), if the key covers the arguments
4. A zero byte and the period's number as a signed 64-bit little-endian integer, if the key is for a period

A period's number is the Unix time in seconds divided by the period's length, rounded down. To keep the key taken until the period ends, even after the job is finished and pruned, also set the metadata key `awa:unique_until` to the Unix second at which it ends ([ADR-057](../../adr/057-unique-claim-lifetime/index.md)).

`unique_states` lists the states in which the job holds its key, as eight `0` or `1` characters: scheduled, available, running, completed, retryable, failed, cancelled, waiting_external. AWA's clients default to `11111000`.

**A wrong key fails silently.** The job is stored, and so is its duplicate from another language. `awa.insert_job` computes the key itself, from the arguments as `jsonb` stores them, which [changes a few numbers](../../add-jobs-from-sql/index.md#how-a-unique-key-is-made). If you compute it, test every client against the [vectors](#test-vectors).

### Canonical JSON

The hashed text is the job's arguments as JSON, without spaces. [ADR-002](../../adr/002-blake3-uniqueness/index.md#exact-key-bytes) has the exact rules. In short:

- **Object keys** are sorted by their UTF-8 bytes. JavaScript and Java compare UTF-16 units, which orders some characters differently, and JavaScript puts keys such as `"2"` and `"10"` in numeric order.
- **Integers** from the smallest `i64` to the largest `u64` are printed in full. JavaScript's `number` loses digits above 2^53.
- **Floats** always look like floats: a whole number in an `f64` field is `1.0`, and `-0.0` keeps its sign. The digits are the shortest that read back as the same `f64`. Exponents are used from `1e+16` up and from `1e-6` down.
- **Strings** escape only `"`, `\` and characters below U+0020. Those are `\b`, `\t`, `\n`, `\f`, `\r`, or four lowercase hex digits after `\u`. Nothing is normalized.

A client must also print its own types as the worker's Rust types print:

| Rust type | Prints |
| --- | --- |
| `f32` | Widened to `f64`, so `0.1` is `0.10000000149011612`. Use `f64` in unique jobs. |
| `f64` that is NaN or infinite | `null` |
| `Option` that is `None` | `null`, unless the field has `skip_serializing_if` |
| `DateTime<Utc>` | `2026-01-01T00:00:00Z`, with 3, 6 or 9 decimals only when they aren't all zero. JavaScript's `Date` always writes 3. |
| `Vec<u8>` | An array of numbers |

!!! warning "Applications before 0.7 can disagree"

    AWA writes this JSON itself from 0.7. Before that, it hashed what the application's `serde_json` printed, which differs when a build turns on the `preserve_order` or `arbitrary_precision` feature, or has a version before 1.0.147. The 0.6 Python client also hashed integers from 2^63 up as floats. [Which keys change in 0.7](../../upgrade-0.6-to-0.7/index.md#unique-keys-that-change) lists the cases.

## Ordering keys

The batch function takes a 64-bit hash of the ordering key, as decimal text. Start from 14695981039346656037. For each byte, multiply by 1099511628211 and add the byte, keeping the low 64 bits. `insert_job_compat` takes the key itself and computes the same hash, so a key gets the same shard from either.

## Test vectors

These files are in [`awa-model/tests/fixtures`](https://github.com/hardbyte/awa/tree/main/awa-model/tests/fixtures), one JSON object per line. AWA's own tests hold its Rust code to them.

| File | Checks |
| --- | --- |
| `unique_key_vectors.jsonl` | Canonical JSON and the hash, starting from JSON text |
| `unique_key_edge_cases.jsonl` | The same, with a case for each rule that says why it is there |
| `typed_args_vectors.jsonl` | How values of each Rust type print. Build each one from your language's own types, not from its JSON. |
| `ordering_key_vectors.jsonl` | The ordering key hash, and its shard out of 64 |

A client in this repository also needs an example program that adds a fixed set of jobs. [`other_language_client_test.rs`](https://github.com/hardbyte/awa/blob/main/awa/tests/other_language_client_test.rs) and [`test_other_language_client.py`](https://github.com/hardbyte/awa/blob/main/awa-python/tests/test_other_language_client.py) run a real worker on them. [ADR-059](../../adr/059-clients-in-other-languages/index.md) lists what else it needs.
