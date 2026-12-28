> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# ADR-002: BLAKE3 Truncated to 16 Bytes for Unique Key Hashing

## Status

Accepted

## Context

Awa supports job deduplication via a uniqueness constraint (PRD section 6.6). When a job is inserted with `UniqueOpts`, a `unique_key` is computed from a combination of: kind, optional queue, optional args (canonical JSON), and optional time-period bucket. This key is stored as `BYTEA` and enforced by a trigger-managed uniqueness claims table in Postgres.

The hash function must satisfy:

1. **Deterministic across languages:** Rust and Python must produce identical keys for identical inputs. Awa has three locations that derive kind strings (proc-macro, `awa-model::kind`, `awa-python::args`) and the unique key computation runs in both Rust and Python.
2. **Low collision probability:** The system relies on hash uniqueness for correctness -- a collision means a legitimate job is rejected as a duplicate.
3. **Fast:** Unique key computation runs in the insert hot path.
4. **Compact:** The key is stored per-row and indexed; smaller is better for index performance.

Alternatives considered:

- **FNV-1a (64-bit):** Fast but only 64 bits. Birthday bound at ~2^32 (4 billion) insertions gives a 50% collision probability. For a queue processing millions of jobs per day, this is uncomfortably close.
- **SHA-256 (32 bytes):** Well-established, available everywhere, but 32 bytes per row is larger than necessary. Also slower than BLAKE3 by a factor of ~3-6x on modern hardware.
- **BLAKE3 full output (32 bytes):** Overkill for this use case. The birthday bound at 256 bits is astronomically high.

## Decision

Use BLAKE3 truncated to 16 bytes (128 bits) for unique key computation.

### Exact key bytes

Every client must compute the same key for the same job, in every version of awa and whatever else is in the application's build. So the bytes are defined here, and not by what a JSON library prints.

The key is the first 16 bytes of the BLAKE3 hash of these, joined with one zero byte between each:

1. the job kind, in UTF-8
2. the queue, in UTF-8, if the key is by queue
3. the job's args as canonical JSON, if the key is by args
4. the period bucket as a signed 64-bit little-endian integer, if the key has one

Canonical JSON is the args value written like this:

- **No whitespace**, and `null`, `true` and `false` as they are.
- **Objects** have their members sorted by key, comparing the keys' UTF-8 bytes. (Comparing UTF-16 code units, as JavaScript and Java do, gives a different order for characters past U+FFFF.) A repeated key keeps its last value. Members that are `null` stay.
- **Arrays** keep their order.
- **Strings** are UTF-8, with these escapes and no others: `\"`, `\\`, `\b`, `\t`, `\n`, `\f`, `\r`, and `\u00xx` in lower-case hex for the rest of U+0000 to U+001F. Text is not normalized.
- **Integers** from -2^63 to 2^64 - 1 are printed in decimal.
- **Every other number** is the nearest 64-bit float, printed with the fewest digits that read back as the same float: of those the closest, and of two equally close the one whose last digit is even. With *e* as the power of ten of the first digit, *e* from -5 to 15 is plain decimal with at least one digit on each side of the point (`0.00001`, `100.0`, `9999999999999998.0`). Any other *e* has one digit before the point, no `.0`, and an exponent with its sign and no padding (`1e+16`, `1.5e-7`). An integer and a float are different values: `1` and `1.0` give different keys.

The rules describe a value, not the text it came in. A client that takes JSON text from its caller first reads it, so `1e2` and `100.0` are the same. A 32-bit float is widened to 64 bits first: Rust's `0.1f32` is `0.10000000149011612`, and doesn't match a Python job with `0.1`. (The one exception is a Rust build with `arbitrary_precision`, where `serde_json` turns `0.1f32` into `0.1` before awa sees it, in the stored args too. Use `f64` in args that decide uniqueness.)

This is what `serde_json` 1.0.147 and later prints by default. Every Python wheel since 0.5.0 has hashed it too, except that those before 0.7.0-alpha.2 turned an integer from 2^63 to 2^64 - 1 into a float first. awa writes it itself (`awa-model/src/canonical_json.rs`), because an application's build can change what `serde_json` prints: its `preserve_order` feature keeps members in insertion order, `arbitrary_precision` keeps numbers as they were spelled, and releases before 1.0.147 print `1e16` where later ones print `1e+16`. Up to 0.7.0-rc.1 each of those changed the key.

Two files of vectors hold every client to this, and are part of the contract:

- `awa-model/tests/fixtures/unique_key_vectors.jsonl`: 300 generated cases
- `awa-model/tests/fixtures/unique_key_edge_cases.jsonl`: a case for each rule, which says why it is there

Rust and Python check both in CI, and Rust again with `preserve_order` and `arbitrary_precision` on. The keys in them don't change: a key that did would no longer match the ones that stored jobs hold.

### Birthday Bound Analysis

At 128 bits, the birthday bound is approximately 2^64 (~18.4 quintillion). To reach a 50% collision probability, you would need ~2^64 unique jobs. Even at 1 million jobs per second, it would take ~584,000 years to reach this threshold. At 10,000 jobs per second (a more realistic ceiling for a Postgres-backed queue), the timeline exceeds 58 million years.

For reference, at 16 bytes the probability of at least one collision among `n` keys is approximately `n^2 / (2 * 2^128)`:

| Jobs                  | Collision probability |
| --------------------- | --------------------- |
| 1 billion (10^9)      | ~1.5 x 10^-21         |
| 1 trillion (10^12)    | ~1.5 x 10^-15         |
| 1 quadrillion (10^15) | ~1.5 x 10^-9          |

This is far beyond the operational lifetime of any job queue.

### Cross-Language Consistency

BLAKE3 has implementations for most languages, and Python's client computes its keys in awa's Rust code. [Exact key bytes](#exact-key-bytes) covers a client that computes them itself.

The zero bytes between fields prevent ambiguous concatenation (e.g., kind="ab" + queue="cd" vs kind="abc" + queue="d").

## Consequences

### Positive

- **16 bytes per row** is compact enough for excellent index performance. The `idx_awa_jobs_unique` claims index stays small.
- **BLAKE3 is fast:** ~3-6x faster than SHA-256, with SIMD acceleration on modern CPUs. Key computation adds negligible latency to inserts.
- **Birthday bound is astronomical:** 128 bits provides a collision probability that is effectively zero for any realistic workload.
- **Cross-language consistency:** Every client hashes the same defined bytes, verified by shared vectors.

### Negative

- **Additional dependency:** The `blake3` crate is added to `awa-model`. However, it has no transitive dependencies of concern and is widely used.
- **Not a standard cryptographic commitment:** BLAKE3 truncated to 128 bits is not suitable for adversarial collision resistance (an attacker with ~2^64 work could find a collision). This is irrelevant for Awa -- uniqueness keys are not security-critical, and the input space (job kind + args) is not adversarially controlled.
- **Truncation discards bits:** Using the full 256-bit output would be "safer," but the 16 extra bytes per row and per index entry are wasted storage for no practical benefit.

## Amendment: PostgreSQL computes the key too

This record placed the computation in the clients, because PostgreSQL has no BLAKE3. A producer in any other language then had to hash the key itself, and a mistake there is silent: its job is stored, and so is the duplicate from another client.

`awa.insert_job` therefore computes the key in PL/pgSQL, with BLAKE3 written out in migration v080. It costs the database about 0.04 ms for each 64 bytes hashed, against 0.3 ms for the insert itself. The Rust and Python clients still hash on their side, which keeps that work off the database for high-volume producers.

The three must agree byte for byte. SQL hashes the arguments as `jsonb` stores them, and `jsonb` drops how a number was written, so the keys differ for a whole number written with an exponent and for `-0.0`. [The contract](../../add-jobs-from-sql/index.md#how-a-unique-key-is-made) says so.

A second hash that PostgreSQL has built in, such as SHA-256, would have been simpler. But jobs added through it would not collide with those from Rust, Python and older releases, which is the point of the key.

## Relationship to ADR-057

[ADR-057](../057-unique-claim-lifetime/index.md) decides how long a key stays claimed.
