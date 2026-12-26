> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# ADR-059: Clients in Other Languages

## Status

Accepted. The first client under it is `awa-blood`, a preview.

Replaces the line in [#342](https://github.com/hardbyte/awa/issues/342) that puts official client libraries for other languages out of scope. The rest of #342 stands.

## Context

Awa has Rust and Python clients. A common fleet has a third language that only adds jobs: a Go, Node or JVM service that hands work to Rust or Python workers. #342 answers that with a SQL contract, `awa.insert_job(...)`, and no clients. It has moved to 0.8. Until it ships, the [stability policy](../../stability/index.md) covers `awa.insert_job_compat(...)` as the SQL producer contract. (The 0.7 roadmap calls the SQL enqueue functions unstable in 0.7. The policy is the normative document, so this decision follows it.)

The function takes care of storage routing, lanes, shards and wake-ups. It leaves these to the caller:

- the `unique_key`, a BLAKE3 hash over the kind, queue, period and arguments, where the arguments are hashed in exactly the form Rust's `serde_json` prints them ([ADR-002](../002-blake3-uniqueness/index.md))
- the period bucket, and the `awa:unique_until` metadata that goes with it ([ADR-057](../057-unique-claim-lifetime/index.md))
- the initial state, the unique-state mask and the JSON depth limit

A client that gets the key wrong fails quietly: its job is stored, and a duplicate from another language is stored beside it. A contract described in prose doesn't prevent that. Shared tests do.

Working jobs is a different size of problem. SQL offers claiming and `assert_attempt`, but completion, retries, heartbeats, claimer leases and cursor advances are statements the Rust runtime builds, and they change between releases.

So the question is not only whether to accept a client for one language. It is what any client must do, what users may expect of it, and what it may cost Awa.

## Decision

**Awa takes clients in other languages, at one of two levels.** A client starts as a preview.

| | Preview | Supported |
| --- | --- | --- |
| Compatibility | None. Any release, patches included, may change or remove it, and the deprecation policy doesn't apply. | Has its own row in the stability policy |
| CI | A workflow of its own, which can't hold up a release | Part of the CI run that a release requires |
| When a change to Awa breaks it | The change goes ahead, and the client is fixed afterwards or removed | The change waits for the client |
| Documentation | Marked as an early preview wherever it appears, with the language's own risks stated | Like Rust and Python |
| Today | Blood | Rust, Python |

Users decide whether a preview suits them. Awa's part is to say plainly what it is.

**A client adds jobs. A client that works them runs Awa's Rust runtime.** Python does this through PyO3, and another language can do it through a C interface. Nobody reimplements claiming, completion or rescue, because a mistake there puts every client's jobs at risk. This can be reconsidered when SQL has a covered worker surface, of which [ADR-042](../042-caller-owned-finalization-transactions/index.md)'s `complete_job` would be a part.

**What a preview needs before it is merged:**

1. It uses only the covered SQL producer contract, or Awa's Rust crates. It never touches storage tables.
2. It can add a job inside a transaction the caller already has open.
3. It passes the shared `unique_key` vectors, or gets its keys from Awa's Rust code.
4. A test in this repository has a real worker finish jobs that the client added, and has Rust refuse a duplicate of its unique job.
5. It lives in `awa-<language>/`, installs without a new step in Awa's release, and pins the toolchain it is tested with.
6. A guide says what it leaves out.
7. Someone has agreed to keep it working.

**The vectors belong to Awa, not to a client.** `awa-model/tests/fixtures/unique_key_vectors.jsonl` holds 300 keys, and a Rust test in the main CI holds Awa to them. A key that changes breaks deduplication between any two clients, and between two versions of one client during a rolling upgrade. When #342 ships, its concurrency-key and shard vectors join them, and producers move to `awa.insert_job`.

**A preview becomes supported** when `awa.insert_job` has shipped, the language and the libraries the client depends on have stable releases, people use the client, and its maintainer accepts the stability policy for it. That takes a change to the policy.

**A preview is removed** when it is broken and nobody has fixed it by the next release, when nobody maintains it, or when a minor release is prepared and nobody has said they use it.

**A client doesn't have to live here.** Anyone can build one in their own repository on the producer contract and the vectors, without asking.

## The first preview: Blood

[Blood](https://github.com/anomalyco/blood) is a young systems language with a PostgreSQL driver of its own. `awa-blood` covers single jobs, batches in one round trip, scheduling, metadata, tags, ordering keys, unique jobs with or without a period, and the caller's own transactions. It is a native client on `insert_job_compat` and has no worker. Blood installs it from an Awa release tag, because the language has no package registry.

Its own risks are that Blood is pre-alpha and its cryptography, SCRAM sign-in included, is unaudited. That rules out support until both change. It doesn't propagate traces ([ADR-039](../039-trace-propagation/index.md)). A batch that shares unique keys or shards with another can deadlock, in which case PostgreSQL aborts one of them.

## Alternatives

**Ship the contract and no clients**, as #342 proposed. This costs least, and it remains the answer for any language nobody steps up for. But each user would then write the key derivation again, which is the part that fails quietly.

**Keep every client in its own repository.** It would be plainer that Awa doesn't support them. But a client depends on details that change with Awa, and a check in this repository notices on the pull request that changes them.

**Give each language its own ADR.** The terms would drift apart, and each new language would reopen the same questions. A language now needs an ADR only if it departs from this one.

**Accept only supported clients.** Every client would then have to be ready for a compatibility promise on its first day. Awa would either refuse useful work or promise more than it can keep.

**Bind Awa's Rust code for every language.** There would be one implementation of the keys, and workers would come with it. It also brings Tokio, a second connection pool and a compiled library per platform, and an insert can't join a transaction on the caller's own connection without a bridge like [ADR-017](../017-python-transaction-bridging/index.md)'s. That is the right cost for a worker, and too much for a service that only adds jobs.

## Consequences

- A new language has a known path in, and its users can tell what they are getting.
- Each native client is another implementation of the key derivation and the producer's limits. The vectors and the worker test show when one falls behind.
- Previews add workflows and pull request noise. The rule that Awa's change goes first keeps that from becoming a veto.
- Users may lean on a preview despite the label, and removing one will cost them. Naming the removal conditions in advance is the mitigation.
- The conformance script #342 asks for has its first pieces: the vectors, and a worker test to copy.
