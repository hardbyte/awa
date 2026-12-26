> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# ADR-059: An Early Preview of a Blood Client That Only Adds Jobs

## Status

Accepted

## Context

[Blood](https://github.com/anomalyco/blood) is a young systems language with a PostgreSQL driver of its own. Someone writing a service in it has no way to use Awa short of calling SQL functions by hand.

Adding a job by hand is harder than it looks. `awa.insert_job_compat` takes care of storage routing, lanes, shards and wake-ups, but it leaves these to the caller:

- the `unique_key`, a BLAKE3 hash over the kind, queue, period and arguments, where the arguments are hashed in exactly the form Rust's `serde_json` prints them
- the period bucket and the `awa:unique_until` metadata that goes with it
- the initial state, the unique-state mask and the JSON depth limit

A client that gets the first one wrong fails quietly: the job is stored, and a duplicate from another language is stored beside it.

[#342](https://github.com/hardbyte/awa/issues/342) plans `awa.insert_job(...)`, which gives producers in any language a cleaner contract. It has moved to 0.8, and it puts official client libraries for other languages out of scope. Until it ships, the [stability policy](../../stability/index.md) covers `insert_job_compat` as the SQL producer contract. The 0.7 roadmap says that the SQL enqueue functions aren't stable in 0.7; the policy is the normative document, so this decision relies on the policy.

A trial client in Blood worked: a Rust worker finished every job it added, Rust refused a duplicate of its unique job, and 2,000 generated keys matched. That leaves the question of whether to publish it and on what terms.

## Decision

**Ship the client as an early preview in 0.7.** It lives in `awa-blood/` and is installed from an Awa release tag. Blood has no package registry, so there is no artifact to publish and no release step to add.

**It only adds jobs.** It covers single inserts, batches in one round trip, scheduling, metadata, tags, ordering keys, unique jobs with or without a period, and the caller's own transactions. It calls `insert_job_compat` and nothing else.

**It carries no compatibility promise.** Any release, patches included, may change it, move it to a newer Blood, or remove it. The deprecation policy doesn't apply. The documentation says so wherever the client appears, along with Blood being pre-alpha and its cryptography, SCRAM sign-in included, being unaudited. Users decide whether that suits them.

**It can't hold up Awa.** Its checks run in a workflow of their own, on one pinned Blood release, and are not part of the CI run that a release requires. If a change to Awa breaks the client and the fix isn't quick, the change goes ahead.

**Unique keys get shared test vectors.** `awa-model/tests/fixtures/unique_key_vectors.jsonl` holds 300 keys. A Rust test holds Awa to them and a Blood test holds the client to them. The Rust test does run in the main CI, because a key that changes breaks deduplication for every client during a rolling upgrade, whether or not Blood is involved.

**#342's scope otherwise stands.** This is one exception, not a policy of official clients. It doesn't make `insert_job_compat` a longer commitment than the stability policy already does, and the client moves to `awa.insert_job` when that ships.

## Alternatives

**Document the SQL function and ship no client.** This is what #342 asks for, and it is right for languages in general. The key derivation is the part people would get wrong, and prose doesn't test it.

**Keep the client in its own repository.** It would be plainer that Awa doesn't support it. But the client depends on details that change with Awa, and only a check in this repository notices when one does.

**Wait for `awa.insert_job` in 0.8.** The client would be smaller. The preview exists to learn whether anyone wants it, and that doesn't need the final contract.

**Include a worker.** SQL offers claiming and `assert_attempt`, but completion, retries, heartbeats, claimer leases and cursor advances are statements that the Rust runtime builds, and they change between releases. A second implementation of them would put jobs at risk for users who never touch Blood. [ADR-042](../042-caller-owned-finalization-transactions/index.md)'s `complete_job` would remove part of that.

**Bind Awa's Rust code through Blood's C interface**, as the Python package does. That would bring a worker and remove the second key implementation. It would also bring Tokio, a second connection pool and a compiled library per platform, and inserts could no longer join a transaction on the caller's `pg` connection.

## Consequences

- Blood programs can add a job in the same transaction as their own rows, and a Rust or Python worker runs it.
- Awa has a second implementation of the key derivation and the producer's limits to keep in step. The vectors and the end-to-end test show when it falls behind.
- The vectors serve any other producer too, and are a start on the conformance artifacts #342 asks for.
- Moving to a newer Blood is manual, and may need source changes each time while the language is pre-alpha.
- The client doesn't propagate traces ([ADR-039](../039-trace-propagation/index.md)), and a batch that shares unique keys or shards with another can deadlock, in which case PostgreSQL aborts one of them.

**What would change its status.** It becomes a supported surface, with a row of promises in the stability policy, once `awa.insert_job` has shipped, Blood has a stable release with reviewed cryptography, and people use it. It is removed if keeping it working costs more than an occasional small fix, or if nobody has said they use it by the time 0.8 is prepared.
