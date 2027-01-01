> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# ADR-059: Clients in Other Languages

## Status

Accepted

## Context

Awa has Rust and Python clients. Many fleets have a third language that only adds jobs: a Go, Node or JVM service that hands work to Rust or Python workers. Awa's answer so far has been a SQL producer contract, covered by the [stability policy](../../stability/index.md), and no client libraries beyond its own two.

A SQL function takes care of storage routing, lanes, shards and wake-ups, but adding a job correctly can take more than one call. Whatever the contract leaves to the caller, every client has to repeat exactly. The `unique_key` is the clearest case. It is a hash over the kind, queue, period and arguments ([ADR-002](../002-blake3-uniqueness/index.md)), and the arguments are hashed in one exact JSON form. A client that computes it differently fails quietly: its job is stored, and a duplicate from another language is stored beside it. A contract described in prose doesn't prevent that. Shared tests do.

Working jobs is a different size of problem. SQL offers claiming and `assert_attempt`, but completion, retries, heartbeats, claimer leases and cursor advances are statements the Rust runtime builds, and they change between releases.

A language community that wants a client needs to know what it must do, users need to know what they may rely on, and Awa needs a limit on what each one costs.

## Decision

**Awa takes clients in other languages, at one of two levels.** A client starts as a preview.

| | Preview | Supported |
| --- | --- | --- |
| Compatibility | None. Any release, patches included, may change or remove it, and the deprecation policy doesn't apply. | Has its own row in the stability policy |
| CI | A workflow of its own, which can't hold up a release | Part of the CI run that a release requires |
| When a change to Awa breaks it | The change goes ahead, and the client is fixed afterwards or removed | The change waits for the client |
| Documentation | Marked as an early preview wherever it appears, with the language's own risks stated | Like Rust and Python |

Rust and Python are supported. The [client table](../../start/index.md) lists the previews. Users decide whether a preview suits them, and Awa's part is to say plainly what it is.

**Awa's Rust code claims and finishes every job.** Nobody reimplements claiming, completion or rescue, because a mistake there puts every client's jobs at risk. A handler in another language has two ways to run:

- **Over HTTP, without a client.** A Rust process claims each job, and [`HttpWorker`](../018-http-worker/index.md) posts it to a URL. The handler can be in any language and needs no database access. It can succeed, fail or be retried, but it can't snooze or report progress, and it isn't told when its job is cancelled. Awa ships nothing for the language, so the levels above don't apply.
- **In a client that runs the Rust runtime.** Python does this through PyO3, and another language can do it through a C interface. It can offer everything the runtime does, and needs a compiled library for each platform. Any other client only adds jobs.

A worker written against SQL can be reconsidered when SQL has a covered surface for the whole life of an attempt, from claim to rescue, and shared tests that hold every worker to it. [ADR-042](../042-caller-owned-finalization-transactions/index.md)'s `complete_job` would be a part of that.

**What a preview needs before it is merged:**

1. It uses only the covered SQL producer contract, or Awa's Rust crates. It never touches storage tables.
2. It can add a job inside a transaction the caller already has open.
3. Its unique keys come from Awa's own code, in SQL or Rust, or pass the shared vectors.
4. A test in this repository has a real worker finish jobs that the client added, and has Rust refuse a duplicate of its unique job.
5. It lives in `awa-<language>/`, installs without a new step in Awa's release, and pins the toolchain it is tested with.
6. A guide says what it leaves out.
7. Someone has agreed to keep it working.

**The less a client has to repeat, the better.** Work moves into the SQL contract where it can, and clients follow. `awa.insert_job` is the intended form of that contract. A client may start on `awa.insert_job_compat` and `awa.insert_jobs_compat_batch` for as long as the stability policy covers them, and moves over once `awa.insert_job` is available.

**The vectors belong to Awa, not to a client.** [ADR-002](../002-blake3-uniqueness/index.md#exact-key-bytes) defines the bytes of a unique key. The vectors live in `awa-model/tests/fixtures`, and the main CI holds Awa to them. The [contract page](../../reference/sql-producer-contract/index.md) describes each file. A key that changes breaks deduplication between any two clients, and between two versions of one client during a rolling upgrade. Any other value that clients must compute alike gets vectors too.

**A preview becomes supported** when it uses `awa.insert_job`, the language and the libraries the client depends on have stable releases, people use the client, and its maintainer accepts the stability policy for it. That takes a change to the policy.

**A preview is removed** when it is broken and nobody has fixed it by the next release, when nobody maintains it, or when a minor release is prepared and nobody has said they use it.

**A client doesn't have to live here.** Anyone can build one in their own repository on the producer contract and the vectors, without asking.

## Alternatives

**Ship the contract and no clients.** This costs least, and it remains the answer for any language nobody steps up for. But every user then writes the same code around the contract, and tests it alone.

**Keep every client in its own repository.** It would be plainer that Awa doesn't support them. But a client depends on details that change with Awa, and a check in this repository notices on the pull request that changes them.

**Give each language its own ADR.** The terms would drift apart, and each new language would reopen the same questions. A language now needs an ADR only if it departs from this one.

**Accept only supported clients.** Every client would then have to be ready for a compatibility promise on its first day. Awa would either refuse useful work or promise more than it can keep.

**Bind Awa's Rust code for every language.** There would be one implementation, and workers would come with it. It also brings Tokio, a second connection pool and a compiled library per platform, and an insert can't join a transaction on the caller's own connection without a bridge like [ADR-017](../017-python-transaction-bridging/index.md)'s. That is the right cost for a worker, and too much for a service that only adds jobs.

## Consequences

- A new language has a known path in, and its users can tell what they are getting.
- A language can have handlers before it has a client, but somebody has to run a small Rust program beside them.
- Each native client is another implementation of whatever the contract leaves to the caller. The vectors and the worker test show when one falls behind.
- Previews add workflows and pull request noise. The rule that Awa's change goes first keeps that from becoming a veto.
- Users may lean on a preview despite the label, and removing one will cost them. Naming the removal conditions in advance is the mitigation.
