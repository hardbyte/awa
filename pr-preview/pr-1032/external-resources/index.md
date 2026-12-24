> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# External resources across a parked job

A job sometimes owns something outside Postgres for minutes or hours: a sandbox, a VM, a checkout volume. It provisions the resource, parks on an [external callback](../http-callbacks/index.md) while a person or another system replies, and must release the resource when the attempt ends, however it ends.

awa already fences its own state transitions by attempt. Each claim gives the attempt a new `run_lease`, and completion, retry, `register_callback` and the `_external` callback functions accept a `run_lease` and reject a stale one. Heartbeat, deadline and callback-timeout rescue move a dead or expired attempt to a new lease. This recipe extends that fencing to the application's own record of the resource.

The five cases below, and a crash between a release and its teardown, are executable: each is a test in [`awa/tests/external_resource_recipe_test.rs`](https://github.com/hardbyte/awa/blob/main/awa/tests/external_resource_recipe_test.rs), which also contains the ledger code this page describes.

## The ledger

Keep one row per job in an application table:

| Column | Meaning |
| --- | --- |
| `job_id` | The job that owns the resource. |
| `holder_lease` | The `run_lease` of the attempt that holds it. |
| `state` | `provisioning`, `active`, `suspending`, `suspended` or `released`. |
| `epoch` | Bumped by every transition. |
| `instance` | Which provider-side instance is live, bumped on each provision. |
| `lost` | Set when the provider reports this holder's current instance gone; cleared when a new one is provisioned. |

and a second table of teardowns that are owed, keyed by `(job_id, instance)`.

Every write is a compare-and-set on `holder_lease`, and on `epoch` where the writer acted on an earlier read. No lock is held across a call to the provider: the ledger records intent first, the provider call runs, and a later compare-and-set records the outcome or fails because someone else moved first. Any transition that gives up an instance, whether a release, a takeover or the start of a suspend, records the teardown as owed in the same transaction, and the row is deleted only after the provider confirms. A crash between the two leaves the owed row for the reaper, so the provider's delete must be idempotent.

- **Claim** before calling the provider: insert the row with the attempt's `run_lease` if there is none, otherwise lock it and take it over. Only a higher lease can take over. Inserting first makes a claim wait for a concurrent insert to commit, so a takeover always sees the state it replaces. If the previous holder left an instance `active`, the takeover records its teardown as owed and the new holder tears it down.
- **Ensure active** before each use: if the row is held by this lease and is not `active` or `released`, provision a new instance, bump `instance` and clear `lost`. Bump the epoch in either case, including when the instance is already `active`, so a suspender that read the row earlier fails its compare-and-set. If the row is `released` or held by another lease, the attempt has lost the resource and must stop, and must not report success.
- **Suspend** in two steps: `active` → `suspending` with a compare-and-set on the observed epoch, then the teardown, then `suspending` → `suspended` with a compare-and-set on the epoch the first step wrote.
- **Release** with a compare-and-set on the holder's lease. Releasing an `active` row records its instance's teardown as owed; tear it down and clear the owed row. A `suspending` row already owes its teardown, and a `provisioning` or `suspended` row has no live instance.

Provisioning is the one step the ledger cannot make atomic: an attempt can crash after the provider created an instance and before `ensure active` recorded it. Pass `(job_id, run_lease, instance)` to the provider as an idempotency key or a label, so a reaper can find instances the ledger never recorded. `ensure active` commits the new `instance` number before the provider call, so a retry of one create reuses the key and a replacement under the same lease, as in case 2, gets a new one. `(job_id, run_lease)` alone is not enough: a provider that deduplicates on it returns the instance being torn down to the replacement.

## Who releases

- **The handler**, on the success path, releases before it returns.
- **A `Rescued` [lifecycle hook](../lifecycle-hooks/index.md)** releases under `job.run_lease`, which is the rescued attempt's lease. Hooks are in-process and best-effort: one is skipped if the process that rescued the job exits first, and a backlog can drop events.
- **A reaper**, run as a [periodic job](../architecture/index.md#cron), is the backstop. It releases any entry whose holder is not the job's current attempt, meaning the job is not `running` or `waiting_external` on `holder_lease`, or no longer exists. It then finishes every teardown still owed. Cron enqueues one reaper job per tick across the fleet.

## The cases

### 1. The worker crashes after a resume

Rescue moves the attempt to `retryable`, and the next claim gives the job a new lease. The `Rescued` hook, or failing that the reaper, releases under the rescued lease. The crashed handler may still be running: its next `ensure active` finds the row `released` and stops, and its completion is rejected by awa's own lease check.

### 2. A resume arrives during teardown

The suspender commits `suspending` before it calls the provider. A handler resumed by `resume_external` then sees `suspending`, provisions a new instance and bumps the epoch. The suspender tears down only the instance it recorded, and its final compare-and-set fails, so it cannot mark the new instance suspended. If the resumed handler reacquires the `active` instance first, its epoch bump makes the suspender's first compare-and-set fail, and nothing is torn down. Neither side waits for the other.

### 3. Two replicas both decide to suspend

Both read the same epoch; one `active` → `suspending` compare-and-set wins and the other updates no row. The resource is torn down once. Running the reaper as a periodic job, rather than as a loop on every replica, also keeps the number of concurrent deciders low.

### 4. The resource dies while the job is parked

A parked attempt's resource is expected to be idle, so the reaper must not reap a `waiting_external` job for idleness. When it learns the resource is gone, it calls `retry_external(callback_id, run_lease)` under the parked attempt's lease, and releases only if that call ended the wait. If a resume won the race, `retry_external` finds no wait and the reaper leaves the entry for its next pass. If the retried attempt claims first, its takeover tears the lost instance down instead; either way it happens once. Provisioning the replacement clears `lost`, and a loss report names the holder and instance it describes, so later reaper passes and late reports for the old instance leave the healthy replacement alone. A late callback for the old wait is rejected, because the retry cleared it. Use `fail_external` instead when a lost resource should end the job.

### 5. Cleanup runs before the attempt saved its resource

The attempt claims the ledger row before it calls the provider, so a reaper that runs mid-provision sees an entry held by the job's current attempt and skips it. An entry left by a job that no longer exists is still reaped.

### 6. A releaser crashes before the teardown

The release committed the owed teardown with it, so the next reaper pass tears the instance down and clears the row, and a later pass finds nothing to do.

## Limits of this recipe

- Suspending while still waiting is application code here. awa keeps the job `waiting_external` throughout, and the ordering against `resume_external` comes only from the ledger's compare-and-set.
- The ledger check and the job's lease check run in separate transactions. Between the reaper reading the job and its compare-and-set, a new attempt can take the row over; the compare-and-set then fails harmlessly.
- A parked attempt holds its resource until the callback times out, so set `callback_timeout` to how long the resource may be held, not how long the reply may take, if those differ.
- If an outer orchestrator, such as a workflow engine, also tracks liveness with its own heartbeats and timeouts, choose one of them to own liveness. Two systems with different timeouts reproduce cases 2 and 4.

[#920](https://github.com/hardbyte/awa/issues/920) tracks a typed fence handle and a suspend-while-waiting hook that would move the ledger's guarantees into awa.
