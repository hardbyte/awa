> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# ADR-057: A Unique Key Lasts as Long as Its Job, or Until a Chosen Period Ends

## Status

Accepted

## Context

`awa.job_unique_claims` maps a unique key to the job that owns it. Queue
storage kept that row in step with every state change, but queue prune removed
finished jobs by truncating their partitions and never touched the table
([#577](https://github.com/hardbyte/awa/issues/577)). The default
`UniqueOpts::states` includes `completed`, so a job inserted with the defaults
kept its key for ever. A later job with the same key was refused, and nobody
could find the job it was a duplicate of. The table grew by one row per unique
job.

Some applications want a key to outlast the job: "one report per customer per
hour". `by_period` looks like that, but it is only a number hashed into the
key. Awa never learned when the period ended, and the behaviour applications saw
came from the leak.

## Decision

**A claim belongs to its job.** Queue prune deletes the claims of the jobs it
removes, in the same transaction. Failed jobs carried forward under
[ADR-032](../032-failed-terminal-retention/index.md) keep theirs. Under the default
states a key is therefore free again once the completed job is pruned, which is
within seconds of finishing on a busy queue.

**A longer hold is asked for by name.** `InsertOpts::unique_for_period(unique,
period)`, `EnqueueRequest::unique_for_period`, and `period` in Python's
`unique_opts` hash the current fixed window into the key and record its end in
the reserved metadata key `awa:unique_until`. When prune removes the job before
the window ends, it keeps the claim and sets its `job_id` to minus that epoch
second.

**A sweep collects what is left.** The maintenance leader walks the claims in
key order, at most one second per cleanup tick, and rests for an hour after a
whole pass. It deletes holds whose period has ended and claims whose job is in
no storage of any schema. `awa storage release-unique-claims` runs the same pass
at once, and `--dry-run` counts.

## Why a negative job id

A column or a table for holds would need a migration, which the 0.6 line can't
take: its schema versions are already followed by 0.7's. A negative `job_id`
needs none, and job ids are positive, so every release's enqueue already treats
the row as another job's claim, so a fleet that mixes releases honours a hold
once it exists. Only a leader with this change creates one. If an older leader
prunes a job that has a period, the end of the period is lost with the job, and
a later sweep deletes the claim as an orphan. Periods are therefore reliable
from the first window that starts after every worker has the change.

Late collection of a hold is harmless. The window is part of the key, so no
later insert asks for the old one.

## Why the sweep is safe

A claim commits in the same transaction as its job, and every later move of the
job is one transaction, so a statement that sees the claim sees the job too.
`TRUNCATE` is the exception: a snapshot from before a prune finds the pruned
slot empty and does not find the failed jobs it carried forward. The sweep takes
`ACCESS SHARE` on the job tables before its snapshot, so no prune can commit
between the two. It checks every queue-storage schema in the database, since
they share the claims table. It deletes nothing if it finds one whose tables it
should not read, or one installed after it listed them.

`AwaUniqueClaimLifetime` models one key with its jobs, prune and two sweeps. A
retained job owns its key, a period accepts one job, and a pruned job leaves no
claim behind. Each of the release, the hold, the match on the job id, the
sweep's table lock and the claim check on a retry breaks one of these when
removed. `AwaBoundedLockWaits` checks that the sweep cannot deadlock a worker.

## Consequences

- Duplicates that the leak refused are now accepted. Applications that relied on
  it, with or without `by_period`, need `unique_for_period`.
- Prune waits for a claim another transaction has locked only up to its lock
  timeout, then reports `Blocked` and retries.
- Prune does more work: one indexed lookup and delete per unique job removed.
- On the deprecated canonical engine, row cleanup still releases the key when it
  deletes the job, whatever the period.
- Purging a failed job from the DLQ frees its key, even inside a period.
- Another tool that reads `awa.job_unique_claims.job_id` must expect negative
  values.
- Job ids are unique per schema, not per database. In a database with several
  queue-storage schemas, the sweep keeps an orphaned claim while another schema
  retains a job with the same id. Matching the key as well would need each
  row's body, and keeping a claim too long is the safe error.

## Alternatives considered

- **Carry the finished job forward until its period ends**, as ADR-032 does for
  failures. Every turn of the ring would rewrite every such job.
- **Leave `completed` out of the default states.** It fixes the leak for the
  defaults only, and removes the short protection that a retained completed job
  gives.
- **Infer the period from `by_period`.** Awa sees only a bucket number, and
  applications may put any number there.
