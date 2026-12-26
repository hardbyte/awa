> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# ADR-034: Job dependencies (single-parent A→B on ADR-029)

## Status

Proposed, not planned. [#14](https://github.com/hardbyte/awa/issues/14) is closed until someone needs declared dependencies; [durable follow-up jobs](../../lifecycle-hooks/index.md#durable-follow-up-jobs-on__enqueue) cover "when A completes, run B" when A finishes through a worker `Client`. They do not run when A is completed by the callback-only receiver (see [ADR-027](../027-callback-ingress-surface/index.md#lifecycle-hooks)). The notes below are kept for that case.

## Context

"Run B after A completes" currently requires the handler to insert the next job manually.
ADR-029 already delivers transactional follow-up enqueues atomically with the parent's guarded
finalization — the mechanism exists; what is missing is a declarative parking state and a
failure policy.

## Decision (to be developed)

- `InsertOpts::after(JobRef)` parks B in the deferred backlog in a `waiting_on` state.
- A's guarded finalization transactionally promotes B (success) or applies B's declared
  `on_parent_failure` policy: `Cancel` (default) | `EnqueueWithContext` | `Discard`.
- Exactly one parent. Fan-in, fan-out, DAGs, and workflow state are **non-goals** (the PRD's
  "not a workflow engine" boundary; #81 guards it). Fan-out here means a parent releasing a
  group of dependents that is tracked as a set. Independent follow-ups enqueued in one
  transaction, by ADR-029 specs or ADR-046 staging, are not fan-out in this sense: nothing
  tracks them as a group.
- TLA+ witness required for the promote-on-finalize race (parent finalizes concurrently with
  child cancel).

## Relationship to other ADRs

Builds directly on ADR-029 (transactional follow-up jobs); composes with ADR-019 deferred
storage; bounded by the ADR/PRD workflow non-goal.
