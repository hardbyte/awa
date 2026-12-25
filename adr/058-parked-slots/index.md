> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# ADR-058: Stalled lanes and long attempts are moved out of the rings

## Status

Accepted. Ships in migration v071 (v076 for use with compact claim routing), off until an owner enables it. Tracked in [#779](https://github.com/hardbyte/awa/issues/779). Builds on [ADR-054](../054-claim-target-bound/index.md).

## Context

Every queue in a schema shares one queue ring. Rotation can only open an empty slot, and prune truncates the oldest sealed slot once every lane's claim cursor is past its rows there. A lane that nobody claims (a paused queue, a queue without workers, a starved priority) therefore stops the ring for every queue: the current slot takes all new writes and grows until the lane is claimed.

Mitigations so far make the lane claimable sooner: the leader moves cursors over cancelled rows, a starved lane ages faster, and a warning names the lane. None helps a queue that is paused on purpose or whose workers are scaled to zero.

An attempt that runs, or waits on a callback, for longer than a trip round a ring has the same effect. Its ready row holds a queue slot, its claim holds a claim slot and its lease, if it has one, holds a lease slot. The trip takes about 80 seconds for the queue ring under load.

## Decision

**Two parked slots outside the ring.** `awa.configure_ring_parking(schema, true)` adds partitions 1000 and 1001 to each of the eight queue-ring tables. Rotation never opens them. A row there is a ready row like any other: it keeps its `job_id` and `lane_seq`, has a segment in its slot, and is claimed, cancelled, completed and listed by the same code, which finds the slot from the row.

**The maintenance leader moves a pinning lane's unclaimed rows there.** It acts only while the ring is full, meaning rotation found the next slot occupied, because a lane in a ring with room costs nothing yet. A lane is moved when its claim cursor has stood still for 60 seconds. A lane that is being claimed is moved only after its slot has blocked a full ring for 60 seconds and at least three quarters of the slot is spent, so that a slot that is mostly backlog is not written twice to reclaim little.

**One move is one short transaction** of at most 2,000 rows. It takes, in prune's and the claim's order, the ring serializer, the slot row, the lane's claim head with `SKIP LOCKED`, and the source partitions with `NOWAIT`; if any is held it gives up and tries again on the next tick. It then meets the obligations ADR-054 sets for a mover:

- It reads the cursor after it holds the claim head, and gives up while committed claim evidence at or past the cursor names a row in the batch. A claim's evidence commits before the cursor passes it, and evidence stays with the source slot, so a row moved in between would be claimed again.
- It rewrites the segments on both sides of the cut in the same transaction. A moved segment covers at most 256 positions, because a claim ages a lane by its first segment's `first_run_at`, and never spans a position held by another slot.
- `EXCLUSIVE` on the source ready partition keeps out a cancel that has found and locked its row but not yet written the tombstone. Readers continue.

Cancelled rows are dropped rather than moved. Their terminal rows stay in the source slot and first copy what they still read from the ready row.

**Long-running attempts move too.** When a full queue, claim or lease ring is held by an open attempt, the leader moves every attempt that is at least 60 seconds old. Moving an attempt puts its lease in `leases_1000`, a partition outside the lease ring, puts its ready row in the active parked slot, and closes its claim with the outcome `parked`. An attempt moves only once its lane's claim cursor has passed it: a claim commits before the cursor moves, and the fold that moves it otherwise looks for evidence in the slot the lane now routes to, where a moved row has none. If the cursor lags, the leader advances it and moves the attempt on a later tick. The attempt keeps its `run_lease`, heartbeat, deadline and callback, and its handler is not interrupted. It ends through the same calls, which find it by `job_id` and `run_lease`.

One transaction moves at most 200 attempts. It holds the ring serializer, each attempt's advisory lock and, if any of them already has a lease, `EXCLUSIVE` on the `leases` parent. It never queues for an attempt lock and waits at most 100 ms for the table; whatever it cannot have, it leaves for the next tick. Under load the table is rarely free. Most long attempts have only a claim, and those move without the table lock: nothing gives an attempt a lease without its advisory lock, and a call that ends one takes that lock before it looks for the claim and looks for a lease after it.

One tick looks for such attempts once and moves them batch by batch for up to 2 seconds, because the ring cannot turn before every such attempt in its oldest slot has moved. A batch it has to leave does not stop the ones behind it. The search runs with JIT compilation off, which otherwise took seconds once the rings were full. It reads one claim slot at a time and checks each claim it finds for a terminal row only in the queue slot the claim came from, each read in its own transaction, so that it never holds the queue slots prune wants to free. While none of them is old enough, prune looks at the ring again every 5 seconds instead of backing off for up to 32.

- A completion, cancel or rescue that waited on a lease row would find it gone after the move and report a running attempt as lost. The table lock makes it wait before its statement takes a snapshot, so it finds the row in its new partition.
- A heartbeat normally finds an attempt by its claim. One that finds no open claim looks in `leases_1000` and locks the row before it writes, so it cannot bring back the state of an attempt that has just ended.
- A heartbeat does not wait for an attempt that is being moved. It skips it, and the next pass comes back to it. For compact claims, the default, the same pass already tries again, up to five times, 200 ms apart, or less when heartbeats are frequent.
- An attempt that had no lease gets one whose heartbeat is its start time, unless `attempt_state` holds a newer one, so moving it cannot make a dead worker look alive.
- An attempt claimed from the active parked slot keeps its ready row where it is. Its lease and its claim still move out of their rings.
- A lease made for the move is made in `leases_1000` directly. Made in the lease ring first, each move would leave a dead row there for the ring to rotate and prune.

`leases_1000` is never truncated. It holds one row per long attempt and relies on autovacuum. The lease ring's idle check leaves it out; otherwise one parked attempt would keep an unused lease ring rotating and pruning.

**The parked slots take turns.** Moved rows go to the active slot. When nothing in it is pending or running, it is truncated in place. When at least 1,000 of its positions, and at least half of them, are spent, the two swap roles, what is still pending or running moves to the new active slot, and the old one is truncated. Each swap copies at most as many rows as were spent, so parked storage stays within a constant factor of the parked backlog. Emptying a parked slot uses the same checks, retention of failed jobs and counter folding as pruning a ring slot.

`AwaParkedSlots` models the lane with evidence that commits before the cursor moves, two-step cancels, batched moves, slot swaps and prune. It also moves claimed rows, as the attempt mover does. No row is skipped, lost or run twice, a job reported cancelled never runs, and maintenance can always free a full ring slot without waiting for a claim. Dropping the evidence check, or the attempt mover's cursor check, runs a job twice; dropping the lock on the source partition runs a cancelled job.

`AwaParkedAttempts` models one attempt against the calls that end it, its heartbeat and prune. It ends once, is never reported lost while it runs, keeps its ready row until it ends, can always be heartbeaten, leaves no state behind, and once parked holds nothing in the claim ring. It may have been claimed from a ring slot or from a parked one. Each of the five guards (the table lock, completion by identity, the heartbeat's second look, its row lock, and closing the claim of an attempt whose row is already in place) breaks one of these when removed.

`AwaBoundedLockWaits` runs both movers beside claims, completions, rescues and prune. They can meet in a cycle, but a mover's 100 ms `lock_timeout` always ends it.

### On in new databases, opt-in elsewhere, and mixed versions

Migration v071 installs functions only. A schema that does not enable parking keeps its partitions, claim functions and plans.

From v079 a database starts with parking and compact claim routing on if no job ID was ever drawn from it and no runtime ever reported. Without parking, one stalled queue stops reclamation for all of them, and nothing warns a new user of that until it happens. In five one-hour mixed soaks, parking cut the longest gap between queue prunes from about 360 to 180 seconds and the peak database size by 37%, and routing cut the database time of claims by 45%; neither lost or repeated a job. A database that was used before keeps both off, even with no runtime live, because an older binary may come back to it. Its owner enables them once the fleet runs 0.7.

A binary before 0.7.0 claims, completes and cancels parked rows correctly, but as maintenance leader it never empties a parked slot, so enabling is refused while one is live, by the fleet check v066 uses. That check covers only the moment of enabling. Before 0.6.21 its completion also cannot end an attempt whose row has moved, so attempts stay where they are while an older runtime that joined later is live, and move again once it is gone. The check reads runtime snapshots, so it misses an older runtime that has not reported for 90 seconds but still works. If an attempt of such a runtime moves, its heartbeats no longer find it, and the job is rescued and runs again. A completion that comes before the rescue ends the job from 0.6.21 on, and is lost before that. `test_released_worker_beside_parked_slots` runs a released 0.6 worker through these cases. Turning parking off stops new moves; rows already parked are still claimed and their slots still emptied.

Parking needs receipt mode.

### With compact claim routing

[Compact claim routing](../../parked-slots-and-claim-routing/index.md#compact-claim-routing) keeps claims from locking every slot, which holds up prune ([#721](https://github.com/hardbyte/awa/issues/721)). Parking frees a slot that nothing else will. A busy schema can need both, and from v076 they work together, enabled in either order.

The directory covers the parked slots as it does a sealed ring slot: the insert trigger on their segments records a bound for each segment a move writes, and a refresh summarises them. They are never opened, so the trigger stays. A slot that is not summarised yet is probed by every claim, as in the ring, so enabling either feature on a live schema hides no row.

- A move rewrites its lane's bounds in both slots, in its own transaction. Otherwise the lane's claims would go on locking the slot that the move is meant to free, and a large backlog would leave one bound for every 256 positions. It gives up while either slot is being summarised, because that scan could restore the old bound, and tries again on the next tick.
- Emptying a parked slot withdraws its summary, and the next refresh clears its bounds. A ring slot's are cleared when it is reopened.
- Before it empties a parked slot, maintenance checks that the slot is summarised, and refreshes it first if not, as prune does in the ring.

## Consequences

- A stalled backlog costs its own size, copied once, instead of the write rate of every queue for as long as it stalls. Copying writes WAL for each moved row and leaves dead rows in a slot that is about to be truncated.
- Without compact routing, a claim on a schema with parking plans against two more partitions. Reads that visit every slot visit two more.
- A migration that adds a per-slot object to a queue-ring table must also add it to slots 1000 and 1001 where `parked_slots` exists. A loop over `queue_ring_state.slot_count` misses them.
- While a batch moves that contains an attempt with a lease, completions, callbacks and progress writes of attempts that have a lease wait. Short jobs complete through their claim and do not.
- A steady flow of attempts longer than a minute is written once more each, and only while a ring is full.

## Alternatives considered

- **Enqueue stalled queues straight into a parked slot.** It avoids the copy, but every enqueue would have to know which lanes are stalled, and new rows of a lane whose older rows are still in the ring would have to wait behind them. The copy is bounded and off the hot path.
- **Give every attempt its own copy of the job at claim.** No long attempt would hold a queue slot, but every short one would pay for the copy.
- **A ring per queue.** It removes the coupling and multiplies partitions, rotation and prune by the number of queues. [Separate databases](../../deployment/index.md#storage-isolation) give the same isolation where it is wanted.
- **More ring slots.** It delays the stall by the added slots and makes every claim plan larger.
- **One parked slot.** It could be truncated only when it was completely spent, so one paused queue would keep every other parked lane's spent rows: the problem again, one level down.
