> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Parked slots and compact claim routing

Two features of 0.7 keep storage cleanup going when jobs hold it up, and make claims cheaper. A new database starts with both on. In a database that was used before, and in a custom storage schema, both are off until you enable them. We recommend both; you can enable them in any order, or only one.

| Feature | What it does |
| --- | --- |
| [Parked slots](#parked-slots) | Without them, a queue that nobody serves, or a job that runs or waits for a long time, [stops cleanup for every queue](../troubleshooting/index.md#queue-ring-stops-wrapping-behind-an-unclaimed-lane). |
| [Compact claim routing](#compact-claim-routing) | Claims find their jobs without reading every partition, which takes less database time and gets in the way of prune less. In a one-hour mixed test, claims took about 45% less database time. |

**Before you enable one,** finish the [upgrade](../upgrade-0.6-to-0.7/index.md): every worker has to run 0.7.0 or later. Both refuse to start while a worker seen in the last 90 seconds is older, is a prerelease, or reports no version. Run the statements as the schema owner, with your storage schema in place of `awa`, and try them on a copy of your database first.

## Parked slots

Once a ring is full, the maintenance leader moves the jobs that hold it to slots outside the ring. Stalled jobs keep their order and are claimed as usual when their queue is served again. Running attempts carry on and end as usual. [ADR-058](../adr/058-parked-slots/index.md) describes when and how.

```sql
BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT awa.configure_ring_parking('awa', true);
COMMIT;
```

Claims and enqueues continue while this runs. It adds partitions `_1000` and `_1001` to each queue-ring table and `_1000` to `leases`, with the grants of the existing partitions. A role that you grant access to later needs it on those partitions, and on `parked_slots` and `ring_parking_state`.

An older worker that joins later still works, but long attempts stay in the rings while it is live.

`awa.maintenance.prune.parked_rows` counts the jobs that were moved, by lane, and `awa.maintenance.prune.parked_attempts` counts the attempts.

To stop, run the same statement with `false`. Jobs already parked are still claimed, and their slots are still emptied.

## Compact claim routing

Routing gives claims a small directory of where each lane's jobs end, so that they don't touch the partitions prune wants to empty. It needs receipt mode, which is the default. It doesn't cover legacy leases or the queries behind other job actions.

```sql
BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT awa.configure_claim_routes('awa', true);
COMMIT;
```

This also grants what routing needs to every role that may `TRUNCATE` `ready_segments`, which the [runtime grants](../security/database-roles/index.md#runtime-grants) include. Give a runtime role that you add later the same: `SELECT`, `INSERT` and `DELETE` on `route_ends`, `SELECT` and `UPDATE` on `route_slots`, and `EXECUTE` on `sync_route_guards(boolean)`. Roles that only enqueue need none, on any version.

Maintenance fills the directory as the ring rotates. To fill it sooner, run these between rotations, each in its own `READ COMMITTED` transaction:

```sql
SELECT awa.sync_route_guards();
SELECT awa.summarize_routes();
```

Check the progress:

```sql
SELECT s.slot, s.guarded, s.covered, s.slot = c.slot AS current
FROM awa.route_slots s CROSS JOIN awa.ring_cursor('queue') c
ORDER BY s.slot;
```

Only the current slot should be unguarded and uncovered. If others stay that way, look for long transactions that write to them, then run the two statements again. Claims read a slot without a summary directly, so nothing is missed meanwhile. Don't change the slot count, the directory or its triggers by hand.

**Cost.** Each rotation scans the slot that was just closed. Watch how long rotation takes, and the size and `n_dead_tup` of `awa.route_ends`; a long transaction delays its vacuum.

`SELECT enabled FROM awa.claim_route_state` shows whether routing is on. The table doesn't exist before routing is first enabled.

To stop, run `SELECT awa.configure_claim_routes('awa', false)` as the owner. Leave the grants in place: claims in progress, and turning it on again, use the same directory.
