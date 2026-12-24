# Protocol Models

These models cover larger runtime protocols that involve multiple services or instances.

## Files

- `AwaExtended.tla` / `AwaExtended.cfg` Covers two-instance shutdown sequencing, split reserve/claim/execute stages, leader failover, permits, weighted overflow, rescue, abandonment, and bounded rate limiting.

- `AwaExtendedFleet.cfg`, `AwaExtendedQueues.cfg`, `AwaExtendedDrain.cfg` and `AwaExtendedOverflow.cfg` The full config does not finish, so these split it, and CI runs them. Together they check every invariant and property it names, each within smaller bounds:

  | Config | Instances | Jobs | Attempts | Covers |
  | --- | --- | --- | --- | --- |
  | `Fleet` | 2 | 2 in one queue | 1 | failover, rescue and abandonment |
  | `Queues` | 1 | 3 in two queues | 2 | permits and overflow between queues |
  | `Drain` | 2 | 1 | 2 | every drain ends, and a rescued slot comes back |
  | `Overflow` | 1 | 2 in one queue | 1 | a queue that needs an overflow permit gets one |

  Not covered: two instances with jobs in both queues, and a retry while another job runs on another instance.

- `AwaExtendedHungHandlers.cfg` / `AwaExtendedHungHandlersNoDrop.cfg` One-job configs under `HungHandlerSpec`, where a rescued handler may never return. The first checks the worker gives the slot back by dropping such a handler (#546); the second turns dropping off and is the expected `RescuedSlotsReleased` counterexample.

## When To Use

- use `AwaExtended` for shutdown, rescue, leader failover, and permit protocol questions
- do not use it for raw SQL or low-level `SKIP LOCKED` races; those belong in a smaller focused model under `races/`

## Command

```bash
./correctness/run-tlc.sh protocol/AwaExtended.tla protocol/AwaExtendedFleet.cfg
```
