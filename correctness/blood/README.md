# Awa's models in Blood

Versions of two of the [TLA+ models](../README.md) in [Blood](https://github.com/anomalyco/blood), checked by its `verify` package, which visits every reachable state as TLC does.

This is an experiment. The TLA+ models stay the reference, no release depends on these, and they may be removed.

| Blood | TLA+ | Laws |
| --- | --- | --- |
| `unique_claim_lifetime.blood` | [`AwaUniqueClaimLifetime`](../storage/AwaUniqueClaimLifetime.tla) | Safety |
| `attempt_guard.blood` | [`AwaAttemptGuard`](../storage/AwaAttemptGuard.tla) | Safety, and liveness under fairness |

Each file holds the model, then tests that cover every `.cfg` file of the TLA+ version. A configuration that passes must reach exactly as many states as TLC does. One that TLC finds a fault in must break the same law.

## Run

Needs Blood 0.0.23, which `workspace.blood` pins, and Clang 16 or newer.

```sh
cd correctness/blood
blood pkg fetch
blood test --release
```

## Change a model

Change both versions. Nothing compares them automatically: the state counts here are copied from TLC, so a change to the `.tla` file alone goes unnoticed. TLC prints the new count as "distinct states found".

Two things differ from TLA+:

- `verify` lets a run stop only where no action is possible. TLA+ lets it stop anywhere that fairness allows, so a model with liveness laws needs an action that changes nothing (`Stutter`).
- `verify` checks laws about states, not steps. `RefusalIsTrue` is about a step, so it is checked in the state before it, and its counterexample is one step shorter.
