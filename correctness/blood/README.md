# Awa's models in Blood

Versions of two of the [TLA+ models](../README.md) in [Blood](https://github.com/anomalyco/blood), checked by its `verify` package, which visits every reachable state as TLC does.

This is an experiment. The TLA+ models stay the reference, no release depends on these, and they may be removed.

| Blood | TLA+ | Laws |
| --- | --- | --- |
| `unique_claim_lifetime.blood` | [`AwaUniqueClaimLifetime`](../storage/AwaUniqueClaimLifetime.tla) | Safety |
| `attempt_guard.blood` | [`AwaAttemptGuard`](../storage/AwaAttemptGuard.tla) | Safety, and liveness under fairness |

Each file holds the model, then tests that cover every `.cfg` file of the TLA+ version. A configuration that passes must reach exactly as many states as TLC does. One that TLC finds a fault in must break the same law.

## Run

Needs Blood 0.0.28, which `workspace.blood` pins, and Clang 16 or newer.

```sh
cd correctness/blood
blood pkg fetch
blood test --release
```

## Replay the unique key model on Awa

`unique_claim_lifetime_walks.blood` prints walks that together take every step of the model, and requests the model refuses. [`unique_claim_replay_test`](../../awa/tests/unique_claim_replay_test.rs) repeats them on Awa and PostgreSQL. After each step Awa must hold the key for the same job, with every job in the same state and place.

```sh
(cd correctness/blood && blood run awa_models.unique_claim_lifetime.main > /tmp/walks.jsonl)
AWA_MODEL_WALKS=/tmp/walks.jsonl cargo test -p awa --test unique_claim_replay_test -- --ignored --nocapture
```

It takes 10 to 15 minutes, so CI runs it weekly, and when the model, the test or `unique_claims.rs` changes.

What it leaves out:

- Transactions that overlap. Each step ends before the next one starts, so a sweep is a single step.
- Time. The end of a period is simulated by moving the stored end into the past.
- The ring's size. The model has two slots and Awa needs four, so one rotation of the model is three on Awa, with filler jobs in between.

## Change a model

Change both versions. Nothing compares them automatically: the state counts here are copied from TLC, so a change to the `.tla` file alone goes unnoticed. TLC prints the new count as "distinct states found".

Two things differ from TLA+:

- `verify` lets a run stop only where no action is possible. TLA+ lets it stop anywhere that fairness allows, so a model with liveness laws needs an action that changes nothing (`Stutter`).
- `verify` checks laws about states, not steps. `RefusalIsTrue` is about a step, so it is checked in the state before it, and its counterexample is one step shorter.
