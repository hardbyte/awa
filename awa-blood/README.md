# Awa client for Blood (early preview)

Adds jobs to an [Awa](https://github.com/hardbyte/awa) queue from [Blood](https://github.com/anomalyco/blood). It doesn't work them: that takes a Rust or Python worker on the same database.

**This may change or be removed in any release.** Blood is pre-alpha, and its cryptography, which signs in to PostgreSQL, is unaudited. [ADR-059](../docs/adr/059-clients-in-other-languages.md) has the terms for every preview client, and [the guide](../docs/getting-started-blood.md) shows how to install and use it.

[hardbyte](https://github.com/hardbyte) maintains it.

| File | Holds |
| --- | --- |
| `client.blood` | `insert`, `insert_prepared` and `insert_all`, over the [SQL producer contract](../docs/reference/sql-producer-contract.md) |
| `job.blood` | Options, limits, and what the client derives before it sends a job |
| `unique.blood` | The canonical JSON and hash behind `unique_key` |
| `example/` | A program that uses each of them |

## Develop

Needs Blood 0.0.28, which `workspace.blood` pins, and Clang 16 or newer. The database must be a throwaway one that Awa has migrated, because the tests leave their jobs in it.

```sh
cd awa-blood
export DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test
blood pkg fetch
blood check
blood test

# A Rust worker and a Python worker on the example's jobs
blood build awa.example.main -o /tmp/enqueue
cd ..
export AWA_CLIENT_EXAMPLE=/tmp/enqueue
cargo test -p awa --test other_language_client_test -- --ignored
(cd awa-python && uv run pytest tests/test_other_language_client.py)
```

`vector_tests.blood` checks keys and hashes against [the shared vectors](../awa-model/tests/fixtures), which Rust tests hold Awa itself to. [The workflow](../.github/workflows/blood-client.yml) runs all of this apart from the main CI, so a problem in Blood can't hold up an Awa release.
