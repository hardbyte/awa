# SQL producer conformance

`cases.json` holds jobs to add through [`awa.insert_job`](../../docs/add-jobs-from-sql.md) and what must come of each: the result, the row that is stored, or the SQLSTATE of the error. AWA's own tests run them (`awa/tests/insert_job_test.rs`), and `check.py` runs them through a producer of yours.

Write a small program around the code you use to add jobs. It reads one job per line on standard input and answers with one line, as the top of `check.py` describes. [`examples/node-producer/conformance.mjs`](../../examples/node-producer/conformance.mjs) is one, in 30 lines. Then, on a throwaway database that `awa migrate` has prepared:

```sh
python3 scripts/sql-producer-conformance/check.py --database-url "$DATABASE_URL" -- node examples/node-producer/conformance.mjs
```

It needs Python 3.9 and `psql`. It deletes the jobs of the kind `awa_conformance` before and after.

A case is an object with these keys:

| Key | Meaning |
| --- | --- |
| `name` | What it checks |
| `job` | The `kind`, `queue`, `args` and `opts` to add |
| `result` | Columns the function must return. Your answer's `run_at` may be cut to milliseconds, but the stored time must be exact |
| `stored` | Columns of the job in `awa.jobs` |
| `error` | The SQLSTATE, when the job must be refused |
| `again` | The SQLSTATE when the same job is added a second time |

The unique keys come from the reference BLAKE3 implementation, not from the function.
