# A Node producer

An example of adding jobs from a language without an AWA client, through [`awa.insert_job`](../../docs/add-jobs-from-sql.md). It isn't a supported package: copy `insert-job.mjs` into your application.

```sh
npm ci
export DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test
awa migrate
node main.mjs
# job 1 is available
```

A Rust or Python worker that handles `send_email` on the `email` queue runs the job.

`conformance.mjs` connects `insertJob` to the [conformance script](../../scripts/sql-producer-conformance/README.md).
