# Awa client for TypeScript (early preview)

Adds jobs to an [Awa](https://github.com/hardbyte/awa) queue from TypeScript or JavaScript. It doesn't work them: that takes a Rust or Python worker on the same database.

[hardbyte](https://github.com/hardbyte) maintains it.

**This may change or be removed in any release, and it isn't on npm.** [ADR-059](../docs/adr/059-clients-in-other-languages.md) has the terms for every preview client, and [the guide](../docs/getting-started-typescript.md) shows how to install and use it.

| File | Holds |
| --- | --- |
| `src/index.ts` | `insert` and `insertAll`, over `awa.insert_jobs_compat_batch` |
| `src/job.ts` | Options, limits, and what the client derives before it sends a job |
| `src/canonical.ts` | The canonical JSON behind `unique_key`, and `float` |
| `example/` | A program that uses each of them |

## Develop

Needs Node.js 22.18 or newer, which runs the TypeScript files as they are. The database must be a throwaway one that Awa has migrated, because the tests leave their jobs in it.

```sh
cd awa-typescript
export DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test
npm ci
npm run check
npm test
```

`test/vectors.test.ts` checks unique keys and ordering keys against [Awa's shared vectors](../docs/reference/sql-producer-contract.md#test-vectors), which Rust tests hold Awa itself to. [The workflow](../.github/workflows/typescript-client.yml) also runs the example's jobs on a real Rust and a real Python worker. It is apart from the main CI, so a problem here can't hold up an Awa release.
