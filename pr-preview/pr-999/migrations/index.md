> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Migration guide

How to install the Awa schema, upgrade it, and run its SQL with your own migration tool.

Upgrading between releases? Follow the steps in the guide for your release instead, and come back here for the background:

- [Upgrade 0.6 to 0.7](../upgrade-0.6-to-0.7/index.md)
- [Upgrade 0.5 to 0.6](../upgrade-0.5-to-0.6/index.md)

## Fresh Install (No Prior Canonical Data)

=== "CLI"

    ```bash
    awa --database-url "$DATABASE_URL" migrate
    ```

=== "Rust"

    ```rust
    awa::migrations::run(&pool).await?;
    ```

=== "Python"

    ```python
    await client.migrate()

    # or, without a client
    await awa.migrate(database_url)
    ```

You can enqueue jobs as soon as it finishes; no worker has to start first. To use a schema other than `awa` for storage, see [Queue-storage substrate](../queue-storage-substrate/index.md#default-and-custom-schemas).

## Upgrade an Existing Database

1. Read the guide for your release, above. It says what to check first, in which order to migrate and deploy, and how far you can roll back.
2. If your workers use their own database role, set [default privileges](../security/database-roles/index.md#runtime-grants) before you migrate. Otherwise running workers can lose access to what the migration adds and stop claiming jobs.
3. Run `awa migrate` with the new CLI, as the schema owner. It applies every pending migration, and does nothing if there are none.

**Migrate in a deploy step, not when your application starts.** An older binary refuses to migrate a newer schema. If your application calls `migrate()` at startup, old processes that restart during a rolling deploy fail.

## What a migration guarantees

- **All or nothing.** One run applies the whole pending range in a single transaction, under an advisory lock. If it fails or is cancelled, nothing has changed. Runs that overlap wait for each other.
- **Safe to repeat.** Applying a migration again, or all of them, gives the same schema.
- **Refuses when unsure.** `awa migrate` stops without changes if the schema is newer than the binary, if a live worker is too old or reports no version, or if a storage transition is unfinished. A release that needs all workers stopped says so in its guide.
- **Forward only.** There are no down migrations.

A change of storage layout is spread over releases: the schema grows first, the new layout takes over once every worker supports it, and a later release removes the old one. See [ADR-041](../adr/041-rolling-upgrade-policy/index.md).

## External Migration Tooling

You can apply Awa's SQL with `psql`, Flyway, Liquibase, dbmate or another tool. For an upgrade to 0.7, use the [recipe in the 0.7 notes](../migration-notes-0.7/index.md#external-migration-tools), which takes an extra lock first.

**The SQL does not run the checks that `awa migrate` makes.** Check worker versions and the storage state yourself, as the guide for your release describes. Commands such as `awa storage prepare` and `awa storage finalize` are not migrations; don't add them to your migration files.

### With psql

```bash
awa migrate --sql | psql -v ON_ERROR_STOP=1 "$DATABASE_URL"
```

The output is one transaction that takes the same advisory lock as `awa migrate`. Keep `ON_ERROR_STOP=1`: without it, `psql` exits with `0` even though everything was rolled back.

### With a tool that manages files

```bash
awa --database-url "$DATABASE_URL" migrate --extract-to ./sql/awa
```

This writes one file per version, without `BEGIN` and `COMMIT`, because these tools open a transaction themselves. Each file is safe to run again. If your tool doesn't open one, a failure can leave the schema half migrated. `--sql --no-transaction` prints the SQL in the same form.

When you upgrade, extract only what is new with `--pending`, and leave files that are already applied as they are.

### Choosing versions

`--pending`, `--from`, `--to` and `--version` choose what to print or extract. They work only with `--sql` or `--extract-to`: applying always goes to the newest version.

`python -m awa migrate --sql` prints the same SQL. From code, use `awa::migrations::migration_sql()` in Rust or `awa.migrations()` in Python; the key of the advisory lock is `awa::migrations::MIGRATION_LOCK_KEY` or `awa.migration_lock_key()`.

## Check Schema Version

`awa health` prints the schema version and the one the binary expects. From SQL:

```sql
SELECT max(version) FROM awa.schema_version;
```

From Rust, use `awa::migrations::current_version(&pool)`. The number only goes up. Don't make your application depend on a particular one.

## Rollback

You can usually go back to the previous release's binaries and leave the migrated schema in place, but only up to a point that the guide for your release names. To restore the schema itself, use a backup.

## Related guides

- [Queue-storage substrate](../queue-storage-substrate/index.md)
- [Deployment](../deployment/index.md)
- [Database roles and privileges](../security/database-roles/index.md)
- [Troubleshooting](../troubleshooting/index.md)
