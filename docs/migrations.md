# Migration Guide

This guide covers fresh installs, upgrades, external migration tooling, and rollback strategy.

## Migration Model

Awa ships forward-only schema migrations.

Current guarantees from the migration layer:

- migrations are forward-only and safe to re-run where possible
- fresh installs bootstrap the full schema
- rerunning migrations is safe
- older pre-0.4 version numbering is normalized during upgrade

Most migrations are additive, but storage-engine migrations can be non-additive when they are protected by rollout gates. For example, queue-storage migrations reshape internal keys and drop obsolete columns. Rolling upgrades stay practical because those changes are forward-only, idempotent where possible, and gated by the storage transition state rather than by assuming every DDL step is additive.

The default queue-storage substrate at `awa.*` is owned by `awa migrate` via the `v023_install_queue_storage_substrate` migration, which calls the `awa.install_queue_storage_substrate(schema, ...)` SQL helper. `prepare_schema()` (Rust) and `awa storage prepare-queue-storage-schema` (CLI) call the same helper for custom queue-storage schemas. See [Queue-storage substrate](queue-storage-substrate.md) for the full ownership contract, the rejection of `--reset --schema awa`, and how to install a custom-shaped substrate.

## Fresh Install

### CLI

```bash
awa --database-url "$DATABASE_URL" migrate
```

### Rust

```rust
awa::migrations::run(&pool).await?;
```

### Python

```python
await client.migrate()
```

or:

```python
await awa.migrate(database_url)
```

## Upgrading an Existing Database

The normal upgrade order is:

1. deploy the new schema with `awa migrate`
2. roll out new application code
3. let old workers drain and exit cleanly

Because migrations are additive-only, old workers should continue to function during the rollout as long as your application-level payload compatibility still holds.

## Storage Transition Preparation

This release introduces a generic storage-transition framework that future storage-engine upgrades can build on.

The 0.5.x prep-release migration does **not** change the current execution engine. The 0.6 compatibility migration builds on that foundation and also adds:

- the queue-storage compatibility layer
- the active-backend selector in `awa.runtime_storage_backends`
- the segmented DLQ table in the active queue-storage schema (`{schema}.dlq_entries`)
- `awa.jobs` / `awa.insert_job_compat()` routing that follows the active backend when queue storage is activated

New operator surfaces:

```bash
awa --database-url "$DATABASE_URL" storage status
awa --database-url "$DATABASE_URL" storage prepare --engine queue_storage
awa --database-url "$DATABASE_URL" storage prepare-queue-storage-schema --schema <custom_schema>
awa --database-url "$DATABASE_URL" storage abort
```

Equivalent SQL for extracted-migration or direct-operator workflows:

```sql
SELECT * FROM awa.storage_status();

SELECT * FROM awa.storage_prepare(
    'queue_storage',
    '{}'::jsonb
);

SELECT * FROM awa.storage_abort();
```

These functions are one-shot operational commands. They are not schema-migration DDL and should be run deliberately by an operator or rollout tool, not embedded into the extracted migration SQL itself.

`awa migrate` materializes the default queue-storage substrate in the `awa` schema with the default slot counts. `storage prepare-queue-storage-schema` is still the operational command for custom queue-storage schemas, custom slot counts, or idempotent preflight checks. It only materializes the queue-storage schema: it does **not** change `awa.storage_transition_state` and it does **not** activate routing.

Queue-storage schema preparation may also relax the physical `done_entries` body columns (`args`, `max_attempts`, `run_at`, `created_at`) to allow narrow terminal history and create compact receipt-completion history tables. This is part of the queue-storage operational DDL, not an additive canonical `awa.jobs` migration: public Awa APIs and the read-only `{schema}.terminal_jobs` compatibility view hydrate terminal jobs through the retained ready row and expand compact completion batches, while direct SQL against `done_entries` must tolerate nullable duplicated body fields and successful receipt-backed completions being absent from that table. Use `{schema}.terminal_jobs` for SQL inspection of hydrated queue-storage terminal history.

On the `0.5.x` prep release these SQL identities existed as stubs. On this `0.6` branch they are implemented:

- `awa.storage_enter_mixed_transition()`
- `awa.storage_finalize()`

Current behavior:

- `storage status` reports the singleton row in `awa.storage_transition_state`
- `storage status` also reports canonical live backlog, live runtime capability counts, and blocker lists for `enter-mixed-transition` / `finalize`
- `storage prepare` records a future engine and optional metadata, but keeps enqueue routing and worker execution on canonical storage
- `awa migrate` creates the default `awa` queue-storage substrate; `storage prepare-queue-storage-schema` creates custom queue-storage schemas ahead of time without changing routing
- `storage abort` returns routing to canonical and clears a prepared or mixed-transition rollout before final activation
- `storage enter-mixed-transition` requires prepared queue-storage metadata, a prepared queue-storage schema, and no live canonical-only runtimes
- `storage finalize` requires zero canonical live backlog and no live canonical-only runtimes; drain-only runtimes may remain idle through finalization
- workers continue to run the canonical engine before and after `prepare`

### `0.5.x` -> `0.6` Queue-Storage Rollout

The 0.6 storage-engine upgrade uses the transition protocol introduced in the 0.5.x prep release. The intended operator sequence has two phases.

#### Phase 1: last `0.5.x` release everywhere

1. Deploy `0.5.latest` everywhere with a normal rolling deploy.
2. Run:

   ```bash
   awa --database-url "$DATABASE_URL" migrate
   ```

3. Verify the cluster is still canonical:

   ```bash
   awa --database-url "$DATABASE_URL" storage status
   ```

   Expected:
   - `current_engine = canonical`
   - `active_engine = canonical`
   - `prepared_engine = NULL`
   - `state = canonical`

4. Confirm live runtime capability is still canonical:

   ```sql
   SELECT instance_id, storage_capability, last_seen_at
   FROM awa.runtime_instances
   ORDER BY last_seen_at DESC;
   ```

5. This is a safe stopping point. The queue is still fully canonical and behavior is unchanged. Operators can remain here indefinitely.

#### Phase 2: `0.6` rollout on top of the prep release

1. Roll out `0.6` binaries. `0.5.x` and `0.6` pods may coexist at this stage. While state is still `canonical` or `prepared`, all execution and writes remain canonical.
2. Run:

   ```bash
   awa --database-url "$DATABASE_URL" storage prepare --engine queue_storage
   ```

3. Verify prepared state:
   - `current_engine = canonical`
   - `active_engine = canonical`
   - `prepared_engine = queue_storage`
   - `state = prepared`

4. Confirm every live runtime instance is now queue-storage capable before the routing flip. This is the gate that prevents canonical-only workers from surviving into `mixed_transition`.

   In `0.6`, the intended worker roles are:
   - the default `auto` role, which stays canonical before the routing flip and becomes `canonical_drain_only` once mixed transition starts
   - an explicit queue-storage target role, which prepares the queue-storage executor before the routing flip so new work can start executing immediately after `enter-mixed-transition`

   The `enter_mixed_transition()` SQL gate requires at least one live runtime running with `transition_role = 'queue_storage_target'` reporting `storage_capability = 'queue_storage'`. Auto-role runtimes that pre-date the flip will downgrade to `canonical_drain_only` after routing flips, so they cannot satisfy the gate on their own — there would be no queue-storage executor post-flip. Auto-role runtimes started _after_ `enter-mixed-transition` resolve to queue storage at startup and behave normally.

   Current APIs:
   - Rust: `Client::builder(...).transition_role(TransitionWorkerRole::QueueStorageTarget)`
   - Python: `AsyncClient.start(..., storage_transition_role="queue_storage_target")`

5. From here, the `0.6` sequence is:
   - `awa storage enter-mixed-transition` flips new writes and cron enqueues to queue storage
   - queue-storage-capable workers report capability for the new engine, while canonical drain work is handled by `0.6` workers in drain-only mode
   - canonical backlog drains while new work lands in queue storage
   - `awa storage finalize` advances the state to `active` once live capability and backlog checks pass

Expected status progression during that rollout:

- before `prepare`: `canonical / canonical / NULL / canonical`
- after `prepare`: `canonical / canonical / queue_storage / prepared`
- during mixed transition: `canonical / queue_storage / queue_storage / mixed_transition`
- after finalization: `queue_storage / queue_storage / NULL / active`

Running `storage prepare` before every worker is on `0.5.latest` is harmless. The prepared flag is dormant in `0.5.x`; it only becomes operational when `0.6` code starts acting on it.

If rollout stalls because some workers never upgrade, use:

```sql
SELECT instance_id, storage_capability, last_seen_at
FROM awa.runtime_instances
ORDER BY last_seen_at DESC;
```

alongside `awa storage status` or the `/api/runtime` UI/API view to identify which runtime instances are still reporting canonical capability. The cluster must not enter `mixed_transition` until canonical-only workers have stopped heartbeating. Finalization must also wait until canonical backlog is empty.

If you need to stop the rollout before final activation, `storage abort` is the intended primitive. In `prepared`, it returns the singleton row to `canonical` and clears the prepared engine metadata. In `mixed_transition`, `0.6` now enforces a rollback interlock: abort is only allowed while there are **no** live queue-storage runtimes and **no** rows in queue-storage tables. Once queue-storage has started accepting work, abort is rejected instead of trying to paper over a partial rollback.

Current `0.5.x` fail-safe behavior if someone forces the state forward without `0.6` support:

- `awa.insert_job_compat()` raises `55000`
- batch insert and COPY insert paths also fail closed
- the reserved `awa.storage_enter_mixed_transition()` and `awa.storage_finalize()` functions raise “requires 0.6”

#### `0.6` Receipt-plane partition migration (ADR-023)

The `0.6` queue-storage engine partitions the receipt plane: `lease_claims`, `lease_claim_closures`, and `lease_claim_closure_batches` are `PARTITIONED BY LIST (claim_slot)` parents with one child per claim-ring slot. Upgrading from a 0.5.x deploy where the legacy claim and closure tables were regular (non-partitioned) tables runs an in-place migration inside `prepare_schema()`:

1. The legacy tables are renamed in place to `lease_claims_legacy` / `lease_claim_closures_legacy`.
2. The new partitioned parents are created alongside the legacy tables.
3. Rows are copied from the legacy tables into the partitioned parents, all landing in the current `claim_ring_state.current_slot` (so existing receipts close out on their normal lifecycle in that partition; the ring's natural rotation re-balances over subsequent claims).
4. The legacy tables are dropped.

Steps 3 and 4 run inside a single Postgres transaction so a crash mid-migration leaves the schema in exactly one of two states: pre-migration (legacy tables still present, partitioned parents empty) or post-migration (legacy tables gone, partitioned parents populated). On restart, `prepare_schema()` detects whichever state is current and either re-runs the migration or skips it. The `ON CONFLICT DO NOTHING` on the copy step is a defensive belt-and-braces; under the transactional shape it should never fire.

If the migration is partially applied at the time of a `reset()` call, the legacy tables are dropped explicitly before the main `TRUNCATE`. Without that, `reset()` would TRUNCATE the partitioned parents but leave the legacy data intact, and the next `prepare_schema()` would re-run the migration on top and silently re-insert old rows. Operators should not normally call `reset()` during an upgrade — it's a test fixture rather than a recovery primitive — but the safety net is there.

**Reverse migration** (only relevant if a production rollback fires between an ADR-023 deploy and the older runtime catching up): create unpartitioned `lease_claims` and `lease_claim_closures` tables, `INSERT ... SELECT * FROM` each partitioned parent, drop the partitioned parents, and treat `lease_claim_closure_batches` as compact closure evidence that older runtimes cannot consume. This is not committed to source — the forward path is the only supported one — but operators are expected to keep this recipe in their runbook for the rollout window.

### Why This Exists

If Awa needs another storage redesign in the future, the plan is to reuse the same framework:

- `awa.storage_transition_state`
- transition epochs
- storage status / prepare / abort operator commands
- runtime storage capability reporting
- `awa.insert_job_compat()` as the write-routing seam

Only the engine-specific install, backlog checks, and finalization logic should change between migrations.

## External Migration Tooling

If you manage SQL with Flyway, Liquibase, dbmate, or a homegrown process, extract the bundled SQL:

```bash
awa --database-url "$DATABASE_URL" migrate --extract-to ./sql/awa
```

That writes one `V<n>__<description>.sql` file per migration, plus one `R__<name>.sql` file per **schema patch**: an idempotent repair the 0.6 series ships without a version bump, applied by `awa migrate` after the last migration and recorded nowhere in `awa.schema_version`. Apply patches as repeatable scripts after `V40`, never as another versioned file. `awa migrate --pending --sql` prints the migrations the database lacks, plus every patch when the database is below `V40` and only the missing patches when it is at `V40`. The same SQL is also available programmatically:

- Rust: `awa::migrations::migration_sql()` and `awa::migrations::schema_patch_sql(SCHEMA_PATCHES)`
- Python: `awa.migrations()` and `awa.schema_patches()`

`R__prune_controls.sql` runs after `R__claim_batch_job_index.sql` and `R__insert_jobs_compat_batch.sql`. It installs the durable `maintenance.prune` operator control: two new ordinary tables (`awa.runtime_controls` and `awa.runtime_control_observations`) and functions. It does not alter `awa.runtime_instances`, refresh `v023` or claim functions, or advance schema v40. Replay preserves an existing halt and explicit operator grants. Replace the runner's `R__` files together with the full set from `awa migrate --extract-to <dir> --from 40`; `--pending` only lists missing patches. See the [0.6.15 to 0.6.16 upgrade guide](upgrade-0.6.15-to-0.6.16.md) and [runtime controls](runtime-controls.md) for grants and rollout requirements.

`awa migrate` holds a session advisory lock on its own connection for the whole run, so a second `awa migrate` waits for it. If the run is cancelled or its process exits, the connection closes, but a statement the server is still running, such as DDL waiting for a table lock, keeps the session and the lock until it finishes. On PostgreSQL 14 and later on Linux, `awa migrate` sets `client_connection_check_interval` to one second for its session, so the server ends that statement, and releases the lock, within about a second of the client going away. Servers on platforms without that check (it needs `POLLRDHUP`, which Linux provides) refuse the setting and `awa migrate` runs without it; there, end a stranded run with `pg_terminate_backend` on the session holding the lock, which `pg_locks` lists as an `advisory` lock with `classid` 1096237407 and `objid` 1296648018.

`awa migrate --sql` wraps its output in one transaction that takes the same advisory lock as `awa migrate`. Pipe it to `psql -v ON_ERROR_STOP=1`; without it psql exits 0 even when the transaction rolled back. `--no-transaction` prints the statements bare for runners that open the transaction themselves. `--from`, `--to` and `--version` choose what `--sql` and `--extract-to` render; `awa migrate` refuses them when applying, since it always migrates to the current version and its patches.

`R__runtime_maintenance_eligibility.sql` creates `awa.runtime_maintenance_eligibility`, where runtimes started with `maintenance_leader(false)` record that they never contend for maintenance leadership. It creates one new table and alters or locks no existing one, so it can run in any order relative to the other patches and to a binary roll. Runtime roles need `SELECT, INSERT, DELETE` on the table and operator roles `SELECT`; without them, every runtime reads as eligible to lead. See [maintenance leader election](configuration.md#leader-election).

`R__correlated_claim_tombstones.sql` keeps each claim's tombstone check on index probes. It rewrites `<schema>.claim_ready_runtime` in every queue-storage schema from the function's own definition, adding `OFFSET 0` to the two tombstone lookups, and refreshes the installer so new schemas carry the same check. It replaces functions only and takes no lock on any awa or queue-storage table. Function names, arguments and results are unchanged, so released 0.6 binaries run the same on a patched or an unpatched schema. Run it as the owner of the claim functions.

`R__spent_claim_prefix_gaps.sql` lets a claim cross rolled-back enqueue reservations ahead of cancelled, deleted, moved or reprioritised jobs, which otherwise stop the queue from claiming until the maintenance leader moves the lane's cursor (#813). It rewrites `awa.install_queue_storage_substrate`, so schemas prepared later carry the new claim, and `<schema>.claim_ready_runtime` in every queue-storage schema, each from the function's own definition; the versioned files are unchanged. It replaces functions only and takes no lock on any awa or queue-storage table. It does not wait for a queue-storage schema's install lock, which `prepare_schema()` holds while it installs: when that lock is taken the patch fails with `55P03`, changes nothing, and can be run again. A schema whose `prepare_schema()` commits while the patch runs can keep the released claim; `awa migrate` names it as still missing until the patch runs again. Function names, arguments and results are unchanged, so released 0.6 binaries run the same on a patched or an unpatched schema. The patches that embed the v023 installer put the released installer back, so run it after all of them, including `R__replica_identity.sql`; ordering repeatables by name does this. A runner that re-runs only the repeatables whose checksum changed, such as Flyway, can re-run one of those patches and skip this one, so re-run `R__spent_claim_prefix_gaps.sql` whenever any of them runs. With Flyway, also install it as an `afterMigrate` callback, which runs after every migrate; the patch is idempotent and changes nothing when the claim is already patched. `awa migrate` re-runs it after any of those patches itself. Run it as the owner of the installer and the claim functions.

`R__sequence_lock_cancel_release.sql` makes the lane-sequence helpers release their session advisory lock when a cancel or statement timeout interrupts them. `set_sequence_next` and the enqueue-head trigger's block allocation released it only on `WHEN OTHERS`, which does not catch a cancel, so a cancel that landed just after the lock was granted left it held on a pooled connection and stalled that lane's claim cursor moves or reservations until the connection closed. The patch replaces `awa.refresh_lane_sequence_helpers`, which now also defines `set_sequence_next`, adds `awa.refresh_lane_sequence_helpers_as_migrator`, and refreshes the helpers in every queue-storage schema; the versioned files are unchanged. It replaces functions only and takes no lock on any awa or queue-storage table. It does not wait for a queue-storage schema's install lock, which `prepare_schema()` holds while it installs: when that lock is taken the patch fails with `55P03`, changes nothing, and can be run again. A schema whose `prepare_schema()` commits while the patch runs can keep the old helpers; `awa migrate` names it as still missing until the patch runs again. Function names, arguments and results are unchanged, so released 0.6 binaries run the same on a patched or an unpatched schema. The patches that embed the v023 installer put the released helper refresh back, so run it after all of them, including `R__replica_identity.sql`; ordering repeatables by name does this, and with Flyway re-run it whenever one of them runs, as for `R__spent_claim_prefix_gaps.sql`. A migration role that may only `SET ROLE` to a schema's owner (PostgreSQL 16+ `INHERIT FALSE`) refreshes that schema's helpers as the owner. A role that can do neither leaves the old helpers in place with a warning, and `awa migrate` names the schema as still missing; finish by running `SELECT awa.refresh_lane_sequence_helpers('<schema>')` as the owner of that schema's lane functions, which needs `USAGE` on `awa` and `EXECUTE` on the function.

`R__ring_generation_floor.sql` keeps a lane's ring generations in order when producers enqueue in `REPEATABLE READ` or `SERIALIZABLE` transactions (#847). Such a producer read the queue ring's cursor from a snapshot taken before it waited for the lane's lock, so a job could land in an older ring generation than a job ahead of it in the lane, where claims skipped it and queue prune deleted it. The patch adds, in every queue-storage schema, a sequence, `queue_ring_generation_floor`, and a function, `enqueue_ring_cursor()`, that returns the newer of the cursor the caller sees and that floor and raises the floor. It adds `awa.refresh_ring_generation_floor_helper`, which installs both in one schema, and rewrites `awa.install_queue_storage_substrate`, so schemas prepared later get them, and `awa.insert_job_compat` and `awa.insert_jobs_compat_batch`, so they read the cursor through the function when the active schema has it, each from the function's own definition; the versioned files are unchanged. It replaces functions and creates one sequence per schema. The only table lock it takes, but for a restored floor (below), is `ACCESS SHARE` on each schema's `queue_ring_state`, to seed the floor; that blocks no claim, enqueue or rotation, and in an `awa migrate --sql` bundle it is held until the bundle commits. It does not wait for a queue-storage schema's install lock, which `prepare_schema()` holds while it installs: when that lock is taken the patch fails with `55P03` and can be run again; it rolls back, except that a floor it lowered in a schema processed earlier stays lowered, which is the repair an enqueue makes anyway. It finds schemas in the catalogs, so a schema whose installer had not committed when the patch ran is left without the floor: don't prepare queue-storage schemas while it runs, and once every preparation has finished check with `awa migrate --sql --pending`, which prints `Schema is up to date` only when no schema lacks the floor; `awa migrate` itself names any schema still missing it. A schema counts as queue storage only when its `queue_ring_state` has awa's columns, so an unrelated schema with a table of that name is left alone. A logical restore can bring back a floor ahead of the ring, because `pg_dump` reads sequences outside its snapshot; `enqueue_ring_cursor()` checks the latest committed ring when the floor is ahead of what its caller sees, and lowers a floor that is ahead of it, so the first `READ COMMITTED` enqueue and the maintenance leader's next rotation put it right. A `REPEATABLE READ` or `SERIALIZABLE` enqueue that races a rotation before then can still write into a generation the ring has not reached, so on a restored database run `SELECT * FROM <schema>.enqueue_ring_cursor()` at `READ COMMITTED` for each queue-storage schema before starting producers. A run of this patch on such a database repairs the floor too, and then locks the ring row `FOR SHARE`, so rotation in that schema waits until the run commits. A run on a live, already patched schema can take the same lock when a rotation and an enqueue commit between its two reads of the ring. `enqueue_ring_cursor()` is `SECURITY DEFINER`, owned by the owner of the schema's `queue_ring_state`, and `PUBLIC` may execute it, so runtime roles need no new grant. Released 0.6 binaries keep reading the ring directly and run the same on a patched or an unpatched schema; until every process that enqueues or rotates the ring runs a binary that uses the floor, a `REPEATABLE READ` or `SERIALIZABLE` producer is not fully protected. The patches that embed the v023 installer put the released installer back, and `R__insert_jobs_compat_batch.sql` puts the released batch producer back, so run it after all of them; ordering repeatables by name does this, and with Flyway re-run it whenever one of them runs, as for `R__spent_claim_prefix_gaps.sql`. Run it as the owner of the queue-storage tables and the awa functions it rewrites. A migration role that may only `SET ROLE` to a schema's ring owner (PostgreSQL 16+ `INHERIT FALSE`) installs that schema's floor as the owner. A role that can do neither leaves the schema without the floor, with a warning, and `awa migrate` names it as still missing; so does an installer whose role lacks `EXECUTE` on the helper, which also warns; finish by running `awa migrate` as a role that can `SET ROLE` to the owner of that schema's `queue_ring_state`, or grant that owner `USAGE` on schema `awa` and `EXECUTE` on `awa.refresh_ring_generation_floor_helper(text)` and run `SELECT awa.refresh_ring_generation_floor_helper('<schema>')` as it. The patch revokes `PUBLIC`'s `EXECUTE` on the helper, so owning the ring alone is not enough.

`R__jobs_compat_linear_reads.sql` replaces `awa.jobs_compat()`, the function behind the `awa.jobs` view, so that the time a read takes grows in step with the jobs that storage retains, where it could grow with their square. The view returns the same rows. The patch replaces one function, takes no lock on any awa or queue-storage table, and can run in any order relative to the other patches and to a binary roll. Run it as the owner of the function. On a 0.7 schema, which has its own version of the view, the script does nothing.

`R__replica_identity.sql` gives every awa table a replica identity, so `UPDATE` and `DELETE` keep working when the awa schema is in a logical-replication publication (`FOR ALL TABLES`, or `FOR TABLES IN SCHEMA awa`). Tables with a primary key already have one. The patch sets `REPLICA IDENTITY FULL` on `awa.admin_dirty_queue_marks`, `awa.admin_dirty_kind_marks`, and `queue_terminal_count_deltas` and each of its partitions in every queue-storage schema, sets `awa.job_unique_claims` to `REPLICA IDENTITY USING INDEX idx_awa_jobs_unique`, and refreshes the installer so schemas prepared later get the same. Unlike the other patches it takes `ACCESS EXCLUSIVE` table locks: each `ALTER TABLE ... REPLICA IDENTITY` takes `ACCESS EXCLUSIVE` on its table (and `SHARE` on `idx_awa_jobs_unique`), which blocks every read and write of that table and is held until the patch's transaction commits. The change is catalog-only, so once granted the locks are held for milliseconds; in an `awa migrate --sql` bundle they are held until the bundle commits, so keep `R__replica_identity.sql` last but for `R__ring_generation_floor.sql`, `R__sequence_lock_cancel_release.sql` and `R__spent_claim_prefix_gaps.sql`. Those take no lock on the tables `R__replica_identity.sql` alters; `R__ring_generation_floor.sql` takes only `ACCESS SHARE` on each `queue_ring_state`. Each lock wait is bounded by the session's `lock_timeout`, or 300 ms when it has none; while it waits, statements on that table queue behind it. A timeout fails the patch with `55P03`, changes nothing, and can be run again. A table that already has its identity is skipped, so a re-run takes no lock. `R__wait_free_dirty_marks.sql` gives the mark tables the same identity when it creates them, so a runner that applies `R__replica_identity.sql` first still ends with both set. Run it as the owner of the awa and queue-storage tables. See the [0.6.17 to 0.6.18 upgrade guide](upgrade-0.6.17-to-0.6.18.md) and [logical replication and CDC](deploying-on-managed-postgres.md#logical-replication-and-cdc).

`R__claim_batch_job_index.sql` indexes compact claim batches by job id. It installs `<schema>.ensure_claim_batch_job_index(slot)` in every queue-storage schema and builds no index itself, so it takes no lock on any awa or queue-storage table and is safe inside a long transaction under live traffic. Claim prune calls that function right after truncating a claim partition, which builds the GIN index on `lease_claim_batches.job_ids` while the partition is empty, so the index covers the ring within one claim-ring cycle. Only a valid, non-partial GIN index on `job_ids` counts; a different index or relation already named `lease_claim_batches_<slot>_job_ids_idx` is left in place with a warning naming it, and that slot keeps scanning until it is dropped or renamed. Do not build the index yourself on a populated partition: the build holds a `SHARE` lock, which blocks claim inserts into that partition, for about half a minute per 100k batches. Run the script as the owner of the queue-storage tables. Binaries before 0.6.15 neither use nor build the index and are unaffected by it, and binaries that use the index read the same rows, by scan, from a schema or partition without it.

`awa migrate` reports the schema version, each patch and what it updated, and storage routing before and after. It exits 1 if a patch is still missing somewhere, such as a queue-storage schema the migrating role cannot use, and names it. `awa::migrations::schema_patch_status` gives the same per-patch view from Rust.

## Checking Schema Version

From SQL:

```sql
SELECT MAX(version) AS schema_version
FROM awa.schema_version;
```

From Rust:

```rust
let version = awa::migrations::current_version(&pool).await?;
```

## Compatibility Notes

Relevant behavior:

- pre-0.4 legacy version rows are normalized automatically during upgrade
- schema versions increase monotonically as new migrations are added; use `awa migrate` rather than depending on a specific numeric version in application code
- `v005` switches admin metadata maintenance from row-level to statement-level triggers
- `SchemaNotMigrated` means your application expects a newer schema than the database currently has
- there are no bundled down migrations

## Rollback Strategy

There are two distinct rollback cases.

### 1. Application Rollback

If a release has to be reverted but the Awa schema migration already ran:

- roll back application code first
- leave the Awa schema in place

That is the expected path because the migrations are additive-only. Schema patches are the same: after the 0.6.10 patch, roll binaries back to 0.6.9 and leave the patch installed (see [Upgrading from 0.6.9 to 0.6.10](upgrade-0.6.9-to-0.6.10.md#roll-back)).

For the planned `0.5.x` -> `0.6` storage transition, there is an additional constraint:

- once the cluster has entered `mixed_transition` and `0.6` has routed jobs to queue storage, a pure fleet downgrade back to `0.5` is not supported
- `0.5` workers do not know how to claim queue-storage work
- `storage abort` is only a rollback path from `mixed_transition` before any queue-storage runtime is live and before any queue-storage rows exist
- once queue-storage has accepted work, keep `0.6` workers available and treat the transition as one-way until finalize or full database restore

### 2. Database Rollback

Awa does not ship reverse SQL. If you need to undo the schema itself, use your normal database rollback controls:

- restore from backup or snapshot
- or own the reverse SQL in your external migration system

Do not expect `awa migrate` to downgrade the schema.

## Breaking Changes

Non-additive representation changes require an explicit compatibility, authority-transition, and rollback procedure documented for that release.

## Recommended Production Flow

The shape depends on whether you're doing a **fresh install** or **upgrading from `0.5.x`**.

### Fresh install (no prior canonical data)

```bash
# 1. Apply schema
awa --database-url "$DATABASE_URL" migrate

# 2. Start workers (Rust or Python). queue-storage runs by default.
```

That's the whole flow. The first worker that comes up in `auto` mode detects the DB is fresh — `state=canonical`, `prepared_engine=NULL`, no canonical jobs ever, no other live workers — and atomically installs the queue-storage schema and advances state directly to `active` via `awa.storage_auto_finalize_if_fresh()`. Subsequent workers see `state=active` and run as queue-storage straight away.

The auto-finalize fast-path **only** fires on a truly fresh DB. Any of these conditions disqualify it and force the operator down the staged `prepare → enter-mixed-transition → finalize` path:

- canonical jobs exist in `awa.jobs` (even terminal-state)
- `prepared_engine` is already set (operator started the staged path)
- another runtime is heartbeating in `awa.runtime_instances`

A job enqueued between `migrate` and the first worker start, such as a seed job or one from a producer deployed ahead of its workers, counts as a canonical job. The database then stays on canonical storage, which `awa storage status` shows as `state: canonical`, until it goes through the staged path. To start on queue storage, start a worker before anything enqueues.

If you specifically want the staged path on a fresh cluster (e.g., to rehearse the transition flow), insert one canonical job before starting any worker, then follow the upgrade-from-0.5.x path.

### Upgrading from `0.5.x`

**Do not use the fresh-install recipe.** Live canonical data and canonical-only `0.5.x` workers must drain through `mixed_transition` before queue storage can take over. Follow the staged transition flow documented above under [`0.5.x` -> `0.6` Queue-Storage Rollout](#05x---06-queue-storage-rollout):

1. Phase 1 — last `0.5.x` release everywhere with `awa migrate` applied.
2. Phase 2 — roll out `0.6` binaries, then `prepare → enter-mixed-transition → finalize`.

Rollback boundaries and `storage abort` semantics are documented in [Rollback Strategy](#rollback-strategy) below.

## Next

- [PostgreSQL roles and privileges](security.md)
- [Deployment guide](deployment.md)
- [Configuration](configuration.md)
- [Troubleshooting](troubleshooting.md)
