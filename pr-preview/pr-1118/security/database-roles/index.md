> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# Database roles and privileges

AWA can run with one database user, but production deployments should separate schema management from runtime execution.

## Role model

```text
awa_owner       NOLOGIN   owns the schema and its objects
└── awa_migrator  LOGIN   runs migrations; member of awa_owner

awa_runtime     LOGIN     workers, producers, admin UI and CLI operations
```

Create the roles as a superuser or a role with the cluster-wide `CREATEROLE` attribute. Database ownership alone cannot create roles:

```sql
CREATE ROLE awa_owner NOLOGIN;
CREATE ROLE awa_migrator LOGIN PASSWORD 'replace-me';
CREATE ROLE awa_runtime LOGIN PASSWORD 'replace-me';

GRANT awa_owner TO awa_migrator;
GRANT CONNECT ON DATABASE mydb TO awa_migrator, awa_runtime;
GRANT CREATE ON DATABASE mydb TO awa_owner;
```

Run migrations through the migrator login while making `awa_owner` the effective role for every migration connection:

```bash
PGOPTIONS='-c role=awa_owner' \
  awa --database-url "$AWA_MIGRATOR_DATABASE_URL" migrate
```

This makes the `awa` schema and the tables, sequences, functions, and standalone enum/domain types created by migrations belong to the non-login owner from the outset. It also avoids relying on membership or default privileges to repair ownership later. The `awa_migrator` login must be allowed to `SET ROLE awa_owner`; on PostgreSQL 16 and newer, preserve that option when granting the membership.

## Runtime grants

The 0.6 and 0.7 runtimes use `SECURITY INVOKER` triggers and maintenance helpers, so their grants are intentionally broader than an application's enqueue-only privileges:

```sql
GRANT USAGE ON SCHEMA awa TO awa_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
  ON ALL TABLES IN SCHEMA awa TO awa_runtime;
GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA awa TO awa_runtime;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA awa TO awa_runtime;

REVOKE EXECUTE ON FUNCTION
  awa.install_queue_storage_substrate(TEXT, INT, INT, INT, BOOLEAN)
  FROM awa_runtime;

-- Halting and resuming maintenance is for operators, not runtimes.
REVOKE ALL ON awa.runtime_controls FROM awa_runtime;
GRANT SELECT ON awa.runtime_controls TO awa_runtime;
REVOKE EXECUTE ON FUNCTION
  awa.halt_runtime_scope(TEXT, TEXT, TEXT),
  awa.resume_runtime_scope(TEXT, UUID)
  FROM awa_runtime;
```

Run the last three statements again after any later grant on all tables or functions; see [Runtime control privileges](#runtime-control-privileges).

The runtime needs `TRUNCATE` for guarded ring-partition reclamation. Compatibility COPY through `InsertOpts::copy()` also needs `TEMP` on the database; direct queue-storage COPY does not use that temporary staging table.

Set matching default privileges for every role that creates objects during migrations, **before** you migrate. An upgrade can add functions that running workers need at once: without these, they stop claiming jobs until you grant access.

```sql
ALTER DEFAULT PRIVILEGES FOR ROLE awa_owner IN SCHEMA awa
  GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO awa_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE awa_owner IN SCHEMA awa
  GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO awa_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE awa_owner IN SCHEMA awa
  GRANT EXECUTE ON FUNCTIONS TO awa_runtime;
```

If an existing installation created objects as `awa_migrator` without first setting the owner role, transfer every existing schema object to `awa_owner` before relying on owner-scoped defaults. New migrations should use the effective-role command above.

### Compact claim routing

For [compact routing](../../parked-slots-and-claim-routing/index.md#compact-claim-routing),
keep producer-only roles off `route_ends`. The late-write trigger runs as
the schema owner with a pinned search path and no public execute grant.
Only maintenance needs to replace directory rows. Maintenance uses the
schema owner's `sync_route_guards(boolean)` function for trigger DDL.
Keep table ownership and `TRIGGER` with the owner. Enabling routing grants the
rest to each role that may `TRUNCATE` `ready_segments`.

## Runtime control privileges

From schema v067 an operator can [halt maintenance pruning](../../runtime-controls/index.md). Only a role granted `EXECUTE` on `awa.halt_runtime_scope` and `awa.resume_runtime_scope`, the schema owner or a superuser can. The migration takes both functions, and every privilege but `SELECT` on `awa.runtime_controls`, away from `PUBLIC` and from the roles that default privileges gave them to, and it keeps grants an operator role already holds. Grant an operator role as in [Runtime controls](../../runtime-controls/index.md#privileges).

A runtime role needs these, which the default privileges above give it:

| Object | Privileges | Without them |
| --- | --- | --- |
| `awa.runtime_controls` | `SELECT` | The runtime stops pruning and cleanup within five seconds, and logs a warning. |
| `awa.runtime_control_observations` | `SELECT, INSERT, UPDATE, DELETE` | `awa control status` cannot confirm the runtime saw a halt. |
| `awa.runtime_maintenance_eligibility` | `SELECT, INSERT, DELETE` | A runtime started with `maintenance_leader(false)` still never leads, but reads as eligible. |

An installation without default privileges must grant them together with v067:

```sql
GRANT SELECT ON awa.runtime_controls TO awa_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE
  ON awa.runtime_control_observations TO awa_runtime;
GRANT SELECT, INSERT, DELETE
  ON awa.runtime_maintenance_eligibility TO awa_runtime;
```

This protects the requested halt, not the reported confirmation. A holder of the runtime credentials can write any runtime's observation or delete its `awa.runtime_instances` row, so `halted` is not proof against a compromised runtime.

## Lane sequences

Each queue lane, `(queue, priority, enqueue_shard)`, has an enqueue and a claim sequence. From schema v053 they are created by the schema owner, whichever role first enqueues into, claims from or promotes into the lane: the lane helpers call `provision_lane` and `provision_lane_sequences` in the queue-storage schema. These are `SECURITY DEFINER` functions owned by the schema owner with a pinned `search_path`. They only create lanes, after checking that the queue is set, the priority is 1–4 and the shard is 0–63. A runtime therefore needs neither schema `CREATE` nor default privileges to start using a new queue, priority or shard.

From schema v073, only roles that may `INSERT` or `UPDATE` `queue_enqueue_heads` or `queue_claim_heads` can execute them, so a read-only role with schema `USAGE` cannot create lanes. The migration, and each later schema preparation, gives `EXECUTE` to the roles that hold those table privileges at that moment and takes it from `PUBLIC` and everyone else. For a role you add later, grant both, as the [runtime grants](#runtime-grants) do. Without `EXECUTE`, a role's first use of a new lane falls back to creating its sequences itself, which needs schema `CREATE`.

Their inserts into `queue_lanes`, `queue_enqueue_heads` and `queue_claim_heads` fire those tables' triggers as the schema owner, so don't grant `TRIGGER` on them to any other role. `provision_lane` refuses to run while one of the tables has an enabled trigger whose function is neither Awa's own nor owned by the table owner or a superuser.

A new lane sequence gets the privileges of the head table it backs. A role that may `INSERT` or `UPDATE` `queue_enqueue_heads` gets `USAGE, SELECT, UPDATE` on the enqueue sequences, and one that may only `SELECT` it gets `SELECT`; `queue_claim_heads` does the same for the claim sequences. Granting the runtime the table privileges above is enough, and no sequence default privileges are needed for lanes.

Run migrations with the schema owner as the effective role, as above, so the provisioning functions belong to it. A migrator that cannot `SET ROLE` to the owner leaves them owned by itself and the migration warns.

`awa storage prepare-queue` still creates every priority and shard of a queue in one transaction, and any runtime role may run it. Use it to create lanes before a deploy rather than on first use.

### Check and repair lane ownership

Lanes created before v053 belong to whichever role touched them first, and only that role, or the roles its default privileges named, can use them. A different runtime role then fails with `permission denied for sequence` on that lane. List lane sequences that are not owned by the schema owner or lack a runtime grant (read-only, any role):

```bash
awa --database-url "$AWA_DATABASE_URL" storage lane-sequences --schema awa
```

```sql
SELECT * FROM awa.lane_sequence_problems('awa');
```

The command exits 2 while any remain.

`awa migrate` repairs them once the migration commits, one sequence per short transaction: it gives each sequence to the schema owner and adds its missing grants, wherever it is allowed to. Reassigning takes the sequence's `ACCESS EXCLUSIVE` lock, so the repair waits at most 300 ms for it. A sequence that an open enqueue or claim holds for longer is skipped, left unchanged and reported as busy. A sequence the repair is not allowed to change is reported with the roles that can finish it. Neither fails the migration. Run the repair again at any time; it is idempotent:

```bash
awa --database-url "$AWA_MIGRATOR_DATABASE_URL" storage lane-sequences --repair
```

Which role can repair a sequence:

- Reassigning it needs a role that holds the current owner's privileges (a member of the owner, with inheritance) and can `SET ROLE` to the schema owner.
- Adding its grants needs the current owner's privileges.

The schema owner holds neither the migration role's nor an application role's privileges, so a repair running as `awa_owner` cannot reassign sequences those roles created. That includes the migration role connected with `PGOPTIONS='-c role=awa_owner'`. Run the repair as the migration role itself, without `PGOPTIONS`, as above. `awa migrate` and `--repair` retry each sequence the effective role could not repair as the login role, so `awa migrate` run with `PGOPTIONS='-c role=awa_owner'`, as documented, still repairs the migration role's sequences.

For a migrator with SET-only membership in `awa_owner`, grant schema access and helper execution explicitly before running the repair. Run as the schema owner:

```sql
GRANT USAGE ON SCHEMA awa TO awa_migrator;
GRANT EXECUTE ON FUNCTION
  awa.lane_sequence_problems(TEXT, TEXT),
  awa.repair_lane_sequence(TEXT, TEXT)
  TO awa_migrator;
```

For a custom queue-storage schema, also grant `USAGE` on that schema. The migrator must still hold the old sequence owner's privileges and be allowed to `SET ROLE` to the schema owner; inherited privileges from the schema owner are not required.

For each sequence that remains, the output lists `repair_roles`, the login roles other than superusers that can repair it, and the statements to run. A busy sequence only needs another `--repair`. When `repair_roles` is empty, which is usual for a sequence an application role created on managed PostgreSQL, either:

- run `missing_grants` as the current owner. Every runtime role can then use the lane, although the owner stays unchanged; or
- give the migration role the owner's privileges, for example `GRANT app_role TO awa_migrator` from a role with `ADMIN` on `app_role`, rerun `--repair` as the migration role, then revoke the membership.

Without the CLI, repair one sequence per transaction from `psql` in autocommit mode, connected as the migration role:

```sql
SELECT format('SELECT * FROM awa.repair_lane_sequence(%L, %L)', 'awa', sequence_name)
FROM awa.lane_sequence_problems('awa') \gexec
```

## Claim batch index

From schema v054 each queue-storage schema has `ensure_claim_batch_job_index(slot)`. Claim prune calls it right after truncating a claim slot to give that `lease_claim_batches` partition its GIN index on `job_ids`. It is `SECURITY DEFINER`, owned by the owner of `lease_claim_batches` (creating an index needs table ownership), with a pinned `search_path`. It only creates that one index, and only on a partition that is empty and unlocked. From v056 only a valid, non-partial GIN index on `job_ids` counts; a different index or relation already named `lease_claim_batches_<slot>_job_ids_idx` is left in place with a warning naming it, and that slot keeps scanning until it is dropped or renamed. `PUBLIC` cannot execute it. Each time the migration or installer runs, `EXECUTE` is reset to exactly the roles that then hold `TRUNCATE` on `lease_claim_batches`: a runtime role given `TRUNCATE` later gets it on the next run (or from `GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA` above until then), and a role that has lost `TRUNCATE` loses it. A runtime that cannot execute it skips the step and claims keep working.

## Attempt guard

From schema v078 each queue-storage schema has `assert_attempt(...)`, the attempt guard of [ADR-042](../../adr/042-caller-owned-finalization-transactions/index.md). It is `SECURITY DEFINER`, owned by the owner of `leases`, with a pinned `search_path` and every table it reads schema-qualified. `PUBLIC` cannot execute it. Each time the migration or installer runs, `EXECUTE` is granted to every role that then holds `UPDATE` on `leases`, which includes `awa_runtime`; grants made by hand are kept. If the owner of `leases` cannot read the receipt and closure tables, the installer warns and leaves the function out.

A handler calls the guard on its worker's pool, so the runtime role needs nothing more. A separate application role that guards attempts from its own connections needs `EXECUTE` on the function in each queue-storage schema it guards (the default is `awa`):

```sql
GRANT USAGE ON SCHEMA awa TO app_writer;
GRANT EXECUTE ON FUNCTION awa.assert_attempt(BIGINT, BIGINT, INTEGER, BIGINT, BIGINT, INTEGER, UUID) TO app_writer;
```

## Custom queue-storage schemas

From schema v062 each queue-storage schema has `enqueue_ring_cursor()` and the sequence `queue_ring_generation_floor` (#847). Enqueues call the function to choose the queue-ring generation they write into; it raises the floor to the generation its caller can see and returns the newer of the two. It is `SECURITY DEFINER`, owned by the owner of `queue_ring_state`, with a pinned `search_path` and every table it reads schema-qualified, and `PUBLIC` may execute it, so the runtime needs no grant on the function or the sequence. It returns only the ring cursor and cannot move the floor past a committed generation. If the migration role can neither give the function to that owner nor read the ring itself, the installer warns and leaves the function out, and enqueues read the cursor directly as before v062.

Repeat the schema, table, sequence, function, and default-privilege grants for a custom queue-storage schema. Prepare custom schemas as the migrator; the runtime needs DML, sequence access, function execution, and `TRUNCATE`, but never DDL. Check lanes in a custom schema with `awa storage lane-sequences --schema <name>`. See [Queue storage](../../queue-storage-substrate/index.md).

## Why the grants are broad

Runtime triggers maintain queue counts, descriptors, uniqueness claims, and other metadata as the invoking role. The elected maintenance task promotes and rescues jobs, refreshes metadata, and reclaims eligible ring slots. Consequently a login holding `awa_runtime` is trusted Awa infrastructure: do not grant it to a producer-only application or a public callback service.

[ADR-042](../../adr/042-caller-owned-finalization-transactions/index.md) and [ADR-043](../../adr/043-postgresql-capability-functions/index.md) describe accepted/proposed boundaries for a narrower application finalizer and capability-specific runtime roles. Neither 0.6 nor 0.7 implements them.

## Verify the split

- Connect as the migrator to run `awa migrate`.
- Connect as the runtime to start workers and run ordinary `awa job` / `awa queue` commands.
- Confirm the runtime cannot create or alter schema objects.
- Keep the migrator credential out of worker and admin-service configuration.
