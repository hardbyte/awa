-- v066: install <schema>.assert_attempt, the attempt guard of ADR-042.
-- Tracking: https://github.com/hardbyte/awa/issues/920
-- Design: docs/adr/042-caller-owned-finalization-transactions.md (Amendment: attempt guard)
--
-- Adds one SECURITY DEFINER function to each queue-storage schema. It writes
-- nothing and no runtime path calls it, so N-1 binaries run unchanged against
-- the migrated schema and never notice it. A binary that offers the guard
-- checks for the function and reports it unavailable before this migration.
-- Rolling back binaries leaves the function in place, unused.
--
-- Live load: function creation and grants only; no table DDL, scans or table
-- locks beyond the catalog. Expected wall time is milliseconds per schema.
--
-- External runners apply the complete `awa migrate --sql --from 65 --to 66`
-- bundle, which refreshes trusted queue-storage discovery and
-- awa.refresh_attempt_guard_helper before this block. Run it as the owner of
-- the queue-storage tables, or as a migrator that can SET ROLE to it.

DO $$
DECLARE
    v_schema TEXT;
BEGIN
    FOR v_schema IN
        SELECT discovered.schema_name FROM awa.queue_storage_schemas() AS discovered
    LOOP
        IF to_regclass(format('%I.leases', v_schema)) IS NULL
           OR to_regclass(format('%I.lease_claim_batches', v_schema)) IS NULL THEN
            CONTINUE;
        END IF;
        PERFORM pg_advisory_xact_lock(
            hashtextextended(format('awa.queue_storage.install:%I', v_schema), 0)
        );
        PERFORM awa.refresh_attempt_guard_helper(v_schema);
    END LOOP;
END;
$$;

INSERT INTO awa.schema_version (version, description)
VALUES (66, 'Attempt guard: <schema>.assert_attempt')
ON CONFLICT (version) DO NOTHING;
