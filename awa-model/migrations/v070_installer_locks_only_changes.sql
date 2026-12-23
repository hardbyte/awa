-- v070: installing over a current schema locks no table a fleet writes.
--
-- awa.install_queue_storage_substrate is idempotent, and prepare_schema(),
-- install(), `awa storage prepare-queue-storage-schema` and the Python client run it on
-- schemas that are already in use. Its ADD COLUMN IF NOT EXISTS, CREATE INDEX
-- IF NOT EXISTS, SET (...) and trigger statements locked about 200 tables in
-- ACCESS EXCLUSIVE, SHARE or SHARE ROW EXCLUSIVE mode even with nothing to
-- change, and kept them to the end of the transaction. Producers and workers
-- lock the same tables in orders of their own, so either side could be
-- cancelled with `deadlock detected`.
--
-- V23_UP replaces the installer with one that looks in the catalog first and
-- runs only the DDL that is still to be made. This file does the same for
-- awa.apply_receipt_plane_fillfactor (v024), which prepare_schema() runs after
-- it. An install that has something to change still locks the tables it
-- changes.
--
-- No schema is reinstalled and no table is touched: function replacement
-- only, whatever the size of the tables. The signatures, results and the
-- schema an install produces are unchanged, so N-1 binaries call both
-- functions as before, and rolling back binaries needs no schema change. A
-- binary that runs before this migration calls the older installer.
--
-- External runners apply the complete `awa migrate --sql --from 69 --to 70`
-- bundle, which carries the new installer.

CREATE OR REPLACE FUNCTION awa.apply_receipt_plane_fillfactor(p_schema TEXT)
RETURNS VOID
LANGUAGE plpgsql
SET search_path = pg_catalog, awa, pg_temp
AS $$
DECLARE
    v_partition_relid OID;
    v_leases_oid      OID;
    v_claims_oid      OID;
    v_is_awa_substrate BOOLEAN;
BEGIN
    v_leases_oid := to_regclass(format('%I.leases', p_schema));
    v_claims_oid := to_regclass(format('%I.lease_claims', p_schema));

    IF v_leases_oid IS NULL OR v_claims_oid IS NULL THEN
        RETURN;
    END IF;

    -- Ownership boundary: only touch AWA-owned substrates. Schemas
    -- that happen to share the `leases` / `lease_claims` table names
    -- but were not installed by `awa.install_queue_storage_substrate`
    -- (e.g. unrelated application tables) must be left alone. The
    -- gating sentinel is the AWA-specific `claim_ready_runtime`
    -- function with its full signature — the same shape
    -- `awa_model::storage::queue_storage_schema_ready` uses to
    -- identify an AWA substrate. The install helper creates that
    -- function in every substrate; no other code path does.
    v_is_awa_substrate := to_regprocedure(format(
        '%I.claim_ready_runtime(text,bigint,double precision,double precision)',
        p_schema
    )) IS NOT NULL;

    IF NOT v_is_awa_substrate THEN
        RETURN;
    END IF;

    FOR v_partition_relid IN
        SELECT inhrelid
        FROM pg_inherits
        JOIN pg_class ON pg_class.oid = inhrelid
        WHERE inhparent IN (v_leases_oid, v_claims_oid)
          AND NOT COALESCE(reloptions, ARRAY[]::text[]) @> ARRAY[
              'fillfactor=50',
              'autovacuum_vacuum_scale_factor=0.0',
              'autovacuum_vacuum_threshold=200',
              'autovacuum_vacuum_cost_limit=2000',
              'autovacuum_vacuum_cost_delay=2'
          ]
    LOOP
        EXECUTE format(
            $alter$
            ALTER TABLE %s SET (
                fillfactor = 50,
                autovacuum_vacuum_scale_factor = 0.0,
                autovacuum_vacuum_threshold = 200,
                autovacuum_vacuum_cost_limit = 2000,
                autovacuum_vacuum_cost_delay = 2
            )
            $alter$,
            v_partition_relid::regclass::text
        );
    END LOOP;
END
$$;

GRANT EXECUTE ON FUNCTION awa.apply_receipt_plane_fillfactor(TEXT) TO PUBLIC;

INSERT INTO awa.schema_version (version, description)
VALUES (70, 'Installing over a current schema locks no table a fleet writes')
ON CONFLICT (version) DO NOTHING;
