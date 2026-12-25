-- v079: a new database starts with parked slots and compact claim routing on.
-- Tracking: https://github.com/hardbyte/awa/issues/779
--
-- Without parked slots (ADR-058), one queue nobody serves or one long attempt
-- stops storage cleanup for every queue. Compact claim routing (v066) lets
-- claims find their jobs without reading the ring's segments.
--
-- Only a database that has never been used gets them here: no job ID was ever
-- drawn and no runtime ever reported. Elsewhere a worker that lacks either
-- feature may come back after the migration, so the owner enables them once
-- the whole fleet runs 0.7 (docs/parked-slots-and-claim-routing.md). A custom
-- storage schema is left alone too.
--
-- Applied again, it leaves the owner's settings alone.
--
-- An external runner whose transaction is not READ COMMITTED leaves both off.
--
-- Live load: none, because the database is unused.

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM awa.schema_version WHERE version = 79)
       OR awa.active_queue_storage_schema() IS DISTINCT FROM 'awa'
       OR EXISTS (SELECT 1 FROM awa.runtime_instances)
       OR (SELECT is_called FROM awa.jobs_id_seq)
       OR (SELECT is_called FROM awa.job_id_seq) THEN
        RETURN;
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE WARNING 'parked slots and claim routing stay off: enabling them needs READ COMMITTED'
            USING HINT = 'Run awa.configure_ring_parking and awa.configure_claim_routes in a READ COMMITTED transaction.';
        RETURN;
    END IF;
    -- A runtime's first report may be committing now. Both functions refuse a
    -- live runtime that is too old, which would fail the migration.
    LOCK TABLE awa.runtime_instances IN SHARE MODE;
    IF EXISTS (SELECT 1 FROM awa.runtime_instances) THEN
        RETURN;
    END IF;
    PERFORM awa.configure_ring_parking('awa', true);
    PERFORM awa.configure_claim_routes('awa', true);
END;
$$;

INSERT INTO awa.schema_version (version, description)
VALUES (79, 'Start new databases with parked slots and compact claim routing')
ON CONFLICT (version) DO NOTHING;
