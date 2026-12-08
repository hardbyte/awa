-- v065: runtimes report the long-running attempts they hold.
-- Tracking: https://github.com/hardbyte/awa/issues/905
-- Design: docs/adr/055-attempt-instance.md
--
-- Adds awa.runtime_attempts, one row per runtime instance listing up to 1,000
-- (job_id, run_lease) pairs the instance has held for at least a snapshot
-- interval, and a nullable awa.runtime_instances.attempts_unpublished_since
-- that a runtime sets while it cannot write that row.
--
-- The table has no foreign key and no trigger, so writing it takes no lock on
-- runtime_instances and not the cron protocol lock. No job transition reads or
-- writes it. Adding the column has no default, so it is a catalog change; it
-- takes ACCESS EXCLUSIVE on runtime_instances for that moment, which waits
-- only for snapshot writes and admin reads of a table with one row per
-- instance. Nothing is scanned or rewritten. Expected wall time is
-- milliseconds once those locks are granted.
--
-- N-1 binaries do not know the table and never publish; their snapshot upserts
-- name their columns, so they leave attempts_unpublished_since null. Binaries
-- that carry the reporter check for the table and the column before using
-- them, so they run unchanged against the schema before this migration and
-- start publishing once it commits. Rolling back binaries leaves both in
-- place, unused. External runners apply this file as is; there is no
-- preflight.

CREATE TABLE IF NOT EXISTS awa.runtime_attempts (
    instance_id    UUID PRIMARY KEY,
    storage_schema TEXT,
    published_at   TIMESTAMPTZ NOT NULL,
    held_total     INTEGER NOT NULL,
    job_ids        BIGINT[] NOT NULL,
    run_leases     BIGINT[] NOT NULL,
    CONSTRAINT runtime_attempts_pairs_match
        CHECK (cardinality(job_ids) = cardinality(run_leases)),
    CONSTRAINT runtime_attempts_total_covers_list
        CHECK (held_total >= cardinality(job_ids))
) WITH (
    fillfactor = 50,
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold = 50,
    toast.autovacuum_vacuum_scale_factor = 0,
    toast.autovacuum_vacuum_threshold = 200
);

ALTER TABLE awa.runtime_instances
    ADD COLUMN IF NOT EXISTS attempts_unpublished_since TIMESTAMPTZ;

INSERT INTO awa.schema_version (version, description)
VALUES (65, 'Runtimes report the long-running attempts they hold')
ON CONFLICT (version) DO NOTHING;
