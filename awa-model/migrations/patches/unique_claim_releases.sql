-- Schema patch unique_claim_releases: release a pruned job's unique key once
-- completed_retention has passed.
-- Tracking: https://github.com/hardbyte/awa/issues/577
--           https://github.com/hardbyte/awa/issues/828
--
-- Queue-ring prune truncates finished jobs whole, and a job whose
-- unique_states name its final state (completed, by default) still held its
-- row in awa.job_unique_claims. Nothing removed that row, so the key was
-- refused forever. Prune now records each such claim here in the transaction
-- that truncates the job, and the maintenance leader deletes the claim once
-- completed_retention has passed since the job finished.
--
-- A new, empty table with no trigger or foreign key: nothing is scanned or
-- rewritten, no existing table is locked, and the expected wall time is
-- milliseconds. Prune only appends to it, so prune still never waits for a
-- row in awa.job_unique_claims.
--
-- Earlier binaries do not know the table. A leader running one prunes without
-- recording claims, as before; the next leader running a current binary finds
-- the claims left without a job and records them. Current binaries check that
-- the table exists and that they may write it, so they run unchanged against
-- the schema before this patch. awa 0.7's v067 carries the same statements.
--
-- Runtime roles need SELECT, INSERT, UPDATE and DELETE on the table. The
-- default privileges in the security guide grant them; installations without
-- default privileges grant them explicitly.

CREATE TABLE IF NOT EXISTS awa.unique_claim_releases (
    job_id       BIGINT PRIMARY KEY,
    unique_key   BYTEA NOT NULL,
    finalized_at TIMESTAMPTZ NOT NULL
) WITH (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 1000
);

CREATE INDEX IF NOT EXISTS idx_awa_unique_claim_releases_finalized
    ON awa.unique_claim_releases (finalized_at);
