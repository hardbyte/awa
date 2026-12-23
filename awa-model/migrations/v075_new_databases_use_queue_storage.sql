-- v075: a new database starts on queue storage.
-- Tracking: https://github.com/hardbyte/awa/issues/935
--
-- A database used to stay on the canonical engine until its first worker
-- started, and the worker moved it to queue storage only if it held no job. An
-- application that enqueued before its first worker started left the database
-- canonical for good (#935). The migration now makes the move itself, with the
-- check the worker used: canonical and unprepared, no jobs, and no runtime
-- seen in the last 90 seconds. `awa migrate` admits a canonical database only
-- on those same terms (ADR-037), so every database it brings to this version
-- is on queue storage.
--
-- It activates the default schema, awa. A worker configured for a custom
-- schema takes over a database that has not been used yet.
--
-- A database already on queue storage, or in a staged transition, is left
-- alone. External runners do not run the ADR-037 gate; a canonical database
-- that holds jobs stays canonical there, as before.
--
-- N-1 binaries read the engine from awa.storage_transition_state at start and
-- on every insert, so they follow the change.
--
-- Live load: on a canonical database with no jobs it holds a
-- SHARE ROW EXCLUSIVE lock on the two empty canonical job tables until the
-- migration commits, so an insert in flight finishes before the check. On any
-- other database it reads one row.

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM awa.storage_transition_state
        WHERE singleton AND state = 'canonical' AND prepared_engine IS NULL
    ) THEN
        LOCK TABLE awa.jobs_hot, awa.scheduled_jobs IN SHARE ROW EXCLUSIVE MODE;
        IF NOT awa.storage_auto_finalize_if_fresh('awa') THEN
            RAISE WARNING 'this database holds canonical jobs or has a live runtime, so it stays on the canonical engine'
                USING HINT = 'Finish the storage transition: awa storage prepare --engine queue_storage, enter-mixed-transition, finalize --wait.';
        END IF;
    END IF;
END;
$$;

INSERT INTO awa.schema_version (version, description)
VALUES (75, 'Start new databases on queue storage')
ON CONFLICT (version) DO NOTHING;
