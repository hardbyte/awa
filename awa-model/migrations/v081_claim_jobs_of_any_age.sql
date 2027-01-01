-- v081: claim jobs of any age.
-- Tracking: https://github.com/hardbyte/awa/issues/1026
--
-- claim_ready_runtime and each claim_ready_slot_<n> cast the number of aging
-- intervals a job has waited to smallint. Once a ready job is older than
-- 32,767 intervals (22.75 days at the default of 60 s), a claim that reaches
-- it fails with 22003. The dispatcher claims again with a longer interval, so
-- workers get past such a job, but every attempt costs a failed statement and
-- any other caller gets the error. Priorities run from 1 to 4, so the count is
-- now held between 0 and 4 before the cast. A job whose run_at is ahead of the
-- database's clock no longer drops below its own priority.
--
-- V23_UP writes the new claim bodies into new substrates. This file rewrites
-- the installed functions of the default and every discovered custom
-- queue-storage schema, parked slots included, found by their exact
-- signatures, from their own definitions, so signatures, owners, privileges
-- and settings are unchanged. A function that already has the change (a fresh
-- install or a replay) is left alone. One that doesn't match the released text
-- is left as it is and a warning names it.
--
-- N-1 binaries call the same functions with the same arguments and results,
-- so they run the same before and after the migration, and rolling back
-- binaries needs no schema change. A binary that runs before the migration
-- keeps the dispatcher's retry.
--
-- Live load: function replacement only. It takes no lock on any awa or
-- queue-storage table, and its work scales with the number of claim
-- functions, not with job count.
--
-- External runners apply the complete `awa migrate --sql --from 80 --to 81`
-- bundle, which refreshes trusted queue-storage discovery before this block.
-- Run it as the owner of the claim functions, or as a migrator that can
-- SET ROLE to it.

DO $$
DECLARE
    v_schema TEXT;
    v_queue_slots INT;
    v_function REGPROCEDURE;
    v_definition TEXT;
    v_updated TEXT;
    v_marker CONSTANT TEXT := 'LEAST(GREATEST(FLOOR(';
BEGIN
    FOR v_schema IN
        SELECT discovered.schema_name FROM awa.queue_storage_schemas() AS discovered
    LOOP
        -- Serialize with a concurrent prepare_schema() of the same schema. This
        -- is an advisory lock, not a table lock: claims and completions do not
        -- take it.
        PERFORM pg_advisory_xact_lock(
            hashtextextended(format('awa.queue_storage.install:%I', v_schema), 0)
        );
        IF to_regclass(format('%I.queue_ring_state', v_schema)) IS NULL THEN
            CONTINUE;
        END IF;
        EXECUTE format(
            'SELECT slot_count FROM %I.queue_ring_state WHERE singleton = TRUE',
            v_schema
        )
        INTO v_queue_slots;

        FOR v_function IN
            SELECT candidate.proc
            FROM (
                SELECT to_regprocedure(format(
                    '%I.claim_ready_runtime(text,bigint,double precision,double precision)',
                    v_schema
                )) AS proc
                UNION ALL
                SELECT to_regprocedure(format(
                    '%I.claim_ready_slot_%s(text,int,bigint,smallint,smallint,bigint,bigint,double precision,timestamptz,timestamptz,double precision,bigint)',
                    v_schema,
                    slots.slot
                ))
                FROM (
                    SELECT generate_series(0, COALESCE(v_queue_slots, 0) - 1)
                    UNION ALL
                    VALUES (1000), (1001) -- the parked slots (ADR-058)
                ) AS slots(slot)
            ) AS candidate
            WHERE candidate.proc IS NOT NULL
        LOOP
            v_definition := pg_get_functiondef(v_function::oid);
            CONTINUE WHEN position(v_marker IN v_definition) > 0;
            v_updated := regexp_replace(
                v_definition,
                '- FLOOR([(]\s+EXTRACT[(]EPOCH FROM [(]clock_timestamp[(][)] - (candidate|ready)[.]run_at[)][)] / p_aging_secs\s+[)])::smallint',
                '- LEAST(GREATEST(FLOOR\1, 0), 4)::smallint'
            );
            IF v_updated = v_definition THEN
                RAISE WARNING 'awa v081: % does not match the released claim text and still fails on very old jobs',
                    v_function;
                CONTINUE;
            END IF;
            EXECUTE v_updated;
        END LOOP;
    END LOOP;
END;
$$;

INSERT INTO awa.schema_version (version, description)
VALUES (81, 'Claim jobs of any age')
ON CONFLICT (version) DO NOTHING;
