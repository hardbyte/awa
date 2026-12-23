-- v074: wake-ups for queue names longer than 59 bytes.
-- Tracking: https://github.com/hardbyte/awa/issues/560
--
-- PostgreSQL limits a notification channel to 63 bytes and pg_notify raises an
-- error past that, so on queue storage every insert into a queue whose name
-- takes more than 59 bytes failed: 'awa:' uses the other four. The schema
-- allows names of 200 characters. awa.queue_notify_channel(queue) returns
-- 'awa:<queue>' when that fits, as before, and otherwise 'awa:#' and the first
-- 40 hex digits of the name's SHA-256. The Rust side computes the same name in
-- awa_model::wakeup::queue_channel.
--
-- Each function that notifies a queue is rewritten from its own definition, so
-- its signature, owner, privileges and settings are unchanged. One that
-- already calls awa.queue_notify_channel is left alone.
--
-- N-1 binaries listen on 'awa:<queue>', which PostgreSQL truncates for a long
-- name, so they never received its wake-ups and poll instead; they still do.
-- Channels of shorter names do not change.
--
-- Live load: function replacement only. It takes no lock on any awa or
-- queue-storage table.

CREATE OR REPLACE FUNCTION awa.queue_notify_channel(p_queue TEXT)
RETURNS TEXT
LANGUAGE sql
STABLE
PARALLEL SAFE
AS $channel$
    SELECT CASE
        WHEN pg_catalog.octet_length(pg_catalog.convert_to(p_queue, 'UTF8')) <= 59
            THEN 'awa:' || p_queue
        ELSE 'awa:#' || pg_catalog.left(
            pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(p_queue, 'UTF8')), 'hex'),
            40
        )
    END
$channel$;

DO $$
DECLARE
    v_function REGPROCEDURE;
    v_definition TEXT;
    v_updated TEXT;
BEGIN
    FOR v_function IN
        SELECT routine.oid::regprocedure
        FROM pg_catalog.pg_proc AS routine
        WHERE routine.pronamespace = 'awa'::regnamespace
          AND routine.proname IN (
              'insert_job_compat', 'insert_jobs_compat_batch', 'notify_new_job'
          )
    LOOP
        v_definition := pg_get_functiondef(v_function::oid);
        v_updated := regexp_replace(
            v_definition,
            'pg_notify\(\s*''awa:''\s*\|\|\s*([A-Za-z_][A-Za-z0-9_.]*)\s*,',
            'pg_notify(awa.queue_notify_channel(\1),',
            'g'
        );
        IF v_updated <> v_definition THEN
            EXECUTE v_updated;
        ELSIF position('queue_notify_channel' IN v_definition) = 0 THEN
            RAISE WARNING '% does not notify through awa.queue_notify_channel; inserts into queues with names over 59 bytes may fail',
                v_function;
        END IF;
    END LOOP;
END;
$$;

INSERT INTO awa.schema_version (version, description)
VALUES (74, 'Wake-ups for queue names longer than 59 bytes')
ON CONFLICT (version) DO NOTHING;
