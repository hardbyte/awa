-- v081: awa.insert_jobs, the public SQL function for adding many jobs.
-- Tracking: https://github.com/hardbyte/awa/issues/342
-- Contract: docs/add-jobs-from-sql.md
--
-- insert_jobs reads each job as insert_job does and stores them all through
-- insert_jobs_compat_batch, which takes every unique key, in key order, before
-- it takes a lane. Separate insert_job calls in one transaction hold a lane
-- while they wait for the next key, and can deadlock with another producer.
--
-- What insert_job does with a request moves unchanged into resolve_job, which
-- both functions call. insert_job keeps its signature, result and errors.
--
-- N-1 binaries don't call these functions and run unchanged against the
-- migrated schema. Rolling back binaries leaves them in place.
--
-- Live load: function creation only. It takes no lock on any awa or
-- queue-storage table.

-- Check one request and work out what the storage functions need for it.
CREATE OR REPLACE FUNCTION awa.resolve_job(
    kind TEXT,
    queue TEXT,
    args JSONB,
    opts JSONB,
    OUT job_queue TEXT,
    OUT job_args JSONB,
    OUT state awa.job_state,
    OUT priority SMALLINT,
    OUT max_attempts SMALLINT,
    OUT run_at TIMESTAMPTZ,
    OUT metadata JSONB,
    OUT tags TEXT[],
    OUT unique_key BYTEA,
    OUT unique_states BIT(8),
    OUT ordering_key BYTEA
)
LANGUAGE plpgsql
SET search_path = pg_catalog, awa, pg_temp
AS $$
DECLARE
    v_queue CONSTANT TEXT := coalesce(resolve_job.queue, 'default');
    v_args CONSTANT JSONB := coalesce(resolve_job.args, '{}'::jsonb);
    v_opts CONSTANT JSONB := coalesce(resolve_job.opts, '{}'::jsonb);
    v_key TEXT;
    v_value JSONB;
    v_type TEXT;
    v_text TEXT;
    v_priority SMALLINT := 2;
    v_max_attempts SMALLINT := 25;
    v_run_at TIMESTAMPTZ;
    v_metadata JSONB := '{}'::jsonb;
    v_tags TEXT[] := '{}'::text[];
    v_ordering_key BYTEA;
    v_unique BOOLEAN := false;
    v_by_args BOOLEAN := true;
    v_by_queue BOOLEAN := false;
    v_period BIGINT;
    v_bucket BIGINT;
    -- In the order of the mask's bits, from the left.
    v_state_names CONSTANT TEXT[] := ARRAY[
        'scheduled', 'available', 'running', 'completed',
        'retryable', 'failed', 'cancelled', 'waiting_external'
    ];
    v_unique_states BIT(8) := B'11111000';
BEGIN
    IF resolve_job.kind IS NULL THEN
        RAISE EXCEPTION 'kind must not be null' USING ERRCODE = '22023';
    END IF;
    IF length(resolve_job.kind) > 200 THEN
        RAISE EXCEPTION 'kind must be at most 200 characters, got %', length(resolve_job.kind)
            USING ERRCODE = '22023';
    END IF;
    IF length(v_queue) > 200 THEN
        RAISE EXCEPTION 'queue must be at most 200 characters, got %', length(v_queue)
            USING ERRCODE = '22023';
    END IF;
    IF jsonb_typeof(v_opts) <> 'object' THEN
        RAISE EXCEPTION 'opts must be a JSON object' USING ERRCODE = '22023';
    END IF;

    FOR v_key, v_value IN SELECT option.key, option.value FROM jsonb_each(v_opts) AS option LOOP
        v_type := jsonb_typeof(v_value);
        v_text := v_value #>> '{}';
        CASE v_key
        WHEN 'priority' THEN
            CONTINUE WHEN v_type = 'null';
            IF v_type <> 'number' OR v_text::numeric NOT IN (1, 2, 3, 4) THEN
                RAISE EXCEPTION 'opts.priority must be a whole number from 1 to 4'
                    USING ERRCODE = '22023';
            END IF;
            v_priority := v_text::numeric;
        WHEN 'max_attempts' THEN
            CONTINUE WHEN v_type = 'null';
            IF v_type <> 'number' OR v_text::numeric NOT BETWEEN 1 AND 1000
                OR v_text::numeric <> trunc(v_text::numeric)
            THEN
                RAISE EXCEPTION 'opts.max_attempts must be a whole number from 1 to 1000'
                    USING ERRCODE = '22023';
            END IF;
            v_max_attempts := v_text::numeric;
        WHEN 'run_at' THEN
            CONTINUE WHEN v_type = 'null';
            -- Without an offset the time would depend on the session's zone.
            IF v_type <> 'string' OR v_text !~
                '^\d{4}-\d\d-\d\d[Tt ]\d\d:\d\d:\d\d(\.\d+)?([Zz]|[+-]\d\d:\d\d)$'
            THEN
                RAISE EXCEPTION 'opts.run_at must be an RFC 3339 time with its offset, such as "2027-01-31T09:00:00Z"'
                    USING ERRCODE = '22023';
            END IF;
            v_run_at := v_text::timestamptz;
        WHEN 'metadata' THEN
            CONTINUE WHEN v_type = 'null';
            IF v_type <> 'object' THEN
                RAISE EXCEPTION 'opts.metadata must be a JSON object' USING ERRCODE = '22023';
            END IF;
            v_metadata := v_value;
        WHEN 'tags' THEN
            CONTINUE WHEN v_type = 'null';
            IF v_type <> 'array' OR jsonb_array_length(v_value) > 20 OR EXISTS (
                SELECT 1 FROM jsonb_array_elements(v_value) AS tag WHERE jsonb_typeof(tag) <> 'string'
            ) THEN
                RAISE EXCEPTION 'opts.tags must be an array of at most 20 strings'
                    USING ERRCODE = '22023';
            END IF;
            v_tags := ARRAY(
                SELECT tag.value
                FROM jsonb_array_elements_text(v_value) WITH ORDINALITY AS tag (value, position)
                ORDER BY tag.position
            );
        WHEN 'ordering_key', 'ordering_key_hex' THEN
            CONTINUE WHEN v_type = 'null';
            IF v_type <> 'string' THEN
                RAISE EXCEPTION 'opts.% must be a string', v_key USING ERRCODE = '22023';
            END IF;
            IF v_ordering_key IS NOT NULL THEN
                RAISE EXCEPTION 'opts takes ordering_key or ordering_key_hex, not both'
                    USING ERRCODE = '22023';
            END IF;
            IF v_key = 'ordering_key' THEN
                v_ordering_key := convert_to(v_text, 'UTF8');
            ELSIF v_text ~ '^([0-9A-Fa-f]{2})*$' THEN
                v_ordering_key := decode(v_text, 'hex');
            ELSE
                RAISE EXCEPTION 'opts.ordering_key_hex must be pairs of hex digits'
                    USING ERRCODE = '22023';
            END IF;
        WHEN 'unique' THEN
            CONTINUE WHEN v_type = 'null';
            IF v_type <> 'object' THEN
                RAISE EXCEPTION 'opts.unique must be a JSON object' USING ERRCODE = '22023';
            END IF;
            v_unique := true;
        ELSE
            RAISE EXCEPTION 'opts has an unknown key "%"', v_key
                USING ERRCODE = '22023',
                      HINT = 'Known keys: priority, max_attempts, run_at, metadata, tags, unique, ordering_key, ordering_key_hex.';
        END CASE;
    END LOOP;

    PERFORM awa.check_storable_json('args', v_args);
    PERFORM awa.check_storable_json('opts.metadata', v_metadata);

    IF v_unique THEN
        FOR v_key, v_value IN
            SELECT option.key, option.value FROM jsonb_each(v_opts -> 'unique') AS option
        LOOP
            v_type := jsonb_typeof(v_value);
            v_text := v_value #>> '{}';
            CASE v_key
            WHEN 'by_args', 'by_queue' THEN
                CONTINUE WHEN v_type = 'null';
                IF v_type <> 'boolean' THEN
                    RAISE EXCEPTION 'opts.unique.% must be true or false', v_key
                        USING ERRCODE = '22023';
                END IF;
                IF v_key = 'by_args' THEN
                    v_by_args := v_text::boolean;
                ELSE
                    v_by_queue := v_text::boolean;
                END IF;
            WHEN 'period_seconds' THEN
                CONTINUE WHEN v_type = 'null';
                IF v_type <> 'number' OR v_text::numeric NOT BETWEEN 1 AND 1000000000000000
                    OR v_text::numeric <> trunc(v_text::numeric)
                THEN
                    RAISE EXCEPTION 'opts.unique.period_seconds must be a whole number of seconds, at least 1'
                        USING ERRCODE = '22023';
                END IF;
                v_period := v_text::numeric;
            WHEN 'states' THEN
                CONTINUE WHEN v_type = 'null';
                IF v_type <> 'array' OR jsonb_array_length(v_value) = 0
                    OR EXISTS (
                        SELECT 1 FROM jsonb_array_elements(v_value) AS name
                        WHERE jsonb_typeof(name) <> 'string' OR name #>> '{}' <> ALL (v_state_names)
                    )
                THEN
                    RAISE EXCEPTION 'opts.unique.states must be an array of one or more job states'
                        USING ERRCODE = '22023',
                              HINT = 'Job states: ' || array_to_string(v_state_names, ', ') || '.';
                END IF;
                v_unique_states := (
                    SELECT string_agg(CASE WHEN v_value ? name THEN '1' ELSE '0' END, '' ORDER BY position)
                    FROM unnest(v_state_names) WITH ORDINALITY AS names (name, position)
                )::bit(8);
            ELSE
                RAISE EXCEPTION 'opts.unique has an unknown key "%"', v_key
                    USING ERRCODE = '22023',
                          HINT = 'Known keys: by_args, by_queue, period_seconds, states.';
            END CASE;
        END LOOP;

        IF v_period IS NOT NULL THEN
            v_bucket := div(floor(extract(epoch FROM clock_timestamp())), v_period);
            v_metadata := v_metadata
                || jsonb_build_object('awa:unique_until', (v_bucket + 1) * v_period);
        END IF;
        resolve_job.unique_key := awa.compute_unique_key(
            resolve_job.kind,
            CASE WHEN v_by_queue THEN v_queue END,
            CASE WHEN v_by_args THEN v_args END,
            v_bucket
        );
    END IF;

    job_queue := v_queue;
    job_args := v_args;
    state := CASE WHEN v_run_at IS NULL THEN 'available' ELSE 'scheduled' END;
    priority := v_priority;
    max_attempts := v_max_attempts;
    run_at := v_run_at;
    metadata := v_metadata;
    tags := v_tags;
    unique_states := CASE WHEN v_unique THEN v_unique_states END;
    ordering_key := v_ordering_key;
END;
$$;

-- The hash that chooses a job's enqueue shard, as insert_job_compat computes it.
CREATE OR REPLACE FUNCTION awa.ordering_key_hash(ordering_key BYTEA)
RETURNS NUMERIC
LANGUAGE plpgsql
IMMUTABLE
STRICT
PARALLEL SAFE
SET search_path = pg_catalog, awa, pg_temp
AS $$
DECLARE
    v_hash NUMERIC := 14695981039346656037;
BEGIN
    FOR v_index IN 0..octet_length(ordering_key) - 1 LOOP
        v_hash := mod(
            v_hash * 1099511628211 + get_byte(ordering_key, v_index),
            18446744073709551616
        );
    END LOOP;
    RETURN v_hash;
END;
$$;

CREATE OR REPLACE FUNCTION awa.insert_job(
    kind TEXT,
    queue TEXT DEFAULT 'default',
    args JSONB DEFAULT '{}'::jsonb,
    opts JSONB DEFAULT '{}'::jsonb,
    OUT id BIGINT,
    OUT state TEXT,
    OUT run_at TIMESTAMPTZ,
    OUT unique_key BYTEA
)
LANGUAGE plpgsql
SET search_path = pg_catalog, awa, pg_temp
AS $$
DECLARE
    v_job RECORD;
BEGIN
    v_job := awa.resolve_job(insert_job.kind, insert_job.queue, insert_job.args, insert_job.opts);
    insert_job.unique_key := v_job.unique_key;
    SELECT job.id, job.state::text, job.run_at
    INTO insert_job.id, insert_job.state, insert_job.run_at
    FROM awa.insert_job_compat(
        insert_job.kind, v_job.job_queue, v_job.job_args, v_job.state,
        v_job.priority, v_job.max_attempts, v_job.run_at, v_job.metadata,
        v_job.tags, v_job.unique_key, v_job.unique_states, v_job.ordering_key
    ) AS job;
END;
$$;

-- Add every job in a JSON array, or none. docs/add-jobs-from-sql.md is the
-- contract. It returns one row for each job, in the order given.
CREATE OR REPLACE FUNCTION awa.insert_jobs(
    jobs JSONB,
    opts JSONB DEFAULT '{}'::jsonb
)
RETURNS TABLE (
    "position" BIGINT,
    id BIGINT,
    state TEXT,
    run_at TIMESTAMPTZ,
    unique_key BYTEA
)
LANGUAGE plpgsql
SET search_path = pg_catalog, awa, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    v_opts CONSTANT JSONB := coalesce(insert_jobs.opts, '{}'::jsonb);
    v_skip BOOLEAN := false;
    v_key TEXT;
    v_value JSONB;
    v_request JSONB;
    v_position BIGINT := 0;
    v_job RECORD;
    v_message TEXT;
    v_hint TEXT;
    v_kinds TEXT[] := '{}';
    v_queues TEXT[] := '{}';
    v_args JSONB[] := '{}';
    v_states TEXT[] := '{}';
    v_priorities SMALLINT[] := '{}';
    v_max_attempts SMALLINT[] := '{}';
    v_run_ats TIMESTAMPTZ[] := '{}';
    v_metadata JSONB[] := '{}';
    v_tags JSONB[] := '{}';
    v_unique_keys BYTEA[] := '{}';
    v_unique_states TEXT[] := '{}';
    v_ordering_hashes TEXT[] := '{}';
BEGIN
    IF insert_jobs.jobs IS NULL OR jsonb_typeof(insert_jobs.jobs) <> 'array' THEN
        RAISE EXCEPTION 'jobs must be a JSON array' USING ERRCODE = '22023';
    END IF;
    IF jsonb_typeof(v_opts) <> 'object' THEN
        RAISE EXCEPTION 'opts must be a JSON object' USING ERRCODE = '22023';
    END IF;
    FOR v_key, v_value IN SELECT option.key, option.value FROM jsonb_each(v_opts) AS option LOOP
        IF v_key <> 'skip_duplicates' THEN
            RAISE EXCEPTION 'opts has an unknown key "%"', v_key
                USING ERRCODE = '22023',
                      HINT = 'Known keys: skip_duplicates. The options of a job go in its own opts.';
        END IF;
        CONTINUE WHEN jsonb_typeof(v_value) = 'null';
        IF jsonb_typeof(v_value) <> 'boolean' THEN
            RAISE EXCEPTION 'opts.skip_duplicates must be true or false' USING ERRCODE = '22023';
        END IF;
        v_skip := v_value::boolean;
    END LOOP;

    BEGIN
        FOR v_request IN SELECT item.value FROM jsonb_array_elements(insert_jobs.jobs) AS item LOOP
            v_position := v_position + 1;
            IF jsonb_typeof(v_request) <> 'object' THEN
                RAISE EXCEPTION 'a job must be a JSON object' USING ERRCODE = '22023';
            END IF;
            FOR v_key, v_value IN
                SELECT field.key, field.value FROM jsonb_each(v_request) AS field
            LOOP
                IF v_key NOT IN ('kind', 'queue', 'args', 'opts') THEN
                    RAISE EXCEPTION 'unknown key "%"', v_key
                        USING ERRCODE = '22023',
                              HINT = 'Known keys: kind, queue, args, opts.';
                END IF;
                IF v_key IN ('kind', 'queue') AND jsonb_typeof(v_value) NOT IN ('string', 'null') THEN
                    RAISE EXCEPTION '% must be a string', v_key USING ERRCODE = '22023';
                END IF;
            END LOOP;
            v_job := awa.resolve_job(
                v_request ->> 'kind',
                v_request ->> 'queue',
                v_request -> 'args',
                nullif(v_request -> 'opts', 'null'::jsonb)
            );
            v_kinds := array_append(v_kinds, v_request ->> 'kind');
            v_queues := array_append(v_queues, v_job.job_queue);
            v_args := array_append(v_args, v_job.job_args);
            v_states := array_append(v_states, v_job.state::text);
            v_priorities := array_append(v_priorities, v_job.priority);
            v_max_attempts := array_append(v_max_attempts, v_job.max_attempts);
            v_run_ats := array_append(v_run_ats, v_job.run_at);
            v_metadata := array_append(v_metadata, v_job.metadata);
            v_tags := array_append(v_tags, to_jsonb(v_job.tags));
            v_unique_keys := array_append(v_unique_keys, v_job.unique_key);
            v_unique_states := array_append(v_unique_states, v_job.unique_states::text);
            v_ordering_hashes := array_append(
                v_ordering_hashes, awa.ordering_key_hash(v_job.ordering_key)::text
            );
        END LOOP;
    EXCEPTION WHEN data_exception THEN
        GET STACKED DIAGNOSTICS v_message = MESSAGE_TEXT, v_hint = PG_EXCEPTION_HINT;
        RAISE EXCEPTION 'job %: %', v_position, v_message
            USING ERRCODE = SQLSTATE, HINT = v_hint;
    END;

    -- With skip_duplicates, only the first job that claims a key is passed on.
    -- The batch tries a key once for each job that claims it, and another
    -- transaction can release the key in between. It would then skip the first
    -- job and store a later one, and its result has no row for a skipped job,
    -- so nothing there says which of them was stored.
    --
    -- What the batch returns for a job that claims a key is found by the key,
    -- which no other job passed on claims. A job that claims none is always
    -- stored, and those come back in the order they were passed on.
    RETURN QUERY
    WITH requested AS MATERIALIZED (
        SELECT
            request.*,
            claim.key AS claim_key,
            NOT v_skip OR claim.key IS NULL OR 1 = row_number() OVER (
                PARTITION BY claim.key ORDER BY request.position
            ) AS passed_on
        FROM unnest(
            v_kinds, v_queues, v_args, v_states, v_priorities, v_max_attempts,
            v_run_ats, v_metadata, v_tags, v_unique_keys, v_unique_states,
            v_ordering_hashes
        ) WITH ORDINALITY AS request (
            kind, queue, args, state, priority, max_attempts,
            run_at, metadata, tags, unique_key, unique_states,
            ordering_hash, position
        )
        CROSS JOIN LATERAL (
            SELECT CASE WHEN awa.job_state_in_bitmask(
                request.unique_states::bit(8), request.state::awa.job_state
            ) THEN request.unique_key END AS key
        ) AS claim
    ), passed AS (
        SELECT
            requested.position,
            requested.claim_key,
            row_number() OVER (
                PARTITION BY requested.claim_key ORDER BY requested.position
            ) AS n
        FROM requested
        WHERE requested.passed_on
    ), batch AS MATERIALIZED (
        SELECT
            array_agg(kind ORDER BY position) AS kinds,
            array_agg(queue ORDER BY position) AS queues,
            array_agg(args ORDER BY position) AS args,
            array_agg(state ORDER BY position) AS states,
            array_agg(priority ORDER BY position) AS priorities,
            array_agg(max_attempts ORDER BY position) AS max_attempts,
            array_agg(run_at ORDER BY position) AS run_ats,
            array_agg(metadata ORDER BY position) AS metadata,
            array_agg(tags ORDER BY position) AS tags,
            array_agg(unique_key ORDER BY position) AS unique_keys,
            array_agg(unique_states ORDER BY position) AS unique_states,
            array_agg(ordering_hash ORDER BY position) AS ordering_hashes
        FROM requested
        WHERE requested.passed_on
    ), stored AS MATERIALIZED (
        SELECT
            job.id,
            job.run_at,
            claim.key AS claim_key,
            row_number() OVER (PARTITION BY claim.key ORDER BY job.ordinality) AS n
        FROM batch
        CROSS JOIN LATERAL awa.insert_jobs_compat_batch(
            batch.kinds, batch.queues, batch.args, batch.states, batch.priorities,
            batch.max_attempts, batch.run_ats, batch.metadata, batch.tags,
            batch.unique_keys, batch.unique_states, batch.ordering_hashes, v_skip
        ) WITH ORDINALITY AS job
        CROSS JOIN LATERAL (
            SELECT CASE WHEN awa.job_state_in_bitmask(job.unique_states, job.state)
                THEN job.unique_key END AS key
        ) AS claim
    )
    SELECT
        requested.position,
        stored.id,
        CASE WHEN stored.id IS NOT NULL THEN requested.state END,
        stored.run_at,
        requested.unique_key
    FROM requested
    LEFT JOIN passed USING (position)
    LEFT JOIN stored
        ON coalesce(stored.claim_key, '') = coalesce(passed.claim_key, '')
        AND stored.n = passed.n
    ORDER BY requested.position;
END;
$$;

INSERT INTO awa.schema_version (version, description)
VALUES (81, 'awa.insert_jobs: the public SQL function for adding many jobs')
ON CONFLICT (version) DO NOTHING;
