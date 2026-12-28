-- v080: awa.insert_job, the public SQL function for adding a job.
-- Tracking: https://github.com/hardbyte/awa/issues/342
-- Contract: docs/add-jobs-from-sql.md
--
-- insert_job takes what a producer means (a kind, a queue, arguments and
-- options) and works out what awa.insert_job_compat makes its caller work out:
-- the starting state, the unique key, its period and its state mask, and
-- whether a worker can read the job back. It stores the job through
-- insert_job_compat, so lanes, shards, locks and wake-ups are the same.
--
-- PostgreSQL has no BLAKE3, so this migration adds one. The key must be the
-- one awa_model::unique::compute_unique_key returns, or a duplicate from
-- another client is stored beside the job.
--
-- N-1 binaries don't call these functions and run unchanged against the
-- migrated schema. Rolling back binaries leaves them in place.
--
-- insert_job is SECURITY INVOKER. Its caller needs the same privileges as a
-- caller of insert_job_compat.
--
-- Live load: function creation only. It takes no lock on any awa or
-- queue-storage table.

-- One BLAKE3 node: a chunk of up to 1024 bytes, or the 64 bytes of a parent.
-- flags_first and flags_last are added to its first and last block. The seven
-- rounds are written out by the loop below, because PL/pgSQL runs scalar
-- variables several times faster than array elements.
DO $generate$
DECLARE
    v_iv CONSTANT BIGINT[] := ARRAY[
        1779033703, 3144134277, 1013904242, 2773480762,
        1359893119, 2600822924, 528734635, 1541459225
    ];
    v_permutation CONSTANT INT[] := ARRAY[2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8];
    v_mix CONSTANT INT[] := ARRAY[
        [0, 4, 8, 12], [1, 5, 9, 13], [2, 6, 10, 14], [3, 7, 11, 15],
        [0, 5, 10, 15], [1, 6, 11, 12], [2, 7, 8, 13], [3, 4, 9, 14]
    ];
    v_words INT[] := ARRAY[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
    v_variables TEXT := '';
    v_load TEXT := '';
    v_start TEXT := '';
    v_rounds TEXT := '';
    v_finish TEXT := '';
    v_output TEXT := '';
    a INT;
    b INT;
    c INT;
    d INT;
BEGIN
    FOR i IN 0..7 LOOP
        v_variables := v_variables || format('h%s BIGINT := %s; ', i, v_iv[i + 1]);
        v_start := v_start || format('v%s := h%s; ', i, i);
        v_finish := v_finish || format('h%s := v%s # v%s; ', i, i, i + 8);
        v_output := v_output || format(
            '%sint4send((((h%s & 255) << 24) | ((h%s & 65280) << 8) | ((h%s >> 8) & 65280) | (h%s >> 24))::bit(32)::int4)',
            CASE WHEN i = 0 THEN '' ELSE ' || ' END, i, i, i, i
        );
    END LOOP;
    FOR i IN 0..15 LOOP
        v_variables := v_variables || format('v%s BIGINT; m%s BIGINT; ', i, i);
        v_load := v_load || format(
            'm%s := get_byte(v_block, %s)::bigint | (get_byte(v_block, %s)::bigint << 8)'
            ' | (get_byte(v_block, %s)::bigint << 16) | (get_byte(v_block, %s)::bigint << 24); ',
            i, 4 * i, 4 * i + 1, 4 * i + 2, 4 * i + 3
        );
    END LOOP;
    FOR i IN 0..3 LOOP
        v_start := v_start || format('v%s := %s; ', i + 8, v_iv[i + 1]);
    END LOOP;
    FOR v_round IN 1..7 LOOP
        FOR i IN 1..8 LOOP
            a := v_mix[i][1];
            b := v_mix[i][2];
            c := v_mix[i][3];
            d := v_mix[i][4];
            FOR half IN 0..1 LOOP
                v_rounds := v_rounds || format(
                    'v%1$s := (v%1$s + v%2$s + m%5$s) & 4294967295; '
                    'v%4$s := v%4$s # v%1$s; '
                    'v%4$s := (v%4$s >> %6$s) | ((v%4$s << %7$s) & 4294967295); '
                    'v%3$s := (v%3$s + v%4$s) & 4294967295; '
                    'v%2$s := v%2$s # v%3$s; '
                    'v%2$s := (v%2$s >> %8$s) | ((v%2$s << %9$s) & 4294967295); ',
                    a, b, c, d, v_words[2 * (i - 1) + half + 1],
                    CASE half WHEN 0 THEN 16 ELSE 8 END, CASE half WHEN 0 THEN 16 ELSE 24 END,
                    CASE half WHEN 0 THEN 12 ELSE 7 END, CASE half WHEN 0 THEN 20 ELSE 25 END
                );
            END LOOP;
        END LOOP;
        v_words := ARRAY(
            SELECT v_words[v_permutation[position] + 1] FROM generate_series(1, 16) AS position
        );
    END LOOP;

    EXECUTE format(
        $create$
        CREATE OR REPLACE FUNCTION awa.blake3_node(
            input BYTEA, chunk BIGINT, flags_first INT, flags_last INT
        )
        RETURNS BYTEA
        LANGUAGE plpgsql
        IMMUTABLE
        STRICT
        PARALLEL SAFE
        SET search_path = pg_catalog, awa, pg_temp
        AS $node$
        DECLARE
            v_length CONSTANT INT := octet_length(input);
            v_blocks CONSTANT INT := greatest((v_length + 63) / 64, 1);
            v_block BYTEA;
            %1$s
        BEGIN
            FOR v_index IN 0..v_blocks - 1 LOOP
                v_block := substr(input, v_index * 64 + 1, 64);
                IF octet_length(v_block) < 64 THEN
                    v_block := v_block || decode(repeat('00', 64 - octet_length(v_block)), 'hex');
                END IF;
                %2$s
                %3$s
                v12 := chunk & 4294967295;
                v13 := chunk >> 32;
                v14 := least(64, v_length - v_index * 64);
                v15 := CASE WHEN v_index = 0 THEN flags_first ELSE 0 END
                     | CASE WHEN v_index = v_blocks - 1 THEN flags_last ELSE 0 END;
                %4$s
                %5$s
            END LOOP;
            RETURN %6$s;
        END;
        $node$
        $create$,
        v_variables, v_load, v_start, v_rounds, v_finish, v_output
    );
END;
$generate$;

-- The 32-byte BLAKE3 hash of `input`.
CREATE OR REPLACE FUNCTION awa.blake3(input BYTEA)
RETURNS BYTEA
LANGUAGE plpgsql
IMMUTABLE
STRICT
PARALLEL SAFE
SET search_path = pg_catalog, awa, pg_temp
AS $$
DECLARE
    -- Flags: chunk start 1, chunk end 2, parent 4, root 8.
    v_chunks INT := greatest((octet_length(input) + 1023) / 1024, 1);
    v_nodes BYTEA[];
BEGIN
    IF v_chunks = 1 THEN
        RETURN awa.blake3_node(input, 0, 1, 2 | 8);
    END IF;
    v_nodes := ARRAY(
        SELECT awa.blake3_node(substr(input, chunk * 1024 + 1, 1024), chunk, 1, 2)
        FROM generate_series(0, v_chunks - 1) AS chunk
        ORDER BY chunk
    );
    -- Pair neighbours until one node is left. An odd node moves up as it is.
    WHILE v_chunks > 1 LOOP
        v_nodes := ARRAY(
            SELECT CASE
                WHEN pair * 2 = v_chunks + 1 THEN v_nodes[v_chunks]
                ELSE awa.blake3_node(
                    v_nodes[pair * 2 - 1] || v_nodes[pair * 2], 0, 4,
                    CASE WHEN v_chunks = 2 THEN 8 ELSE 0 END
                )
            END
            FROM generate_series(1, (v_chunks + 1) / 2) AS pair
            ORDER BY pair
        );
        v_chunks := (v_chunks + 1) / 2;
    END LOOP;
    RETURN v_nodes[1];
END;
$$;

-- The JSON text a unique key hashes: no spaces, object keys in byte order, and
-- numbers as serde_json prints them. The caller sets extra_float_digits, on
-- which PostgreSQL's shortest float text depends.
CREATE OR REPLACE FUNCTION awa.unique_key_json(value JSONB)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
STRICT
PARALLEL SAFE
AS $$
DECLARE
    v_text TEXT;
    v_number NUMERIC;
    v_digits TEXT;
    v_whole TEXT;
    v_point INT;
    v_length INT;
    v_shorter NUMERIC;
BEGIN
    CASE pg_catalog.jsonb_typeof(value)
    WHEN 'object' THEN
        RETURN (
            SELECT '{' || coalesce(pg_catalog.string_agg(
                pg_catalog.to_json(member.key)::text || ':' || awa.unique_key_json(member.value),
                ',' ORDER BY member.key COLLATE "C"
            ), '') || '}'
            FROM pg_catalog.jsonb_each(value) AS member
        );
    WHEN 'array' THEN
        RETURN (
            SELECT '[' || coalesce(pg_catalog.string_agg(
                awa.unique_key_json(item.value), ',' ORDER BY item.position
            ), '') || ']'
            FROM pg_catalog.jsonb_array_elements(value) WITH ORDINALITY AS item (value, position)
        );
    WHEN 'number' THEN
        v_text := value #>> '{}';
        v_number := v_text::numeric;
        IF pg_catalog.strpos(v_text, '.') = 0
            AND v_number BETWEEN -9223372036854775808 AND 18446744073709551615
        THEN
            RETURN v_text;
        END IF;
        -- PostgreSQL refuses to round a number to a float that is zero, which
        -- is what half the smallest double, 2^-1075, and anything below it
        -- rounds to.
        IF pg_catalog.abs(v_number) < 1e-323
            AND pg_catalog.abs(v_number) * 2::numeric ^ 1075 <= 1
        THEN
            RETURN CASE WHEN v_number < 0 THEN '-0.0' ELSE '0.0' END;
        END IF;
        -- abs() comes first because musl, as in the Alpine images, rounds some
        -- long negative decimals to the wrong double.
        v_text := pg_catalog.abs(v_number)::float8::text;
        -- PostgreSQL leaves out a shorter number that lies exactly halfway to
        -- the next double, although it reads back as this one. serde_json
        -- prints it. A halfway point has at most 16 digits only if it is a
        -- whole number below 10^39, since 5^24 is more than a double's
        -- precision. It is next to PostgreSQL's text, above or below, and not
        -- always on the side that round() picks.
        IF v_text::numeric BETWEEN 1e16 AND 1e39 THEN
            v_length := pg_catalog.length(pg_catalog.trunc(v_text::numeric)::text);
            FOR v_point IN 1..16 LOOP
                v_shorter := pg_catalog.trunc(v_text::numeric, v_point - v_length);
                IF v_shorter::float8 <> v_text::float8 THEN
                    v_shorter := pg_catalog.trunc(v_shorter + 10::numeric ^ (v_length - v_point));
                END IF;
                IF v_shorter::float8 = v_text::float8 THEN
                    v_text := v_shorter::text;
                    EXIT;
                END IF;
            END LOOP;
        END IF;
        v_whole := pg_catalog.split_part(pg_catalog.split_part(v_text, 'e', 1), '.', 1);
        v_digits := v_whole
            || pg_catalog.split_part(pg_catalog.split_part(v_text, 'e', 1), '.', 2);
        -- The number is 0.<digits> times ten to the power v_point.
        v_point := pg_catalog.length(v_whole)
            + coalesce(nullif(pg_catalog.split_part(v_text, 'e', 2), '')::int, 0)
            - (pg_catalog.length(v_digits) - pg_catalog.length(pg_catalog.ltrim(v_digits, '0')));
        v_digits := pg_catalog.btrim(v_digits, '0');
        v_length := pg_catalog.length(v_digits);
        RETURN CASE WHEN v_number < 0 THEN '-' ELSE '' END || CASE
            WHEN v_length <= v_point AND v_point <= 16 THEN
                v_digits || pg_catalog.repeat('0', v_point - v_length) || '.0'
            WHEN v_point BETWEEN 1 AND 16 THEN
                pg_catalog.left(v_digits, v_point) || '.' || pg_catalog.substr(v_digits, v_point + 1)
            WHEN v_point BETWEEN -4 AND 0 THEN
                '0.' || pg_catalog.repeat('0', -v_point) || v_digits
            ELSE
                pg_catalog.left(v_digits, 1)
                || CASE WHEN v_length > 1 THEN '.' || pg_catalog.substr(v_digits, 2) ELSE '' END
                || 'e' || CASE WHEN v_point > 0 THEN '+' ELSE '' END || (v_point - 1)
        END;
    ELSE
        RETURN value::text;
    END CASE;
END;
$$;

-- awa_model::unique::compute_unique_key in SQL.
CREATE OR REPLACE FUNCTION awa.compute_unique_key(
    kind TEXT, queue TEXT, args JSONB, period_bucket BIGINT
)
RETURNS BYTEA
LANGUAGE plpgsql
IMMUTABLE
PARALLEL SAFE
SET search_path = pg_catalog, awa, pg_temp
SET extra_float_digits = 1
AS $$
DECLARE
    v_input BYTEA := convert_to(kind, 'UTF8');
    v_bucket CONSTANT BYTEA := int8send(period_bucket);
BEGIN
    IF queue IS NOT NULL THEN
        v_input := v_input || '\x00'::bytea || convert_to(queue, 'UTF8');
    END IF;
    IF args IS NOT NULL THEN
        v_input := v_input || '\x00'::bytea || convert_to(awa.unique_key_json(args), 'UTF8');
    END IF;
    IF period_bucket IS NOT NULL THEN
        v_input := v_input || '\x00'::bytea;
        FOR v_byte IN REVERSE 8..1 LOOP
            v_input := v_input || substr(v_bucket, v_byte, 1);
        END LOOP;
    END IF;
    RETURN substr(awa.blake3(v_input), 1, 16);
END;
$$;

-- Refuse JSON that a worker can't read back. `serde_json` stops at 128 levels
-- and at the largest double, and awa nests a job in a few levels of its own
-- (awa_model::insert::MAX_JSON_DEPTH). A NUL character never reaches jsonb.
CREATE OR REPLACE FUNCTION awa.check_storable_json(what TEXT, value JSONB)
RETURNS VOID
LANGUAGE plpgsql
IMMUTABLE
PARALLEL SAFE
SET search_path = pg_catalog, awa, pg_temp
AS $$
BEGIN
    IF jsonb_path_exists(value, 'strict $.**{100} ? (@.type() == "object" || @.type() == "array")') THEN
        RAISE EXCEPTION '% must not nest arrays and objects more than 100 levels deep', what
            USING ERRCODE = '22023';
    END IF;
    IF jsonb_path_exists(
        value,
        'strict $.** ? (@.type() == "number" && (@ > 1.7976931348623158e308 || @ < -1.7976931348623158e308))'
    ) THEN
        RAISE EXCEPTION '% must not hold a number too large for a double', what
            USING ERRCODE = '22023';
    END IF;
END;
$$;

-- Add one job. docs/add-jobs-from-sql.md is the contract: every option,
-- the result and the errors.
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
    v_queue CONSTANT TEXT := coalesce(insert_job.queue, 'default');
    v_args CONSTANT JSONB := coalesce(insert_job.args, '{}'::jsonb);
    v_opts CONSTANT JSONB := coalesce(insert_job.opts, '{}'::jsonb);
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
    IF insert_job.kind IS NULL THEN
        RAISE EXCEPTION 'kind must not be null' USING ERRCODE = '22023';
    END IF;
    IF length(insert_job.kind) > 200 THEN
        RAISE EXCEPTION 'kind must be at most 200 characters, got %', length(insert_job.kind)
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
        insert_job.unique_key := awa.compute_unique_key(
            insert_job.kind,
            CASE WHEN v_by_queue THEN v_queue END,
            CASE WHEN v_by_args THEN v_args END,
            v_bucket
        );
    END IF;

    SELECT job.id, job.state::text, job.run_at
    INTO insert_job.id, insert_job.state, insert_job.run_at
    FROM awa.insert_job_compat(
        insert_job.kind,
        v_queue,
        v_args,
        CASE WHEN v_run_at IS NULL THEN 'available' ELSE 'scheduled' END::awa.job_state,
        v_priority,
        v_max_attempts,
        v_run_at,
        v_metadata,
        v_tags,
        insert_job.unique_key,
        CASE WHEN v_unique THEN v_unique_states END,
        v_ordering_key
    ) AS job;
END;
$$;

INSERT INTO awa.schema_version (version, description)
VALUES (80, 'awa.insert_job: the public SQL function for adding a job')
ON CONFLICT (version) DO NOTHING;
