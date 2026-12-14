-- #928. N-1 continues to write and read ready_segments. The migration
-- installs functions only (catalog work independent of queue depth).
-- Building the optional index is a separate owner operation.
CREATE OR REPLACE FUNCTION awa.claim_routes_min_version() RETURNS text
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$ SELECT '0.7.0'::text $$;

CREATE OR REPLACE FUNCTION awa.configure_claim_routes(p_schema text, p_enabled boolean)
RETURNS void LANGUAGE plpgsql SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
SET quote_all_identifiers = off
AS $configure$
DECLARE
    slots integer;
    child integer;
    mismatch boolean;
BEGIN
    IF p_enabled IS NULL OR current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'configure_claim_routes requires a mode and READ COMMITTED';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(format('awa.queue_storage.install:%I', p_schema), 0));
    IF p_schema !~ '^[a-z_][a-z0-9_]*$' OR NOT EXISTS (
        SELECT FROM awa.queue_storage_schemas() AS discovered WHERE schema_name = p_schema
    ) THEN
        RAISE EXCEPTION 'untrusted or missing queue storage schema %', p_schema;
    END IF;
    IF position('INSERT INTO ' || quote_ident(p_schema) || '.lease_claim_batches' IN
        pg_get_functiondef(format('%I.claim_ready_runtime(text,bigint,double precision,double precision)',
                                  p_schema)::regprocedure)) = 0 THEN
        RAISE EXCEPTION 'compact routing requires receipt mode';
    END IF;
    EXECUTE format('SELECT slot_count FROM %I.queue_ring_state WHERE singleton', p_schema)
        INTO STRICT slots;
    IF NOT p_enabled THEN
        IF to_regclass(format('%I.claim_route_state', p_schema)) IS NOT NULL THEN
            PERFORM awa.install_claim_functions(p_schema, slots, true, false);
            EXECUTE format('UPDATE %I.claim_route_state SET enabled = false', p_schema);
            PERFORM awa.pin_function_search_paths(p_schema);
        END IF;
        RETURN;
    END IF;

    IF to_regclass(format('%I.queue_ring_generation_floor', p_schema)) IS NULL
       OR to_regprocedure(format('%I.enqueue_ring_cursor()', p_schema)) IS NULL THEN
        RAISE EXCEPTION 'missing generation floor';
    END IF;
    EXECUTE format($ddl$
        CREATE TABLE IF NOT EXISTS %1$I.claim_route_state (
            singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
            enabled boolean NOT NULL
        );
        INSERT INTO %1$I.claim_route_state(enabled) VALUES (false) ON CONFLICT DO NOTHING;

        -- Producers append run starts only. A NULL end means maintenance has
        -- not certified the last position of a generation yet.
        CREATE TABLE IF NOT EXISTS %1$I.route_retirements (
            ready_slot integer PRIMARY KEY,
            retired_through bigint NOT NULL DEFAULT 0
        );
        INSERT INTO %1$I.route_retirements (ready_slot) SELECT slot FROM %1$I.queue_ring_slots ON CONFLICT DO NOTHING;

        CREATE TABLE IF NOT EXISTS %1$I.route_runs (
            queue text NOT NULL,
            priority smallint NOT NULL,
            enqueue_shard smallint NOT NULL,
            first_lane_seq bigint NOT NULL,
            next_lane_seq bigint,
            ready_slot integer NOT NULL,
            ready_generation bigint NOT NULL,
            run_id bigint GENERATED ALWAYS AS IDENTITY (CACHE 1),
            CHECK (first_lane_seq < next_lane_seq),
            PRIMARY KEY (queue, priority, enqueue_shard, first_lane_seq, run_id)
        );
        CREATE INDEX IF NOT EXISTS route_runs_retire ON %1$I.route_runs (ready_slot, run_id);
        CREATE INDEX IF NOT EXISTS route_runs_open ON %1$I.route_runs (ready_slot, ready_generation)
            WHERE next_lane_seq IS NULL;

        CREATE OR REPLACE VIEW %1$I.routes AS
        SELECT r.* FROM %1$I.route_runs r JOIN %1$I.route_retirements USING (ready_slot)
        WHERE r.run_id > retired_through;

        CREATE OR REPLACE FUNCTION %1$I.seal_key(generation bigint) RETURNS bigint
        LANGUAGE sql IMMUTABLE AS $$
            SELECT hashtextextended(%1$L || '.seal.' || generation::text, 0)
        $$;

        CREATE OR REPLACE FUNCTION %1$I.reject_segment_change() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'compact routing requires append through the segment parent';
        END
        $$;

        CREATE OR REPLACE FUNCTION %1$I.append_runs() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE
            lane record;
            tail %1$I.route_runs%%ROWTYPE;
            may_extend boolean;
            permitted_generation bigint;
        BEGIN
            FOR lane IN
                SELECT queue, priority, enqueue_shard,
                       min(first_lane_seq) AS start_pos, max(next_lane_seq) AS end_pos,
                       min(ready_slot) AS slot, min(ready_generation) AS generation,
                       min(ready_slot) <> max(ready_slot) OR
                       min(ready_generation) <> max(ready_generation) AS mixed
                FROM added GROUP BY queue, priority, enqueue_shard
            LOOP
                IF lane.mixed THEN
                    -- A/B/A in one statement needs three runs. The two A ranges
                    -- cannot be combined across the intervening B.
                    INSERT INTO %1$I.route_runs
                        (queue, priority, enqueue_shard, first_lane_seq, next_lane_seq,
                         ready_slot, ready_generation)
                    SELECT lane.queue, lane.priority, lane.enqueue_shard,
                           min(first_lane_seq), max(next_lane_seq), ready_slot, ready_generation
                    FROM (
                        SELECT *, row_number() OVER (ORDER BY first_lane_seq)
                                - row_number() OVER (PARTITION BY ready_slot, ready_generation
                                                     ORDER BY first_lane_seq) AS island
                        FROM added
                        WHERE (queue, priority, enqueue_shard) =
                              (lane.queue, lane.priority, lane.enqueue_shard)
                    ) ordered
                    GROUP BY ready_slot, ready_generation, island;
                    CONTINUE;
                END IF;

                -- Take the shared permit before sampling the floor. A cached floor
                -- read from before a completed seal would allow a late extension.
                IF permitted_generation IS DISTINCT FROM lane.generation THEN
                    permitted_generation := lane.generation;
                    may_extend := current_setting('transaction_isolation') = 'read committed'
                        AND pg_try_advisory_xact_lock_shared(%1$I.seal_key(lane.generation));
                    IF may_extend THEN
                        may_extend := lane.generation >=
                            coalesce(pg_sequence_last_value('%1$I.queue_ring_generation_floor'), 0);
                    END IF;
                END IF;
                IF may_extend THEN
                    SELECT * INTO tail FROM %1$I.routes r
                    WHERE (r.queue, r.priority, r.enqueue_shard) =
                          (lane.queue, lane.priority, lane.enqueue_shard)
                    ORDER BY r.first_lane_seq DESC LIMIT 1;
                    IF FOUND AND tail.first_lane_seq >= lane.start_pos THEN
                        RAISE EXCEPTION 'out-of-order lane append';
                    END IF;
                    IF tail.next_lane_seq IS NULL AND (tail.ready_slot, tail.ready_generation) =
                       (lane.slot, lane.generation) THEN
                        CONTINUE;
                    END IF;
                    lane.end_pos := NULL;
                END IF;

                INSERT INTO %1$I.route_runs
                    (queue, priority, enqueue_shard, first_lane_seq, next_lane_seq,
                     ready_slot, ready_generation)
                VALUES (lane.queue, lane.priority, lane.enqueue_shard, lane.start_pos,
                        lane.end_pos, lane.slot, lane.generation);
            END LOOP;
            RETURN NULL;
        END
        $$;

        CREATE OR REPLACE FUNCTION %1$I.rebuild_routes(lane text) RETURNS void LANGUAGE plpgsql AS $$
        BEGIN
            LOCK TABLE %1$I.ready_segments IN SHARE ROW EXCLUSIVE MODE NOWAIT;
            DELETE FROM %1$I.route_runs r WHERE lane IS NULL OR r.queue = lane;
            INSERT INTO %1$I.route_runs
                (queue, priority, enqueue_shard, first_lane_seq, next_lane_seq, ready_slot, ready_generation)
            SELECT queue, priority, enqueue_shard, min(first_lane_seq), max(next_lane_seq),
                   ready_slot, ready_generation
            FROM (
                SELECT *, row_number() OVER (PARTITION BY queue, priority, enqueue_shard ORDER BY first_lane_seq)
                        - row_number() OVER (PARTITION BY queue, priority, enqueue_shard, ready_slot, ready_generation
                                             ORDER BY first_lane_seq) AS island
                FROM %1$I.ready_segments r WHERE lane IS NULL OR r.queue = lane
            ) ordered
            GROUP BY queue, priority, enqueue_shard, ready_slot, ready_generation, island;
        END
        $$;

        REVOKE EXECUTE ON FUNCTION %1$I.rebuild_routes(text) FROM PUBLIC;

        CREATE OR REPLACE FUNCTION %1$I.retire_routes() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            -- The segment child is exclusively locked. No append to this slot
            -- can allocate an ID until this transaction ends.
            UPDATE %1$I.route_retirements SET retired_through =
                coalesce(pg_sequence_last_value('%1$I.route_runs_run_id_seq'), 0)
            WHERE ready_slot = TG_ARGV[0]::integer;
            RETURN NULL;
        END
        $$;

        -- Run separately from truncation. New runs get higher IDs even under an old snapshot.
        CREATE OR REPLACE FUNCTION %1$I.sweep_runs(slot integer, batch_size integer)
        RETURNS bigint LANGUAGE sql AS $$
            WITH expired AS MATERIALIZED (
                SELECT r.ctid FROM %1$I.route_runs r
                WHERE r.ready_slot = slot AND r.run_id <= (
                    SELECT e.retired_through FROM %1$I.route_retirements e WHERE e.ready_slot = slot
                )
                LIMIT greatest(0, least(batch_size, 256))
            ), removed AS (
                DELETE FROM %1$I.route_runs WHERE ctid IN (SELECT ctid FROM expired) RETURNING 1
            )
            SELECT count(*) FROM removed
        $$;

        -- After acquiring the permit, the following UPDATE must take a fresh
        -- snapshot containing every extender that already released its permit.
        CREATE OR REPLACE FUNCTION %1$I.seal_runs(slot integer, generation bigint, batch_size integer DEFAULT 256) RETURNS boolean LANGUAGE plpgsql AS $$
        BEGIN
            IF batch_size IS NULL OR batch_size NOT BETWEEN 1 AND 256 THEN
                RAISE EXCEPTION 'invalid seal batch size';
            END IF;
            IF current_setting('transaction_isolation') <> 'read committed' THEN
                RAISE EXCEPTION 'sealing requires READ COMMITTED';
            END IF;
            IF coalesce(pg_sequence_last_value('%1$I.queue_ring_generation_floor'), 0) <= generation THEN
                RAISE EXCEPTION 'generation is still writable';
            END IF;
            IF NOT pg_try_advisory_xact_lock(%1$I.seal_key(generation)) OR NOT %1$I.try_segment(slot) THEN
                RETURN false;
            END IF;

            EXECUTE format(
                'WITH batch AS MATERIALIZED (
                     SELECT u.ctid FROM %1$I.route_runs u
                     WHERE u.ready_slot = $1 AND u.ready_generation = $2 AND u.next_lane_seq IS NULL
                       AND u.run_id > (SELECT retired_through FROM %1$I.route_retirements WHERE ready_slot = $1)
                     LIMIT $3
                 )
                 UPDATE %1$I.route_runs r SET next_lane_seq = (
                     SELECT s.next_lane_seq FROM %1$I.ready_segments_%%s s
                     WHERE (s.queue, s.priority, s.enqueue_shard) = (r.queue, r.priority, r.enqueue_shard)
                       AND s.ready_slot = $1 AND s.ready_generation = r.ready_generation AND s.first_lane_seq >= r.first_lane_seq
                       AND s.first_lane_seq < COALESCE((
                           SELECT min(b.first_lane_seq) FROM %1$I.routes b
                           WHERE (b.queue, b.priority, b.enqueue_shard) = (r.queue, r.priority, r.enqueue_shard)
                             AND b.first_lane_seq > r.first_lane_seq
                       ), 9223372036854775807)
                     ORDER BY s.first_lane_seq DESC LIMIT 1
                 )
                 WHERE r.ctid IN (SELECT ctid FROM batch)', slot
            ) USING slot, generation, batch_size;
            RETURN NOT EXISTS (
                SELECT FROM %1$I.routes r WHERE r.ready_slot = $1 AND r.ready_generation = $2
                  AND r.next_lane_seq IS NULL
            );
        END
        $$;

        CREATE OR REPLACE FUNCTION %1$I.prepare_route_prune(slot integer, generation bigint)
        RETURNS boolean LANGUAGE plpgsql AS $$
        DECLARE
            retired_slot integer;
        BEGIN
            SELECT e.ready_slot INTO retired_slot FROM %1$I.route_retirements e
            WHERE EXISTS (
                SELECT FROM %1$I.route_runs r
                WHERE r.ready_slot = e.ready_slot AND r.run_id <= e.retired_through
            )
            ORDER BY e.retired_through LIMIT 1;
            IF FOUND THEN
                PERFORM %1$I.sweep_runs(retired_slot, 256);
            END IF;
            -- An extender could still be publishing its first marker.
            PERFORM %1$I.enqueue_ring_cursor();
            IF NOT pg_try_advisory_xact_lock(%1$I.seal_key(generation)) THEN
                RETURN false;
            END IF;
            IF EXISTS (
                SELECT FROM %1$I.routes r WHERE r.ready_slot = slot AND r.ready_generation = generation
                  AND r.next_lane_seq IS NULL
            ) THEN
                PERFORM %1$I.seal_runs(slot, generation);
                RETURN false;
            END IF;
            RETURN true;
        END
        $$;

        -- Keep the lock attempt separate from the snapshot-stable lookup.
        CREATE OR REPLACE FUNCTION %1$I.try_segment(slot integer) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
        BEGIN
            EXECUTE format('LOCK TABLE %1$I.ready_segments_%%s IN ACCESS SHARE MODE NOWAIT', slot);
            RETURN true;
        EXCEPTION WHEN lock_not_available THEN
            RETURN false;
        END
        $$;

        CREATE OR REPLACE FUNCTION %1$I.next_target(lane text, pri smallint, shard smallint,
                pos bigint, slot integer, generation bigint)
        RETURNS bigint LANGUAGE plpgsql STABLE AS $$
        BEGIN
            RETURN (SELECT b.first_lane_seq FROM %1$I.routes b
                    WHERE (b.queue, b.priority, b.enqueue_shard) = (lane, pri, shard)
                      AND b.first_lane_seq >= pos
                      AND (b.ready_slot, b.ready_generation) IS DISTINCT FROM (slot, generation)
                    ORDER BY b.first_lane_seq LIMIT 1);
        END
        $$;

        -- Only the predecessor and its immediate successor can contain the head.
        -- Probe the actual segment while an open run might end in a reservation gap.
        CREATE OR REPLACE FUNCTION %1$I.next_run(lane text, pri smallint, shard smallint, pos bigint, need_time boolean DEFAULT true)
        RETURNS TABLE(ready_slot integer, ready_generation bigint, run_at timestamptz)
        LANGUAGE plpgsql STABLE ROWS 1 AS $$
        DECLARE
            candidate %1$I.route_runs%%ROWTYPE;
            successor %1$I.route_runs%%ROWTYPE;
            last_pos CONSTANT bigint := 9223372036854775807;
        BEGIN
            SELECT r.* INTO candidate FROM %1$I.routes r
            WHERE (r.queue, r.priority, r.enqueue_shard) = (lane, pri, shard)
            ORDER BY r.first_lane_seq DESC LIMIT 1;
            IF NOT FOUND THEN
                RETURN;
            END IF;

            -- Most claims are already in the last run.
            IF candidate.first_lane_seq > pos THEN
                SELECT r.* INTO successor FROM %1$I.routes r
                WHERE (r.queue, r.priority, r.enqueue_shard) = (lane, pri, shard)
                  AND r.first_lane_seq > pos ORDER BY r.first_lane_seq LIMIT 1;
                SELECT r.* INTO candidate FROM %1$I.routes r
                WHERE (r.queue, r.priority, r.enqueue_shard) = (lane, pri, shard)
                  AND r.first_lane_seq <= pos ORDER BY r.first_lane_seq DESC LIMIT 1;
            END IF;

            IF candidate.first_lane_seq IS NOT NULL AND
               (candidate.next_lane_seq IS NULL OR candidate.next_lane_seq > pos) THEN
                -- A snapshot taken before sealing can see a drained run as
                -- open. Never infer a gap from a lock conflict: the old slot
                -- might still contain the first live row.
                IF candidate.next_lane_seq IS NULL AND candidate.first_lane_seq < pos
                   AND candidate.ready_generation < pg_sequence_last_value('%1$I.queue_ring_generation_floor')
                   AND NOT %1$I.try_segment(candidate.ready_slot) THEN
                    RETURN;
                END IF;
                ready_slot := candidate.ready_slot;
                ready_generation := candidate.ready_generation;
                IF NOT need_time AND (candidate.first_lane_seq = pos OR candidate.next_lane_seq IS NOT NULL) THEN
                    RETURN NEXT;
                    RETURN;
                END IF;
                run_at := %1$I.segment_time(ready_slot, ready_generation, lane, pri, shard, pos,
                                               coalesce(successor.first_lane_seq, last_pos));
                IF run_at IS NOT NULL THEN
                    RETURN NEXT;
                    RETURN;
                END IF;
            END IF;
            IF successor.first_lane_seq IS NOT NULL THEN
                ready_slot := successor.ready_slot;
                ready_generation := successor.ready_generation;
                IF NOT need_time THEN
                    RETURN NEXT;
                    RETURN;
                END IF;
                run_at := %1$I.segment_time(ready_slot, ready_generation, lane, pri, shard, pos, last_pos);
                IF run_at IS NOT NULL THEN
                    RETURN NEXT;
                END IF;
            END IF;
        END
        $$;

        CREATE OR REPLACE FUNCTION %1$I.segment_time(slot integer, generation bigint, lane text,
                pri smallint, shard smallint, pos bigint, stop bigint) RETURNS timestamptz
        LANGUAGE plpgsql STABLE AS $$
        DECLARE
            result timestamptz;
        BEGIN
            EXECUTE format('SELECT first_run_at FROM %1$I.ready_segments_%%s
                WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3
                  AND ready_generation = $4 AND next_lane_seq > $5 AND first_lane_seq < $6
                ORDER BY next_lane_seq LIMIT 1', slot)
            INTO result USING lane, pri, shard, generation, pos, stop;
            RETURN result;
        END
        $$;
    $ddl$, p_schema);

    -- Drain pre-trigger writers, including COPY and direct child writes.
    EXECUTE format('SELECT %I.rebuild_routes(NULL)', p_schema);
    -- Independently derive boundaries from adjacent physical segments.
    EXECUTE format($verify$
        WITH edges AS (
            SELECT queue, priority, enqueue_shard, first_lane_seq, next_lane_seq,
                   ready_slot, ready_generation,
                   lag(next_lane_seq) OVER lane AS previous_end,
                   (lag(ready_slot) OVER lane, lag(ready_generation) OVER lane)
                       IS DISTINCT FROM (ready_slot, ready_generation) AS starts_run
            FROM %1$I.ready_segments
            WINDOW lane AS (PARTITION BY queue, priority, enqueue_shard ORDER BY first_lane_seq)
        ), numbered AS (
            SELECT *, count(*) FILTER (WHERE starts_run) OVER
                (PARTITION BY queue, priority, enqueue_shard ORDER BY first_lane_seq) AS run
            FROM edges
        ), expected AS (
            SELECT queue, priority, enqueue_shard, min(first_lane_seq), max(next_lane_seq),
                   ready_slot, ready_generation
            FROM numbered GROUP BY queue, priority, enqueue_shard, ready_slot, ready_generation, run
        ), actual AS (
            SELECT queue, priority, enqueue_shard, first_lane_seq, next_lane_seq, ready_slot, ready_generation
            FROM %1$I.routes
        )
        SELECT EXISTS (SELECT FROM edges WHERE first_lane_seq < previous_end)
            OR EXISTS (TABLE expected EXCEPT ALL TABLE actual)
            OR EXISTS (TABLE actual EXCEPT ALL TABLE expected)
    $verify$, p_schema) INTO mismatch;
    IF mismatch THEN
        RAISE EXCEPTION 'claim route verification failed';
    END IF;
    PERFORM awa.install_claim_functions(p_schema, slots, true, true);
    PERFORM awa.pin_function_search_paths(p_schema);
    LOCK TABLE awa.runtime_instances IN SHARE MODE NOWAIT;
    IF EXISTS (
        SELECT FROM awa.runtime_instances
        WHERE last_seen_at >= clock_timestamp() - interval '90 seconds'
          AND (binary_version IS NULL OR binary_version !~ '^[0-9]+[.][0-9]+[.][0-9]+$'
               OR awa.semver_rank(binary_version) < awa.semver_rank(awa.claim_routes_min_version()))
    ) THEN
        RAISE EXCEPTION 'live runtime lacks compact routing capability';
    END IF;
    -- Keep trigger DDL out of the backfill window.
    EXECUTE format('LOCK TABLE %I.ready_segments IN ACCESS EXCLUSIVE MODE NOWAIT', p_schema);
    EXECUTE format($ddl$
        DROP TRIGGER IF EXISTS append_runs ON %1$I.ready_segments;
        CREATE TRIGGER append_runs AFTER INSERT ON %1$I.ready_segments
        REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION %1$I.append_runs();
        DROP TRIGGER IF EXISTS guard_segment_parent ON %1$I.ready_segments;
        CREATE TRIGGER guard_segment_parent BEFORE DELETE OR UPDATE ON %1$I.ready_segments
        FOR EACH STATEMENT EXECUTE FUNCTION %1$I.reject_segment_change();
    $ddl$, p_schema);
    FOR child IN 0..slots - 1 LOOP
        EXECUTE format($ddl$
            DROP TRIGGER IF EXISTS guard_segment_child ON %1$I.ready_segments_%2$s;
            CREATE TRIGGER guard_segment_child BEFORE INSERT OR DELETE OR UPDATE ON %1$I.ready_segments_%2$s
            FOR EACH STATEMENT EXECUTE FUNCTION %1$I.reject_segment_change();
            DROP TRIGGER IF EXISTS retire_routes ON %1$I.ready_segments_%2$s;
            CREATE TRIGGER retire_routes AFTER TRUNCATE ON %1$I.ready_segments_%2$s
            FOR EACH STATEMENT EXECUTE FUNCTION %1$I.retire_routes(%2$L);
        $ddl$, p_schema, child);
    END LOOP;
    EXECUTE format('UPDATE %I.claim_route_state SET enabled = true', p_schema);
END
$configure$;

REVOKE EXECUTE ON FUNCTION awa.configure_claim_routes(text, boolean) FROM PUBLIC;

INSERT INTO awa.schema_version(version, description)
VALUES (66, 'Optional compact routing for receipt claims') ON CONFLICT (version) DO NOTHING;
