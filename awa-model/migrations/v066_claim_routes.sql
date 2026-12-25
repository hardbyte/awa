-- #928. N-1 continues to write and read ready_segments. The migration
-- installs functions only (catalog work independent of queue depth).
-- Building the optional index is a separate owner operation.
CREATE OR REPLACE FUNCTION awa.claim_routes_min_version() RETURNS text
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$ SELECT '0.7.0'::text $$;

-- Install or refresh the compact directory of a schema whose installer lock
-- the caller holds. It covers the queue ring and, where they exist, the parked
-- slots (ADR-058). A new slot starts uncovered, so claims probe it.
CREATE OR REPLACE FUNCTION awa.install_claim_routes(p_schema text)
RETURNS void LANGUAGE plpgsql SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
SET quote_all_identifiers = off
AS $install$
DECLARE
    slots integer;
    slots_match boolean;
    all_slots integer[];
    parked integer[] := '{}';
BEGIN
    IF p_schema !~ '^[a-z_][a-z0-9_]*$' THEN
        RAISE EXCEPTION 'invalid queue storage schema %', p_schema;
    END IF;
    EXECUTE format('SELECT slot_count FROM %I.queue_ring_state WHERE singleton', p_schema)
        INTO STRICT slots;
    EXECUTE format('SELECT count(*) = $1 AND min(slot) = 0 AND max(slot) = $1 - 1
                    FROM %I.queue_ring_slots', p_schema)
        INTO slots_match USING slots;
    IF slots_match IS NOT TRUE THEN
        RAISE EXCEPTION 'queue ring slots do not match the queue slot count';
    END IF;
    IF to_regclass(format('%I.parked_slots', p_schema)) IS NOT NULL THEN
        EXECUTE format('SELECT array_agg(slot ORDER BY slot) FROM %I.parked_slots', p_schema) INTO parked;
    END IF;
    all_slots := ARRAY(SELECT generate_series(0, slots - 1)) || parked;
    IF to_regclass(format('%I.claim_route_state', p_schema)) IS NULL THEN
        EXECUTE format($ddl$
            CREATE TABLE IF NOT EXISTS %1$I.claim_route_state (
                singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                enabled boolean NOT NULL
            );
            INSERT INTO %1$I.claim_route_state(enabled) VALUES (false) ON CONFLICT DO NOTHING;

            CREATE TABLE IF NOT EXISTS %1$I.route_slots (
                slot integer PRIMARY KEY,
                guarded boolean NOT NULL DEFAULT false,
                covered boolean NOT NULL DEFAULT false CHECK (NOT covered OR guarded)
            );
            INSERT INTO %1$I.route_slots(slot) SELECT slot FROM %1$I.queue_ring_slots ON CONFLICT DO NOTHING;

            CREATE TABLE IF NOT EXISTS %1$I.route_ends (
                queue text NOT NULL,
                priority smallint NOT NULL,
                enqueue_shard smallint NOT NULL,
                next_lane_seq bigint NOT NULL,
                ready_slot integer NOT NULL,
                CONSTRAINT route_ends_ready_slot_check
                    CHECK (ready_slot >= 0 AND ready_slot < %2$s OR ready_slot IN (1000, 1001))
            );
            ALTER TABLE %1$I.route_ends REPLICA IDENTITY FULL;
            CREATE INDEX IF NOT EXISTS route_ends_lane ON %1$I.route_ends
                (queue, priority, enqueue_shard, next_lane_seq, ready_slot);
            CREATE INDEX IF NOT EXISTS route_ends_slot ON %1$I.route_ends (ready_slot);
        $ddl$, p_schema, slots);
    ELSIF parked <> '{}' AND EXISTS (
        SELECT FROM pg_constraint
        WHERE conrelid = format('%I.route_ends', p_schema)::regclass
          AND conname = 'route_ends_ready_slot_check'
          AND pg_get_constraintdef(oid) !~ '1001'
    ) THEN
        -- A directory from before it covered parked slots.
        EXECUTE format('ALTER TABLE %I.route_ends DROP CONSTRAINT route_ends_ready_slot_check,
            ADD CONSTRAINT route_ends_ready_slot_check
            CHECK (ready_slot >= 0 AND ready_slot < %s OR ready_slot IN (1000, 1001))', p_schema, slots);
    END IF;
    EXECUTE format('INSERT INTO %I.route_slots(slot) SELECT unnest($1) ON CONFLICT DO NOTHING', p_schema)
        USING parked;

    EXECUTE format($ddl$
        -- A transaction can select its target before rotation and write after
        -- the scan. Append its own upper bound even under a pre-rotation snapshot.
        CREATE OR REPLACE FUNCTION %1$I.record_late_segment() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
        BEGIN
            IF TG_TABLE_SCHEMA <> %1$L OR TG_TABLE_NAME !~ '^ready_segments_[0-9]+$' THEN
                RAISE EXCEPTION 'unexpected segment trigger source';
            END IF;
            INSERT INTO %1$I.route_ends(queue, priority, enqueue_shard, next_lane_seq, ready_slot)
            VALUES (NEW.queue, NEW.priority, NEW.enqueue_shard, NEW.next_lane_seq, NEW.ready_slot);
            RETURN NULL;
        END
        $$;
        REVOKE EXECUTE ON FUNCTION %1$I.record_late_segment() FROM PUBLIC;

        -- Arm a cold child in a short transaction separate from the scan.
        -- Opening a slot and withdrawing its summary must commit together.
        CREATE OR REPLACE FUNCTION %1$I.sync_route_guards(opening_only boolean DEFAULT false)
        RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
        DECLARE
            current_slot integer;
            child integer;
        BEGIN
            IF current_setting('transaction_isolation') <> 'read committed' THEN
                RAISE EXCEPTION 'routing maintenance requires READ COMMITTED';
            END IF;
            SELECT c.slot INTO STRICT current_slot FROM %1$I.ring_cursor('queue') c;
            FOR child IN SELECT s.slot FROM %1$I.route_slots s
                WHERE (s.slot = current_slot AND s.guarded)
                   OR (NOT opening_only AND s.slot <> current_slot AND NOT s.guarded)
                ORDER BY s.slot FOR UPDATE SKIP LOCKED
            LOOP
                BEGIN
                    EXECUTE format('LOCK TABLE %1$I.ready_segments_%%s IN SHARE ROW EXCLUSIVE MODE NOWAIT', child);
                    IF child <> current_slot THEN
                        EXECUTE format('CREATE OR REPLACE TRIGGER record_late_segment
                            AFTER INSERT OR UPDATE ON %1$I.ready_segments_%%s
                            FOR EACH ROW EXECUTE FUNCTION %1$I.record_late_segment()', child);
                    ELSE
                        EXECUTE format('ALTER TABLE %1$I.ready_segments_%%s DISABLE TRIGGER record_late_segment', child);
                    END IF;
                    UPDATE %1$I.route_slots SET guarded = child <> current_slot, covered = false WHERE slot = child;
                EXCEPTION WHEN lock_not_available THEN
                    -- If opening raced a writer, the trigger still covers
                    -- writes. Refresh this slot even if it stays guarded.
                    IF child = current_slot THEN
                        UPDATE %1$I.route_slots SET covered = false WHERE slot = child;
                    END IF;
                END;
            END LOOP;
        END
        $$;
        REVOKE EXECUTE ON FUNCTION %1$I.sync_route_guards(boolean) FROM PUBLIC;

        CREATE OR REPLACE FUNCTION %1$I.summarize_routes() RETURNS void LANGUAGE plpgsql AS $$
        DECLARE
            child integer;
        BEGIN
            IF current_setting('transaction_isolation') <> 'read committed' THEN
                RAISE EXCEPTION 'routing maintenance requires READ COMMITTED';
            END IF;
            FOR child IN SELECT s.slot FROM %1$I.route_slots s
                WHERE s.guarded AND NOT s.covered ORDER BY s.slot FOR UPDATE SKIP LOCKED
            LOOP
                IF NOT %1$I.try_segment(child) THEN
                    CONTINUE;
                END IF;
                -- Delete before taking the scan snapshot. Every deleted bound
                -- is either reproduced by the scan or its segment has gone.
                DELETE FROM %1$I.route_ends WHERE ready_slot = child;
                EXECUTE format('INSERT INTO %1$I.route_ends
                    (queue, priority, enqueue_shard, next_lane_seq, ready_slot)
                    SELECT queue, priority, enqueue_shard, max(next_lane_seq), $1
                    FROM %1$I.ready_segments_%%s GROUP BY queue, priority, enqueue_shard', child)
                USING child;
                UPDATE %1$I.route_slots SET covered = true WHERE slot = child;
            END LOOP;
        END
        $$;

        CREATE OR REPLACE FUNCTION %1$I.try_segment(slot integer) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
        BEGIN
            EXECUTE format('LOCK TABLE %1$I.ready_segments_%%s IN ACCESS SHARE MODE NOWAIT', slot);
            RETURN true;
        EXCEPTION WHEN lock_not_available THEN
            RETURN false;
        END
        $$;

        -- Upper bounds can overestimate after a move or truncate. Only the
        -- physical segments determine the target, its timestamp and batch cap.
        CREATE OR REPLACE FUNCTION %1$I.next_run(lane text, pri smallint, shard smallint, pos bigint,
                target integer DEFAULT NULL, generation bigint DEFAULT NULL, batch bigint DEFAULT 1)
        RETURNS TABLE(ready_slot integer, ready_generation bigint, run_at timestamptz, start_pos bigint)
        LANGUAGE plpgsql STABLE ROWS 1 AS $$
        DECLARE
            v_target_slot integer;
            candidate record;
        BEGIN
            FOR v_target_slot IN
                SELECT possible.slot FROM unnest(%2$L::integer[]) AS possible(slot)
                LEFT JOIN %1$I.route_slots s USING (slot) WHERE s.covered IS NOT TRUE
                UNION
                SELECT e.ready_slot FROM %1$I.route_ends e
                WHERE (e.queue, e.priority, e.enqueue_shard) = (lane, pri, shard)
                  AND e.next_lane_seq > pos
            LOOP
                IF NOT %1$I.try_segment(v_target_slot) THEN
                    -- An unknown predecessor must fence even a stale target.
                    IF target IS NOT NULL THEN
                        start_pos := pos;
                        RETURN NEXT;
                    END IF;
                    RETURN;
                END IF;
                $ddl$ || awa.claim_slot_probe($probe$
                SELECT near.* INTO candidate FROM (
                    SELECT seg.ready_slot, seg.ready_generation, seg.first_run_at, seg.first_lane_seq, seg.next_lane_seq
                    FROM %1$I.ready_segments@slot@ seg
                    WHERE (seg.queue, seg.priority, seg.enqueue_shard) = (lane, pri, shard)
                      AND seg.next_lane_seq > pos
                    ORDER BY seg.next_lane_seq
                    LIMIT CASE WHEN target = v_target_slot THEN batch + 1 ELSE 1 END
                ) near
                WHERE (near.ready_slot, near.ready_generation) IS DISTINCT FROM (target, generation)
                ORDER BY near.next_lane_seq LIMIT 1;
                $probe$, all_slots) || $ddl$
                IF candidate.first_lane_seq IS NOT NULL AND
                   (start_pos IS NULL OR candidate.first_lane_seq < start_pos) THEN
                    ready_slot := candidate.ready_slot;
                    ready_generation := candidate.ready_generation;
                    run_at := candidate.first_run_at;
                    start_pos := candidate.first_lane_seq;
                END IF;
            END LOOP;
            IF start_pos IS NOT NULL THEN
                RETURN NEXT;
            END IF;
        END
        $$;
    $ddl$, p_schema, all_slots);

END
$install$;

REVOKE EXECUTE ON FUNCTION awa.install_claim_routes(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION awa.configure_claim_routes(p_schema text, p_enabled boolean)
RETURNS void LANGUAGE plpgsql SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
SET quote_all_identifiers = off
AS $configure$
DECLARE
    slots integer;
    runtime_role text;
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

    PERFORM awa.install_claim_routes(p_schema);
    PERFORM awa.install_claim_functions(p_schema, slots, true, true);
    PERFORM awa.pin_function_search_paths(p_schema);
    LOCK TABLE awa.runtime_instances IN SHARE MODE NOWAIT;
    IF EXISTS (
        SELECT FROM awa.runtime_instances
        WHERE last_seen_at >= clock_timestamp() - interval '90 seconds'
          AND CASE WHEN binary_version ~ '^(0|[1-9][0-9]{0,19})([.](0|[1-9][0-9]{0,19})){2}$'
                   THEN 18446744073709551615::numeric < ANY(string_to_array(binary_version, '.')::numeric[])
                     OR string_to_array(binary_version, '.')::numeric[]
                        < string_to_array(awa.claim_routes_min_version(), '.')::numeric[]
                   ELSE true END
    ) THEN
        RAISE EXCEPTION 'live runtime lacks compact routing capability';
    END IF;
    -- Claims read the directory from here on, and maintenance rewrites it, as
    -- the runtime's role. Only a role that prunes may TRUNCATE the segments,
    -- which tells it from one that only enqueues.
    FOR runtime_role IN
        SELECT DISTINCT CASE acl.grantee WHEN 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(acl.grantee)) END
        FROM pg_class AS segments CROSS JOIN LATERAL aclexplode(segments.relacl) AS acl
        WHERE segments.oid = to_regclass(format('%I.ready_segments', p_schema))
          AND acl.grantee <> segments.relowner AND acl.privilege_type = 'TRUNCATE'
    LOOP
        EXECUTE format('GRANT SELECT, INSERT, DELETE ON %I.route_ends TO %s', p_schema, runtime_role);
        EXECUTE format('GRANT SELECT, UPDATE ON %I.route_slots TO %s', p_schema, runtime_role);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %I.sync_route_guards(boolean) TO %s', p_schema, runtime_role);
    END LOOP;
    EXECUTE format('UPDATE %I.claim_route_state SET enabled = true', p_schema);
END
$configure$;

REVOKE EXECUTE ON FUNCTION awa.configure_claim_routes(text, boolean) FROM PUBLIC;

INSERT INTO awa.schema_version(version, description)
VALUES (66, 'Optional compact routing for receipt claims') ON CONFLICT (version) DO NOTHING;
