-- v071: optional parked slots for lanes that pin the queue ring.
-- Tracking: https://github.com/hardbyte/awa/issues/779
-- Design: docs/adr/058-parked-slots.md
--
-- A ready lane that nobody claims keeps the oldest sealed queue-ring slot from
-- being reclaimed, and with it the ring of every queue in the schema.
-- awa.configure_ring_parking adds two partitions outside the ring to each
-- queue-ring table, and the maintenance leader moves such a lane's rows there.
-- An attempt that runs or waits for long holds the queue, claim and lease
-- rings the same way. Its ready row moves there too, and its lease to one
-- partition outside the lease ring.
--
-- This migration installs functions only. A schema that never enables parking
-- keeps its partitions, claim functions and query plans, so N-1 binaries run
-- the same before and after it. Enabling is a separate owner operation, and
-- refused while an N-1 binary is live. One that joins later claims and
-- completes parked jobs like any others, because the claim is dispatched on
-- the row's slot. It could not complete an attempt that was moved while it ran
-- it, so attempts are not moved while it is live, and as maintenance leader it
-- never empties a parked slot.
--
-- Live load of the migration: function replacement, no table lock. Enabling
-- creates each partition on its own and attaches it, which takes SHARE UPDATE
-- EXCLUSIVE on the parent and lets claims, enqueues and completions continue.

CREATE OR REPLACE FUNCTION awa.ring_parking_min_version() RETURNS text
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$ SELECT '0.7.0'::text $$;

-- Whether a runtime seen lately may be unable to complete an attempt that was
-- moved while it ran it. Maintenance asks before each move, because a binary
-- can join after parking was enabled. It names its own version, which it knows
-- to be able: a prerelease counts as unable otherwise.
CREATE OR REPLACE FUNCTION awa.live_runtime_lacks_ring_parking(p_able_version text DEFAULT NULL)
RETURNS boolean LANGUAGE sql STABLE SECURITY INVOKER
SET search_path = pg_catalog, pg_temp AS $lacks$
    SELECT EXISTS (
        SELECT FROM awa.runtime_instances
        WHERE last_seen_at >= clock_timestamp() - interval '90 seconds'
          AND binary_version IS DISTINCT FROM COALESCE(p_able_version, '')
          AND CASE WHEN binary_version ~ '^(0|[1-9][0-9]{0,19})([.](0|[1-9][0-9]{0,19})){2}$'
                   THEN 18446744073709551615::numeric < ANY(string_to_array(binary_version, '.')::numeric[])
                     OR string_to_array(binary_version, '.')::numeric[]
                        < string_to_array(awa.ring_parking_min_version(), '.')::numeric[]
                   ELSE true END
    )
$lacks$;

CREATE OR REPLACE FUNCTION awa.configure_ring_parking(p_schema text, p_enabled boolean)
RETURNS void LANGUAGE plpgsql SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
SET quote_all_identifiers = off
AS $configure$
DECLARE
    v_slots integer;
    v_routes_enabled boolean := false;
    v_installed boolean;
    v_table text;
    v_slot integer;
    v_template regclass;
    v_child text;
    v_item record;
BEGIN
    IF p_enabled IS NULL OR current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'configure_ring_parking requires a mode and READ COMMITTED';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(format('awa.queue_storage.install:%I', p_schema), 0));
    IF p_schema IS NULL OR p_schema !~ '^[a-z_][a-z0-9_]*$' OR NOT EXISTS (
        SELECT FROM awa.queue_storage_schemas() AS discovered WHERE schema_name = p_schema
    ) THEN
        RAISE EXCEPTION 'untrusted or missing queue storage schema %', p_schema;
    END IF;

    IF NOT p_enabled THEN
        -- The partitions stay: they may hold rows, and maintenance keeps
        -- emptying them.
        IF to_regclass(format('%I.ring_parking_state', p_schema)) IS NOT NULL THEN
            EXECUTE format('UPDATE %I.ring_parking_state SET enabled = false', p_schema);
        END IF;
        RETURN;
    END IF;

    IF position('INSERT INTO ' || quote_ident(p_schema) || '.lease_claim_batches' IN
        pg_get_functiondef(format('%I.claim_ready_runtime(text,bigint,double precision,double precision)',
                                  p_schema)::regprocedure)) = 0 THEN
        RAISE EXCEPTION 'parked slots require receipt mode';
    END IF;
    IF to_regclass(format('%I.claim_route_state', p_schema)) IS NOT NULL THEN
        EXECUTE format('SELECT enabled FROM %I.claim_route_state', p_schema) INTO v_routes_enabled;
    END IF;
    EXECUTE format('SELECT slot_count FROM %I.queue_ring_state WHERE singleton', p_schema)
        INTO STRICT v_slots;
    IF v_slots > 1000 THEN
        RAISE EXCEPTION 'parked slots need a queue ring of at most 1000 slots';
    END IF;

    LOCK TABLE awa.runtime_instances IN SHARE MODE NOWAIT;
    IF awa.live_runtime_lacks_ring_parking() THEN
        RAISE EXCEPTION 'live runtime lacks parked slot capability';
    END IF;

    v_installed := to_regclass(format('%I.ring_parking_state', p_schema)) IS NOT NULL;
    -- Slot numbers are far from the ring's, so no ring size reaches them and
    -- a row's slot says whether it is parked.
    EXECUTE format($ddl$
        CREATE TABLE IF NOT EXISTS %1$I.parked_slots (
            slot integer PRIMARY KEY CHECK (slot IN (1000, 1001)),
            generation bigint NOT NULL DEFAULT 0
        );
        INSERT INTO %1$I.parked_slots(slot) VALUES (1000), (1001) ON CONFLICT DO NOTHING;
        COMMENT ON TABLE %1$I.parked_slots IS
            'Queue-storage slots outside the queue ring. The generation counts how often a slot has been emptied.';
        CREATE TABLE IF NOT EXISTS %1$I.ring_parking_state (
            singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
            enabled boolean NOT NULL,
            active_slot integer NOT NULL REFERENCES %1$I.parked_slots(slot)
        );
        INSERT INTO %1$I.ring_parking_state(enabled, active_slot) VALUES (false, 1000) ON CONFLICT DO NOTHING;
        COMMENT ON TABLE %1$I.ring_parking_state IS
            'Whether maintenance parks lanes that pin the queue ring, and which parked slot takes them. The other one is being emptied.';
    $ddl$, p_schema);

    FOREACH v_table IN ARRAY ARRAY[
        'ready_entries', 'ready_claim_attempt_batches', 'ready_tombstones', 'ready_segments',
        'done_entries', 'receipt_completion_batches', 'receipt_completion_tombstones',
        'queue_terminal_count_deltas', 'leases'
    ] LOOP
        v_template := to_regclass(format('%I.%I', p_schema, v_table || '_0'));
        FOREACH v_slot IN ARRAY ARRAY[1000, 1001] LOOP
            v_child := v_table || '_' || v_slot;
            CONTINUE WHEN to_regclass(format('%I.%I', p_schema, v_child)) IS NOT NULL;
            -- Parked attempts hold their lease until they end, so theirs is
            -- never truncated and needs no second one.
            CONTINUE WHEN v_table = 'leases' AND v_slot <> 1000;
            -- CREATE TABLE ... PARTITION OF would take ACCESS EXCLUSIVE on
            -- the parent. A table built on its own and attached does not.
            EXECUTE format('CREATE TABLE %1$I.%2$I (LIKE %3$s INCLUDING ALL EXCLUDING INDEXES EXCLUDING IDENTITY)',
                           p_schema, v_child, v_template);
            FOR v_item IN
                SELECT regexp_replace(index_class.relname, '_0(_|$)', format('_%s\1', v_slot)) AS name,
                       substring(pg_get_indexdef(index.indexrelid) FROM ' USING .*$') AS body
                FROM pg_index AS index
                JOIN pg_class AS index_class ON index_class.oid = index.indexrelid
                WHERE index.indrelid = v_template
                  AND index.indisvalid
                  AND NOT index.indisunique
            LOOP
                EXECUTE format('CREATE INDEX %I ON %I.%I%s', v_item.name, p_schema, v_child, v_item.body);
            END LOOP;
            FOR v_item IN
                SELECT unnest(reloptions) AS option FROM pg_class WHERE oid = v_template
            LOOP
                EXECUTE format('ALTER TABLE %I.%I SET (%s)', p_schema, v_child, v_item.option);
            END LOOP;
            IF (SELECT relreplident = 'f' FROM pg_class WHERE oid = v_template) THEN
                EXECUTE format('ALTER TABLE %I.%I REPLICA IDENTITY FULL', p_schema, v_child);
            END IF;
            -- Attaching builds the parent's primary key on the partition.
            EXECUTE format('ALTER TABLE %1$I.%2$I ATTACH PARTITION %1$I.%3$I FOR VALUES IN (%4$s)',
                           p_schema, v_table, v_child, v_slot);
            -- The creator's default privileges may grant more than the ring
            -- partitions do.
            FOR v_item IN
                SELECT DISTINCT CASE acl.grantee WHEN 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(acl.grantee)) END AS grantee
                FROM pg_class AS child
                CROSS JOIN LATERAL aclexplode(child.relacl) AS acl
                WHERE child.oid = to_regclass(format('%I.%I', p_schema, v_child)) AND acl.grantee <> child.relowner
            LOOP
                EXECUTE format('REVOKE ALL ON %I.%I FROM %s', p_schema, v_child, v_item.grantee);
            END LOOP;
            FOR v_item IN
                SELECT acl.privilege_type,
                       CASE acl.grantee WHEN 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(acl.grantee)) END AS grantee
                FROM pg_class AS template
                CROSS JOIN LATERAL aclexplode(template.relacl) AS acl
                WHERE template.oid = v_template AND acl.grantee <> template.relowner
            LOOP
                EXECUTE format('GRANT %s ON %I.%I TO %s', v_item.privilege_type, p_schema, v_child, v_item.grantee);
            END LOOP;
            EXECUTE format('ALTER TABLE %I.%I OWNER TO %I', p_schema, v_child,
                           (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = v_template));
        END LOOP;
    END LOOP;

    v_template := to_regclass(format('%I.queue_ring_state', p_schema));
    FOREACH v_child IN ARRAY ARRAY['parked_slots', 'ring_parking_state'] LOOP
        IF NOT v_installed THEN
            FOR v_item IN
                SELECT DISTINCT CASE acl.grantee WHEN 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(acl.grantee)) END AS grantee
                FROM pg_class AS child
                CROSS JOIN LATERAL aclexplode(child.relacl) AS acl
                WHERE child.oid = to_regclass(format('%I.%I', p_schema, v_child)) AND acl.grantee <> child.relowner
            LOOP
                EXECUTE format('REVOKE ALL ON %I.%I FROM %s', p_schema, v_child, v_item.grantee);
            END LOOP;
        END IF;
        FOR v_item IN
            SELECT acl.privilege_type,
                   CASE acl.grantee WHEN 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(acl.grantee)) END AS grantee
            FROM pg_class AS template
            CROSS JOIN LATERAL aclexplode(template.relacl) AS acl
            WHERE template.oid = v_template AND acl.grantee <> template.relowner
        LOOP
            EXECUTE format('GRANT %s ON %I.%I TO %s', v_item.privilege_type, p_schema, v_child, v_item.grantee);
        END LOOP;
        EXECUTE format('ALTER TABLE %I.%I OWNER TO %I', p_schema, v_child,
                       (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = v_template));
    END LOOP;

    -- Routing that is turned off keeps its directory, and may be turned on
    -- again after rows have been parked.
    IF to_regclass(format('%I.claim_route_state', p_schema)) IS NOT NULL THEN
        PERFORM awa.install_claim_routes(p_schema);
    END IF;
    PERFORM awa.install_claim_functions(p_schema, v_slots, true, v_routes_enabled);
    FOR v_item IN
        SELECT acl.grantee, parked.slot
        FROM pg_proc AS template
        CROSS JOIN LATERAL aclexplode(template.proacl) AS acl
        CROSS JOIN (VALUES (1000), (1001)) AS parked(slot)
        WHERE template.oid = to_regprocedure(format(
                  '%I.claim_ready_slot_0(text,int,bigint,smallint,smallint,bigint,bigint,double precision,timestamptz,timestamptz,double precision,bigint)',
                  p_schema))
          AND acl.grantee NOT IN (0, template.proowner)
    LOOP
        EXECUTE format('GRANT EXECUTE ON FUNCTION %I.claim_ready_slot_%s TO %I',
                       p_schema, v_item.slot, pg_get_userbyid(v_item.grantee));
    END LOOP;
    PERFORM awa.pin_function_search_paths(p_schema);
    EXECUTE format('UPDATE %I.ring_parking_state SET enabled = true', p_schema);
END
$configure$;

REVOKE EXECUTE ON FUNCTION awa.configure_ring_parking(text, boolean) FROM PUBLIC;

INSERT INTO awa.schema_version(version, description)
VALUES (71, 'Optional parked slots for lanes that pin the queue ring') ON CONFLICT (version) DO NOTHING;
