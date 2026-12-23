-- v073: only roles that may write the lane tables can create lanes.
-- Tracking: https://github.com/hardbyte/awa/issues/677
--
-- <schema>.provision_lane and provision_lane_sequences (v053) are SECURITY
-- DEFINER and were executable by PUBLIC, so any role with USAGE on the schema,
-- a read-only one included, could create lanes and sequences as the schema
-- owner. EXECUTE now goes to the roles that hold INSERT or UPDATE on
-- queue_enqueue_heads or queue_claim_heads, and to nobody else. provision_lane
-- also refuses while one of the lane tables carries a trigger whose function
-- belongs to another role, because its inserts would run that function as the
-- schema owner, and both functions accept only priorities 1 to 4.
--
-- This file reinstalls the helpers in each queue-storage schema through
-- awa.refresh_lane_sequence_helpers, which V23_UP defines and new schemas run
-- at install.
--
-- N-1 binaries call the same functions with the same arguments, as a role that
-- writes the head tables, so they keep EXECUTE. A role given those table
-- privileges after this runs needs EXECUTE on both functions as well;
-- docs/security/database-roles.md grants it.
--
-- Live load: function replacement and function privileges only. It takes no
-- lock on any awa or queue-storage table.

DO $$
DECLARE
    v_schema TEXT;
BEGIN
    FOR v_schema IN
        SELECT discovered.schema_name FROM awa.queue_storage_schemas() AS discovered
    LOOP
        IF to_regclass(format('%I.queue_enqueue_heads', v_schema)) IS NULL
           OR to_regclass(format('%I.queue_claim_heads', v_schema)) IS NULL
           OR to_regclass(format('%I.queue_ring_state', v_schema)) IS NULL
           OR to_regclass(format('%I.lease_ring_state', v_schema)) IS NULL
           OR to_regclass(format('%I.claim_ring_state', v_schema)) IS NULL THEN
            CONTINUE;
        END IF;
        PERFORM awa.refresh_lane_sequence_helpers(v_schema);
    END LOOP;
END;
$$;

INSERT INTO awa.schema_version (version, description)
VALUES (73, 'Let only roles that write the lane tables create lanes')
ON CONFLICT (version) DO NOTHING;
