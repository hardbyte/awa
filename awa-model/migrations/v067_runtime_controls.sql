-- v067: a durable operator control for maintenance pruning, and a record of the
-- runtimes that never contend for maintenance leadership.
-- Tracking: https://github.com/hardbyte/awa/issues/784
-- Design: docs/runtime-controls.md
--
-- Adds awa.runtime_controls with its one seeded row, maintenance.prune;
-- awa.runtime_control_observations, where each runtime reports the control
-- revision it last saw; awa.halt_runtime_scope and awa.resume_runtime_scope,
-- the only way to change the control without owning it; and
-- awa.runtime_maintenance_eligibility, one row per runtime started with
-- maintenance_leader(false).
--
-- 0.6 installed the same objects, under the same names and signatures, as the
-- schema patches prune_controls and runtime_maintenance_eligibility. On a
-- database that has them this migration keeps a current halt, explicit
-- operator grants and recorded rows, and leaves the same objects a fresh
-- install has.
--
-- Everything here is new, so it locks no relation that existed before and
-- never queues behind runtime snapshots, claims or completions; on a patched
-- 0.6 database the REVOKE and the function replacements lock only the control
-- objects. It scans and rewrites nothing. Expected wall time is milliseconds.
--
-- N-1 binaries (v066) do not read any of this: they keep pruning during a halt,
-- so a halt covers the fleet only once every runtime that can lead has been
-- upgraded, and `awa control status` reports the others as unobserving.
-- 0.6.16 and later honour it. A runtime that supports the control but cannot
-- read it does not prune, so a database whose runtime role has no default
-- privileges on new awa tables needs the grants in
-- docs/security/database-roles.md applied with this migration.
--
-- External runners apply this file as is; there is no preflight. A
-- maintenance.prune row deleted later is not restored by versioned runners:
-- `awa migrate` restores it, and so does the INSERT below.

CREATE TABLE IF NOT EXISTS awa.runtime_controls (
    scope text PRIMARY KEY CHECK (scope = 'maintenance.prune'),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    halt_id uuid,
    mode text NOT NULL DEFAULT 'drain' CHECK (mode = 'drain'),
    reason text NOT NULL DEFAULT '',
    actor text NOT NULL DEFAULT session_user,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO awa.runtime_controls(scope) VALUES ('maintenance.prune') ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS awa.runtime_control_observations (
    instance_id uuid PRIMARY KEY,
    observation jsonb NOT NULL
);

-- Direct mutation is never part of the producer/runtime contract, including
-- installations whose owner has broad ALTER DEFAULT PRIVILEGES grants.
DO $permissions$
DECLARE grantee_name text; had_select boolean;
BEGIN
    REVOKE ALL ON awa.runtime_controls FROM PUBLIC;
    FOR grantee_name IN
        SELECT DISTINCT r.rolname FROM pg_catalog.pg_class c
        CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) a
        JOIN pg_catalog.pg_roles r ON r.oid = a.grantee
        WHERE c.oid = 'awa.runtime_controls'::regclass AND a.grantee <> c.relowner
    LOOP
        had_select := has_table_privilege(grantee_name, 'awa.runtime_controls', 'SELECT');
        EXECUTE format('REVOKE ALL ON awa.runtime_controls FROM %I', grantee_name);
        IF had_select THEN EXECUTE format('GRANT SELECT ON awa.runtime_controls TO %I', grantee_name); END IF;
    END LOOP;
END
$permissions$;

-- Preserve intentional operator grants on replay, but scrub inherited default
-- EXECUTE grants when each function is first installed. The migrator grants
-- EXECUTE to its chosen operator role explicitly; no CREATEROLE is required.
DO $installation$
DECLARE
    new_halt boolean := to_regprocedure('awa.halt_runtime_scope(text,text,text)') IS NULL;
    new_resume boolean := to_regprocedure('awa.resume_runtime_scope(text,uuid)') IS NULL;
    routine regprocedure;
    grantee_name text;
BEGIN
    EXECUTE $ddl$
    CREATE OR REPLACE FUNCTION awa.halt_runtime_scope(p_scope text, p_reason text, p_mode text DEFAULT 'drain')
    RETURNS SETOF awa.runtime_controls
    LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
    AS $function$
    BEGIN
        IF p_scope IS DISTINCT FROM 'maintenance.prune' OR p_mode IS DISTINCT FROM 'drain' THEN
            RAISE EXCEPTION 'only maintenance.prune with mode drain is installed' USING ERRCODE = '22023';
        END IF;
        IF p_reason IS NULL OR btrim(p_reason) = '' THEN
            RAISE EXCEPTION 'a halt reason is required' USING ERRCODE = '22023';
        END IF;
        RETURN QUERY UPDATE awa.runtime_controls c
        SET revision = c.revision + 1, halt_id = gen_random_uuid(), mode = 'drain',
            reason = p_reason, actor = session_user, updated_at = clock_timestamp()
        WHERE c.scope = p_scope RETURNING c.*;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing runtime control row' USING ERRCODE = '55000'; END IF;
    END
    $function$;
    $ddl$;
    EXECUTE $ddl$
    CREATE OR REPLACE FUNCTION awa.resume_runtime_scope(p_scope text, p_halt_id uuid)
    RETURNS SETOF awa.runtime_controls
    LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
    AS $function$
    BEGIN
        IF p_scope IS DISTINCT FROM 'maintenance.prune' OR p_halt_id IS NULL THEN
            RAISE EXCEPTION 'maintenance.prune and its current halt ID are required' USING ERRCODE = '22023';
        END IF;
        RETURN QUERY UPDATE awa.runtime_controls c
        SET revision = c.revision + 1, halt_id = NULL, reason = '',
            actor = session_user, updated_at = clock_timestamp()
        WHERE c.scope = p_scope AND c.halt_id = p_halt_id RETURNING c.*;
        IF NOT FOUND THEN RAISE EXCEPTION 'halt ID is no longer current' USING ERRCODE = '55000'; END IF;
    END
    $function$;
    $ddl$;
    FOR routine IN
        SELECT p.oid::regprocedure FROM pg_catalog.pg_proc p
        WHERE (new_halt AND p.oid = 'awa.halt_runtime_scope(text,text,text)'::regprocedure)
           OR (new_resume AND p.oid = 'awa.resume_runtime_scope(text,uuid)'::regprocedure)
    LOOP
        EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', routine);
        FOR grantee_name IN
            SELECT DISTINCT r.rolname FROM pg_catalog.pg_proc p
            CROSS JOIN LATERAL pg_catalog.aclexplode(p.proacl) a
            JOIN pg_catalog.pg_roles r ON r.oid = a.grantee
            WHERE p.oid = routine AND a.grantee <> p.proowner
        LOOP
            EXECUTE format('REVOKE ALL ON FUNCTION %s FROM %I', routine, grantee_name);
        END LOOP;
    END LOOP;
END
$installation$;

-- Runtimes treat the control as installed once this function exists, so it
-- comes after everything they read.
CREATE OR REPLACE FUNCTION awa.prune_controls_protocol_version() RETURNS integer
LANGUAGE sql IMMUTABLE AS $protocol$ SELECT 1 $protocol$;

-- Only opted-out runtimes write rows here; a runtime with no row may lead,
-- which is also how a runtime from before the option reads. A side table
-- rather than a runtime_instances column, because adding a column takes an
-- ACCESS EXCLUSIVE lock on a table every runtime upserts on each snapshot.
-- The maintenance leader deletes rows whose runtime_instances row has gone, as
-- it does for runtime_control_observations.
CREATE TABLE IF NOT EXISTS awa.runtime_maintenance_eligibility (
    instance_id uuid PRIMARY KEY,
    maintenance_leader boolean NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO awa.schema_version (version, description)
VALUES (67, 'Operators can halt maintenance pruning, and runtimes can opt out of leading it')
ON CONFLICT (version) DO NOTHING;
