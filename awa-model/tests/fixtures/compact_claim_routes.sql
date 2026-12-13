-- Producers append run starts only. A NULL end means maintenance has
-- not certified the last position of a generation yet.
CREATE TABLE routing.route_epochs (
    ready_slot integer PRIMARY KEY,
    epoch bigint NOT NULL DEFAULT 0
);
INSERT INTO routing.route_epochs (ready_slot) SELECT slot FROM routing.queue_ring_slots;

CREATE TABLE routing.route_runs (
    queue text NOT NULL,
    priority smallint NOT NULL,
    enqueue_shard smallint NOT NULL,
    first_lane_seq bigint NOT NULL,
    next_lane_seq bigint,
    ready_slot integer NOT NULL,
    ready_generation bigint NOT NULL,
    epoch bigint NOT NULL,
    CHECK (first_lane_seq < next_lane_seq),
    PRIMARY KEY (queue, priority, enqueue_shard, first_lane_seq, epoch, ready_slot)
);
CREATE INDEX route_runs_retire ON routing.route_runs (ready_slot, epoch);

CREATE VIEW routing.routes AS
SELECT r.* FROM routing.route_runs r JOIN routing.route_epochs USING (ready_slot, epoch);

CREATE FUNCTION routing.seal_key(generation bigint) RETURNS bigint
LANGUAGE sql IMMUTABLE AS $$
    SELECT hashtextextended('routing.seal.' || generation::text, 0)
$$;

-- Lane reservations serialize parent inserts. A transition table can
-- contain several lanes, in arbitrary row order, with gaps between rows.
CREATE FUNCTION routing.append_runs() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    start_row record;
    tail routing.route_runs%ROWTYPE;
    may_extend boolean;
BEGIN
    FOR start_row IN
        SELECT *, lead(first_lane_seq) OVER (
            PARTITION BY queue, priority, enqueue_shard ORDER BY first_lane_seq
        ) AS following FROM (
            SELECT queue, priority, enqueue_shard, first_lane_seq,
                   ready_slot, ready_generation,
                   lag(ready_slot) OVER lane AS prev_slot,
                   lag(ready_generation) OVER lane AS prev_generation
            FROM added
            WINDOW lane AS (PARTITION BY queue, priority, enqueue_shard ORDER BY first_lane_seq)
        ) ordered
        WHERE (ready_slot, ready_generation) IS DISTINCT FROM (prev_slot, prev_generation)
        ORDER BY queue, priority, enqueue_shard, first_lane_seq
    LOOP
        SELECT * INTO tail FROM routing.routes r
        WHERE (r.queue, r.priority, r.enqueue_shard) =
              (start_row.queue, start_row.priority, start_row.enqueue_shard)
        ORDER BY r.first_lane_seq DESC LIMIT 1;
        IF FOUND AND tail.first_lane_seq >= start_row.first_lane_seq THEN
            RAISE EXCEPTION 'out-of-order lane append';
        END IF;
        -- Take the shared permit before sampling the floor. A cached floor
        -- read from before a completed seal would allow a late extension.
        may_extend := pg_try_advisory_xact_lock_shared(routing.seal_key(start_row.ready_generation));
        IF NOT may_extend OR start_row.ready_generation <
                pg_sequence_last_value('routing.queue_ring_generation_floor') THEN
            -- A late writer after the fence publishes a self-contained run.
            INSERT INTO routing.route_runs
                (queue, priority, enqueue_shard, first_lane_seq, next_lane_seq,
                 ready_slot, ready_generation, epoch)
            SELECT start_row.queue, start_row.priority, start_row.enqueue_shard,
                   start_row.first_lane_seq, (
                       SELECT max(a.next_lane_seq) FROM added a
                       WHERE (a.queue, a.priority, a.enqueue_shard) =
                             (start_row.queue, start_row.priority, start_row.enqueue_shard)
                         AND a.first_lane_seq >= start_row.first_lane_seq
                         AND (start_row.following IS NULL OR a.first_lane_seq < start_row.following)
                   ), start_row.ready_slot, start_row.ready_generation, e.epoch
            FROM routing.route_epochs e WHERE e.ready_slot = start_row.ready_slot;
        ELSIF tail.next_lane_seq IS NOT NULL OR (tail.ready_slot, tail.ready_generation)
              IS DISTINCT FROM (start_row.ready_slot, start_row.ready_generation) THEN
            INSERT INTO routing.route_runs
                (queue, priority, enqueue_shard, first_lane_seq, ready_slot, ready_generation, epoch)
            SELECT start_row.queue, start_row.priority, start_row.enqueue_shard,
                   start_row.first_lane_seq, start_row.ready_slot, start_row.ready_generation, e.epoch
            FROM routing.route_epochs e WHERE e.ready_slot = start_row.ready_slot;
        END IF;
    END LOOP;
    RETURN NULL;
END
$$;

CREATE TRIGGER append_runs AFTER INSERT ON routing.ready_segments
REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION routing.append_runs();

-- Reuse the same grouping for the quiescent backfill in this fixture.
CREATE TEMP TABLE route_seed (LIKE routing.ready_segments) ON COMMIT DROP;
CREATE TRIGGER seed_runs AFTER INSERT ON route_seed
REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION routing.append_runs();
INSERT INTO route_seed SELECT * FROM routing.ready_segments;

CREATE FUNCTION routing.retire_routes() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE routing.route_epochs SET epoch = epoch + 1 WHERE ready_slot = TG_ARGV[0]::integer;
    RETURN NULL;
END
$$;

-- Run separately from truncation. A later reuse of this slot has a new epoch.
CREATE FUNCTION routing.sweep_runs(slot integer, batch_size integer)
RETURNS bigint LANGUAGE sql AS $$
    WITH expired AS MATERIALIZED (
        SELECT r.ctid FROM routing.route_runs r
        WHERE r.ready_slot = slot AND r.epoch < (
            SELECT e.epoch FROM routing.route_epochs e WHERE e.ready_slot = slot
        )
        LIMIT batch_size
    ), removed AS (
        DELETE FROM routing.route_runs WHERE ctid IN (SELECT ctid FROM expired) RETURNING 1
    )
    SELECT count(*) FROM removed
$$;

-- After acquiring the permit, the following UPDATE must take a fresh
-- snapshot containing every extender that already released its permit.
CREATE FUNCTION routing.seal_runs(slot integer, generation bigint) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'sealing requires READ COMMITTED';
    END IF;
    IF coalesce(pg_sequence_last_value('routing.queue_ring_generation_floor'), 0) <= generation THEN
        RAISE EXCEPTION 'generation is still writable';
    END IF;
    IF NOT pg_try_advisory_xact_lock(routing.seal_key(generation)) THEN
        RETURN false;
    END IF;

    EXECUTE format(
        'UPDATE routing.route_runs r SET next_lane_seq = (
             SELECT s.next_lane_seq FROM routing.ready_segments_%s s
             WHERE (s.queue, s.priority, s.enqueue_shard) = (r.queue, r.priority, r.enqueue_shard)
               AND s.ready_generation = r.ready_generation AND s.first_lane_seq >= r.first_lane_seq
               AND s.first_lane_seq < COALESCE((
                   SELECT min(b.first_lane_seq) FROM routing.routes b
                   WHERE (b.queue, b.priority, b.enqueue_shard) = (r.queue, r.priority, r.enqueue_shard)
                     AND b.first_lane_seq > r.first_lane_seq
               ), 9223372036854775807)
             ORDER BY s.next_lane_seq DESC LIMIT 1
         )
         WHERE r.ready_slot = $1 AND r.ready_generation = $2 AND r.next_lane_seq IS NULL
           AND r.epoch = (SELECT epoch FROM routing.route_epochs WHERE ready_slot = $1)', slot
    ) USING slot, generation;
    RETURN NOT EXISTS (
        SELECT FROM routing.routes r WHERE r.ready_slot = $1 AND r.ready_generation = $2
          AND r.next_lane_seq IS NULL
    );
END
$$;

-- Only the predecessor and its immediate successor can contain the head.
-- Probe the actual segment while an open run might end in a reservation gap.
CREATE FUNCTION routing.next_run(lane text, pri smallint, shard smallint, pos bigint)
RETURNS TABLE(ready_slot integer, ready_generation bigint, run_at timestamptz)
LANGUAGE plpgsql STABLE ROWS 1 AS $$
DECLARE
    candidate routing.route_runs%ROWTYPE;
    successor routing.route_runs%ROWTYPE;
    last_pos CONSTANT bigint := 9223372036854775807;
BEGIN
    SELECT r.* INTO candidate FROM routing.routes r
    WHERE (r.queue, r.priority, r.enqueue_shard) = (lane, pri, shard)
    ORDER BY r.first_lane_seq DESC LIMIT 1;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    -- Most claims are already in the last run.
    IF candidate.first_lane_seq > pos THEN
        SELECT r.* INTO successor FROM routing.routes r
        WHERE (r.queue, r.priority, r.enqueue_shard) = (lane, pri, shard)
          AND r.first_lane_seq > pos ORDER BY r.first_lane_seq LIMIT 1;
        SELECT r.* INTO candidate FROM routing.routes r
        WHERE (r.queue, r.priority, r.enqueue_shard) = (lane, pri, shard)
          AND r.first_lane_seq <= pos ORDER BY r.first_lane_seq DESC LIMIT 1;
    END IF;

    IF candidate.first_lane_seq IS NOT NULL AND
       (candidate.next_lane_seq IS NULL OR candidate.next_lane_seq > pos) THEN
        ready_slot := candidate.ready_slot;
        ready_generation := candidate.ready_generation;
        run_at := routing.segment_time(ready_slot, ready_generation, lane, pri, shard, pos,
                                       coalesce(successor.first_lane_seq, last_pos));
        IF run_at IS NOT NULL THEN
            RETURN NEXT;
            RETURN;
        END IF;
    END IF;
    IF successor.first_lane_seq IS NOT NULL THEN
        ready_slot := successor.ready_slot;
        ready_generation := successor.ready_generation;
        run_at := routing.segment_time(ready_slot, ready_generation, lane, pri, shard, pos, last_pos);
        IF run_at IS NOT NULL THEN
            RETURN NEXT;
        END IF;
    END IF;
END
$$;
