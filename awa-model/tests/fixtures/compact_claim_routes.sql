-- Producers append run starts only. A NULL end means maintenance has
-- not certified the last position of a generation yet.
CREATE TABLE routing.route_retirements (
    ready_slot integer PRIMARY KEY,
    retired_through bigint NOT NULL DEFAULT 0
);
INSERT INTO routing.route_retirements (ready_slot) SELECT slot FROM routing.queue_ring_slots;

CREATE TABLE routing.route_runs (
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
CREATE INDEX route_runs_retire ON routing.route_runs (ready_slot, run_id);
CREATE INDEX route_runs_open ON routing.route_runs (ready_slot, ready_generation)
    WHERE next_lane_seq IS NULL;

CREATE VIEW routing.routes AS
SELECT r.* FROM routing.route_runs r JOIN routing.route_retirements USING (ready_slot)
WHERE r.run_id > retired_through;

CREATE FUNCTION routing.seal_key(generation bigint) RETURNS bigint
LANGUAGE sql IMMUTABLE AS $$
    SELECT hashtextextended('routing.seal.' || generation::text, 0)
$$;

-- Lane reservations serialize appends. Producers normally write a single
-- target per lane, with possibly many different run_at values.
CREATE FUNCTION routing.append_runs() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    lane record;
    tail routing.route_runs%ROWTYPE;
    may_extend boolean;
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
            INSERT INTO routing.route_runs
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
        may_extend := current_setting('transaction_isolation') = 'read committed'
            AND pg_try_advisory_xact_lock_shared(routing.seal_key(lane.generation));
        IF may_extend AND lane.generation >=
            coalesce(pg_sequence_last_value('routing.queue_ring_generation_floor'), 0) THEN
            SELECT * INTO tail FROM routing.routes r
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

        INSERT INTO routing.route_runs
            (queue, priority, enqueue_shard, first_lane_seq, next_lane_seq,
             ready_slot, ready_generation)
        VALUES (lane.queue, lane.priority, lane.enqueue_shard, lane.start_pos,
                lane.end_pos, lane.slot, lane.generation);
    END LOOP;
    RETURN NULL;
END
$$;

CREATE TRIGGER append_runs AFTER INSERT ON routing.ready_segments
REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION routing.append_runs();

-- Caller holds the affected reservation and claim locks or has
-- quiesced the whole substrate for the initial backfill.
CREATE FUNCTION routing.rebuild_routes(lane text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM routing.route_runs r WHERE lane IS NULL OR r.queue = lane;
    INSERT INTO routing.route_runs
        (queue, priority, enqueue_shard, first_lane_seq, next_lane_seq, ready_slot, ready_generation)
    SELECT queue, priority, enqueue_shard, min(first_lane_seq), max(next_lane_seq),
           ready_slot, ready_generation
    FROM (
        SELECT *, row_number() OVER (PARTITION BY queue, priority, enqueue_shard ORDER BY first_lane_seq)
                - row_number() OVER (PARTITION BY queue, priority, enqueue_shard, ready_slot, ready_generation
                                     ORDER BY first_lane_seq) AS island
        FROM routing.ready_segments r WHERE lane IS NULL OR r.queue = lane
    ) ordered
    GROUP BY queue, priority, enqueue_shard, ready_slot, ready_generation, island;
END
$$;

SELECT routing.rebuild_routes(NULL);

CREATE FUNCTION routing.retire_routes() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- The segment child is exclusively locked. No append to this slot
    -- can allocate an ID until this transaction ends.
    UPDATE routing.route_retirements SET retired_through =
        coalesce(pg_sequence_last_value('routing.route_runs_run_id_seq'), 0)
    WHERE ready_slot = TG_ARGV[0]::integer;
    RETURN NULL;
END
$$;

-- Run separately from truncation. New runs get higher IDs even under an old snapshot.
CREATE FUNCTION routing.sweep_runs(slot integer, batch_size integer)
RETURNS bigint LANGUAGE sql AS $$
    WITH expired AS MATERIALIZED (
        SELECT r.ctid FROM routing.route_runs r
        WHERE r.ready_slot = slot AND r.run_id <= (
            SELECT e.retired_through FROM routing.route_retirements e WHERE e.ready_slot = slot
        )
        LIMIT batch_size
    ), removed AS (
        DELETE FROM routing.route_runs WHERE ctid IN (SELECT ctid FROM expired) RETURNING 1
    )
    SELECT count(*) FROM removed
$$;

-- After acquiring the permit, the following UPDATE must take a fresh
-- snapshot containing every extender that already released its permit.
CREATE FUNCTION routing.seal_runs(slot integer, generation bigint, batch_size integer DEFAULT 256) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    IF batch_size IS NULL OR batch_size <= 0 THEN
        RAISE EXCEPTION 'invalid seal batch size';
    END IF;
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
        'WITH batch AS MATERIALIZED (
             SELECT u.ctid FROM routing.route_runs u
             WHERE u.ready_slot = $1 AND u.ready_generation = $2 AND u.next_lane_seq IS NULL
               AND u.run_id > (SELECT retired_through FROM routing.route_retirements WHERE ready_slot = $1)
             LIMIT $3
         )
         UPDATE routing.route_runs r SET next_lane_seq = (
             SELECT s.next_lane_seq FROM routing.ready_segments_%s s
             WHERE (s.queue, s.priority, s.enqueue_shard) = (r.queue, r.priority, r.enqueue_shard)
               AND s.ready_slot = $1 AND s.ready_generation = r.ready_generation AND s.first_lane_seq >= r.first_lane_seq
               AND s.first_lane_seq < COALESCE((
                   SELECT min(b.first_lane_seq) FROM routing.routes b
                   WHERE (b.queue, b.priority, b.enqueue_shard) = (r.queue, r.priority, r.enqueue_shard)
                     AND b.first_lane_seq > r.first_lane_seq
               ), 9223372036854775807)
             ORDER BY s.first_lane_seq DESC LIMIT 1
         )
         WHERE r.ctid IN (SELECT ctid FROM batch)', slot
    ) USING slot, generation, batch_size;
    RETURN NOT EXISTS (
        SELECT FROM routing.routes r WHERE r.ready_slot = $1 AND r.ready_generation = $2
          AND r.next_lane_seq IS NULL
    );
END
$$;

-- Keep the lock attempt separate from the snapshot-stable lookup.
CREATE FUNCTION routing.try_segment(slot integer) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    EXECUTE format('LOCK TABLE routing.ready_segments_%s IN ACCESS SHARE MODE NOWAIT', slot);
    RETURN true;
EXCEPTION WHEN lock_not_available THEN
    RETURN false;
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
        -- A snapshot taken before sealing can see a drained run as
        -- open. Never infer a gap from a lock conflict: the old slot
        -- might still contain the first live row.
        IF candidate.next_lane_seq IS NULL AND candidate.first_lane_seq < pos
           AND candidate.ready_generation < pg_sequence_last_value('routing.queue_ring_generation_floor')
           AND NOT routing.try_segment(candidate.ready_slot) THEN
            RETURN;
        END IF;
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
