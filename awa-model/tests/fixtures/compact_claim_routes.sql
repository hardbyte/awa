-- One open run per lane. Closing a run records the true exclusive end,
-- since a reservation before the next run may have rolled back.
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
    next_lane_seq bigint NOT NULL DEFAULT 9223372036854775807,
    ready_slot integer NOT NULL,
    ready_generation bigint NOT NULL,
    epoch bigint NOT NULL,
    CHECK (first_lane_seq < next_lane_seq),
    PRIMARY KEY (queue, priority, enqueue_shard, next_lane_seq, epoch, ready_slot)
);
CREATE INDEX route_runs_retire ON routing.route_runs (ready_slot, epoch);

CREATE VIEW routing.routes AS
SELECT r.* FROM routing.route_runs r JOIN routing.route_epochs USING (ready_slot, epoch);

-- Lane reservations serialize parent inserts. A transition table can
-- contain several lanes, in arbitrary row order, with gaps between rows.
CREATE FUNCTION routing.append_runs() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    start_row record;
    tail routing.route_runs%ROWTYPE;
    end_seq bigint;
BEGIN
    FOR start_row IN
        SELECT * FROM (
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
          AND r.next_lane_seq = 9223372036854775807;
        IF FOUND THEN
            IF start_row.first_lane_seq <= tail.first_lane_seq THEN
                RAISE EXCEPTION 'out-of-order lane append';
            END IF;
            IF (tail.ready_slot, tail.ready_generation) =
               (start_row.ready_slot, start_row.ready_generation) THEN
                CONTINUE;
            END IF;
            EXECUTE format(
                'SELECT next_lane_seq FROM routing.ready_segments_%s
                 WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3
                   AND ready_generation = $4 AND next_lane_seq <= $5
                 ORDER BY next_lane_seq DESC LIMIT 1', tail.ready_slot
            ) INTO STRICT end_seq USING tail.queue, tail.priority, tail.enqueue_shard,
                                       tail.ready_generation, start_row.first_lane_seq;
            UPDATE routing.route_runs r SET next_lane_seq = end_seq
            WHERE (r.queue, r.priority, r.enqueue_shard, r.next_lane_seq, r.epoch, r.ready_slot) =
                  (tail.queue, tail.priority, tail.enqueue_shard, tail.next_lane_seq, tail.epoch, tail.ready_slot);
        END IF;
        INSERT INTO routing.route_runs
            (queue, priority, enqueue_shard, first_lane_seq, ready_slot, ready_generation, epoch)
        SELECT start_row.queue, start_row.priority, start_row.enqueue_shard,
               start_row.first_lane_seq, start_row.ready_slot, start_row.ready_generation, e.epoch
        FROM routing.route_epochs e WHERE e.ready_slot = start_row.ready_slot;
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
