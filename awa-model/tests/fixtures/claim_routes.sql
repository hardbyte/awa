-- Test database only. Start with the exact segment projection, including
-- run_at boundaries and disjoint runs of the same generation.
CREATE TABLE routing.routes AS
SELECT queue, priority, enqueue_shard, next_lane_seq, first_lane_seq,
       ready_slot, ready_generation, first_run_at
FROM routing.ready_segments;

CREATE INDEX routes_next ON routing.routes
    (queue, priority, enqueue_shard, next_lane_seq);
CREATE INDEX routes_end ON routing.routes
    (ready_slot, ready_generation, queue, priority, enqueue_shard, next_lane_seq);

CREATE FUNCTION routing.append_route() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO routing.routes VALUES (
        NEW.queue, NEW.priority, NEW.enqueue_shard, NEW.next_lane_seq,
        NEW.first_lane_seq, NEW.ready_slot, NEW.ready_generation, NEW.first_run_at
    );
    RETURN NULL;
END
$$;

CREATE TRIGGER append_route AFTER INSERT ON routing.ready_segments
FOR EACH ROW EXECUTE FUNCTION routing.append_route();

CREATE FUNCTION routing.retire_routes() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM routing.routes WHERE ready_slot = TG_ARGV[0]::integer;
    RETURN NULL;
END
$$;
