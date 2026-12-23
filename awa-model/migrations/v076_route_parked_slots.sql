-- v076: compact claim routing and parked slots work together.
-- Tracking: https://github.com/hardbyte/awa/issues/721 and
--           https://github.com/hardbyte/awa/issues/779
-- Design: docs/adr/058-parked-slots.md
--
-- v066 (compact routing) and v071 (parked slots) refused to be enabled in the
-- same schema, because a route could name only a ring slot. The directory now
-- covers the parked slots too. This step reruns both of those files, and V23_UP
-- for the claim function installer, and drops the helper that took a slot
-- count instead of a list.
--
-- Both features stay off by default, and a schema that uses one or neither
-- keeps its functions, tables and plans until its owner enables the other.
--
-- N-1 binaries read and write segments as before. Neither feature can be
-- enabled while one is live.
--
-- Live load: function replacement only. It takes no lock on any awa or
-- queue-storage table.

DROP FUNCTION IF EXISTS awa.claim_slot_probe(text, integer);

INSERT INTO awa.schema_version (version, description)
VALUES (76, 'Use compact claim routing and parked slots together')
ON CONFLICT (version) DO NOTHING;
