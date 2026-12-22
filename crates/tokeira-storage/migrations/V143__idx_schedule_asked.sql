-- The requests that a node hasn't seen on the schedules it drives, the longest waiting first.
-- The node looks here once a second. Its name is hashed to two bytes, because an entry may
-- have to hold the table's key too, and the longest schedule ID leaves no room for a name. A
-- node passes over what it finds of another one with the same hash.
--
-- As in `idx_schedule_wake`, a look reads nothing that isn't here. A schedule without such a
-- request has no entry, so a claim or a release, which change the owner, don't write here.
CREATE INDEX ASYNC IF NOT EXISTS idx_schedule_asked
ON tokeira_schedule (asked_node, asked_at)
INCLUDE (namespace_id, schedule_id, schedule_key, lease_owner)
WHERE asked_node IS NOT NULL;
