-- The requests that a node hasn't seen on the schedules it drives, the longest waiting first.
-- The node looks here once a second. Its name is hashed to two bytes, because an entry may
-- have to hold the table's key too, and the longest schedule ID leaves no room for a name. A
-- node passes over what it finds of another one with the same hash.
CREATE INDEX ASYNC IF NOT EXISTS idx_schedule_asked
ON tokeira_schedule (asked_node, asked_at);
