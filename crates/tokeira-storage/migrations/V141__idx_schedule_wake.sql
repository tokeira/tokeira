-- The schedules in the order they come due. The bucket leads the key because times only
-- grow, and one growing range would take every write. It is a fixed hash of the schedule's
-- name. A look reads the start of each bucket's range and tests no other column, because
-- DSQL would then read the whole range before it stops at the limit.
--
-- The index includes all that a look returns. If it asked for more, DSQL would need a second
-- read for each entry. Its planner takes a table for a small one long after many rows have
-- come, and then prefers to read all of the primary key. None of the included columns ever
-- changes. They are no part of the key, which would be larger than DSQL takes with the
-- longest schedule ID in it.
CREATE INDEX ASYNC IF NOT EXISTS idx_schedule_wake
ON tokeira_schedule (wake_bucket, wake_at)
INCLUDE (namespace_id, schedule_id, schedule_key);
