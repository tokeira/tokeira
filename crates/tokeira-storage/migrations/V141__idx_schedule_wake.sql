-- The schedules in the order they come due. The bucket leads the key because times only
-- grow, and one growing range would take every write. It is a fixed hash of the schedule's
-- name. A look reads the start of each bucket's range and tests no other column, because
-- DSQL would then read the whole range before it stops at the limit. The schedule ID is left
-- out: with the longest one the key would be larger than DSQL takes.
CREATE INDEX ASYNC IF NOT EXISTS idx_schedule_wake
ON tokeira_schedule (wake_bucket, wake_at);
