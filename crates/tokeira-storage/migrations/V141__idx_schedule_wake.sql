-- The schedules in the order they come due. The bucket leads the key because times only
-- grow, and one growing range would take every write. It is a fixed hash of the schedule's
-- name. The schedule ID is left out: it can take nearly all of the 1 KiB that a key may have.
CREATE INDEX ASYNC IF NOT EXISTS idx_schedule_wake
ON tokeira_schedule (wake_bucket, wake_at);
