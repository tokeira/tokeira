-- The jobs that still run, by when any node may take them. A node that looks for the jobs of
-- a dead one reads only those whose time has come, and none that is held or finished. A row
-- enters when its job is created and leaves when the job ends.
--
-- The look reads nothing that isn't here, and then each job by its primary key. If it asked
-- for more, DSQL would need a second read for each entry. Its planner takes a table for a
-- small one long after many rows have come, and then prefers to read all of the primary key.
CREATE INDEX ASYNC IF NOT EXISTS idx_batch_operation_running
ON tokeira_batch_operation (lease_expires_at, namespace_id, job_key)
WHERE state = 'running';
