-- The jobs that still run, so that looking for one whose node is gone reads no finished
-- job. A row enters when its job is created and leaves when the job ends. No renewal or
-- page commit changes a column of the index.
CREATE INDEX ASYNC IF NOT EXISTS idx_batch_operation_running
ON tokeira_batch_operation (namespace_id, job_key)
WHERE state = 'running';
