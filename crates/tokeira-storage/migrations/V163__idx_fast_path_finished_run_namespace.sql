-- The finished runs of a namespace, for the deletion of the namespace. The keys alone are
-- read here, and the rows by their run keys.
CREATE INDEX ASYNC IF NOT EXISTS idx_fast_path_finished_run_namespace
ON fast_path_finished_run (namespace_id, run_key);
