-- The finished runs of each log by the end of their retention. A deletion pass reads only
-- those whose time has come, and the time of the first one says when the next pass is due.
--
-- A look reads the keys here alone, and then the rows by their run keys, all at once.
CREATE INDEX ASYNC IF NOT EXISTS idx_fast_path_finished_run_delete
ON fast_path_finished_run (log, delete_at, run_key);
