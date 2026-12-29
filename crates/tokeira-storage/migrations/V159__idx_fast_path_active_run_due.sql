-- The active runs of each log in the order they need something. A server loads them in this
-- order after a start, so an overdue timer comes before one that is due in a year.
--
-- A look reads the keys here alone, and then the rows by their run keys, all at once. If it
-- asked the index for more, DSQL would fetch each row by itself.
CREATE INDEX ASYNC IF NOT EXISTS idx_fast_path_active_run_due
ON fast_path_active_run (log, due_at, run_key);
