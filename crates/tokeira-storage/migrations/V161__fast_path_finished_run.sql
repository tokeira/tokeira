-- Stored copies of the fast path's runs that have finished and owe nothing. `delete_at` is
-- when the run's retention ends. It is computed when the run closes, from the retention that
-- its namespace has at that moment.
--
-- `parts` is the number of parts of a copy that is too large for this row. They are in
-- fast_path_run_part.
CREATE TABLE IF NOT EXISTS fast_path_finished_run (
    run_key UUID NOT NULL PRIMARY KEY,
    log SMALLINT NOT NULL,
    namespace_id UUID NOT NULL,
    delete_at TIMESTAMPTZ NOT NULL,
    version BIGINT NOT NULL,
    parts SMALLINT NOT NULL,
    body BYTEA NOT NULL
);
