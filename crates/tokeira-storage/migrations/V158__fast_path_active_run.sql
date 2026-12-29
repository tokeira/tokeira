-- Stored copies of the fast path's runs that still have something to do: they run, or they
-- have finished and owe something to a parent, a child or a callback. Finished runs that owe
-- nothing have a table of their own. A server that starts can then find these without reading
-- past every finished run, and a deletion pass can find the finished ones without these.
--
-- `due_at` is when the run needs something next: the epoch if it owes something, the time
-- its oldest waiting task was added, or its earliest timer. A run that waits for nothing of
-- this kind has the year 9999.
--
-- `parts` is the number of parts of a copy that is too large for this row. They are in
-- fast_path_run_part.
CREATE TABLE IF NOT EXISTS fast_path_active_run (
    run_key UUID NOT NULL PRIMARY KEY,
    log SMALLINT NOT NULL,
    namespace_id UUID NOT NULL,
    due_at TIMESTAMPTZ NOT NULL,
    version BIGINT NOT NULL,
    parts SMALLINT NOT NULL,
    body BYTEA NOT NULL
);
