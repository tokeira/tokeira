-- The last run of each workflow ID on the fast path, by which a start decides whether the ID
-- may be used again. Finding the newest run by an index would read a page of the ID's runs,
-- however few are asked for. This is one row and one read.
--
-- `id_hash` is made from the namespace, the kind of execution and the workflow ID. The body
-- repeats the workflow ID in full, so two IDs with one hash are noticed.
CREATE TABLE IF NOT EXISTS fast_path_last_run (
    id_hash UUID NOT NULL PRIMARY KEY,
    run_key UUID NOT NULL,
    body BYTEA NOT NULL
);
