-- Nexus endpoints, one row for each in the whole cluster. The columns of the target that
-- the endpoint doesn't have are null: it has a URL, or a namespace with a task queue.
--
-- The constraint keeps the names unique. When two nodes create one name at the same time,
-- DSQL refuses the commit that comes second. It is part of the table because an index that
-- is built afterwards would let two rows with one name in until it is ready.
--
-- Each node looks up the endpoints that are in use by name, again and again. Such a look
-- finds the ID in the index alone and then reads one row by it. If it asked the index for
-- more, DSQL would need a second read for the entry. Its planner takes a table for a small
-- one long after many rows have come, and then prefers to read the whole table.
CREATE TABLE IF NOT EXISTS nexus_endpoint (
    endpoint_id UUID NOT NULL PRIMARY KEY,
    name TEXT NOT NULL,
    version BIGINT NOT NULL,
    description BYTEA NOT NULL,
    target_url TEXT,
    target_namespace_id UUID,
    target_namespace_name TEXT,
    target_task_queue TEXT,
    created_time_unix_nanos BIGINT NOT NULL,
    last_modified_time_unix_nanos BIGINT NOT NULL,
    CONSTRAINT nexus_endpoint_name_key UNIQUE (name) INCLUDE (endpoint_id)
);
