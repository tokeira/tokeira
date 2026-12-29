-- The logs of the fast path, one row for each. `owner` is the server that may write to the
-- log. An append checks it in the statement that writes, so a server that was replaced can
-- begin none.
--
-- `logs` says how many logs the store has, and `format` is the newest version that any of
-- its records or rows has. A release that doesn't know one of them leaves the store alone.
--
-- The tail begins at `first_segment`. What is below it is deleted. `running` and
-- `running_bytes` count the running workflows as of the segment before it, so a server can
-- say how many there are once it has read the tail, without listing them.
CREATE TABLE IF NOT EXISTS fast_path_log (
    log SMALLINT NOT NULL PRIMARY KEY,
    logs SMALLINT NOT NULL,
    format SMALLINT NOT NULL,
    owner UUID NOT NULL,
    first_segment BIGINT NOT NULL,
    running BIGINT NOT NULL,
    running_bytes BIGINT NOT NULL
);
