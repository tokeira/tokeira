-- The history of a stored run that is too large for one row, in order. History only grows, so
-- a full part never changes. A new copy of the run writes its last part again and what came
-- after it, and leaves the others.
--
-- `version` is that of the copy that wrote the part. It is in the key because the older part
-- has to stay until the new copy is complete, which can take several transactions. The run's
-- row names the parts that count, and the others are deleted after it is written.
CREATE TABLE IF NOT EXISTS fast_path_run_part (
    run_key UUID NOT NULL,
    part SMALLINT NOT NULL,
    version BIGINT NOT NULL,
    body BYTEA NOT NULL,
    PRIMARY KEY (run_key, part, version)
);
