CREATE TABLE IF NOT EXISTS tokeira_batch_operation_part (
    namespace_id UUID NOT NULL,
    job_id TEXT NOT NULL,
    value_kind SMALLINT NOT NULL,
    part_no INTEGER NOT NULL,
    data BYTEA NOT NULL,
    PRIMARY KEY (namespace_id, job_id, value_kind, part_no)
);
