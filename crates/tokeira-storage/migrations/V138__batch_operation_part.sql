-- The parts of a batch operation's large values. The key names one life of the job by the
-- ID drawn when it was created, because a job ID can take nearly all of the 1 KiB that a
-- key may have.
CREATE TABLE IF NOT EXISTS tokeira_batch_operation_part (
    incarnation UUID NOT NULL,
    value_kind SMALLINT NOT NULL,
    part_no INTEGER NOT NULL,
    data BYTEA NOT NULL,
    PRIMARY KEY (incarnation, value_kind, part_no)
);
