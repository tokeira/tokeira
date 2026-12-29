-- The segments of the fast path's logs. Their numbers have no gaps, and none is written
-- twice. The key is the second half of the owner check: a new owner writes its claim at the
-- number that the owner before would use next, and DSQL refuses the later of two
-- transactions that write the same key.
--
-- `begins` says whether the body starts with a new frame, with the rest of the frame in the
-- segment before, or is a claim. A reader can't tell that from the bytes, which a workflow's
-- payload could imitate. A body has at most 960 KiB, because DSQL refuses a value of 1 MiB.
CREATE TABLE IF NOT EXISTS fast_path_segment (
    log SMALLINT NOT NULL,
    segment BIGINT NOT NULL,
    begins SMALLINT NOT NULL,
    body BYTEA NOT NULL,
    PRIMARY KEY (log, segment)
);
