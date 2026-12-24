-- Batch operations: one row per job. `request_data` holds what never changes, split
-- into parts when it is large; `record_data` holds the progress, so that a page commit
-- or a lease renewal never rewrites the request.
--
-- `namespace_id` leads the key so that listing a namespace reads one key range. The row
-- is control-plane data that one node at a time writes, so the shared prefix is no hot
-- key. `job_key` is the SHA-256 of the job ID in hexadecimal. The ID itself may have 1,000
-- bytes, and DSQL refuses a key as long as that. `job_id` has it whole, and whoever finds a
-- row by its key compares the ID, so that no job is ever taken for another.
--
-- `incarnation` is the ID drawn when the job was created, by which its parts are found. The
-- record has it too, but a job whose record can't be read must go with its namespace.
--
-- `lease_expires_at` says when any node may take a running job. One that its node has
-- released has the time of the release and no `lease_owner`. A finished job has neither.
CREATE TABLE IF NOT EXISTS tokeira_batch_operation (
    namespace_id UUID NOT NULL,
    job_key TEXT NOT NULL,
    job_id TEXT NOT NULL,
    incarnation UUID NOT NULL,
    version BIGINT NOT NULL,
    state TEXT NOT NULL,
    lease_owner TEXT,
    lease_epoch BIGINT NOT NULL,
    lease_expires_at TIMESTAMPTZ,
    request_data BYTEA NOT NULL,
    request_parts INTEGER,
    record_data BYTEA NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (namespace_id, job_key)
);
