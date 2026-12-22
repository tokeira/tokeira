-- Batch operations: one row per job. `request_data` holds what never changes, split
-- into parts when it is large; `record_data` holds the progress, so that a page commit
-- or a lease renewal never rewrites the request.
--
-- `namespace_id` leads the key so that listing a namespace reads one key range. The row
-- is control-plane data that one node at a time writes, so the shared prefix is no hot
-- key.
CREATE TABLE IF NOT EXISTS tokeira_batch_operation (
    namespace_id UUID NOT NULL,
    job_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    state TEXT NOT NULL,
    lease_owner TEXT,
    lease_epoch BIGINT NOT NULL,
    lease_expires_at TIMESTAMPTZ,
    request_data BYTEA NOT NULL,
    request_parts INTEGER,
    record_data BYTEA NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (namespace_id, job_id)
);
