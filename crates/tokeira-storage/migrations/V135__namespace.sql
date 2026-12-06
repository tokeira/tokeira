CREATE TABLE IF NOT EXISTS namespace (
    namespace_id UUID NOT NULL PRIMARY KEY,
    name TEXT NOT NULL,
    revision BIGINT NOT NULL,
    record_data BYTEA NOT NULL
);
