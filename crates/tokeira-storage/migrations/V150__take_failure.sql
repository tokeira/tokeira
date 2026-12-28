CREATE TABLE IF NOT EXISTS take_failure (
    shard_id integer,
    node_id uuid,
    failed_at timestamptz,
    error text,
    PRIMARY KEY (shard_id, node_id)
);
