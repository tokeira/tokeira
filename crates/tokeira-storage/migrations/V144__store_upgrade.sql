CREATE TABLE IF NOT EXISTS store_upgrade (
    data_version integer PRIMARY KEY,
    finished_at timestamptz
);
