CREATE TABLE IF NOT EXISTS node_sighting (
    node_id uuid PRIMARY KEY,
    data_version integer,
    stream bigint,
    stream_open boolean,
    endpoint text,
    places_free integer,
    offers text,
    last_take text,
    heard_since timestamptz,
    heard_at timestamptz
);
