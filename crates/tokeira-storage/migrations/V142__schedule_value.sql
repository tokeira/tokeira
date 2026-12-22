-- The large values of schedules, whole and in parts. A row names each of its values by ID,
-- and the transaction that writes the row adds and removes them. A firing then rewrites a
-- few kilobytes, however large the workflow's input is.
CREATE TABLE IF NOT EXISTS tokeira_schedule_value (
    schedule_key UUID NOT NULL,
    value_id UUID NOT NULL,
    part_no INTEGER NOT NULL,
    data BYTEA NOT NULL,
    PRIMARY KEY (schedule_key, value_id, part_no)
);
