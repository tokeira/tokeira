-- Schedules: one row each, and a small marker for ten minutes after a deletion.
--
-- `schedule_key` names one life of the schedule, so a writer from before a deletion never
-- matches the schedule created after it. The three documents are apart because different
-- writers change them: `record_data` is the leaseholder's alone, `inbox_data` takes the
-- requests, and `list_data` is all that a list or a count reads. A value too large for a
-- row is in `tokeira_schedule_value`.
--
-- `wake_at` says when any node may take the schedule; null means never. A lease moves it to
-- its own end, so a held schedule isn't due, and that of a node that dies comes due by
-- itself. A request can't bring it forward then. It sets `asked_at` for the node that holds
-- the lease, and `asked_node` to a hash of that node's name.
CREATE TABLE IF NOT EXISTS tokeira_schedule (
    namespace_id UUID NOT NULL,
    schedule_id TEXT NOT NULL,
    schedule_key UUID NOT NULL,
    version BIGINT NOT NULL,
    conflict_token BIGINT NOT NULL,
    wake_bucket SMALLINT NOT NULL,
    wake_at TIMESTAMPTZ,
    lease_owner TEXT,
    lease_expires_at TIMESTAMPTZ,
    lease_epoch BIGINT NOT NULL,
    asked_node SMALLINT,
    asked_at TIMESTAMPTZ,
    record_data BYTEA NOT NULL,
    inbox_data BYTEA NOT NULL,
    list_data BYTEA NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (namespace_id, schedule_id)
);
