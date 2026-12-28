CREATE TABLE IF NOT EXISTS visibility_unresolved (
    namespace_id UUID NOT NULL,
    run_key UUID NOT NULL,
    archetype_id BIGINT NOT NULL,
    workflow_id TEXT NOT NULL,
    run_id UUID NOT NULL,
    authority_epoch BIGINT NOT NULL,
    source_transition_seq BIGINT NOT NULL,
    reason TEXT NOT NULL,
    PRIMARY KEY (namespace_id, run_key)
);
-- The runs whose Text values the background visibility pass couldn't restore, each
-- with the published version it looked at and the reason. A later publication of the
-- run removes its row in the publication's own transaction.
