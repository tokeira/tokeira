//! Every text and setting of a release that the kit relies on, in one place.
//!
//! The kit drives programs from outside, so what they print and what they read
//! is its only contract with them. When a release changes one of these, this is
//! the one file to change.

/// The message of a start that the start limit of 1.32 refuses. The status is
/// `RESOURCE_EXHAUSTED`, which other limits use too, so only the text tells
/// this refusal from theirs.
pub(crate) const START_LIMIT: &str = "The server is at capacity; retry the start after a backoff.";

/// How a node answers a call for a shard that another node owns. Neither
/// release forwards a call (`crates/tokeira-edge/src/routing.rs @ v0.9.1`), so
/// a client reaches the owner only by trying the next node.
pub(crate) fn owned_elsewhere(target: &str) -> String {
    format!("{ELSEWHERE}`{target}` but forwarding is not wired yet")
}
/// How that answer begins, whichever node it names.
pub(crate) const ELSEWHERE: &str = "request routed to remote target ";

/// The configuration with which a process of 1.32 waits for the one that is
/// running to stop, and then takes over. 0.9.1 refuses the field.
pub(crate) const SUCCESSOR: &str = "[runtime]\nsuccessor = true\n";

/// The start limit's mode, which only releases after 0.9.1 read.
pub(crate) fn start_admission(mode: &str) -> String {
    format!("[emergency]\nstart_admission = {mode:?}\n")
}

/// The gauges of a node's connections to the database, each with the name in
/// this release and the one in 0.9.1. A program that has the first is read by
/// it alone: this release still shows both.
pub(crate) const CONNECTIONS_HELD: [&str; 2] = [
    "tokeira_dsql_node_connections_held",
    "tokeira_dsql_reservoir_live_connections",
];
pub(crate) const CONNECTIONS_IN_USE: [&str; 2] = [
    "tokeira_dsql_node_connections_in_use",
    "tokeira_dsql_pool_class_in_use",
];
/// What the table that all nodes count their connections in says, as a node
/// read it last. 0.9.1 shows nothing like it.
pub(crate) const CONNECTIONS_OF_FLEET: [&str; 1] = ["tokeira_dsql_fleet_connections_held"];

/// The counter of transactions that a program tried again, in both releases.
pub(crate) const RETRIED: &str = "tokeira_storage_dsql_retry_total";

/// How many nodes a controller knows. 0.9.1's never forgets one, so there it
/// is the number of node processes that ever registered
/// (`crates/tokeira-controller/src/membership.rs @ v0.9.1`).
pub(crate) const MEMBERS: &str = "tokeira_controller_membership_nodes_total";

/// How far an upgrade is, in gauges of every controller and node after 0.9.1:
/// the store's shards, those of them that have moved, and 1 at the end. Each
/// program shows the whole store, so they are never added up.
pub(crate) const UPGRADE: [&str; 3] = [
    "tokeira_store_upgrade_shard_count",
    "tokeira_store_upgrade_moved_shard_count",
    "tokeira_store_upgrade_is_finished",
];
/// Where the lines come from in which a program after 0.9.1 says how an upgrade
/// goes: a controller, a node, a process running alone, one that waits for it
/// and what refuses the calls to that one meanwhile, the write that closes the
/// way back, and the pass that completes the visibility rows after the end. A
/// line is found by its origin and not by its words, so that none is missed when
/// they change.
pub(crate) const UPGRADE_LOGS: [&str; 8] = [
    "tokeira_controller::service::progress",
    "tokeira_engine::upgrade_readiness",
    "tokeira_engine::alone",
    "tokeira_engine::successor",
    "tokeira_engine::stand_in",
    "tokeira_storage::dsql::migration::online",
    "tokeira_projection::dsql_store::visibility_pass_supervisor",
    "tokeira_projection::dsql_store::visibility_pass",
];
/// What stands before the seconds since an older node was last heard, in the
/// readiness of a new node that waits for the end of the upgrade.
pub(crate) const HEARD: &str = "last heard ";
/// How the warning begins with which a program makes the write that closes the
/// way back to 0.9.1.
pub(crate) const RECORDING: &str = "About to record this release's DSQL migrations.";
/// What such a line puts before an error. The error can name the database, so
/// the tables end there.
pub(crate) const UPGRADE_ERRORS: [&str; 3] = ["failed to take it", "can't be recorded", " error="];

/// The fields of the line in which a process running alone says how long each
/// part of its silence was, in milliseconds. 0.9.1 writes no such line. The
/// first and the third come from a successor: what it did while the process
/// before it still served, and how late it noticed that one's end.
pub(crate) const PARTS: [&str; 8] = [
    "prepare_ms",
    "claim_wait_ms",
    "noticed_ms",
    "quiescence_ms",
    "build_ms",
    "record_ms",
    "first_shard_ms",
    "last_shard_ms",
];

/// The log filter for every program. At info the AWS SDK writes the access
/// key's id (`aws_config::profile::credentials`), so its crates are named one
/// by one: a filter has no wildcard inside a crate's name.
pub(crate) const LOG_FILTER: &str = "info,aws_config=warn,aws_credential_types=warn,\
    aws_runtime=warn,aws_sigv4=warn,aws_smithy_async=warn,aws_smithy_http=warn,\
    aws_smithy_http_client=warn,aws_smithy_runtime=warn,aws_smithy_runtime_api=warn,\
    aws_smithy_types=warn,aws_types=warn,aws_sdk_dynamodb=warn,aws_sdk_dsql=warn,\
    aws_sdk_sso=warn,aws_sdk_ssooidc=warn,aws_sdk_sts=warn";
