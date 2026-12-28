//! The standalone activity messages of `crates/tokeira-chasm-activity/src/state.rs`
//! at v0.9.1, as frozen in that crate's private `previous_release` tests.
//! Storage's older ActivityState is for workflow activities, not this CHASM root.

use std::collections::BTreeMap;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, ::prost::Enumeration)]
#[repr(i32)]
pub(crate) enum ActivityStatus {
    Unspecified = 0,
    Scheduled = 1,
    Started = 2,
    CancelRequested = 3,
    Completed = 4,
    Failed = 5,
    Canceled = 6,
    Terminated = 7,
    TimedOut = 8,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub(crate) struct ActivityCallback {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(int64, tag = "2")]
    pub registration_time_nanos: i64,
    #[prost(enumeration = "::tokeira_proto::enums::CallbackState", tag = "3")]
    pub state: i32,
    #[prost(int32, tag = "4")]
    pub attempt: i32,
    #[prost(int64, tag = "5")]
    pub last_attempt_complete_time_nanos: i64,
    #[prost(bytes = "vec", tag = "6")]
    pub last_attempt_failure: Vec<u8>,
    #[prost(int64, tag = "7")]
    pub next_attempt_time_nanos: i64,
    #[prost(bytes = "vec", repeated, tag = "8")]
    pub links: Vec<Vec<u8>>,
    #[prost(oneof = "activity_callback::Target", tags = "10, 11")]
    pub target: Option<activity_callback::Target>,
}

pub(crate) mod activity_callback {
    #[derive(Clone, PartialEq, Eq, ::prost::Oneof)]
    pub(crate) enum Target {
        #[prost(message, tag = "10")]
        Nexus(super::NexusTarget),
        #[prost(message, tag = "11")]
        Internal(super::InternalTarget),
    }
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub(crate) struct NexusTarget {
    #[prost(string, tag = "1")]
    pub url: String,
    #[prost(btree_map = "string, string", tag = "2")]
    pub header: BTreeMap<String, String>,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub(crate) struct InternalTarget {
    #[prost(bytes = "vec", tag = "1")]
    pub component_ref: Vec<u8>,
    #[prost(uint32, tag = "2")]
    pub task_type_id: u32,
    #[prost(bytes = "vec", tag = "3")]
    pub task_id: Vec<u8>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub(crate) struct ActivityState {
    #[prost(enumeration = "ActivityStatus", tag = "1")]
    pub status: i32,
    #[prost(int32, tag = "2")]
    pub attempt: i32,
    #[prost(int64, tag = "3")]
    pub stamp: i64,
    #[prost(string, tag = "4")]
    pub task_queue: String,
    #[prost(string, tag = "5")]
    pub activity_id: String,
    #[prost(string, tag = "6")]
    pub activity_type: String,
    #[prost(int64, tag = "7")]
    pub schedule_to_start_nanos: i64,
    #[prost(int64, tag = "8")]
    pub schedule_to_close_nanos: i64,
    #[prost(int64, tag = "9")]
    pub start_to_close_nanos: i64,
    #[prost(int64, tag = "10")]
    pub heartbeat_nanos: i64,
    #[prost(bytes = "vec", tag = "11")]
    pub input: Vec<u8>,
    #[prost(bytes = "vec", tag = "12")]
    pub result: Vec<u8>,
    #[prost(string, tag = "13")]
    pub failure: String,
    #[prost(int32, tag = "14")]
    pub maximum_attempts: i32,
    #[prost(int64, tag = "15")]
    pub scheduled_time_nanos: i64,
    #[prost(int64, tag = "16")]
    pub started_time_nanos: i64,
    #[prost(int64, tag = "17")]
    pub close_time_nanos: i64,
    #[prost(string, tag = "18")]
    pub last_worker_identity: String,
    #[prost(bytes = "vec", tag = "19")]
    pub header: Vec<u8>,
    #[prost(bytes = "vec", tag = "20")]
    pub retry_policy: Vec<u8>,
    #[prost(bytes = "vec", tag = "21")]
    pub priority: Vec<u8>,
    #[prost(bytes = "vec", tag = "22")]
    pub search_attributes: Vec<u8>,
    #[prost(bytes = "vec", tag = "23")]
    pub user_metadata: Vec<u8>,
    #[prost(bytes = "vec", tag = "24")]
    pub failure_payload: Vec<u8>,
    #[prost(bytes = "vec", tag = "25")]
    pub last_heartbeat_details: Vec<u8>,
    #[prost(string, tag = "26")]
    pub cancel_request_id: String,
    #[prost(string, tag = "27")]
    pub cancel_reason: String,
    #[prost(string, tag = "28")]
    pub terminate_request_id: String,
    #[prost(int64, tag = "29")]
    pub retry_initial_interval_nanos: i64,
    #[prost(double, tag = "30")]
    pub retry_backoff_coefficient: f64,
    #[prost(int64, tag = "31")]
    pub retry_maximum_interval_nanos: i64,
    #[prost(int64, tag = "32")]
    pub last_heartbeat_time_nanos: i64,
    #[prost(int64, tag = "33")]
    pub attempt_scheduled_time_nanos: i64,
    #[prost(string, tag = "34")]
    pub cancel_identity: String,
    #[prost(bytes = "vec", tag = "35")]
    pub canceled_details: Vec<u8>,
    #[prost(string, tag = "36")]
    pub terminate_identity: String,
    #[prost(int64, tag = "37")]
    pub last_attempt_complete_time_nanos: i64,
    #[prost(int64, tag = "38")]
    pub current_retry_interval_nanos: i64,
    #[prost(message, optional, tag = "39")]
    pub version_target: Option<DeploymentVersionTarget>,
    #[prost(message, repeated, tag = "40")]
    pub callbacks: Vec<ActivityCallback>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub(crate) struct DeploymentVersionTarget {
    #[prost(string, tag = "1")]
    pub deployment_name: String,
    #[prost(string, tag = "2")]
    pub build_id: String,
}
