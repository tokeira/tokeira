//! Payloads and the other shared values, from `tokeira-types` at the tag.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_types::{TaskQueueName, WorkerIdentity};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Payload {
    pub data: Vec<u8>,
    pub metadata: BTreeMap<String, String>,
    #[serde(default)]
    pub external_payloads: Vec<ExternalPayloadDetail>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalPayloadDetail {
    pub size_bytes: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Payloads(pub Vec<Payload>);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Headers(pub BTreeMap<String, Payload>);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Memo(pub BTreeMap<String, Payload>);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StickyAffinity {
    pub worker_identity: WorkerIdentity,
    #[serde(default)]
    pub sticky_queue: TaskQueueName,
    #[serde(default)]
    pub schedule_to_start_timeout: Duration,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SearchAttrValue {
    Keyword(String),
    KeywordList(Vec<String>),
    Int(i64),
    Double(f64),
    Bool(bool),
    Datetime(OffsetDateTime),
    Text(String),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchAttributes(pub BTreeMap<String, SearchAttrValue>);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ExecutionStatus {
    Running,
    Paused,
    Completed,
    Failed,
    Cancelled,
    Terminated,
    ContinuedAsNew,
    TimedOut,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EventPrincipal {
    pub principal_type: String,
    pub name: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VisibilityLifecycleState {
    Open,
    Closed,
    Deleted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum WorkerComputeTaskType {
    Workflow,
    Activity,
    Nexus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerComputeGroupEligibility {
    Eligible,
    UnsupportedProvider,
    UnsupportedScaler,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerComputeHealth {
    Active,
    Disabled,
    UnsupportedProvider,
    UnsupportedScaler,
    InvalidConfiguration,
    ProviderRequestTooLarge,
    MisconfiguredEndpoint,
    CapacityLimited,
    DeliveryRetrying,
    DeliveryTerminalFailure,
    Inactive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerComputeFailureCategory {
    NamespaceUnresolved,
    EndpointNotFound,
    Transport,
    RetryableHandler,
    NonRetryableHandler,
    OperationUnsuccessful,
    AsyncResponse,
    RequestTooLarge,
    InvalidResponsePayload,
    ResponseIdMismatch,
    Storage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerComputeControllerLifecycle {
    Active,
    CapacityLimited,
    Inactive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerComputeProviderActionStatus {
    Pending,
    Claimed,
    Delivered,
    TerminalFailed,
    Superseded,
}

impl ExecutionStatus {
    pub fn is_open(self) -> bool {
        matches!(self, Self::Running | Self::Paused)
    }
}
