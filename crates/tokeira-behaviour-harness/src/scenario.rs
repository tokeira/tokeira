//! Versioned scenario data, with explicit deadlines and logical references.
//! Validation here establishes input well-formedness, never target behaviour.
use crate::{
    error::{FailureClass, HarnessError},
    program::Program,
    rpc::RpcRequest,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Supported record version. Deserialization rejects every unknown version.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct Version;
impl TryFrom<u32> for Version {
    type Error = String;
    fn try_from(value: u32) -> Result<Self, Self::Error> {
        if value == 1 {
            Ok(Self)
        } else {
            Err(format!("unsupported format version {value}"))
        }
    }
}
impl From<Version> for u32 {
    fn from(_: Version) -> Self {
        1
    }
}

/// A complete explicit case; executing it does not itself establish conformance.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    /// Text format version.
    pub version: Version,
    /// Stable case identity used by replay and diagnostics.
    pub key: String,
    /// Behavioural area, without implying evidence coverage.
    pub area: String,
    /// Per-fixture service setup and identity bindings.
    pub setup: Setup,
    /// Worker programs retained as data for an interpreter.
    pub programs: BTreeMap<String, Program>,
    /// Ordered actions; overlaps explicitly delimit concurrency.
    pub steps: Vec<Step>,
    /// Declared feature combinations whose later checks must account for them.
    pub feature_pairs: Vec<(String, String)>,
    /// Named progress predicates, not assertions implemented by this codec.
    pub sometimes: Vec<String>,
    /// Independent rule keys, never inferred from observed responses.
    pub rule_keys: Vec<String>,
    /// Explicit finite resource bounds for the case.
    pub drain: DrainPolicy,
}

/// Named per-stack feature selection. Unsupported modes fail as input.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeatureMode {
    /// Completion-owned eager activities.
    pub eager_activities: bool,
    /// Standalone activity bridge and timer sweeping.
    pub standalone_activities: bool,
    /// Named modes whose wiring must be explicitly provided before use.
    pub additional: Vec<String>,
}

/// Client-visible resources created through the services before the first step.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Setup {
    /// Namespace registration requests; the built-in default may be omitted.
    pub namespaces: Vec<RpcRequest>,
    /// Operator AddSearchAttributes requests.
    pub search_attributes: Vec<RpcRequest>,
    /// Queue registrations, established by service-level configuration requests.
    pub queues: Vec<Queue>,
    /// Explicit per-stack configuration gates.
    pub mode: FeatureMode,
    /// Default finite workflow execution timeout, in nanoseconds.
    pub execution_timeout_ns: u64,
    /// Stable logical name to client-supplied identity; independent of allocator draws.
    pub identities: BTreeMap<String, String>,
}

/// A queue is materialized through UpdateTaskQueueConfig, not a store write.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Queue {
    /// Existing namespace name.
    pub namespace: String,
    /// Task queue name shared by polls and commands.
    pub name: String,
    /// Workflow, activity or Nexus queue kind.
    pub kind: TaskKind,
}

/// Finite drain bounds; policy checking and lineage closure are separate concerns.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrainPolicy {
    /// Maximum explicit steps, counting overlap children and quiescence iterations.
    pub max_steps: u32,
    /// Maximum virtual elapsed time in nanoseconds.
    pub horizon_ns: u64,
    /// Fair pass selection retained for a drain controller.
    pub passes: Vec<PassKind>,
}

/// Wire metadata preserves duplicate keys, order and arbitrary binary values.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metadata {
    /// Entries in wire order. Keys ending in -bin carry decoded binary bytes.
    pub entries: Vec<(String, Vec<u8>)>,
}

/// A typed task kind prevents a workflow response from consuming an activity token.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskKind {
    /// Workflow tasks, including query-only tasks.
    Workflow,
    /// Activity attempts.
    Activity,
    /// Nexus handler tasks.
    Nexus,
}

/// Explicitly drivable production pass kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum PassKind {
    /// Workflow timers.
    Timers,
    /// Execution and run timeouts.
    WorkflowTimeouts,
    /// Workflow-task timeouts.
    WorkflowTaskTimeouts,
    /// Activity timeouts and retry eligibility.
    ActivityTimeouts,
    /// Workflow/activity durable discovery.
    Discovery,
    /// Durable outbound delivery.
    Outbound,
    /// Sticky queue recovery.
    Sticky,
    /// Read projection.
    Projection,
    /// Task queue policy refresh.
    PolicyRefresh,
    /// CHASM outbox reconstruction.
    ChasmRebuild,
    /// CHASM visibility repair.
    ChasmRepair,
    /// Deadline-aware CHASM timer sweep.
    ChasmSweep,
}

/// Typed values addressable from an earlier completed call or held task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResultField {
    /// A workflow's run identity.
    RunId,
    /// A live worker task's token.
    TaskToken,
}

/// Resolve only named, validated outputs; arbitrary expression evaluation is absent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum ReferenceSource {
    /// Completed results persist; task tokens additionally require a live held task.
    Result {
        /// Earlier call/task handle.
        handle: String,
        /// Typed output selector.
        field: ResultField,
    },
    /// A client identity supplied in setup; no allocator draw occurs.
    Identity {
        /// Setup identity name.
        name: String,
    },
}

/// Bind one logical value to an existing upstream JSON field path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reference {
    /// Field path within the request message, using protobuf JSON names.
    pub target: Vec<String>,
    /// Typed source validated before dispatch.
    pub source: ReferenceSource,
}

/// Finite client call, optionally left pending while later steps run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    /// Fresh handle; a consumed or expired name cannot be reused.
    pub handle: String,
    /// Exact upstream request variant, including explicit negative cases.
    pub request: RpcRequest,
    /// Headers reaching the direct service method.
    pub metadata: Metadata,
    /// Send the remaining call deadline as grpc-timeout unless metadata supplies it.
    /// Set false with no grpc-timeout entry to exercise a missing server deadline;
    /// the fixture still enforces deadline_ns. Defaults to true in text records.
    #[serde(default = "send_deadline_by_default")]
    pub send_deadline: bool,
    /// Logical bindings applied before dispatch.
    pub references: Vec<Reference>,
    /// Call lifetime relative to invocation, in nanoseconds.
    pub deadline_ns: u64,
    /// Return after launch when true; completion remains separately observable.
    pub pending: bool,
}

fn send_deadline_by_default() -> bool {
    true
}

/// How an activity heartbeat's cancellation response affects the held task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum HeartbeatCancellation {
    /// Keep the task live for an explicit response.
    Retain,
    /// Stop holding the task if cancellation is requested.
    Abandon,
}

/// A single externally controlled action; worker response data is explicit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum Step {
    /// Client invocation, with a finite pending lifetime.
    Call {
        /// Invocation record.
        call: Call,
    },
    /// A finite poll whose result becomes a held task, independent of responding.
    Poll {
        /// Fresh held-task name.
        task: String,
        /// Setup identity name.
        worker: String,
        /// Requested task class.
        task_kind: TaskKind,
        /// Existing namespace.
        namespace: String,
        /// Declared queue name.
        queue: String,
        /// Poll and held-task lifetime in nanoseconds.
        deadline_ns: u64,
    },
    /// Consume a live task with a correctly typed explicit upstream response.
    Respond {
        /// Held task name.
        task: String,
        /// Fresh response observation handle.
        handle: String,
        /// Upstream worker response; token is bound from the task.
        response: RpcRequest,
    },
    /// Observe cancellation without consuming an activity task unless requested.
    Heartbeat {
        /// Live activity task.
        task: String,
        /// Fresh response observation handle.
        handle: String,
        /// Explicit RecordActivityTaskHeartbeat request.
        request: RpcRequest,
        /// Worker-side cancellation choice.
        cancellation: HeartbeatCancellation,
    },
    /// The sole permitted virtual clock movement.
    Advance {
        /// Duration or next held obligation deadline.
        by: Advance,
    },
    /// Complete one real pass and join already admitted children.
    Pass {
        /// Retained pass selection.
        pass: PassKind,
    },
    /// Children start behind one barrier; completions are recorded separately.
    Overlap {
        /// At least two finite calls, responses or distinct passes.
        actions: Vec<Step>,
    },
    /// Repeated fair passes and explicit advances, bounded independently of success.
    Quiesce {
        /// Mechanically observable stopping condition.
        condition: Condition,
        /// Passes performed in declared order each iteration.
        passes: Vec<PassKind>,
        /// Maximum iterations.
        max_iterations: u32,
        /// Explicit advance per iteration, in nanoseconds.
        advance_ns: u64,
        /// Maximum time spent quiescing, in nanoseconds.
        horizon_ns: u64,
    },
}

/// Time movement never derives from host time or executor idleness.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum Advance {
    /// Move by an explicit nonnegative duration.
    Duration {
        /// Elapsed nanoseconds.
        nanos: u64,
    },
    /// Move to the earliest live call/task deadline.
    NextDeadline {},
}

/// Observable conditions; these are harness controls, not expected server results.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum Condition {
    /// A named pending invocation returned or reached its deadline.
    Completed {
        /// Call or poll handle.
        handle: String,
    },
    /// All launched service invocations have settled.
    CallsSettled {},
    /// A complete paginated history contains at least this many matching events.
    History {
        /// Namespace used for the history request.
        namespace: String,
        /// Workflow identity.
        workflow_id: String,
        /// Explicit run identity; empty means current run.
        run_id: String,
        /// Upstream numeric EventType.
        event_type: i32,
        /// Minimum observed count.
        count: usize,
    },
}

impl Scenario {
    /// Encode strict, readable JSON with protobuf JSON request messages.
    pub fn to_text(&self) -> Result<String, HarnessError> {
        serde_json::to_string_pretty(self).map_err(input)
    }
    /// Decode without silently accepting newer fields or versions.
    pub fn from_text(text: &str) -> Result<Self, HarnessError> {
        let value: Self = serde_json::from_str(text).map_err(input)?;
        value.validate()?;
        Ok(value)
    }
    /// Validate finite case bounds before constructing any fixture.
    pub fn validate(&self) -> Result<(), HarnessError> {
        if self.key.is_empty()
            || self.area.is_empty()
            || self.drain.max_steps == 0
            || self.drain.horizon_ns == 0
            || self.setup.execution_timeout_ns == 0
            || self.setup.execution_timeout_ns > i64::MAX as u64
        {
            return Err(HarnessError::new(
                FailureClass::Input,
                "scenario requires identity and finite positive bounds",
            ));
        }
        Ok(())
    }
}
fn input(error: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(FailureClass::Input, error.to_string())
}
