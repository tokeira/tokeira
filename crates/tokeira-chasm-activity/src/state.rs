//! The activity state proto, status enum, and lifecycle mapping.
//!
//! Ground truth: `chasm/lib/activity/proto/v1/activity_state.proto` (states) and
//! `chasm/lib/activity/activity.go:166-178` (lifecycle mapping) `@ v1.32.0`.
//! Callback fields follow `chasm/lib/callback @ v1.32.0`; lifecycle retention
//! until their settlement is Tokeira-owned so rebuild scans can finish delivery.
//!
//! [`ActivityState`] is the single `#[chasm(data)]` payload of the activity root
//! component (see the crate MVP note). It is a tokeira-owned proto — activity state
//! is internal engine state, never on the public SDK wire — so the field numbering
//! is ours; only the *behaviour* (states, lifecycle mapping, stamp semantics)
//! tracks the targeted release.

use std::{borrow::Cow, collections::BTreeMap};

use prost::Message as _;
use serde::{Deserialize, Serialize};
use tokeira_chasm::LifecycleState;
use tokeira_proto::{enums::CallbackState, failure::Failure};

/// The eight activity execution states (`activity_state.proto @ v1.32.0`), plus the
/// `Unspecified` zero value a freshly constructed state carries before its first
/// `Scheduled` transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, ::prost::Enumeration)]
#[repr(i32)]
pub enum ActivityStatus {
    /// No status assigned yet (pre-`Scheduled`). prost uses this 0-discriminant
    /// variant as the enum's `Default`.
    Unspecified = 0,
    /// Scheduled and awaiting dispatch to a worker.
    Scheduled = 1,
    /// Picked up by a worker.
    Started = 2,
    /// A cancel has been requested but not yet acknowledged.
    CancelRequested = 3,
    /// Completed successfully (terminal).
    Completed = 4,
    /// Failed (terminal).
    Failed = 5,
    /// Canceled (terminal).
    Canceled = 6,
    /// Terminated by an operator (terminal).
    Terminated = 7,
    /// Timed out (terminal).
    TimedOut = 8,
}

impl ActivityStatus {
    /// True for the terminal states (`Completed`/`Failed`/`Canceled`/`Terminated`/
    /// `TimedOut`).
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            ActivityStatus::Completed
                | ActivityStatus::Failed
                | ActivityStatus::Canceled
                | ActivityStatus::Terminated
                | ActivityStatus::TimedOut
        )
    }
}

/// Map an activity status to the component [`LifecycleState`]
/// (`activity.go:166-178 @ v1.32.0`): `COMPLETED → Completed`;
/// `FAILED | CANCELED | TERMINATED | TIMED_OUT → Failed`; everything else
/// (`UNSPECIFIED`, `SCHEDULED`, `STARTED`, `CANCEL_REQUESTED`) `→ Running`
/// (Requirement 11.3).
pub fn lifecycle_for(status: ActivityStatus) -> LifecycleState {
    match status {
        ActivityStatus::Completed => LifecycleState::Completed,
        ActivityStatus::Failed
        | ActivityStatus::Canceled
        | ActivityStatus::Terminated
        | ActivityStatus::TimedOut => LifecycleState::Failed,
        ActivityStatus::Unspecified
        | ActivityStatus::Scheduled
        | ActivityStatus::Started
        | ActivityStatus::CancelRequested => LifecycleState::Running,
    }
}

/// Keep a terminal activity discoverable by the Running-execution rebuild scan
/// until every callback settles. Without callbacks this is exactly [`lifecycle_for`].
/// Status and close time remain the activity's public outcome, independent of delivery.
pub fn lifecycle_of(state: &ActivityState) -> LifecycleState {
    if state
        .callbacks
        .iter()
        .any(|callback| !callback.is_settled())
    {
        LifecycleState::Running
    } else {
        lifecycle_for(state.status())
    }
}

/// What a start with the same activity ID takes this activity for: what its status says,
/// however many callbacks it still has to send
/// (`chasm/lib/activity/activity.go:166-178 @ v1.32.0`).
///
/// An activity that a component of this server started counts as running until the
/// component knows the outcome. Until then every scan of the outboxes starts it again,
/// and only the current run's request ID tells that it was started already. With another
/// run in its place, the component would get a second one or be told that it has none.
/// v1.32.0 makes no such difference: it decides on the status alone.
pub fn lifecycle_for_start(state: &ActivityState) -> LifecycleState {
    let component_waits = state.callbacks.iter().any(|callback| {
        !callback.is_settled()
            && matches!(
                callback.target,
                Some(activity_callback::Target::Internal(_))
            )
    });
    if component_waits {
        LifecycleState::Running
    } else {
        lifecycle_for(state.status())
    }
}

/// Callback state flattened into the activity root (decision D4), in attach order.
/// State values 0–5 match `chasm/lib/callback/proto/v1/message.proto @ v1.32.0`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct ActivityCallback {
    /// Stable `<request_id>-<index>` identity (`activity.go:471 @ v1.32.0`).
    #[prost(string, tag = "1")]
    pub id: String,
    /// One CHASM clock reading for the attaching batch (`activity.go:455 @ v1.32.0`).
    #[prost(int64, tag = "2")]
    pub registration_time_nanos: i64,
    /// Public callback enum, sharing the upstream internal status discriminants.
    #[prost(enumeration = "::tokeira_proto::enums::CallbackState", tag = "3")]
    pub state: i32,
    /// Completed delivery attempts, also the task's generation fence.
    #[prost(int32, tag = "4")]
    pub attempt: i32,
    /// Completion time of the latest delivery attempt; zero before the first.
    #[prost(int64, tag = "5")]
    pub last_attempt_complete_time_nanos: i64,
    /// Encoded `temporal.api.failure.v1.Failure`; empty when absent.
    #[prost(bytes = "vec", tag = "6")]
    pub last_attempt_failure: Vec<u8>,
    /// Retry deadline in Unix nanoseconds; zero when no retry is scheduled.
    #[prost(int64, tag = "7")]
    pub next_attempt_time_nanos: i64,
    /// Each element is one encoded `temporal.api.common.v1.Link`.
    #[prost(bytes = "vec", repeated, tag = "8")]
    pub links: Vec<Vec<u8>>,
    /// Nexus URL or an opaque in-process return address; internal targets never cross the API.
    #[prost(oneof = "activity_callback::Target", tags = "10, 11")]
    pub target: Option<activity_callback::Target>,
}

impl ActivityCallback {
    /// Only successful or permanently failed delivery releases lifecycle retention.
    pub fn is_settled(&self) -> bool {
        matches!(
            self.state(),
            CallbackState::Succeeded | CallbackState::Failed
        )
    }
}

/// Persisted callback target variants. Their delivery is owned by runtime executors.
pub mod activity_callback {
    /// One delivery destination; missing targets indicate malformed persisted state.
    #[derive(Clone, PartialEq, Eq, ::prost::Oneof)]
    pub enum Target {
        /// HTTP Nexus completion destination.
        #[prost(message, tag = "10")]
        Nexus(super::NexusTarget),
        /// In-process CHASM outcome destination (decision D2).
        #[prost(message, tag = "11")]
        Internal(super::InternalTarget),
    }
}

/// Nexus completion address. Ordered headers keep root-proto encoding deterministic.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct NexusTarget {
    /// Completion URL validated at the edge.
    #[prost(string, tag = "1")]
    pub url: String,
    /// Headers in lexical order, independent of their insertion order.
    #[prost(btree_map = "string, string", tag = "2")]
    pub header: BTreeMap<String, String>,
}

/// Opaque return address populated only by the start executor, never a public request.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct InternalTarget {
    /// Bytes produced by `tokeira_chasm::ComponentRef::encode()`.
    #[prost(bytes = "vec", tag = "1")]
    pub component_ref: Vec<u8>,
    /// Registered task type on the addressed component.
    #[prost(uint32, tag = "2")]
    pub task_type_id: u32,
    /// Postcard-encoded `tokeira_chasm::TaskId`, decoded by the delivery executor.
    #[prost(bytes = "vec", tag = "3")]
    pub task_id: Vec<u8>,
}

/// The persisted activity state — the activity component's single data field.
///
/// Carries the status, the current attempt and its fencing `stamp` (the per-attempt
/// token transitions and timers validate against — Requirement 11.6), the
/// identifying fields and task queue, the normalized timeouts (in Unix-nanosecond
/// durations; `0` means unset), the retry bound, and the input/result/failure
/// payloads. It also carries the Start request's describe-echo fields (header,
/// retry policy, priority, search attributes, user metadata) as opaque encoded
/// bytes so `DescribeActivityExecution` can return them verbatim without the
/// component depending on the public API types. Durations are nanos rather than a
/// proto `Duration` so the type stays a plain prost message; the edge/runtime
/// convert at their boundary.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ActivityState {
    /// Current status.
    #[prost(enumeration = "ActivityStatus", tag = "1")]
    pub status: i32,
    /// Current attempt count (1-based once scheduled).
    #[prost(int32, tag = "2")]
    pub attempt: i32,
    /// The per-attempt fencing stamp; bumped on each (re)schedule (Requirement
    /// 11.6).
    #[prost(int64, tag = "3")]
    pub stamp: i64,
    /// User-defined task queue (required).
    #[prost(string, tag = "4")]
    pub task_queue: String,
    /// Application-level activity id.
    #[prost(string, tag = "5")]
    pub activity_id: String,
    /// Application-level activity type.
    #[prost(string, tag = "6")]
    pub activity_type: String,
    /// Schedule-to-start timeout in nanoseconds (`0` = unset).
    #[prost(int64, tag = "7")]
    pub schedule_to_start_nanos: i64,
    /// Schedule-to-close timeout in nanoseconds (`0` = unset).
    #[prost(int64, tag = "8")]
    pub schedule_to_close_nanos: i64,
    /// Start-to-close timeout in nanoseconds (`0` = unset).
    #[prost(int64, tag = "9")]
    pub start_to_close_nanos: i64,
    /// Heartbeat timeout in nanoseconds (`0` = unset).
    #[prost(int64, tag = "10")]
    pub heartbeat_nanos: i64,
    /// Serialized activity input payload.
    #[prost(bytes = "vec", tag = "11")]
    pub input: Vec<u8>,
    /// Serialized activity result payload (set on `Completed`).
    #[prost(bytes = "vec", tag = "12")]
    pub result: Vec<u8>,
    /// Failure message (set on `Failed`/`Terminated`/`TimedOut`).
    #[prost(string, tag = "13")]
    pub failure: String,
    /// Maximum attempts from the retry policy (`0` = unlimited).
    #[prost(int32, tag = "14")]
    pub maximum_attempts: i32,
    /// Last scheduled time in Unix nanoseconds.
    #[prost(int64, tag = "15")]
    pub scheduled_time_nanos: i64,
    /// Last started time in Unix nanoseconds (`0` = not started).
    #[prost(int64, tag = "16")]
    pub started_time_nanos: i64,
    /// Close time in Unix nanoseconds (`0` = not closed). Recorded when the activity
    /// transitions to a terminal status so the visibility snapshot's close time is
    /// recomputable from persisted node state alone — the Stage-4 repair scanner
    /// depends on every snapshot input being node-resident (Req 10.11).
    #[prost(int64, tag = "17")]
    pub close_time_nanos: i64,
    /// Identity of the worker that polled/started the current attempt (empty until a
    /// worker picks the activity up). Surfaced as
    /// `DescribeActivityExecution.info.last_worker_identity`
    /// (`activity-executions-first-class` Req 3; `activity_standalone_test.go:9746`).
    #[prost(string, tag = "18")]
    pub last_worker_identity: String,
    /// Encoded `temporal.api.common.v1.Header` from the Start request, stored opaque
    /// and surfaced verbatim on `DescribeActivityExecution.info.header` (Req 5;
    /// `activity_standalone_test.go:4100` asserts `ProtoEqual`). Empty when unset.
    #[prost(bytes = "vec", tag = "19")]
    pub header: Vec<u8>,
    /// Encoded `temporal.api.common.v1.RetryPolicy` from the Start request. Stored in
    /// full (beyond the `maximum_attempts` the retry bound uses) so describe can
    /// echo it exactly (`info.retry_policy`, Req 5). Empty when unset.
    #[prost(bytes = "vec", tag = "20")]
    pub retry_policy: Vec<u8>,
    /// Encoded `temporal.api.common.v1.Priority` from the Start request, echoed on
    /// `info.priority`. Empty when unset.
    #[prost(bytes = "vec", tag = "21")]
    pub priority: Vec<u8>,
    /// Encoded `temporal.api.common.v1.SearchAttributes` from the Start request,
    /// echoed on `info.search_attributes`. Empty when unset.
    #[prost(bytes = "vec", tag = "22")]
    pub search_attributes: Vec<u8>,
    /// Encoded `temporal.api.sdk.v1.UserMetadata` from the Start request, echoed on
    /// `info.user_metadata`. Empty when unset.
    #[prost(bytes = "vec", tag = "23")]
    pub user_metadata: Vec<u8>,
    /// The failure that closed the activity: set for every activity that closed
    /// as failed or timed out, because 0.9.1 reads nothing else. If the last
    /// attempt's failure closed it, that failure is here and tag 45 is unset.
    /// Older records also used this field for the last failed attempt, so keep
    /// it readable until the next failed attempt.
    #[prost(bytes = "vec", tag = "24")]
    pub failure_payload: Vec<u8>,
    /// Encoded `temporal.api.common.v1.Payloads` carrying the worker's last
    /// heartbeat details. Set when a worker supplies `LastHeartbeatDetails` on
    /// `RespondActivityTaskFailed` (`activity.go:629-632 @ v1.32.0` records it onto
    /// `LastHeartbeat.Details`), echoed verbatim on
    /// `DescribeActivityExecution.info.heartbeat_details`
    /// (`activity.go:338,1879-1880 @ v1.32.0`; `activity_standalone_test.go:9825`). Empty
    /// when no heartbeat details were captured.
    #[prost(bytes = "vec", tag = "25")]
    pub last_heartbeat_details: Vec<u8>,
    /// The `request_id` of the cancel request that the activity recorded
    /// (`ActivityCancelState.request_id`). It is kept when the activity closes, so
    /// the same request still succeeds then, where any other is
    /// `FailedPrecondition` (`chasm/lib/activity/activity.go:947-967 @ v1.32.0`).
    /// Empty until a cancel is requested, and after one that release 0.9.1 took
    /// without an id.
    #[prost(string, tag = "26")]
    pub cancel_request_id: String,
    /// The cancel request's reason, echoed on `info.canceled_reason`
    /// (`ActivityCancelState.reason`; `activity_standalone_test.go:2038`). Empty
    /// until a cancel is requested.
    #[prost(string, tag = "27")]
    pub cancel_reason: String,
    /// The `request_id` of the terminate request (`ActivityTerminateState.request_id`,
    /// `activity.go:701 @ v1.32.0`). A second `TerminateActivityExecution` with a
    /// different request_id is `FailedPrecondition`; the same id is an idempotent
    /// no-op. Empty until a terminate is requested.
    #[prost(string, tag = "28")]
    pub terminate_request_id: String,
    /// Retry-policy initial interval in nanoseconds (`RetryPolicy.initial_interval`).
    /// Folded out of the opaque `retry_policy` blob into a scalar so the pure retry
    /// decision can compute backoff without decoding the proto — the pure crate
    /// stays proto-free (the edge parses the policy and applies Temporal's defaults
    /// before Start, `retrypolicy.EnsureDefaults @ v1.32.0`). `0` is only seen on
    /// states predating a retry policy (none in the build phase); the edge always
    /// writes the defaulted `1s`.
    #[prost(int64, tag = "29")]
    pub retry_initial_interval_nanos: i64,
    /// Retry-policy backoff coefficient (`RetryPolicy.backoff_coefficient`). Stored
    /// as the proto's `double` so `exponential_retry_interval` reproduces
    /// `backoff.ExponentialBackoffAlgorithm @ v1.32.0` exactly. The edge writes the
    /// defaulted `2.0` when unset.
    #[prost(double, tag = "30")]
    pub retry_backoff_coefficient: f64,
    /// Retry-policy maximum interval cap in nanoseconds (`RetryPolicy.maximum_interval`).
    /// `0` means "no cap" — matching `CalculateExponentialRetryInterval @ v1.32.0`,
    /// which only caps when the maximum is non-zero. The edge writes the defaulted
    /// `100 × initial_interval` when unset.
    #[prost(int64, tag = "31")]
    pub retry_maximum_interval_nanos: i64,
    /// The time of the most recent worker heartbeat, Unix nanoseconds (`0` = none
    /// this attempt). The heartbeat-timeout deadline is
    /// `max(last_heartbeat, started) + heartbeat`, mirroring `lastHbTime :=
    /// MaxTime(lastHb.RecordedTime, attemptStartTime)` in the v1.32.0
    /// heartbeat-timeout `Validate` (`activity_tasks.go @ v1.32.0`); a fresh
    /// heartbeat pushes the deadline out.
    #[prost(int64, tag = "32")]
    pub last_heartbeat_time_nanos: i64,
    /// Dispatch time of this attempt. The first includes any start delay, while
    /// retries use the previous completion plus backoff (chasm/lib/activity/activity.go:362-380 @ v1.32.0).
    #[prost(int64, tag = "33")]
    pub attempt_scheduled_time_nanos: i64,
    /// Identity of the client that requested cancellation. The canceled outcome
    /// reports this requester (not the worker acknowledging cancellation), matching
    /// `CanceledFailureInfo.identity` (`statemachine.go @ v1.32.0`).
    #[prost(string, tag = "34")]
    pub cancel_identity: String,
    /// Encoded `Payloads` of the canceled outcome: what the worker sent with its
    /// acknowledgement, or the cancel request's reason where the request itself
    /// closed the activity (`chasm/lib/activity/activity.go:979-997 @ v1.32.0`).
    /// Release 0.9.1 left them empty in the second case.
    #[prost(bytes = "vec", tag = "35")]
    pub canceled_details: Vec<u8>,
    /// Identity of the client that terminated the activity, surfaced through the
    /// terminal outcome's `TerminatedFailureInfo`.
    #[prost(string, tag = "36")]
    pub terminate_identity: String,
    /// Completion time of the previous attempt, used with the current retry
    /// interval to project the next attempt's schedule time.
    #[prost(int64, tag = "37")]
    pub last_attempt_complete_time_nanos: i64,
    /// Backoff selected for the currently scheduled retry attempt.
    #[prost(int64, tag = "38")]
    pub current_retry_interval_nanos: i64,
    /// D1: set only by the runtime's start executor, never the public start path.
    #[prost(message, optional, tag = "39")]
    pub version_target: Option<tokeira_chasm::DeploymentVersionTarget>,
    /// Attach-ordered callbacks (`activity.go:111–113 @ v1.32.0`); the upstream
    /// `Callbacks chasm.Map` is flattened into this root per decision D4.
    #[prost(message, repeated, tag = "40")]
    pub callbacks: Vec<ActivityCallback>,
    /// Only the first dispatch is deferred. Absence preserves an immediate start.
    #[prost(int64, optional, tag = "41")]
    pub start_delay_nanos: Option<i64>,
    /// Client name on the most recent worker pickup, absent for a headerless poll.
    #[prost(string, optional, tag = "42")]
    pub sdk_name: Option<String>,
    /// Client version from the same poll as the worker identity.
    #[prost(string, optional, tag = "43")]
    pub sdk_version: Option<String>,
    /// Wire RetryState at failure. Older executions have no recorded decision.
    #[prost(int32, optional, tag = "44")]
    pub retry_state: Option<i32>,
    /// Encoded failure of the most recent failed attempt, unless it closed the
    /// activity: then it is in tag 24 and this is unset. An explicitly empty
    /// value says that no attempt had failed before a schedule timeout.
    #[prost(bytes = "vec", optional, tag = "45")]
    pub attempt_failure_payload: Option<Vec<u8>>,
    /// Includes empty heartbeats and failure checkpoints across attempts.
    #[prost(int64, tag = "46")]
    pub total_heartbeat_count: i64,
    /// One entry per contributing start, retaining duplicates within each request.
    #[prost(message, repeated, tag = "47")]
    pub request_links: Vec<RequestLinks>,
}

/// The request id is the idempotency key, even when two requests have identical links.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct RequestLinks {
    /// Start that contributed these links.
    #[prost(string, tag = "1")]
    pub request_id: String,
    /// Encoded Link messages in request order.
    #[prost(bytes = "vec", repeated, tag = "2")]
    pub links: Vec<Vec<u8>>,
}

impl ActivityState {
    /// A failure that closed the activity is in tag 24. Older records have
    /// structured bytes only there, so an in-flight retry retained just the
    /// message, which must survive the first timeout that overwrites it. A
    /// present but empty tag 45 rules out either fallback.
    pub(crate) fn attempt_failure(&self) -> Cow<'_, [u8]> {
        if let Some(bytes) = &self.attempt_failure_payload {
            return Cow::Borrowed(bytes);
        }
        if self.failure_payload.is_empty()
            && !self.status().is_terminal()
            && !self.failure.is_empty()
        {
            return Cow::Owned(
                Failure {
                    message: self.failure.clone(),
                    ..Default::default()
                }
                .encode_to_vec(),
            );
        }
        Cow::Borrowed(&self.failure_payload)
    }

    /// An explicit schedule timeout takes precedence over the failed attempt.
    /// Cancellation and termination have their own outcomes and cannot inherit
    /// an earlier retry's failure (chasm/lib/activity/activity.go:2011-2022 @ v1.32.0).
    pub fn outcome_failure(&self) -> &[u8] {
        if !matches!(
            self.status(),
            ActivityStatus::Failed | ActivityStatus::TimedOut
        ) {
            return &[];
        }
        if self.failure_payload.is_empty() {
            self.attempt_failure_payload.as_deref().unwrap_or_default()
        } else {
            &self.failure_payload
        }
    }

    /// Anchor shared by visibility and the entire schedule-to-close budget.
    /// Retries move only the per-attempt schedule (chasm/lib/activity/activity.go:1494-1505,1669-1675 @ v1.32.0).
    pub fn first_dispatch_nanos(&self) -> i64 {
        self.scheduled_time_nanos
            .saturating_add(self.start_delay_nanos.unwrap_or_default())
    }
}

// `status()` and `set_status()` accessors for the `status` enumeration field are
// generated by the `prost::Message` derive, so they are not defined by hand here.

#[cfg(test)]
mod tests {
    use super::*;
    use tokeira_chasm::DeploymentVersionTarget;

    #[test]
    fn frozen_activity_extensions_preserve_legacy_fields_in_both_directions() {
        #[derive(Clone, PartialEq, ::prost::Message)]
        struct Legacy {
            #[prost(int32, tag = "1")]
            status: i32,
            #[prost(bytes = "vec", optional, tag = "45")]
            attempt_failure_payload: Option<Vec<u8>>,
        }
        let old = b"\x08\x02\xea\x02\x01f";
        let new = b"\x08\x02\xea\x02\x01f\xf0\x02\x03\xfa\x02\x09\x0a\x01r\x12\x01l\x12\x01l";
        let mut state = ActivityState::decode(old.as_slice()).unwrap();
        assert_eq!(state.encode_to_vec(), old);
        state.total_heartbeat_count = 3;
        state.request_links.push(RequestLinks {
            request_id: "r".into(),
            links: vec![vec![b'l'], vec![b'l']],
        });
        assert_eq!(state.encode_to_vec(), new);
        assert_eq!(ActivityState::decode(new.as_slice()).unwrap(), state);
        assert_eq!(Legacy::decode(new.as_slice()).unwrap().encode_to_vec(), old);
    }

    #[test]
    fn legacy_state_bytes_leave_extension_fields_absent() {
        let bytes = [8, 2];
        let state = ActivityState::decode(bytes.as_slice()).expect("legacy Started state");
        assert_eq!(state.status(), ActivityStatus::Started);
        assert!(state.version_target.is_none());
        assert!(state.callbacks.is_empty());
        assert_eq!(state.start_delay_nanos, None);
        assert_eq!(state.sdk_name, None);
        assert_eq!(state.sdk_version, None);
        assert_eq!(state.retry_state, None);
        assert_eq!(state.attempt_failure_payload, None);
        assert_eq!(state.total_heartbeat_count, 0);
        assert!(state.request_links.is_empty());
        assert_eq!(state.first_dispatch_nanos(), state.scheduled_time_nanos);
        assert_eq!(state.encode_to_vec(), bytes);
    }

    #[test]
    fn legacy_tag_24_supplies_both_failures_without_rewriting_the_record() {
        let bytes = b"\x08\x05\xc2\x01\x08\x0a\x06legacy";
        let state = ActivityState::decode(bytes.as_slice()).unwrap();
        assert_eq!(state.attempt_failure_payload, None);
        assert_eq!(state.attempt_failure().as_ref(), b"\x0a\x06legacy");
        assert_eq!(state.outcome_failure(), state.attempt_failure().as_ref());
        assert_eq!(state.encode_to_vec(), bytes.as_slice());
    }

    #[test]
    fn callback_targets_links_and_version_target_round_trip_deterministically() {
        let nexus = NexusTarget {
            url: "https://example.test/completion".to_owned(),
            header: [
                ("z".to_owned(), "last".to_owned()),
                ("a".to_owned(), "first".to_owned()),
            ]
            .into(),
        };
        let state = ActivityState {
            version_target: Some(DeploymentVersionTarget {
                deployment_name: "deployment".to_owned(),
                build_id: "build".to_owned(),
            }),
            callbacks: vec![
                ActivityCallback {
                    id: "request-0".to_owned(),
                    registration_time_nanos: 123,
                    state: CallbackState::BackingOff as i32,
                    attempt: 2,
                    last_attempt_complete_time_nanos: 234,
                    last_attempt_failure: vec![1, 2, 3],
                    next_attempt_time_nanos: 345,
                    links: vec![vec![4, 5], vec![6, 7]],
                    target: Some(activity_callback::Target::Nexus(nexus.clone())),
                },
                ActivityCallback {
                    id: "request-1".to_owned(),
                    target: Some(activity_callback::Target::Internal(InternalTarget {
                        component_ref: vec![8, 9],
                        task_type_id: 42,
                        task_id: vec![10, 11],
                    })),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let encoded = state.encode_to_vec();
        assert_eq!(
            ActivityState::decode(encoded.as_slice()).expect("decode extensions"),
            state
        );
        let mut reversed = state.clone();
        reversed.callbacks[0].target = Some(activity_callback::Target::Nexus(NexusTarget {
            header: nexus.header.into_iter().rev().collect(),
            ..nexus
        }));
        assert_eq!(reversed.encode_to_vec(), encoded);
    }

    #[test]
    fn lifecycle_mapping_matches_v1_31_0() {
        assert_eq!(
            lifecycle_for(ActivityStatus::Completed),
            LifecycleState::Completed
        );
        for failed in [
            ActivityStatus::Failed,
            ActivityStatus::Canceled,
            ActivityStatus::Terminated,
            ActivityStatus::TimedOut,
        ] {
            assert_eq!(lifecycle_for(failed), LifecycleState::Failed);
        }
        for running in [
            ActivityStatus::Unspecified,
            ActivityStatus::Scheduled,
            ActivityStatus::Started,
            ActivityStatus::CancelRequested,
        ] {
            assert_eq!(lifecycle_for(running), LifecycleState::Running);
        }
    }

    #[test]
    fn terminal_classification() {
        assert!(ActivityStatus::Completed.is_terminal());
        assert!(!ActivityStatus::Scheduled.is_terminal());
        assert!(!ActivityStatus::CancelRequested.is_terminal());
    }

    #[test]
    fn status_round_trips_through_proto_int() {
        let mut state = ActivityState::default();
        state.set_status(ActivityStatus::Started);
        assert_eq!(state.status(), ActivityStatus::Started);
        let bytes = state.encode_to_vec();
        let back = ActivityState::decode(bytes.as_slice()).expect("decode");
        assert_eq!(back.status(), ActivityStatus::Started);
    }
}
