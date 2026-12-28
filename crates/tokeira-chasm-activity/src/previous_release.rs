//! Release 0.9.1's stored form of a standalone activity, and what it loses of
//! 1.32's.
//!
//! Standalone activities belong to no shard, so while a fleet is upgraded nodes
//! of both releases read and write the same record. `prost` skips a tag that a
//! message doesn't have: decoding and encoding with these messages is what a
//! node of 0.9.1 does to a record that it changes.
//!
//! The messages are **copied from the tag `v0.9.1` and are never edited to make
//! a test pass**: a difference is what the copy is for. [`Form`] and [`before`]
//! are not 0.9.1's. They list what it can't take.
//!
//! The module goes when 1.32 no longer upgrades from 0.9.x.

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use prost::Message as _;
use tokeira_chasm::TaskOutcome;
use tokeira_proto::{
    common::{Payload, Payloads},
    enums::{CallbackState, RetryState},
    failure::{Failure, TimeoutFailureInfo, failure::FailureInfo},
};

use crate::{
    ActivityEvent, RetryOutcome, TimeoutType, due_timeout, legal_target, retry_decision,
    state as now,
    statemachine::{self, apply, tests::TestCtx},
    timeouts::timeout_event,
};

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

/// The outcome that 0.9.1 tells the caller, from `statemachine.rs` at the tag.
fn terminal_outcome(state: &ActivityState) -> Option<TaskOutcome> {
    match state.status() {
        ActivityStatus::Completed => Some(TaskOutcome::Completed {
            payload: state.result.clone(),
        }),
        ActivityStatus::Failed => Some(TaskOutcome::Failed {
            failure: if state.failure_payload.is_empty() {
                Failure {
                    message: state.failure.clone(),
                    ..Default::default()
                }
                .encode_to_vec()
            } else {
                state.failure_payload.clone()
            },
            retryable: false,
        }),
        ActivityStatus::Canceled => Some(TaskOutcome::Canceled {
            details: state.canceled_details.clone(),
        }),
        ActivityStatus::Terminated => Some(TaskOutcome::Terminated),
        ActivityStatus::TimedOut => {
            let timeout_type = Failure::decode(state.failure_payload.as_slice())
                .ok()
                .and_then(|failure| match failure.failure_info {
                    Some(FailureInfo::TimeoutFailureInfo(info)) => Some(info.timeout_type),
                    _ => None,
                })
                .unwrap_or_default();
            Some(TaskOutcome::TimedOut { timeout_type })
        }
        _ => None,
    }
}

/// What happens when 0.9.1 reads a form. It refuses none of these.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Effect {
    /// 0.9.1 reads the activity without this part and says nothing. Its next
    /// write of the activity loses the part.
    Drops,
    /// The same, and until then 0.9.1 acts on something that 1.32 didn't write.
    Misreads,
}

/// One thing that 1.32 stores of a standalone activity and 0.9.1 can't take.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Form {
    /// The delay before the first dispatch. 0.9.1 waits for it, because the
    /// dispatch time holds it too, but counts the schedule-to-close timeout from
    /// the request.
    StartDelay,
    SdkName,
    SdkVersion,
    RetryState,
    /// The failure of the last attempt, in a field of its own.
    AttemptFailure,
    /// The failure that closed the activity, when only the field of the last
    /// attempt holds it: a failure, and a start-to-close or heartbeat timeout
    /// that didn't also end the time for retries. 0.9.1 looks in tag 24. It
    /// answers a failure with the message alone, and a timeout with type 0,
    /// which is no type ([`terminal_outcome`]). This release stores a closing
    /// failure in tag 24, so only an example made by hand has this form.
    ClosingFailure,
    HeartbeatCount,
    RequestLinks,
}

impl Form {
    const ALL: &[Self] = &[
        Self::StartDelay,
        Self::SdkName,
        Self::SdkVersion,
        Self::RetryState,
        Self::AttemptFailure,
        Self::ClosingFailure,
        Self::HeartbeatCount,
        Self::RequestLinks,
    ];

    fn effect(self) -> Effect {
        match self {
            Self::StartDelay | Self::ClosingFailure => Effect::Misreads,
            Self::SdkName
            | Self::SdkVersion
            | Self::RetryState
            | Self::AttemptFailure
            | Self::HeartbeatCount
            | Self::RequestLinks => Effect::Drops,
        }
    }
}

/// The forms that an activity of 1.32 holds, and what 0.9.1 reads of it. Every
/// field is named, so a new one doesn't compile until someone has said what
/// 0.9.1 makes of it.
fn before(state: &now::ActivityState) -> (BTreeSet<Form>, ActivityState) {
    let closing = state.failure_payload.is_empty() && !state.outcome_failure().is_empty();
    let now::ActivityState {
        status,
        attempt,
        stamp,
        task_queue,
        activity_id,
        activity_type,
        schedule_to_start_nanos,
        schedule_to_close_nanos,
        start_to_close_nanos,
        heartbeat_nanos,
        input,
        result,
        failure,
        maximum_attempts,
        scheduled_time_nanos,
        started_time_nanos,
        close_time_nanos,
        last_worker_identity,
        header,
        retry_policy,
        priority,
        search_attributes,
        user_metadata,
        failure_payload,
        last_heartbeat_details,
        cancel_request_id,
        cancel_reason,
        terminate_request_id,
        retry_initial_interval_nanos,
        retry_backoff_coefficient,
        retry_maximum_interval_nanos,
        last_heartbeat_time_nanos,
        attempt_scheduled_time_nanos,
        cancel_identity,
        canceled_details,
        terminate_identity,
        last_attempt_complete_time_nanos,
        current_retry_interval_nanos,
        version_target,
        callbacks,
        start_delay_nanos,
        sdk_name,
        sdk_version,
        retry_state,
        attempt_failure_payload,
        total_heartbeat_count,
        request_links,
    } = state.clone();
    let forms = [
        (Form::StartDelay, start_delay_nanos.is_some()),
        (Form::SdkName, sdk_name.is_some()),
        (Form::SdkVersion, sdk_version.is_some()),
        (Form::RetryState, retry_state.is_some()),
        (Form::AttemptFailure, attempt_failure_payload.is_some()),
        (Form::ClosingFailure, closing),
        (Form::HeartbeatCount, total_heartbeat_count != 0),
        (Form::RequestLinks, !request_links.is_empty()),
    ];
    let state = ActivityState {
        status,
        attempt,
        stamp,
        task_queue,
        activity_id,
        activity_type,
        schedule_to_start_nanos,
        schedule_to_close_nanos,
        start_to_close_nanos,
        heartbeat_nanos,
        input,
        result,
        failure,
        maximum_attempts,
        scheduled_time_nanos,
        started_time_nanos,
        close_time_nanos,
        last_worker_identity,
        header,
        retry_policy,
        priority,
        search_attributes,
        user_metadata,
        failure_payload,
        last_heartbeat_details,
        cancel_request_id,
        cancel_reason,
        terminate_request_id,
        retry_initial_interval_nanos,
        retry_backoff_coefficient,
        retry_maximum_interval_nanos,
        last_heartbeat_time_nanos,
        attempt_scheduled_time_nanos,
        cancel_identity,
        canceled_details,
        terminate_identity,
        last_attempt_complete_time_nanos,
        current_retry_interval_nanos,
        version_target: version_target.map(|target| {
            let tokeira_chasm::DeploymentVersionTarget {
                deployment_name,
                build_id,
            } = target;
            DeploymentVersionTarget {
                deployment_name,
                build_id,
            }
        }),
        callbacks: callbacks.into_iter().map(callback_before).collect(),
    };
    let held = forms.into_iter().filter(|(_, held)| *held);
    (held.map(|(form, _)| form).collect(), state)
}

fn callback_before(callback: now::ActivityCallback) -> ActivityCallback {
    let now::ActivityCallback {
        id,
        registration_time_nanos,
        state,
        attempt,
        last_attempt_complete_time_nanos,
        last_attempt_failure,
        next_attempt_time_nanos,
        links,
        target,
    } = callback;
    ActivityCallback {
        id,
        registration_time_nanos,
        state,
        attempt,
        last_attempt_complete_time_nanos,
        last_attempt_failure,
        next_attempt_time_nanos,
        links,
        target: target.map(|target| match target {
            now::activity_callback::Target::Nexus(now::NexusTarget { url, header }) => {
                activity_callback::Target::Nexus(NexusTarget { url, header })
            }
            now::activity_callback::Target::Internal(now::InternalTarget {
                component_ref,
                task_type_id,
                task_id,
            }) => activity_callback::Target::Internal(InternalTarget {
                component_ref,
                task_type_id,
                task_id,
            }),
        }),
    }
}

/// An activity with every field of 0.9.1 set, each to a value of its own.
fn full() -> ActivityState {
    let callback = |id: &str, target| ActivityCallback {
        id: id.into(),
        registration_time_nanos: 101,
        state: CallbackState::BackingOff as i32,
        attempt: 103,
        last_attempt_complete_time_nanos: 104,
        last_attempt_failure: vec![105],
        next_attempt_time_nanos: 106,
        links: vec![vec![107], vec![108]],
        target: Some(target),
    };
    ActivityState {
        status: ActivityStatus::Started as i32,
        attempt: 2,
        stamp: 3,
        task_queue: "task_queue".into(),
        activity_id: "activity_id".into(),
        activity_type: "activity_type".into(),
        schedule_to_start_nanos: 7,
        schedule_to_close_nanos: 8,
        start_to_close_nanos: 9,
        heartbeat_nanos: 10,
        input: vec![11],
        result: vec![12],
        failure: "failure".into(),
        maximum_attempts: 14,
        scheduled_time_nanos: 15,
        started_time_nanos: 16,
        close_time_nanos: 17,
        last_worker_identity: "last_worker_identity".into(),
        header: vec![19],
        retry_policy: vec![20],
        priority: vec![21],
        search_attributes: vec![22],
        user_metadata: vec![23],
        failure_payload: vec![24],
        last_heartbeat_details: vec![25],
        cancel_request_id: "cancel_request_id".into(),
        cancel_reason: "cancel_reason".into(),
        terminate_request_id: "terminate_request_id".into(),
        retry_initial_interval_nanos: 29,
        retry_backoff_coefficient: 30.5,
        retry_maximum_interval_nanos: 31,
        last_heartbeat_time_nanos: 32,
        attempt_scheduled_time_nanos: 33,
        cancel_identity: "cancel_identity".into(),
        canceled_details: vec![35],
        terminate_identity: "terminate_identity".into(),
        last_attempt_complete_time_nanos: 37,
        current_retry_interval_nanos: 38,
        version_target: Some(DeploymentVersionTarget {
            deployment_name: "deployment".into(),
            build_id: "build".into(),
        }),
        callbacks: vec![
            callback(
                "nexus",
                activity_callback::Target::Nexus(NexusTarget {
                    url: "url".into(),
                    header: [("a".into(), "1".into()), ("b".into(), "2".into())].into(),
                }),
            ),
            callback(
                "internal",
                activity_callback::Target::Internal(InternalTarget {
                    component_ref: vec![109],
                    task_type_id: 110,
                    task_id: vec![111],
                }),
            ),
        ],
    }
}

fn read_now(bytes: &[u8]) -> now::ActivityState {
    now::ActivityState::decode(bytes).unwrap()
}

/// What 1.32 finds after a node of 0.9.1 has written the activity back.
fn written_back(state: &now::ActivityState) -> now::ActivityState {
    let then = ActivityState::decode(state.encode_to_vec().as_slice()).unwrap();
    read_now(&then.encode_to_vec())
}

fn check(state: &now::ActivityState) -> BTreeSet<Form> {
    let (forms, expected) = before(state);
    let read = ActivityState::decode(state.encode_to_vec().as_slice()).unwrap();
    assert_eq!(read, expected, "{forms:?}");
    let back = written_back(state);
    assert_eq!(back == *state, forms.is_empty(), "{forms:?}");
    assert!(before(&back).0.is_empty());
    forms
}

/// What 0.9.1 writes for [`full`]. It froze no such record, so this comes from its
/// own code at the tag, run with a test that prints it.
const FULL_HEX: &str = concat!(
    "080210021803220a7461736b5f71756575652a0b61637469766974795f6964320d616374",
    "69766974795f74797065380740084809500a5a010b62010c6a076661696c757265700e78",
    "0f8001108801119201146c6173745f776f726b65725f6964656e746974799a010113a201",
    "0114aa010115b2010116ba010117c2010118ca010119d2011163616e63656c5f72657175",
    "6573745f6964da010d63616e63656c5f726561736f6ee201147465726d696e6174655f72",
    "6571756573745f6964e8011df1010000000000803e40f8011f80022088022192020f6361",
    "6e63656c5f6964656e746974799a020123a202127465726d696e6174655f6964656e7469",
    "7479a80225b00226ba02130a0a6465706c6f796d656e7412056275696c64c202310a056e",
    "657875731065180320672868320169386a42016b42016c52150a0375726c12060a016112",
    "013112060a0162120132c202270a08696e7465726e616c1065180320672868320169386a",
    "42016b42016c5a080a016d106e1a016f",
);

/// The first bytes are the tag's own frozen record
/// (`legacy_state_bytes_leave_extension_fields_absent`, `state.rs:389 @ v0.9.1`).
#[test]
fn the_copy_reads_and_writes_the_bytes_0_9_1_froze() {
    let bytes = [8, 2];
    let state = ActivityState::decode(bytes.as_slice()).unwrap();
    assert_eq!(state.status(), ActivityStatus::Started);
    assert_eq!(state.version_target, None);
    assert_eq!(state.callbacks, []);
    assert_eq!(state.encode_to_vec(), bytes);

    let bytes: Vec<u8> = (0..FULL_HEX.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&FULL_HEX[at..at + 2], 16).unwrap())
        .collect();
    assert_eq!(ActivityState::decode(bytes.as_slice()).unwrap(), full());
    assert_eq!(full().encode_to_vec(), bytes);
}

/// 1.32 takes the same record for one without new forms.
#[test]
fn the_copy_agrees_with_1_32_about_an_activity_without_new_forms() {
    let then = full();
    let bytes = then.encode_to_vec();
    let now = read_now(&bytes);
    assert_eq!(now.encode_to_vec(), bytes);
    assert_eq!(before(&now), (BTreeSet::new(), then));
}

fn bytes() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..3)
}

prop_compose! {
    /// A state of 0.9.1 with some of its fields, and some of the new ones.
    fn any_activity()(
        kept in any::<u64>(),
        status in 0..9,
        start_delay_nanos in any::<Option<i64>>(),
        sdk_name in any::<Option<String>>(),
        sdk_version in any::<Option<String>>(),
        retry_state in any::<Option<i32>>(),
        attempt_failure_payload in prop::option::of(bytes()),
        total_heartbeat_count in 0..3_i64,
        links in prop::collection::vec((any::<String>(), prop::collection::vec(bytes(), 0..3)), 0..3),
    ) -> now::ActivityState {
        now::ActivityState {
            status,
            start_delay_nanos,
            sdk_name,
            sdk_version,
            retry_state,
            attempt_failure_payload,
            total_heartbeat_count,
            request_links: links
                .into_iter()
                .map(|(request_id, links)| now::RequestLinks { request_id, links })
                .collect(),
            ..read_now(&some_fields(&full().encode_to_vec(), kept))
        }
    }
}

/// The record without the fields whose bit isn't set.
fn some_fields(mut record: &[u8], kept: u64) -> Vec<u8> {
    use prost::encoding::{DecodeContext, decode_key, skip_field};
    let mut some = Vec::new();
    while !record.is_empty() {
        let field = record;
        let (tag, wire) = decode_key(&mut record).unwrap();
        skip_field(wire, tag, &mut record, DecodeContext::default()).unwrap();
        if kept >> tag & 1 == 1 {
            some.extend(&field[..field.len() - record.len()]);
        }
    }
    some
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    // 0.9.1 reads an activity as the list says, and writes back exactly those
    // that hold none of its forms.
    #[test]
    fn the_list_says_what_0_9_1_reads_from_an_activity(state in any_activity()) {
        check(&state);
    }
}

/// An activity that holds a form.
fn example(form: Form) -> now::ActivityState {
    let state = now::ActivityState {
        status: ActivityStatus::Scheduled as i32,
        ..Default::default()
    };
    match form {
        Form::StartDelay => now::ActivityState {
            schedule_to_close_nanos: 60,
            attempt_scheduled_time_nanos: 3_600,
            start_delay_nanos: Some(3_600),
            ..state
        },
        Form::SdkName => now::ActivityState {
            sdk_name: Some("sdk".into()),
            ..state
        },
        Form::SdkVersion => now::ActivityState {
            sdk_version: Some("1".into()),
            ..state
        },
        Form::RetryState => now::ActivityState {
            retry_state: Some(1),
            ..state
        },
        // As a schedule timeout stores it when no attempt has failed.
        Form::AttemptFailure => now::ActivityState {
            attempt_failure_payload: Some(Vec::new()),
            ..state
        },
        Form::ClosingFailure => now::ActivityState {
            status: ActivityStatus::Failed as i32,
            failure: "failed".into(),
            attempt_failure_payload: Some(
                Failure {
                    message: "failed".into(),
                    stack_trace: "at worker".into(),
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            ..state
        },
        Form::HeartbeatCount => now::ActivityState {
            total_heartbeat_count: 1,
            ..state
        },
        Form::RequestLinks => now::ActivityState {
            request_links: vec![now::RequestLinks {
                request_id: "request".into(),
                links: vec![vec![1]],
            }],
            ..state
        },
    }
}

#[test]
fn every_listed_form_is_still_new() {
    for form in Form::ALL {
        let state = example(*form);
        let mut expected = BTreeSet::from([*form]);
        if *form == Form::ClosingFailure {
            expected.insert(Form::AttemptFailure);
        }
        assert_eq!(check(&state), expected);
        // Without the tag 1.32 counts from the request, as 0.9.1 always does
        // (`candidates`, `timeouts.rs:127 @ v0.9.1`).
        let early = due_timeout(&written_back(&state), 60) == Some(TimeoutType::ScheduleToClose);
        assert_eq!(due_timeout(&state, 60), None);
        let other_outcome =
            terminal_outcome(&before(&state).1) != statemachine::terminal_outcome(&state);
        assert_eq!(
            (early, other_outcome),
            (*form == Form::StartDelay, *form == Form::ClosingFailure)
        );
        assert_eq!(early || other_outcome, form.effect() == Effect::Misreads);
    }
}

/// A timeout of 1.32 loses its type, and a failure all but its message.
#[test]
fn a_closing_failure_reads_as_another_outcome() {
    let failed = example(Form::ClosingFailure);
    let message = Failure {
        message: failed.failure.clone(),
        ..Default::default()
    };
    assert_eq!(
        terminal_outcome(&before(&failed).1),
        Some(TaskOutcome::Failed {
            failure: message.encode_to_vec(),
            retryable: false,
        })
    );

    for timeout_type in [
        tokeira_proto::enums::TimeoutType::StartToClose,
        tokeira_proto::enums::TimeoutType::Heartbeat,
    ] {
        let timeout_type = timeout_type as i32;
        let info = TimeoutFailureInfo {
            timeout_type,
            ..Default::default()
        };
        let failure = Failure {
            failure_info: Some(FailureInfo::TimeoutFailureInfo(info)),
            ..Default::default()
        };
        let state = now::ActivityState {
            status: ActivityStatus::TimedOut as i32,
            attempt_failure_payload: Some(failure.encode_to_vec()),
            ..Default::default()
        };
        assert!(check(&state).contains(&Form::ClosingFailure));
        assert_eq!(
            statemachine::terminal_outcome(&state),
            Some(TaskOutcome::TimedOut { timeout_type })
        );
        assert_eq!(
            terminal_outcome(&before(&state).1),
            Some(TaskOutcome::TimedOut { timeout_type: 0 })
        );
    }
}

const SEC: i64 = 1_000_000_000;

/// One step of an activity's life while nodes of both releases serve it.
#[derive(Clone, Copy, Debug)]
enum Step {
    Start,
    /// The worker fails the attempt, which is tried again if `retry` and the
    /// policy allow it.
    Fail {
        retry: bool,
    },
    Heartbeat,
    Timeout(TimeoutType),
    Cancel,
    AcknowledgeCancel,
    Terminate,
    Complete,
    Wait(i64),
    /// A node of 0.9.1 reads the activity and writes it back.
    OlderWrite,
}

fn event(state: &now::ActivityState, step: Step, now: i64) -> Option<ActivityEvent> {
    let failure = Failure {
        message: format!("attempt {}", state.attempt),
        stack_trace: "at worker".into(),
        ..Default::default()
    };
    let identity = "worker".to_owned();
    Some(match step {
        Step::Start => ActivityEvent::Started {
            sdk_name: Some("sdk".into()),
            sdk_version: Some("1".into()),
            started_time_nanos: now,
            identity,
        },
        Step::Fail { retry } => {
            let decision = if retry {
                retry_decision(state, now, 0)
            } else {
                RetryOutcome::Terminal(RetryState::NonRetryableFailure)
            };
            let failure_payload = failure.encode_to_vec();
            match decision {
                RetryOutcome::Reschedule(interval_nanos) => ActivityEvent::Rescheduled {
                    failure_payload,
                    failure: failure.message,
                    identity,
                    last_heartbeat_details: None,
                    interval_nanos,
                },
                RetryOutcome::Terminal(retry_state) => ActivityEvent::Failed {
                    retry_state,
                    failure: failure.message,
                    failure_payload,
                    identity,
                    last_heartbeat_details: None,
                },
            }
        }
        Step::Heartbeat => ActivityEvent::Heartbeat {
            details: Payloads {
                payloads: vec![Payload {
                    data: vec![7],
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
        },
        Step::Timeout(kind) => {
            let waiting = state.status() == now::ActivityStatus::Scheduled;
            let applies = match kind {
                TimeoutType::ScheduleToStart => waiting,
                TimeoutType::ScheduleToClose => true,
                TimeoutType::StartToClose | TimeoutType::Heartbeat => !waiting,
            };
            return applies.then(|| timeout_event(state, kind, now));
        }
        Step::Cancel => ActivityEvent::CancelRequested {
            identity,
            request_id: "cancel".into(),
            reason: "reason".into(),
        },
        Step::AcknowledgeCancel => ActivityEvent::Canceled { details: vec![8] },
        Step::Terminate => ActivityEvent::Terminated {
            reason: "reason".into(),
            identity,
            request_id: "terminate".into(),
        },
        Step::Complete => ActivityEvent::Completed {
            result: vec![9],
            identity,
        },
        Step::Wait(_) | Step::OlderWrite => return None,
    })
}

/// Take the steps that the activity's status allows, and check after each what
/// both releases find.
fn live(maximum_attempts: i32, steps: &[Step]) -> now::ActivityState {
    let mut state = now::ActivityState {
        schedule_to_close_nanos: 100 * SEC,
        retry_initial_interval_nanos: SEC,
        retry_backoff_coefficient: 2.0,
        maximum_attempts,
        ..Default::default()
    };
    let mut ctx = TestCtx::new(SEC);
    apply(&mut state, ActivityEvent::Scheduled, &mut ctx).unwrap();
    for step in steps {
        match step {
            Step::Wait(nanos) => ctx.now += nanos,
            Step::OlderWrite => state = written_back(&state),
            step => {
                if let Some(event) = event(&state, *step, ctx.now)
                    && legal_target(state.status(), &event).is_some()
                {
                    apply(&mut state, event, &mut ctx).unwrap();
                }
            }
        }
        let forms = check(&state);
        let back = written_back(&state);
        assert_eq!(
            statemachine::terminal_outcome(&back),
            statemachine::terminal_outcome(&state),
            "{step:?}"
        );
        assert_eq!(back.outcome_failure(), state.outcome_failure(), "{step:?}");
        assert!(!forms.contains(&Form::ClosingFailure), "{step:?}");
        assert!(state.status().is_terminal() || state.failure_payload.is_empty());
    }
    state
}

#[test]
fn a_failed_activity_keeps_its_failure_after_an_older_write() {
    let start = Step::Start;
    let retry = Step::Fail { retry: true };
    let timeout = Step::Timeout;
    // The last column says whether both fields hold a failure. One that is the
    // outcome and also the last attempt's is stored once. Both fields stay when
    // the activity never started or the time for all attempts ran out, and the
    // last attempt's is empty then if none had failed. The retry state doesn't
    // tell: a worker's failure with no time left for another attempt has the
    // state of a timeout, and is stored once. An activity that is completed,
    // canceled or terminated after a failed attempt keeps that attempt's
    // failure alone.
    for (label, maximum_attempts, steps, both) in [
        (
            "failed for good",
            0,
            vec![start, Step::Fail { retry: false }],
            false,
        ),
        (
            "failed at the last attempt",
            2,
            vec![start, retry, start, retry],
            false,
        ),
        (
            "failed after a cancel request",
            0,
            vec![start, Step::Cancel, retry],
            false,
        ),
        (
            "never started",
            0,
            vec![timeout(TimeoutType::ScheduleToStart)],
            true,
        ),
        (
            "expired after a failed attempt",
            0,
            vec![start, retry, timeout(TimeoutType::ScheduleToClose)],
            true,
        ),
        (
            "ran too long",
            1,
            vec![start, timeout(TimeoutType::StartToClose)],
            false,
        ),
        (
            "went silent",
            1,
            vec![start, Step::Heartbeat, timeout(TimeoutType::Heartbeat)],
            false,
        ),
        (
            "ran too long with no time for another attempt",
            0,
            vec![
                start,
                Step::Wait(99 * SEC),
                timeout(TimeoutType::StartToClose),
            ],
            true,
        ),
        (
            "failed with no time for another attempt",
            0,
            vec![start, Step::Wait(99 * SEC), retry],
            false,
        ),
    ] {
        let closed = live(maximum_attempts, &steps);
        assert!(closed.status().is_terminal(), "{label}");
        assert!(!closed.outcome_failure().is_empty(), "{label}");
        let outcome = statemachine::terminal_outcome(&closed);
        // The older node's own answer, and what this release finds after its
        // write.
        let older = ActivityState::decode(closed.encode_to_vec().as_slice()).unwrap();
        assert_eq!(older.failure_payload, closed.outcome_failure(), "{label}");
        assert_eq!(terminal_outcome(&older), outcome, "{label}");
        assert_eq!(
            statemachine::terminal_outcome(&written_back(&closed)),
            outcome,
            "{label}"
        );
        assert_eq!(closed.attempt_failure_payload.is_some(), both, "{label}");
        let same = closed.attempt_failure().as_ref() == closed.outcome_failure();
        assert_eq!(same, !both, "{label}");
    }
}

/// An older node answers with the message alone until the activity closes.
#[test]
fn an_attempt_that_is_tried_again_leaves_the_outcome_empty() {
    let state = live(0, &[Step::Start, Step::Fail { retry: true }]);
    assert_eq!(state.status(), now::ActivityStatus::Scheduled);
    assert!(state.failure_payload.is_empty());
    let failure = Failure::decode(written_back(&state).attempt_failure().as_ref()).unwrap();
    assert_eq!(
        failure,
        Failure {
            message: "attempt 1".into(),
            ..Default::default()
        }
    );
}

fn any_step() -> impl Strategy<Value = Step> {
    prop_oneof![
        5 => Just(Step::Start),
        3 => any::<bool>().prop_map(|retry| Step::Fail { retry }),
        1 => Just(Step::Heartbeat),
        3 => prop::sample::select(vec![
            TimeoutType::ScheduleToStart,
            TimeoutType::ScheduleToClose,
            TimeoutType::StartToClose,
            TimeoutType::Heartbeat,
        ])
        .prop_map(Step::Timeout),
        1 => Just(Step::Cancel),
        1 => Just(Step::AcknowledgeCancel),
        1 => Just(Step::Terminate),
        1 => Just(Step::Complete),
        1 => (0..60_i64).prop_map(|seconds| Step::Wait(seconds * SEC)),
        3 => Just(Step::OlderWrite),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    // Feature: online-upgrades, Property 6
    // Whatever nodes of both releases do in turn, 0.9.1 reads the activity, and
    // its write leaves the outcome of a closed one as it was. The end of the
    // upgrade changes nothing here: this crate writes one form always, and the
    // start delay is refused before it gets this far.
    #[test]
    fn an_older_write_never_changes_how_an_activity_ended(
        maximum_attempts in 0..4,
        steps in prop::collection::vec(any_step(), 1..20),
    ) {
        live(maximum_attempts, &steps);
    }
}
