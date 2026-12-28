//! What describe returns of a schedule's action.

use enums::TaskQueueKind;
use proptest::{option, prelude::*, sample::select};
use workflow::NewWorkflowExecutionInfo;

use super::*;
use crate::grpc::translate::start_request_to_edge;

/// The longest timeout that create and update keep, 100 years.
const LONGEST_TIMEOUT: i64 = 3_153_600_000;

/// The action as v1.32.0 keeps it. Create and update fill in the kind of a queue without one
/// and shorten the timeouts, and change nothing else
/// (common/tqid/task_queue_validator.go:87-98 and
/// common/primitives/timestamp/duration.go:60-87 @ v1.32.0).
fn kept(mut sent: NewWorkflowExecutionInfo) -> NewWorkflowExecutionInfo {
    let queue = sent.task_queue.as_mut().expect("an action has a queue");
    if queue.kind == TaskQueueKind::Unspecified as i32 {
        queue.kind = TaskQueueKind::Normal as i32;
    }
    let timeouts = [
        &mut sent.workflow_execution_timeout,
        &mut sent.workflow_run_timeout,
        &mut sent.workflow_task_timeout,
    ];
    for timeout in timeouts.into_iter().flatten() {
        if timeout.seconds * 1_000_000_000 + i64::from(timeout.nanos)
            > LONGEST_TIMEOUT * 1_000_000_000
        {
            *timeout = ProtoDuration {
                seconds: LONGEST_TIMEOUT,
                nanos: 0,
            };
        }
    }
    sent
}

fn timeouts() -> impl Strategy<Value = Option<ProtoDuration>> {
    let longest = LONGEST_TIMEOUT;
    let any = (
        select(vec![0, 7, longest - 1, longest, longest + 1]),
        select(vec![0, 5, 1_000_000_000, 1_500_000_000]),
    );
    option::of(any.prop_map(|(seconds, nanos)| ProtoDuration { seconds, nanos }))
}

fn described(sent: NewWorkflowExecutionInfo) -> NewWorkflowExecutionInfo {
    let action = proto_schedule::ScheduleAction {
        action: Some(schedule_action::Action::StartWorkflow(sent)),
    };
    let mut action = schedule_action_to_proto(&schedule_action_to_domain(action).unwrap());
    start_of(&mut action).clone()
}

fn payload(data: &str) -> common::Payload {
    common::Payload {
        metadata: BTreeMap::from([("encoding".into(), b"json/plain".to_vec())]),
        data: data.into(),
        ..Default::default()
    }
}

/// An attribute's data as a client can spell it, with the type that goes with it. If a client
/// names no type, the describe call names it, after this translation.
fn attribute_values() -> impl Strategy<Value = common::Payload> {
    select(vec![
        (r#""a""#, "Keyword"),
        (r#""\u003ca\u003e""#, "Keyword"),
        ("7", "Int"),
        (" 7", "Int"),
        ("1", "Double"),
        ("1.50", "Double"),
        ("true", "Bool"),
        (r#""2026-01-02T03:04:05.10+02:00""#, "Datetime"),
        (r#"["a", "b"]"#, "KeywordList"),
        ("[ ]", "KeywordList"),
        ("[]", "KeywordList"),
        ("null", "Keyword"),
    ])
    .prop_map(|(data, kind)| {
        let mut value = payload(data);
        value.metadata.insert("type".into(), kind.into());
        value
    })
}

fn durations() -> impl Strategy<Value = Option<ProtoDuration>> {
    let any = (
        select(vec![-1_i64, 0, 1, 3, i64::MAX]),
        select(vec![-5, 0, 5]),
    );
    option::of(any.prop_map(|(seconds, nanos)| ProtoDuration { seconds, nanos }))
}

fn retry_policies() -> impl Strategy<Value = common::RetryPolicy> {
    let types = prop::collection::vec("[a-z]{0,3}", 0..3);
    let coefficients = select(vec![-1.5, -0.0, 0.0, 0.5, 1.0, 2.0, f64::INFINITY]);
    (durations(), coefficients, durations(), any::<i32>(), types).prop_map(
        |(initial, backoff_coefficient, maximum, maximum_attempts, types)| common::RetryPolicy {
            initial_interval: initial,
            backoff_coefficient,
            maximum_interval: maximum,
            maximum_attempts,
            non_retryable_error_types: types,
        },
    )
}

fn payload_maps() -> impl Strategy<Value = BTreeMap<String, common::Payload>> {
    let value = select(vec![r#""a""#, "", "null", "[]", "{}"]).prop_map(payload);
    prop::collection::btree_map("[a-c]", value, 0..3)
}

prop_compose! {
    fn queues()(kind in 0..6, normal_name in select(vec!["", "q", "other"]))
        -> taskqueue::TaskQueue
    {
        taskqueue::TaskQueue { name: "q".into(), kind, normal_name: normal_name.into() }
    }
}

fn overrides() -> impl Strategy<Value = workflow::VersioningOverride> {
    use workflow::versioning_override::Override;
    select(vec![
        workflow::VersioningOverride::default(),
        workflow::VersioningOverride {
            r#override: Some(Override::AutoUpgrade(true)),
            ..Default::default()
        },
    ])
}

prop_compose! {
    fn actions()(
        task_queue in queues(),
        input in option::of(prop::collection::vec("[a-z]{0,3}", 0..3)),
        timeouts in prop::array::uniform3(timeouts()),
        workflow_id_reuse_policy in 0..2,
        retry_policy in option::of(retry_policies()),
        memo in option::of(payload_maps()),
        attributes in option::of(prop::collection::btree_map("[a-c]", attribute_values(), 0..3)),
        header in option::of(payload_maps()),
        summary in option::of(option::of(Just(payload("1")))),
        versioning_override in option::of(overrides()),
        priority_key in option::of(-1..2),
    ) -> NewWorkflowExecutionInfo {
        let [workflow_execution_timeout, workflow_run_timeout, workflow_task_timeout] = timeouts;
        NewWorkflowExecutionInfo {
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            workflow_id: "w".into(),
            workflow_type: Some(common::WorkflowType { name: "t".into() }),
            task_queue: Some(task_queue),
            input: input.map(|input| common::Payloads {
                payloads: input.iter().map(|data| payload(data)).collect(),
            }),
            workflow_id_reuse_policy,
            retry_policy,
            memo: memo.map(|fields| common::Memo { fields }),
            search_attributes: attributes
                .map(|indexed_fields| common::SearchAttributes { indexed_fields }),
            header: header.map(|fields| common::Header { fields }),
            user_metadata: summary.map(|summary| sdk::UserMetadata { summary, details: None }),
            versioning_override,
            priority: priority_key.map(|priority_key| common::Priority {
                priority_key,
                ..Default::default()
            }),
            ..Default::default()
        }
    }
}

/// The default maximum is a product that wraps from about three years on.
fn initial_intervals() -> impl Strategy<Value = Option<ProtoDuration>> {
    let years = (0_i64..400_000_000, 0..1_000_000_000)
        .prop_map(|(seconds, nanos)| Some(ProtoDuration { seconds, nanos }));
    prop_oneof![durations(), years]
}

proptest! {
    // Feature: v132-lifecycle-fidelity, Property 51: describe returns the action as it was sent
    #[test]
    fn prop_describe_returns_the_action_as_it_was_sent(sent in actions()) {
        prop_assert_eq!(described(sent.clone()), kept(sent));
    }

    // A schedule starts a workflow with the policy of a direct start, or refuses it for the
    // same field.
    #[test]
    fn prop_a_scheduled_start_takes_the_retry_policy_of_a_direct_one(
        policy in retry_policies(),
        initial_interval in initial_intervals(),
        without_maximum in any::<bool>(),
        attempts in option::of(0..3),
    ) {
        let sent = common::RetryPolicy {
            initial_interval,
            maximum_interval: policy.maximum_interval.filter(|_| !without_maximum),
            maximum_attempts: attempts.unwrap_or(policy.maximum_attempts),
            ..policy
        };
        let direct = start_request_to_edge(workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: "w".into(),
            workflow_type: Some(common::WorkflowType { name: "t".into() }),
            task_queue: Some(taskqueue::TaskQueue { name: "q".into(), ..Default::default() }),
            retry_policy: Some(sent.clone()),
            ..Default::default()
        });
        let field = |reason: String| reason.split(':').next().map(str::to_owned);
        prop_assert_eq!(
            tokeira_runtime::scheduled_retry_policy(retry_policy_to_domain(&sent)).map_err(field),
            direct
                .map(|start| start.retry_policy.expect("a policy was sent"))
                .map_err(|error| field(error.to_string()))
        );
    }
}

// No run has a value that decodes to nothing, and describe returns it all the same
// (service/frontend/workflow_handler.go:4562-4570 @ v1.32.0).
#[tokio::test]
async fn an_attribute_that_decodes_to_nothing_is_described() {
    let namespace = tokeira_types::DEFAULT_NAMESPACE_ID;
    let store = InMemoryVisibilityStore::default();
    store
        .register_attr(namespace, "Count".into(), SearchAttrType::Int)
        .await
        .unwrap();
    let mut value = payload(" null");
    value.metadata.insert("type".into(), "Int".into());
    let sent = Some(common::SearchAttributes {
        indexed_fields: BTreeMap::from([("Count".into(), value)]),
    });
    let mut update = update_request();
    start_of(update.schedule.as_mut().unwrap().action.as_mut().unwrap()).search_attributes =
        sent.clone();
    let visibility = VisibilityQueryService::new(store);
    let attributes = admit_update_schedule_request(&visibility, namespace, &mut update)
        .await
        .unwrap();
    let now = OffsetDateTime::UNIX_EPOCH;
    let (_, _, _, replacement) =
        update_schedule_with_attributes(update, namespace, now, Some(attributes)).unwrap();
    let start = replacement.action.start_workflow.as_ref().unwrap();
    assert_eq!(start.search_attributes, SearchAttributes::default());
    let mut action = schedule_action_to_proto(&replacement.action);
    assert_eq!(start_of(&mut action).search_attributes, sent);
}

// A schedule has nothing beside its start if describe can tell its action from that alone.
#[test]
fn only_what_the_start_does_not_give_back_is_kept_beside_it() {
    let described = |change: fn(&mut NewWorkflowExecutionInfo)| {
        let mut action = minimal_action();
        change(start_of(&mut action));
        schedule_action_to_domain(action).unwrap().described
    };
    let everything_usual = |start: &mut NewWorkflowExecutionInfo| {
        start.task_queue.as_mut().unwrap().kind = TaskQueueKind::Normal as i32;
        start.workflow_execution_timeout = Some(ProtoDuration {
            seconds: LONGEST_TIMEOUT + 1,
            nanos: 0,
        });
        start.workflow_run_timeout = Some(ProtoDuration {
            seconds: 7,
            nanos: 500_000_000,
        });
        start.input = Some(common::Payloads {
            payloads: vec![payload("7")],
        });
        start.memo = Some(common::Memo {
            fields: BTreeMap::from([("m".into(), payload("7"))]),
        });
        start.search_attributes = Some(common::SearchAttributes {
            indexed_fields: BTreeMap::from([("Count".into(), payload("7"))]),
        });
        start.retry_policy = Some(common::RetryPolicy {
            maximum_attempts: 3,
            non_retryable_error_types: vec!["Permanent".into()],
            ..Default::default()
        });
    };
    assert_eq!(described(everything_usual), None);

    // The error types can be long, and the start has them already.
    let kept = described(|start| {
        start.retry_policy = Some(common::RetryPolicy {
            initial_interval: Some(ProtoDuration::default()),
            non_retryable_error_types: vec!["Permanent".into()],
            ..Default::default()
        });
    });
    let kept: NewWorkflowExecutionInfo = prost::Message::decode(&kept.unwrap()[..]).unwrap();
    assert_eq!(
        kept.retry_policy.unwrap().non_retryable_error_types,
        Vec::<String>::new()
    );
}
