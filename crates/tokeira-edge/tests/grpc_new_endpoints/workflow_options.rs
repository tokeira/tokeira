//! What a change of a running workflow's options writes and answers, and what a reset
//! does with the options that it brings for the new run
//! (`MergeAndApply`, `service/history/api/updateworkflowoptions/api.go`;
//! `performPostResetOperations`, `service/history/ndc/workflow_resetter.go @ v1.32.0`).

use super::*;
use tokeira_proto::{
    history::WorkflowExecutionOptionsUpdatedEventAttributes as OptionsUpdated,
    public::temporal::api::workflow::v1::OnConflictOptions,
};

const NEW_FORM: &str = "pinned";
const OLDER_FORMS: [&str; 3] = ["pinned_version", "deployment", "both"];

/// A pin to a build of deployment "d", in one of the forms that a client can send.
fn pin(form: &str, build: &str) -> RouteOverride {
    match form {
        "pinned" => route_to("pinned", build),
        "pinned_version" => RouteOverride {
            pinned_version: format!("d.{build}"),
            ..override_of("pinned_version")
        },
        "deployment" => RouteOverride {
            deployment: Some(deployment::Deployment {
                series_name: "d".into(),
                build_id: build.into(),
            }),
            ..override_of("deployment")
        },
        // The Go SDK sends the older fields beside the new one.
        "both" => RouteOverride {
            r#override: route_to("pinned", build).r#override,
            ..pin("pinned_version", build)
        },
        other => panic!("unknown form {other}"),
    }
}

fn priority(key: i32, fairness: &str) -> Priority {
    Priority {
        priority_key: key,
        fairness_key: fairness.into(),
        ..Default::default()
    }
}

fn run(run_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: WORKFLOW.into(),
        run_id: run_id.into(),
    })
}

fn change(
    route: Option<RouteOverride>,
    priority: Option<Priority>,
    paths: &[&str],
) -> post_reset_operation::UpdateWorkflowOptions {
    post_reset_operation::UpdateWorkflowOptions {
        workflow_execution_options: Some(WorkflowExecutionOptions {
            versioning_override: route,
            priority,
            ..Default::default()
        }),
        update_mask: Some(prost_types::FieldMask {
            paths: paths.iter().map(|path| (*path).into()).collect(),
        }),
    }
}

async fn update(
    grpc: &WorkflowServiceGrpc,
    change: post_reset_operation::UpdateWorkflowOptions,
) -> WorkflowExecutionOptions {
    grpc.update_workflow_execution_options(Request::new(
        workflowservice::UpdateWorkflowExecutionOptionsRequest {
            namespace: "default".into(),
            workflow_execution: run(""),
            workflow_execution_options: change.workflow_execution_options,
            update_mask: change.update_mask,
            identity: "operator".into(),
        },
    ))
    .await
    .unwrap()
    .into_inner()
    .workflow_execution_options
    .unwrap()
}

async fn changes(grpc: &WorkflowServiceGrpc, run_id: &str) -> Vec<OptionsUpdated> {
    run_history(grpc, WORKFLOW, run_id)
        .await
        .into_iter()
        .filter_map(|event| match event.attributes {
            Some(Attributes::WorkflowExecutionOptionsUpdatedEventAttributes(change)) => {
                Some(change)
            }
            _ => None,
        })
        .collect()
}

async fn start(
    grpc: &WorkflowServiceGrpc,
    route: Option<RouteOverride>,
    priority: Option<Priority>,
) -> String {
    let mut start = start_request(WORKFLOW);
    start.versioning_override = route;
    start.priority = priority;
    grpc.start_workflow_execution(Request::new(start))
        .await
        .unwrap()
        .into_inner()
        .run_id
}

/// The update compares the override as it was sent with the stored one, which never has the
/// older fields (`updateworkflowoptions/api.go:158`,
/// `service/history/workflow/mutable_state_impl.go:5969-6035 @ v1.32.0`).
#[tokio::test]
async fn an_override_in_the_older_fields_is_recorded_each_time_and_answered_as_sent() {
    for form in OLDER_FORMS {
        let (grpc, _) = deployment_queues().await;
        start(&grpc, None, None).await;
        for sent in 1..=2 {
            let route = Some(pin(form, "b1"));
            let answer = update(&grpc, change(route.clone(), None, &["versioning_override"])).await;
            assert_eq!(answer.versioning_override, route, "{form}");
            let recorded = changes(&grpc, "").await;
            assert_eq!(recorded.len(), sent, "{form}");
            assert_eq!(
                recorded[sent - 1].versioning_override,
                Some(pin(NEW_FORM, "b1")),
                "{form}"
            );
        }
        let route = Some(pin(NEW_FORM, "b1"));
        let answer = update(&grpc, change(route.clone(), None, &["versioning_override"])).await;
        assert_eq!(answer.versioning_override, route);
        assert_eq!(changes(&grpc, "").await.len(), 2, "{form}");
    }
}

#[tokio::test]
async fn auto_upgrade_in_the_older_field_is_recorded_each_time() {
    let (grpc, _) = deployment_queues().await;
    start(&grpc, None, None).await;
    let route = Some(RouteOverride {
        behavior: enums::VersioningBehavior::AutoUpgrade as i32,
        ..Default::default()
    });
    for sent in 1..=2 {
        let answer = update(&grpc, change(route.clone(), None, &["versioning_override"])).await;
        assert_eq!(answer.versioning_override, route);
        let recorded = changes(&grpc, "").await;
        assert_eq!(recorded.len(), sent);
        assert_eq!(
            recorded[sent - 1].versioning_override,
            Some(RouteOverride {
                r#override: Some(Route::AutoUpgrade(true)),
                ..Default::default()
            })
        );
    }
}

/// The new field wins over the older ones, and the pinned version over the deployment
/// (`ConvertOverrideToV32`, `common/worker_versioning/worker_versioning.go:1150-1183
/// @ v1.32.0`). The answer has them as they were sent.
#[tokio::test]
async fn fields_that_contradict_each_other_give_the_override_of_v1_32_0() {
    let chosen = pin(NEW_FORM, "b2");
    for sent in [
        RouteOverride {
            r#override: chosen.r#override.clone(),
            ..pin("pinned_version", "b1")
        },
        RouteOverride {
            r#override: chosen.r#override.clone(),
            behavior: enums::VersioningBehavior::AutoUpgrade as i32,
            ..Default::default()
        },
        RouteOverride {
            pinned_version: "d.b2".into(),
            ..pin("deployment", "b1")
        },
    ] {
        let (grpc, _) = deployment_queues().await;
        start(&grpc, None, None).await;
        let sent = Some(sent);
        let answer = update(&grpc, change(sent.clone(), None, &["versioning_override"])).await;
        assert_eq!(answer.versioning_override, sent);
        let [change] = &changes(&grpc, "").await[..] else {
            panic!("one change for {sent:?}")
        };
        assert_eq!(change.versioning_override, Some(chosen.clone()), "{sent:?}");
        let described = options_of(&grpc, "").await.0.unwrap();
        assert_eq!(described.r#override, chosen.r#override, "{sent:?}");

        // A start reads it the same way.
        let (grpc, _) = deployment_queues().await;
        start(&grpc, sent.clone(), None).await;
        let described = options_of(&grpc, "").await.0.unwrap();
        assert_eq!(described.r#override, chosen.r#override, "{sent:?}");
    }
}

/// A mask can name the two older fields in place of the whole override, and then takes the
/// whole one all the same (`updateworkflowoptions/api.go:219-235 @ v1.32.0`).
#[tokio::test]
async fn a_mask_of_the_two_older_fields_takes_the_whole_override() {
    let (grpc, _) = deployment_queues().await;
    start(&grpc, None, None).await;
    let route = Some(pin("deployment", "b1"));
    for sent in 1..=2 {
        let paths = [
            "versioning_override.behavior",
            "versioning_override.deployment",
        ];
        let answer = update(&grpc, change(route.clone(), None, &paths)).await;
        assert_eq!(answer.versioning_override, route);
        assert_eq!(changes(&grpc, "").await.len(), sent);
    }
    // One that names neither answers with the stored override.
    let answer = update(&grpc, change(route, Some(priority(2, "")), &["priority"])).await;
    assert_eq!(answer.versioning_override, Some(pin(NEW_FORM, "b1")));
}

/// A pin that names no version keeps the workflow on the one it is pinned to, and the answer
/// has that version filled in (`updateworkflowoptions/api.go:64-82 @ v1.32.0`).
#[tokio::test]
async fn a_pin_without_a_version_is_answered_with_the_one_it_keeps() {
    for older_fields in [false, true] {
        let (grpc, _) = deployment_queues().await;
        start(&grpc, Some(pin(NEW_FORM, "b1")), None).await;
        let mut route = pin(NEW_FORM, "b1");
        if older_fields {
            route.behavior = enums::VersioningBehavior::Pinned as i32;
        }
        let mut sent = route.clone();
        let Some(Route::Pinned(pinned)) = &mut sent.r#override else {
            unreachable!()
        };
        pinned.version = None;
        for count in 1..=2 {
            let answer = update(
                &grpc,
                change(Some(sent.clone()), None, &["versioning_override"]),
            )
            .await;
            assert_eq!(answer.versioning_override, Some(route.clone()));
            let recorded = changes(&grpc, "").await;
            assert_eq!(recorded.len(), if older_fields { count } else { 0 });
            assert!(
                recorded
                    .iter()
                    .all(|change| change.versioning_override == Some(pin(NEW_FORM, "b1")))
            );
        }
    }
}

/// The event has the options that hold after the change, not only the changed one
/// (`updateworkflowoptions/api.go:163-167`,
/// `service/history/historybuilder/event_factory.go:401-429 @ v1.32.0`).
#[tokio::test]
async fn the_event_names_both_options() {
    let named = |route: Option<RouteOverride>, priority: Option<Priority>| {
        (route.clone(), route.is_none(), priority)
    };
    for pinned in [false, true] {
        let (grpc, _) = deployment_queues().await;
        let mut route = pinned.then(|| pin(NEW_FORM, "b1"));
        start(&grpc, route.clone(), None).await;

        let mut key = Some(priority(2, "tenant"));
        update(&grpc, change(None, key.clone(), &["priority"])).await;
        let mut expected = vec![named(route.clone(), key.clone())];

        route = Some(pin(NEW_FORM, "b2"));
        update(&grpc, change(route.clone(), None, &["versioning_override"])).await;
        expected.push(named(route.clone(), key.clone()));

        update(
            &grpc,
            change(None, Some(priority(3, "")), &["priority.priority_key"]),
        )
        .await;
        key = Some(priority(3, "tenant"));
        expected.push(named(route, key.clone()));

        update(&grpc, change(None, None, &["versioning_override"])).await;
        expected.push(named(None, key));

        // One that changes nothing isn't recorded.
        update(
            &grpc,
            change(
                None,
                Some(priority(3, "tenant")),
                &["versioning_override", "priority"],
            ),
        )
        .await;

        // A mask that names the priority without a value really removes it, once. v1.32.0
        // answers the same, but records it each time and keeps the old one
        // (`service/history/workflow/mutable_state_impl.go:5939 @ v1.32.0`).
        for _ in 0..2 {
            let answer = update(&grpc, change(None, None, &["priority"])).await;
            assert_eq!(answer.priority, None);
            assert_eq!(options_of(&grpc, "").await.1, None);
        }
        expected.push(named(None, None));

        let recorded: Vec<_> = changes(&grpc, "")
            .await
            .into_iter()
            .map(|change| {
                (
                    change.versioning_override,
                    change.unset_versioning_override,
                    change.priority,
                )
            })
            .collect();
        assert_eq!(recorded, expected, "started with a pin: {pinned}");
    }
}

/// A start that attaches to the running workflow changes none of its options
/// (`service/history/api/startworkflow/api.go:731-741 @ v1.32.0`).
#[tokio::test]
async fn the_event_of_an_attached_start_names_no_option() {
    let (grpc, _) = deployment_queues().await;
    let run_id = start(&grpc, Some(pin(NEW_FORM, "b1")), Some(priority(2, ""))).await;
    let mut attach = start_request(WORKFLOW);
    attach.request_id = "attached".into();
    attach.workflow_id_conflict_policy = enums::WorkflowIdConflictPolicy::UseExisting as i32;
    attach.on_conflict_options = Some(OnConflictOptions {
        attach_request_id: true,
        ..Default::default()
    });
    let answer = grpc
        .start_workflow_execution(Request::new(attach))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.run_id, run_id);
    let [change] = &changes(&grpc, "").await[..] else {
        panic!("one attached request")
    };
    assert_eq!(change.attached_request_id, "attached");
    assert_eq!(change.versioning_override, None);
    assert!(!change.unset_versioning_override);
    assert_eq!(change.priority, None);
}

/// A run whose first workflow task is done, so that it can be reset to it.
async fn resettable(
    route: Option<RouteOverride>,
    priority: Option<Priority>,
) -> (WorkflowServiceGrpc, String) {
    let (grpc, _) = deployment_queues().await;
    let build = if route.is_some() { "b1" } else { "b2" };
    let run_id = start(&grpc, route, priority).await;
    let task = poll_workflow_on(&grpc, build, "first").await;
    complete_on(&grpc, task.task_token, build, vec![], false).await;
    (grpc, run_id)
}

/// Reset to the first workflow task. Returns the new run's ID.
async fn reset(
    grpc: &WorkflowServiceGrpc,
    run_id: &str,
    options: post_reset_operation::UpdateWorkflowOptions,
) -> Result<String, tonic::Status> {
    grpc.reset_workflow_execution(Request::new(
        workflowservice::ResetWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: run(run_id),
            workflow_task_finish_event_id: 4,
            reason: "options".into(),
            request_id: "reset".into(),
            post_reset_operations: vec![PostResetOperation {
                variant: Some(post_reset_operation::Variant::UpdateWorkflowOptions(
                    options,
                )),
            }],
            ..Default::default()
        },
    ))
    .await
    .map(|response| response.into_inner().run_id)
}

async fn options_of(
    grpc: &WorkflowServiceGrpc,
    run_id: &str,
) -> (Option<RouteOverride>, Option<Priority>) {
    let info = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: run(run_id),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .workflow_execution_info
        .unwrap();
    (
        info.versioning_info
            .and_then(|info| info.versioning_override),
        info.priority,
    )
}

/// The reset applies the options as an update does, the priority too
/// (`workflow_resetter.go:1393-1406 @ v1.32.0`).
#[tokio::test]
async fn a_reset_applies_the_priority_that_it_brings() {
    let before = Some(priority(4, "tenant"));
    for (options, expected, routed) in [
        (
            change(None, Some(priority(2, "")), &["priority"]),
            Some(priority(2, "")),
            false,
        ),
        (
            change(None, Some(priority(2, "")), &["priority.priority_key"]),
            Some(priority(2, "tenant")),
            false,
        ),
        (
            change(
                Some(pin(NEW_FORM, "b1")),
                Some(priority(2, "other")),
                &["versioning_override", "priority"],
            ),
            Some(priority(2, "other")),
            true,
        ),
        // Named without a value it is removed, as an update removes it.
        (change(None, None, &["priority"]), None, false),
    ] {
        let paths = options.update_mask.clone().unwrap().paths;
        let (grpc, base) = resettable(None, before.clone()).await;
        let new = reset(&grpc, &base, options).await.unwrap();
        let (route, key) = options_of(&grpc, &new).await;
        assert_eq!(key, expected, "{paths:?}");
        assert_eq!(route.is_some(), routed, "{paths:?}");
        assert_eq!(options_of(&grpc, &base).await.1, before);
        let [change] = &changes(&grpc, &new).await[..] else {
            panic!("one change of the new run: {paths:?}")
        };
        assert_eq!(change.priority, expected, "{paths:?}");
        assert_eq!(change.unset_versioning_override, !routed, "{paths:?}");
    }
}

/// Unlike an update, a reset doesn't check the priority
/// (`workflow_resetter.go:1393-1406 @ v1.32.0`; the update does,
/// `service/frontend/workflow_handler.go:7093 @ v1.32.0`).
#[tokio::test]
async fn a_reset_takes_a_priority_that_an_update_refuses() {
    let light = Priority {
        fairness_weight: -1.0,
        ..Default::default()
    };
    for unsound in [priority(-1, ""), light] {
        let (grpc, base) = resettable(None, None).await;
        let options = change(None, Some(unsound.clone()), &["priority"]);
        let new = reset(&grpc, &base, options).await.unwrap();
        assert_eq!(options_of(&grpc, &new).await.1, Some(unsound));
        let task = poll_workflow_on(&grpc, "b2", "the new run's first").await;
        assert_eq!(task.workflow_execution, run(&new));
    }
}

#[tokio::test]
async fn a_reset_records_an_equal_override_only_in_the_older_fields() {
    for form in [NEW_FORM].into_iter().chain(OLDER_FORMS) {
        let (grpc, base) = resettable(Some(pin(NEW_FORM, "b1")), None).await;
        let options = change(Some(pin(form, "b1")), None, &["versioning_override"]);
        let new = reset(&grpc, &base, options).await.unwrap();
        let recorded = changes(&grpc, &new).await;
        assert_eq!(recorded.len(), usize::from(form != NEW_FORM), "{form}");
        assert!(
            recorded
                .iter()
                .all(|change| change.versioning_override == Some(pin(NEW_FORM, "b1"))),
            "{form}"
        );
    }
}

/// The override is checked against the task queue whatever the mask names
/// (`service/history/api/resetworkflow/api.go:79-84, 272-301 @ v1.32.0`).
#[tokio::test]
async fn a_reset_refuses_an_absent_version_that_its_mask_leaves_out() {
    for form in [NEW_FORM, "pinned_version"] {
        for paths in [&["priority"][..], &["versioning_override"]] {
            let (grpc, base) = resettable(None, None).await;
            let options = change(Some(override_of(form)), Some(priority(2, "")), paths);
            let refused = reset(&grpc, &base, options).await.unwrap_err();
            assert_eq!(refused.code(), Code::FailedPrecondition, "{form} {paths:?}");
            assert_eq!(refused.message(), VERSION_NOT_IN_QUEUE);
        }
    }
}
