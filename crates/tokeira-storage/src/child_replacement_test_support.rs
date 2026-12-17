//! Shared destination pairs keep memory and live DSQL assertions on the same inputs.

use crate::{
    CommitResult, DeliveryGuard, RunRepository, WriteFence,
    memory::projection_accumulator_tests::applied,
};
use tokeira_kernel::{
    BasicKernel, ChildWorkflowState, Command, Kernel, LoadedRun, ParentClosePolicy,
    TerminateRequest, Transition, WorkflowState,
};
use tokeira_types::{RequestContext, RunKey, WorkflowId, WorkflowType};

/// A live source initiation, unrelated incumbent and a fully prepared child pair.
pub(crate) async fn seed(
    repo: &dyn RunRepository,
) -> anyhow::Result<(
    WorkflowState,
    WorkflowState,
    Transition,
    Transition,
    DeliveryGuard,
)> {
    let mut source = crate::atomic_successors_test_support::start();
    let target_id = WorkflowId(format!("child-{}", source.next_state.run_key.0));
    source.next_state.children.insert(
        target_id.clone(),
        ChildWorkflowState {
            child_workflow_id: target_id.clone(),
            namespace_id: source.next_state.namespace_id,
            namespace: None,
            workflow_type: WorkflowType("child".into()),
            header: None,
            child_run_id: None,
            initiated_event_id: 1,
            started_event_id: None,
            parent_close_policy: ParentClosePolicy::Terminate,
        },
    );
    let source = applied(
        repo.commit_transition(source.next_state.run_key, source, WriteFence::Unfenced)
            .await?,
    );
    let mut incumbent = crate::atomic_successors_test_support::start();
    incumbent.next_state.namespace_id = source.namespace_id;
    incumbent.next_state.workflow_id = target_id.clone();
    let incumbent = applied(
        repo.commit_transition(
            incumbent.next_state.run_key,
            incumbent,
            WriteFence::Unfenced,
        )
        .await?,
    );
    let mut successor = crate::atomic_successors_test_support::start();
    successor.next_state.namespace_id = source.namespace_id;
    successor.next_state.workflow_id = target_id;
    successor.next_state.parent_run_key = Some(source.run_key);
    successor.next_state.parent_workflow_id = Some(source.workflow_id.clone());
    successor.next_state.parent_initiated_event_id = 1;
    successor
        .request_dedupe_ops
        .push(tokeira_kernel::RequestDedupeOp {
            request_id: tokeira_types::RequestId(format!(
                "child-start:{}",
                successor.next_state.run_id.0
            )),
        });
    let closing = close(&incumbent);
    let row = crate::derive_operations(&source, tokeira_types::ShardId(0))?.remove(0);
    let guard = DeliveryGuard::ChildStart {
        incarnation: row.incarnation,
        expected_current: Some(incumbent.run_key),
    };
    Ok((source, incumbent, closing, successor, guard))
}

/// Close a source or incumbent through the same kernel transition as the runtime.
pub(crate) fn close(state: &WorkflowState) -> Transition {
    BasicKernel
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::Terminate(TerminateRequest {
                first_execution_run_id: None,
                reason: "test close".into(),
                details: None,
                identity: "test".into(),
                links: Vec::new(),
                request: RequestContext::unattributed(state.started_at),
                now: state.started_at,
            }),
        )
        .unwrap()
}

/// Assert the two histories and current pointer agree after publication.
pub(crate) async fn assert_applied(
    repo: &dyn RunRepository,
    old: &WorkflowState,
    new: RunKey,
) -> anyhow::Result<()> {
    assert!(matches!(repo.load_run(old.run_key).await?, LoadedRun::Existing(s) if !s.is_open()));
    assert!(matches!(repo.load_run(new).await?, LoadedRun::Existing(s) if s.is_open()));
    assert_eq!(
        repo.find_latest_run(old.namespace_id, &old.workflow_id)
            .await?,
        Some(new)
    );
    assert!(!repo.read_history(new, 0, 10).await?.is_empty());
    Ok(())
}

/// Retire the initiation independently of destination publication.
pub(crate) async fn close_source(
    repo: &dyn RunRepository,
    source: &WorkflowState,
) -> anyhow::Result<()> {
    assert!(matches!(
        repo.commit_transition(source.run_key, close(source), WriteFence::Unfenced)
            .await?,
        CommitResult::Applied { .. }
    ));
    Ok(())
}
