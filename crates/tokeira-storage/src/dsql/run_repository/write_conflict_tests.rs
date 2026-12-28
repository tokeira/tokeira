//! A serialization failure on the first reads of a fenced write. DSQL gives it
//! to the first statement after another session changed the schema, when the
//! write has changed nothing, so its caller must be able to try again.

use tokeira_types::{RunKey, ShardEpoch, ShardId, TransitionSeq};

use super::{
    DsqlRunRepository,
    control_permit_tests::{Fault, HOME_EPOCH, HOME_OWNER, scripted_store},
    tests::sample_transition,
};
use crate::{
    CommitResult, DeleteRunRequest, DeleteRunResult, ExecutionHomeFence, LeaseFenceLost,
    RunRepository, WriteFence,
};

fn fence(home: ShardId) -> WriteFence {
    WriteFence::Lease(ExecutionHomeFence {
        home,
        owner: HOME_OWNER.to_owned(),
        epoch: ShardEpoch(HOME_EPOCH.unsigned_abs()),
    })
}

/// Commit a transition of a run that the store doesn't have, as the runtime
/// does it. Without a fault its sequence check refuses it.
async fn commit(repo: &DsqlRunRepository) -> anyhow::Result<CommitResult> {
    let mut transition = sample_transition(RunKey::new());
    transition.expected_seq = TransitionSeq(3);
    let state = &transition.next_state;
    let home = tokeira_types::execution_home_bundle(
        state.namespace_id.0.as_bytes(),
        state.workflow_id.0.as_bytes(),
        repo.shard_count,
    );
    repo.commit_transition_for_bundle(state.run_key, home, transition, fence(home))
        .await
}

async fn delete(repo: &DsqlRunRepository) -> anyhow::Result<DeleteRunResult> {
    let home = ShardId(0);
    let request = DeleteRunRequest {
        expected_seq: TransitionSeq(3),
        deleted_at: time::OffsetDateTime::UNIX_EPOCH,
    };
    repo.delete_run_for_bundle(RunKey::new(), home, request, fence(home))
        .await
}

async fn commit_conflicts(statement: &'static str, statements: &[&str]) {
    let (store, script) = scripted_store(Fault::SchemaConflict(statement)).await;
    let result = commit(store.run_repository()).await;
    assert!(
        matches!(&result, Ok(CommitResult::Conflict { reason }) if reason == "DSQL serialization conflict"),
        "{result:?}"
    );
    script.check_failed_transactions(statements);
}

async fn delete_conflicts(statement: &'static str, statements: &[&str]) {
    let (store, script) = scripted_store(Fault::SchemaConflict(statement)).await;
    let result = delete(store.run_repository()).await;
    assert!(
        matches!(&result, Ok(DeleteRunResult::Conflict { reason }) if reason == "DSQL serialization conflict"),
        "{result:?}"
    );
    script.check_failed_transactions(statements);
}

#[tokio::test]
async fn a_commit_whose_fence_read_conflicts_reports_the_conflict() {
    commit_conflicts("home_fence", &["BEGIN", "home_fence"]).await;
}

#[tokio::test]
async fn a_commit_whose_lock_read_conflicts_reports_the_conflict() {
    commit_conflicts("run_lock", &["BEGIN", "home_fence", "run_lock"]).await;
}

/// The owner of a run repeats a conflicting commit at once. The pool hands out
/// the connection that came back last, so the repeat has the new catalog,
/// though every other connection would still refuse it.
#[tokio::test]
async fn a_commit_that_is_repeated_meets_a_schema_change_once() {
    let (store, script) = scripted_store(Fault::SchemaChanges(1)).await;
    let mut reasons = Vec::new();
    for _ in 0..2 {
        match commit(store.run_repository()).await.unwrap() {
            CommitResult::Conflict { reason } => reasons.push(reason),
            other => panic!("the run doesn't exist: {other:?}"),
        }
    }
    assert_eq!(reasons[0], "DSQL serialization conflict");
    assert!(reasons[1].starts_with("expected seq"), "{reasons:?}");
    assert_eq!(script.refused(), 1);
}

#[tokio::test]
async fn a_deletion_whose_fence_read_conflicts_reports_the_conflict() {
    delete_conflicts("home_fence", &["BEGIN", "home_fence"]).await;
}

#[tokio::test]
async fn a_deletion_whose_lock_read_conflicts_reports_the_conflict() {
    delete_conflicts("run_lock", &["BEGIN", "home_fence", "run_lock"]).await;
}

#[tokio::test]
async fn a_write_that_reaches_its_own_checks_answers_as_before() {
    let (store, _) = scripted_store(Fault::None).await;
    let result = commit(store.run_repository()).await.unwrap();
    assert!(
        matches!(&result, CommitResult::Conflict { reason } if reason.starts_with("expected seq")),
        "{result:?}"
    );
    let result = delete(store.run_repository()).await.unwrap();
    assert_eq!(result, DeleteRunResult::NotFound);
}

#[tokio::test]
async fn a_lost_fence_is_no_conflict() {
    let (store, script) = scripted_store(Fault::Fenced).await;
    let error = commit(store.run_repository()).await.unwrap_err();
    assert!(error.is::<LeaseFenceLost>(), "{error:?}");
    let error = delete(store.run_repository()).await.unwrap_err();
    assert!(error.is::<LeaseFenceLost>(), "{error:?}");
    script.check_failed_transactions(&["BEGIN", "home_fence", "BEGIN", "home_fence"]);
}

#[tokio::test]
async fn another_database_error_on_the_fence_read_stays_an_error() {
    let (store, _) = scripted_store(Fault::Catalog("home_fence")).await;
    let error = commit(store.run_repository()).await.unwrap_err();
    assert!(error.is::<sqlx::Error>(), "{error:?}");
    // A connection fails once, so the deletion takes a store of its own.
    let (store, _) = scripted_store(Fault::Catalog("home_fence")).await;
    let error = delete(store.run_repository()).await.unwrap_err();
    assert!(error.is::<sqlx::Error>(), "{error:?}");
}
