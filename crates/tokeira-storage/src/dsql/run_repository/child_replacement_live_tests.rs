//! Guarded pair contracts on an operator-selected disposable DSQL database.
//! These open no connection unless the live suite's database gate is present.

use super::{super::bulk_write_tests::Fixture, *};
use crate::{
    DeliveryGuard, ExecutionHomeFence, LeaseOutcome, LeaseRepository, RecoveryError,
    bulk_write_tests::delete_and_purge,
    child_replacement_test_support::{assert_applied, close, close_source, seed},
};
use tokeira_kernel::limits::RunGrowthLimits;

#[tokio::test]
async fn child_replacement_live_all_or_nothing() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let (_, old, closing, successor, guard) = seed(repo).await?;
    let child = successor.next_state.run_key;
    let history = repo.read_history(old.run_key, 0, 100).await?;
    // A run's first write skips the state checks, as in v1.32.0, but every write's
    // history batch is checked. The close is written first, so this refuses the
    // child after the close is staged (`common/persistence/history_manager.go:362-373
    // @ v1.32.0`).
    let mut refused = successor.clone();
    refused.growth_limits = Some(RunGrowthLimits {
        transaction_size: 1,
        ..RunGrowthLimits::default()
    });
    assert!(
        repo.commit_outbound_transition_pair(
            old.run_key,
            closing.clone(),
            child,
            refused,
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced
        )
        .await
        .is_err()
    );
    assert_eq!(
        repo.load_run(old.run_key).await?,
        LoadedRun::Existing(old.clone())
    );
    assert_eq!(repo.load_run(child).await?, LoadedRun::Absent);
    assert_eq!(repo.read_history(old.run_key, 0, 100).await?, history);
    assert_eq!(
        repo.find_latest_run(old.namespace_id, &old.workflow_id)
            .await?,
        Some(old.run_key)
    );
    assert!(matches!(
        repo.commit_outbound_transition_pair(
            old.run_key,
            closing,
            child,
            successor,
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced
        )
        .await?,
        PairCommitResult::Applied { .. }
    ));
    assert_applied(repo, &old, child).await
}

#[tokio::test]
async fn child_replacement_live_duplicate() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let (source, old, closing, successor, guard) = seed(repo).await?;
    let child = successor.next_state.run_key;
    assert!(matches!(
        repo.commit_outbound_transition_pair(
            old.run_key,
            closing.clone(),
            child,
            successor.clone(),
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced
        )
        .await?,
        PairCommitResult::Applied { .. }
    ));
    close_source(repo, &source).await?;
    let old_history = repo.read_history(old.run_key, 0, 100).await?;
    let child_history = repo.read_history(child, 0, 100).await?;
    assert_eq!(
        repo.commit_outbound_transition_pair(
            old.run_key,
            closing,
            child,
            successor,
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced
        )
        .await?,
        PairCommitResult::Duplicate
    );
    assert_eq!(repo.read_history(old.run_key, 0, 100).await?, old_history);
    assert_eq!(repo.read_history(child, 0, 100).await?, child_history);
    assert_applied(repo, &old, child).await
}

#[tokio::test]
async fn child_replacement_live_moved_pointer() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let (_, old, closing, successor, guard) = seed(repo).await?;
    let child = successor.next_state.run_key;
    let contender = RunKey::new();
    sqlx::query("UPDATE current_execution SET run_key=$2 WHERE key=$1")
        .bind(DsqlRunRepository::current_execution_key(
            old.namespace_id,
            &old.workflow_id,
        ))
        .bind(contender.0)
        .execute(&fixture.pool)
        .await?;
    let history = repo.read_history(old.run_key, 0, 100).await?;
    assert!(
        repo.commit_outbound_transition_pair(
            old.run_key,
            closing,
            child,
            successor,
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced
        )
        .await
        .is_err()
    );
    assert_eq!(
        repo.load_run(old.run_key).await?,
        LoadedRun::Existing(old.clone())
    );
    assert_eq!(repo.load_run(child).await?, LoadedRun::Absent);
    assert_eq!(repo.read_history(old.run_key, 0, 100).await?, history);
    assert_eq!(
        repo.find_latest_run(old.namespace_id, &old.workflow_id)
            .await?,
        Some(contender)
    );
    Ok(())
}

#[tokio::test]
async fn child_replacement_live_source_close_conflicts_with_guard_read() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let (source, old, closing, successor, guard) = seed(repo).await?;
    let child = successor.next_state.run_key;
    let mut pair = checked_pair(&fixture, closing, successor, guard, WriteFence::Unfenced).await?;
    // DSQL permits this writer to finish; the earlier non-key guard read must
    // then invalidate the destination transaction at COMMIT, not admit a child.
    close_source(repo, &source).await?;
    stage_pair(&mut pair).await?;
    assert!(matches!(
        classify(pair.commit().await)?,
        PairCommitResult::Conflict { .. }
    ));
    assert_eq!(
        repo.load_run(old.run_key).await?,
        LoadedRun::Existing(old.clone())
    );
    assert_eq!(repo.load_run(child).await?, LoadedRun::Absent);
    assert_eq!(
        repo.find_latest_run(old.namespace_id, &old.workflow_id)
            .await?,
        Some(old.run_key)
    );
    Ok(())
}

// The races pause where production's boxed execute_pair would continue.
// Keep both futures and the pair held across the pause off the test stack.
fn checked_pair(
    fixture: &Fixture,
    closing: Transition,
    successor: Transition,
    guard: DeliveryGuard,
    fence: WriteFence,
) -> impl Future<Output = Result<Box<SqlPair<'static>>>> {
    Box::pin(async move {
        let mut pair = Box::new(SqlPair {
            tx: fixture.pool.begin().await?,
            wakes: Arc::default(),
            written: Written::default(),
            closing_state: closing.next_state.clone(),
            successor_state: successor.next_state.clone(),
            closing,
            successor,
            home: ShardId(0),
            fence: fence.clone(),
            partitions: 1,
            shard_count: 1,
            guard: Some((guard, fence)),
            prior_history_size: 0,
            prior_state_parts: None,
            prior_derived: None,
        });
        pair.fence().await?;
        assert!(pair.check_guard().await?.is_none());
        Ok(pair)
    })
}

fn stage_pair(pair: &mut SqlPair<'_>) -> impl Future<Output = Result<()>> {
    Box::pin(async move {
        assert!(pair.check_closing().await?.is_none());
        assert!(pair.check_successor().await?.is_none());
        assert!(pair.check_pointer().await?.is_none());
        pair.write_closing().await?;
        pair.write_successor().await?;
        Ok(())
    })
}

// A losing replacement must select the winning independent run before retrying.
#[tokio::test]
async fn child_replacement_live_race_reselects_independent_incumbent() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let (_, old, closing, successor, guard) = seed(repo).await?;
    let child = successor.next_state.run_key;
    let mut held = checked_pair(
        &fixture,
        closing.clone(),
        successor.clone(),
        guard,
        WriteFence::Unfenced,
    )
    .await?;
    stage_pair(&mut held).await?;
    let mut independent = crate::atomic_successors_test_support::start();
    independent.next_state.namespace_id = old.namespace_id;
    independent.next_state.workflow_id = old.workflow_id.clone();
    let winner = independent.next_state.run_key;
    let mut other_close = closing.clone();
    other_close.request_dedupe_ops[0].request_id = RequestId(format!("contender-{}", winner.0));
    assert!(matches!(
        repo.commit_transition_pair(
            old.run_key,
            other_close,
            winner,
            independent,
            WriteFence::Unfenced
        )
        .await?,
        PairCommitResult::Applied { .. }
    ));
    assert!(matches!(
        classify(held.commit().await)?,
        PairCommitResult::Conflict { .. }
    ));
    assert_eq!(repo.load_run(child).await?, LoadedRun::Absent);
    let history = repo.read_history(old.run_key, 0, 100).await?;
    assert!(!history.is_empty());
    let obsolete = repo
        .commit_outbound_transition_pair(
            old.run_key,
            closing,
            child,
            successor.clone(),
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced,
        )
        .await
        .expect_err("old selection must fail");
    assert!(matches!(
        obsolete.downcast_ref::<RecoveryError>(),
        Some(RecoveryError::Obsolete)
    ));
    let current = repo
        .find_latest_run(old.namespace_id, &old.workflow_id)
        .await?;
    assert_eq!(current, Some(winner));
    let LoadedRun::Existing(incumbent) = repo.load_run(winner).await? else {
        panic!("winning run missing");
    };
    assert!(incumbent.is_open() && incumbent.parent_run_key.is_none());
    let retry = DeliveryGuard::CurrentOperation {
        incarnation: guard.operation().expect("child operation"),
        expected_current: current,
    };
    assert!(matches!(
        repo.commit_outbound_transition_pair(
            winner,
            close(&incumbent),
            child,
            successor,
            retry,
            WriteFence::Unfenced,
            WriteFence::Unfenced
        )
        .await?,
        PairCommitResult::Applied { .. }
    ));
    assert_applied(repo, &incumbent, child).await?;
    assert_eq!(repo.read_history(old.run_key, 0, 100).await?, history);
    fixture.store.shutdown().await
}

// A lost reply remains provable after the incumbent is deleted and its replacement closes.
#[tokio::test]
async fn child_replacement_live_retry_after_deletion_and_child_close() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let (source, old, closing, successor, guard) = seed(repo).await?;
    let child = successor.next_state.run_key;
    let PairCommitResult::Applied {
        closing_state,
        successor_state,
    } = repo
        .commit_outbound_transition_pair(
            old.run_key,
            closing.clone(),
            child,
            successor.clone(),
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced,
        )
        .await?
    else {
        panic!("replacement refused")
    };
    delete_and_purge(&fixture, &closing_state).await;
    assert_eq!(repo.load_run(old.run_key).await?, LoadedRun::Absent);
    // A third request must have its own workflow-scoped ID or it would
    // overwrite the receipt for the first termination.
    let mut end = close(&successor_state);
    end.request_dedupe_ops[0].request_id = RequestId(format!("close-{}", child.0));
    assert!(matches!(
        repo.commit_transition(child, end, WriteFence::Unfenced)
            .await?,
        CommitResult::Applied { .. }
    ));
    let history = repo.read_history(child, 0, 100).await?;
    assert!(matches!(
        history.last().map(|e| &e.kind),
        Some(tokeira_kernel::HistoryEventKind::WorkflowExecutionTerminated { .. })
    ));
    assert_eq!(
        repo.commit_outbound_transition_pair(
            old.run_key,
            closing,
            child,
            successor,
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced
        )
        .await?,
        PairCommitResult::Duplicate
    );
    assert_eq!(repo.load_run(old.run_key).await?, LoadedRun::Absent);
    assert_eq!(repo.read_history(child, 0, 100).await?, history);
    assert_eq!(
        repo.load_run(source.run_key).await?,
        LoadedRun::Existing(source)
    );
    assert_eq!(
        repo.find_latest_run(old.namespace_id, &old.workflow_id)
            .await?,
        Some(child)
    );
    fixture.store.shutdown().await
}

// A takeover aborts both staged writes and only the new lease can publish the pair.
#[tokio::test]
async fn child_replacement_live_takeover_fences_both_writes() -> Result<()> {
    let Some(fixture) = Fixture::connect().await? else {
        return Ok(());
    };
    let repo = fixture.store.run_repository();
    let (_, old, closing, successor, guard) = seed(repo).await?;
    let child = successor.next_state.run_key;
    let home = ShardId(0);
    let acquire = |owner: &str| repo.try_acquire_bundle(home, owner.to_owned(), "fixture".into());
    let LeaseOutcome::Acquired { epoch } = acquire("original").await? else {
        bail!("fixture home busy")
    };
    let fence = |owner: &str, epoch| {
        WriteFence::Lease(ExecutionHomeFence {
            home,
            owner: owner.to_owned(),
            epoch,
        })
    };
    let prior = fence("original", epoch);
    let mut held = checked_pair(
        &fixture,
        closing.clone(),
        successor.clone(),
        guard,
        prior.clone(),
    )
    .await?;
    stage_pair(&mut held).await?;
    assert!(matches!(
        repo.relinquish_bundle(home, "original".into(), epoch)
            .await?,
        LeaseOutcome::Acquired { .. }
    ));
    let LeaseOutcome::Acquired { epoch: new_epoch } = acquire("next").await? else {
        bail!("takeover refused")
    };
    assert!(new_epoch.0 > epoch.0);
    assert!(matches!(
        classify(held.commit().await)?,
        PairCommitResult::Conflict { .. }
    ));
    let current = fence("next", new_epoch);
    for (source, destination) in [(prior.clone(), current.clone()), (current.clone(), prior)] {
        let error = repo
            .commit_outbound_transition_pair(
                old.run_key,
                closing.clone(),
                child,
                successor.clone(),
                guard,
                source,
                destination,
            )
            .await
            .expect_err("former owner cannot publish");
        assert!(error.downcast_ref::<LeaseFenceLost>().is_some());
        assert_eq!(
            repo.load_run(old.run_key).await?,
            LoadedRun::Existing(old.clone())
        );
        assert_eq!(repo.load_run(child).await?, LoadedRun::Absent);
        assert_eq!(
            repo.find_latest_run(old.namespace_id, &old.workflow_id)
                .await?,
            Some(old.run_key)
        );
    }
    assert!(matches!(
        repo.commit_outbound_transition_pair(
            old.run_key,
            closing,
            child,
            successor,
            guard,
            current.clone(),
            current
        )
        .await?,
        PairCommitResult::Applied { .. }
    ));
    assert_applied(repo, &old, child).await?;
    assert!(matches!(
        repo.relinquish_bundle(home, "next".into(), new_epoch)
            .await?,
        LeaseOutcome::Acquired { .. }
    ));
    fixture.store.shutdown().await
}
