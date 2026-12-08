//! Guarded pair contracts on an operator-selected disposable DSQL database.
//! These open no connection unless the live suite's database gate is present.

use super::{super::bulk_write_tests::Fixture, *};
use crate::child_replacement_test_support::{assert_applied, close_source, seed};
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
    // A run's first write skips the state checks, as in v1.31.0, but every write's
    // history batch is checked. The close is written first, so this refuses the
    // child after the close is staged (`common/persistence/history_manager.go:362-373
    // @ v1.31.0`).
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
    let mut pair = SqlPair {
        tx: fixture.pool.begin().await?,
        closing_state: closing.next_state.clone(),
        successor_state: successor.next_state.clone(),
        closing,
        successor,
        home: ShardId(0),
        fence: WriteFence::Unfenced,
        partitions: 1,
        shard_count: 1,
        guard: Some((guard, WriteFence::Unfenced)),
        prior_history_size: 0,
        prior_state_parts: None,
        prior_derived: None,
    };
    pair.fence().await?;
    assert!(pair.check_guard().await?.is_none());
    // DSQL permits this writer to finish; the earlier non-key guard read must
    // then invalidate the destination transaction at COMMIT, not admit a child.
    close_source(repo, &source).await?;
    assert!(pair.check_closing().await?.is_none());
    assert!(pair.check_successor().await?.is_none());
    assert!(pair.check_pointer().await?.is_none());
    pair.write_closing().await?;
    pair.write_successor().await?;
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
