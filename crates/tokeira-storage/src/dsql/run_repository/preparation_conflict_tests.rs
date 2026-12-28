//! The steps of a reset's publication, and the repair of a run's outbound rows,
//! run again after a serialization failure. Each says nothing of a conflict to
//! its caller, so without the repeat a reset would answer INTERNAL.

use tokeira_kernel::Transition;
use tokeira_types::{RunKey, ShardEpoch};

use super::{
    DsqlRunRepository,
    bulk_write::PURGE_TABLES,
    control_permit_tests::{Fault, HOME_EPOCH, HOME_OWNER, scripted_store},
    tests::sample_transition,
};
use crate::{
    ConflictsExhausted, ExecutionHomeFence, LeaseFenceLost, PreparationToken, RunPreparation,
    RunRepository, WriteFence,
};

/// The phase of a preparation whose removal has begun.
const PURGING: i16 = 3;

#[derive(Clone, Copy, Debug)]
enum Step {
    Prepare,
    Publish,
    Abandon,
    Complete,
    RepairOutbound,
}

const STEPS: [Step; 5] = [
    Step::Prepare,
    Step::Publish,
    Step::Abandon,
    Step::Complete,
    Step::RepairOutbound,
];

/// A run to prepare, the fence of its home, and the token of its preparation.
fn prepared(repo: &DsqlRunRepository) -> (Transition, WriteFence, PreparationToken) {
    let mut transition = sample_transition(RunKey::new());
    let state = &mut transition.next_state;
    state.run_key = RunKey::derive(state.namespace_id, &state.workflow_id, state.run_id);
    let home = tokeira_types::execution_home_bundle(
        state.namespace_id.0.as_bytes(),
        state.workflow_id.0.as_bytes(),
        repo.shard_count,
    );
    let fence = WriteFence::Lease(ExecutionHomeFence {
        home,
        owner: HOME_OWNER.to_owned(),
        epoch: ShardEpoch(HOME_EPOCH.unsigned_abs()),
    });
    let token = PreparationToken::new(state, home, &[]);
    (transition, fence, token)
}

async fn run(step: Step, repo: &DsqlRunRepository) -> anyhow::Result<()> {
    let (transition, fence, token) = prepared(repo);
    match step {
        Step::Prepare => {
            let preparation = Box::new(RunPreparation {
                request_key: "reset".to_owned(),
                expected_current: None,
                participants: Vec::new(),
                new_run: Box::new(transition),
                successor_intent: None,
            });
            repo.prepare_run_publication(preparation, fence)
                .await
                .map(drop)
        }
        Step::Publish => repo.publish_prepared_run(token, fence).await.map(drop),
        Step::Abandon => repo.abandon_prepared_run(token, fence).await.map(drop),
        Step::Complete => repo.complete_run_preparation(token, fence).await.map(drop),
        Step::RepairOutbound => {
            repo.reconcile_outbound_run(token.home, token.target_run, fence)
                .await
        }
    }
}

#[tokio::test]
async fn a_step_whose_fence_read_conflicts_runs_again() {
    let mut gave_up = Vec::new();
    for step in STEPS {
        let (store, _) = scripted_store(Fault::SchemaConflict("home_fence")).await;
        // The repeat reads the fence again and finds the home with a new owner.
        let error = run(step, store.run_repository()).await.unwrap_err();
        if !error.is::<LeaseFenceLost>() {
            gave_up.push((step, error));
        }
    }
    assert!(gave_up.is_empty(), "{gave_up:#?}");
}

#[tokio::test]
async fn a_step_that_is_always_refused_ends_after_five_tries_and_says_so() {
    let mut failed = Vec::new();
    for step in STEPS {
        let (store, script) = scripted_store(Fault::SchemaChanges(u32::MAX)).await;
        let error = run(step, store.run_repository()).await.unwrap_err();
        if !ConflictsExhausted::in_chain(&error) || script.refused() != 5 {
            failed.push((step, error, script.refused()));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

/// A step can have committed a part of its work when a later transaction is
/// refused. The repeat begins with the first one again and goes to the end.
#[tokio::test]
async fn an_abandoned_preparation_is_removed_after_a_conflict_halfway() {
    let (plain, _) = scripted_store(Fault::None).await;
    let (_, fence, token) = prepared(plain.run_repository());
    let record = [
        token.id.as_bytes().to_vec(),
        b"reset".to_vec(),
        token.target_run.0.as_bytes().to_vec(),
        token.run_id.0.as_bytes().to_vec(),
        postcard::to_allocvec(&token.started_at).unwrap(),
        DsqlRunRepository::shard_id_to_uuid(token.home)
            .as_bytes()
            .to_vec(),
        token.generation.as_bytes().to_vec(),
        PURGING.to_be_bytes().to_vec(),
        1_i32.to_be_bytes().to_vec(),
        token.manifest_digest.to_vec(),
        Vec::new(),
        1_i32.to_be_bytes().to_vec(),
    ];
    let (store, script) = scripted_store(Fault::PurgeConflict(Box::new(record))).await;
    let removed = store
        .run_repository()
        .abandon_prepared_run(token, fence)
        .await;
    assert!(matches!(removed, Ok(true)), "{removed:?}");
    // The first transaction twice, the refused one, one for each table of the
    // run, and the last one.
    assert_eq!(script.count("home_fence"), PURGE_TABLES.len() + 4);
}
