//! Shared contracts for reading one history event, its batch or its writing
//! transition, run against the in-memory store in the default suite and against an
//! ephemeral Aurora DSQL cluster in the live suite.
//!
//! An activity start reads its ActivityTaskScheduled event with
//! [`RunRepository::read_history_event`], one lookup that returns the batch holding
//! the event. Each case reads every event of a history, and the ids around it, one
//! at a time, so an event that opens a batch, one in its middle and one that closes
//! it are all read, each alone and with its whole batch. Reset uses the transition
//! sequence to distinguish an initiation in the copied prefix from one committed
//! after the fork.

use proptest::prelude::*;
use tokeira_kernel::LoadedRun;
use tokeira_types::{RunId, RunKey, TransitionSeq};

use crate::{
    InMemoryStore, RunRepository,
    bulk_write_tests::{Backend, commit_base, materialize, signal, timer},
    write_budget::{MAX_BYTES_PER_TRANSACTION, MAX_RESET_BATCH_BYTES},
};

/// Read each event of `run_key`'s history by its id, and the ids just outside it:
/// each id finds exactly its event and the batch that holds it, and an id the
/// history doesn't hold finds neither.
pub(crate) async fn assert_each_event_reads(backend: &impl Backend, run_key: RunKey) {
    let history = backend
        .repo()
        .read_history_to_end(run_key, 0)
        .await
        .expect("reads the history");
    let last = history.last().map_or(0, |event| event.event_id);
    let mut batches = Vec::new();
    for batch in backend
        .history_batches(run_key)
        .await
        .expect("lists the batches")
    {
        let first = batches
            .last()
            .map_or(0, |range: &std::ops::Range<usize>| range.end);
        batches.push(first..first + batch.events);
    }
    for event_id in -1..=last + 2 {
        let batch = usize::try_from(event_id - 1)
            .ok()
            .and_then(|index| batches.iter().find(|batch| batch.contains(&index)))
            .map_or(Vec::new(), |batch| history[batch.clone()].to_vec());
        assert_eq!(
            backend
                .repo()
                .read_history_batch(run_key, event_id)
                .await
                .expect("reads the batch"),
            batch,
            "the batch of event {event_id} in a history of {last}"
        );
        let expected = usize::try_from(event_id - 1)
            .ok()
            .and_then(|index| history.get(index))
            .cloned();
        assert_eq!(
            backend
                .repo()
                .read_history_event(run_key, event_id)
                .await
                .expect("reads the event"),
            expected,
            "event {event_id} of a history of {last}"
        );
    }
}

/// Batches of one event and of several, written a commit at a time.
pub(crate) async fn read_from_batches_of_any_size(backend: &impl Backend) {
    let chunks = vec![
        vec![signal(0, 16)],
        (1..4).map(timer).collect(),
        vec![signal(1, 16)],
        (4..9).map(timer).collect(),
    ];
    let (base, _) = commit_base(backend, chunks).await;
    assert_each_event_reads(backend, base.run_key).await;
}

/// A reset successor's copied history, cut into batches of up to 512 KiB that each
/// hold several events.
pub(crate) async fn read_from_a_reset_successors_copied_batches(backend: &impl Backend) {
    let chunks = (0..12).map(|index| vec![signal(index, 100_000)]).collect();
    let (base, fork) = commit_base(backend, chunks).await;
    let successor_run_id = RunId::new();
    materialize(backend, &base, fork, successor_run_id, Some(base.run_key))
        .await
        .expect("materializes the successor");
    let successor = RunKey::derive(base.namespace_id, &base.workflow_id, successor_run_id);
    let batches = backend
        .history_batches(successor)
        .await
        .expect("lists the batches");
    assert!(
        batches.len() > 1 && batches.iter().any(|batch| batch.events > 2),
        "the copy is cut into batches of several events: {batches:?}"
    );
    assert_each_event_reads(backend, successor).await;
}

async fn assert_sequences(backend: &impl Backend, run: RunKey, expected: &[TransitionSeq]) {
    for (id, sequence) in std::iter::once(None)
        .chain(expected.iter().copied().map(Some))
        .chain(std::iter::once(None))
        .enumerate()
    {
        assert_eq!(
            backend
                .repo()
                .history_event_sequence(run, id as i64)
                .await
                .unwrap(),
            sequence,
            "event {id} of {run:?}"
        );
    }
}

/// An empty commit advances the base sequence without owning an event.
/// Copying that history across several staging pages gives it one new owner.
pub(crate) async fn history_event_sequence_across_reset(backend: &impl Backend) {
    let size = MAX_RESET_BATCH_BYTES / 2;
    let mut chunks = vec![Vec::new(), vec![signal(0, 16), signal(1, 16)], Vec::new()];
    chunks.extend((0..=2 * MAX_BYTES_PER_TRANSACTION / size).map(|i| vec![signal(i + 2, size)]));
    let mut expected = vec![TransitionSeq(1); 4];
    let mut seq = TransitionSeq(1);
    for chunk in &chunks {
        seq = seq.next();
        expected.extend(std::iter::repeat_n(seq, chunk.len()));
    }
    let (base, fork) = commit_base(backend, chunks).await;
    expected.extend([seq.next(); 3]);
    assert_sequences(backend, base.run_key, &expected).await;

    let run_id = RunId::new();
    materialize(backend, &base, fork, run_id, Some(base.run_key))
        .await
        .unwrap();
    let key = RunKey::derive(base.namespace_id, &base.workflow_id, run_id);
    let batches = backend.history_batches(key).await.unwrap();
    assert!(batches.len() > 2);
    assert!(batches.iter().map(|batch| batch.bytes).sum::<usize>() > 2 * MAX_BYTES_PER_TRANSACTION);
    let LoadedRun::Existing(successor) = backend.repo().load_run(key).await.unwrap() else {
        panic!("reset successor missing");
    };
    assert_eq!(successor.last_event_id, fork - 1);
    assert_sequences(
        backend,
        key,
        &vec![successor.transition_seq; (fork - 1) as usize],
    )
    .await;
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(Box::pin(future))
}

#[tokio::test]
async fn memory_read_from_batches_of_any_size() {
    Box::pin(read_from_batches_of_any_size(&InMemoryStore::default())).await;
}

#[tokio::test]
async fn memory_read_from_a_reset_successors_copied_batches() {
    Box::pin(read_from_a_reset_successors_copied_batches(
        &InMemoryStore::default(),
    ))
    .await;
}

#[tokio::test]
async fn memory_history_event_sequence_across_reset() {
    Box::pin(history_event_sequence_across_reset(
        &InMemoryStore::default(),
    ))
    .await;
}

#[tokio::test]
async fn memory_read_of_a_run_without_history_finds_nothing() {
    let store = InMemoryStore::default();
    assert_eq!(
        store
            .read_history_event(RunKey::new(), 1)
            .await
            .expect("reads"),
        None
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Feature: activity-inputs-from-history, Property 3: One lookup finds the
    // scheduled event
    #[test]
    fn property_one_lookup_finds_each_event(
        cuts in prop::collection::vec(1usize..6, 0..8),
        reset in any::<bool>(),
    ) {
        block_on(async {
            let store = InMemoryStore::default();
            let chunks = cuts
                .iter()
                .enumerate()
                .map(|(chunk, &events)| (0..events).map(|index| timer(chunk * 8 + index)).collect())
                .collect();
            let (base, fork) = commit_base(&store, chunks).await;
            assert_each_event_reads(&store, base.run_key).await;
            if reset {
                let successor_run_id = RunId::new();
                materialize(&store, &base, fork, successor_run_id, Some(base.run_key))
                    .await
                    .expect("materializes the successor");
                let successor =
                    RunKey::derive(base.namespace_id, &base.workflow_id, successor_run_id);
                assert_each_event_reads(&store, successor).await;
            }
        });
    }
}
