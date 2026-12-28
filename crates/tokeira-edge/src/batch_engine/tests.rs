//! Attempts, pace, order and derivations, on tokio's paused time and with a store in
//! memory. `tests/batch_operations.rs` covers whole batches.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    rc::Rc,
    sync::Arc,
};

use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_runtime::{
    BatchOperationInfo, BatchOperationState, BatchOptionsFaults, JobId, record_lease::HeldLease,
};
use tokeira_storage::{
    BatchCursor, BatchOperationKey, BatchOperationRecord, BatchOperationRepository, InMemoryStore,
    LeaseAfterWrite, LeaseClaim, NewBatchOperation, RecordWrite, StorageClosed, StoredBatchRequest,
    test_hooks::{StoreFault, repository::backend_fault},
};
use tokeira_types::{EventPrincipal, NamespaceId, ShardEpoch, ShardId};
use tokio_util::sync::CancellationToken;

use super::{
    job::{PageCounts, apply_page},
    pace::{ATTEMPT_INTERVAL, NodePace},
    *,
};

#[cfg(feature = "test-support")]
mod shared_pace;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Ok,
    NotFound,
    Busy,
    Overloaded,
    Internal,
    Other,
    PinnedAbsent,
}

fn answer(outcome: Outcome) -> EdgeResult<()> {
    match outcome {
        Outcome::Ok => Ok(()),
        Outcome::NotFound => Err(EdgeError::WorkflowNotFound {
            namespace: "default".to_owned(),
            workflow_id: "wf".to_owned(),
        }),
        Outcome::Busy => Err(EdgeError::WorkflowBusy),
        Outcome::Overloaded => Err(EdgeError::LaneOverloaded("lane full".to_owned())),
        Outcome::Internal => Err(EdgeError::Internal("store failed".to_owned())),
        Outcome::Other => Err(EdgeError::BadRequest(
            "error applying update_options: versioning_override fields must be updated together"
                .to_owned(),
        )),
        Outcome::PinnedAbsent => Err(EdgeError::BadRequest(
            "Pinned version 'd:b' is not present in task queue 'q' of type 'Workflow'".to_owned(),
        )),
    }
}

fn attempt(outcome: Outcome) -> Option<Result<(), BatchTargetError>> {
    Some(answer(outcome).map_err(BatchTargetError::Failed))
}

fn signal() -> BatchOperationParams {
    BatchOperationParams::Signal {
        signal_name: "s".to_owned(),
        input: None,
        identity: "op".to_owned(),
    }
}

fn update_options() -> BatchOperationParams {
    BatchOperationParams::UpdateWorkflowExecutionOptions {
        identity: "op".to_owned(),
        versioning_override: tokeira_kernel::VersioningOverrideChange::Unchanged,
        priority: tokeira_kernel::FieldChange::Unchanged,
        faults: BatchOptionsFaults::default(),
    }
}

fn paused<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("runtime")
        .block_on(future)
}

/// A lease that the store renews whenever it is asked.
fn kept_lease() -> HeldLease {
    let claim = LeaseClaim {
        owner: "node".to_owned(),
        epoch: 1,
    };
    let lease = HeldLease::new(claim, Instant::now());
    let kept = lease.clone();
    tokio::spawn(async move {
        kept.keep(|| async { Ok(RecordWrite::Applied(())) }).await;
    });
    lease
}

/// One batch of `node`, and what ends it.
fn batch_on(node: &Arc<NodePace>) -> (Arc<BatchPace>, CancellationToken) {
    let ended = CancellationToken::new();
    let pace = BatchPace::new(node.clone(), kept_lease(), ended.clone());
    (Arc::new(pace), ended)
}

fn alone() -> (Arc<BatchPace>, CancellationToken) {
    batch_on(&Arc::new(NodePace::new(None)))
}

#[test]
fn classify_follows_the_batcher() {
    let reset_by_type = BatchOperationParams::Reset {
        identity: "op".to_owned(),
        target: BatchResetTarget::LastWorkflowTask,
        reason: "r".to_owned(),
        post_reset_updates: Ok(Vec::new()),
        reapply_exclusions: Ok(Default::default()),
    };
    let no_task = Err(EdgeError::BadRequest(NO_WORKFLOW_TASK_FOUND.to_owned()));
    assert_eq!(
        classify(&no_task, &reset_by_type),
        AttemptVerdict::NonRetryable
    );
    assert_eq!(classify(&no_task, &signal()), AttemptVerdict::Retryable);
    let pinned = answer(Outcome::PinnedAbsent);
    assert_eq!(
        classify(&pinned, &update_options()),
        AttemptVerdict::NonRetryable
    );
    assert_eq!(classify(&pinned, &signal()), AttemptVerdict::Retryable);
    assert_eq!(
        classify(&answer(Outcome::NotFound), &signal()),
        AttemptVerdict::Complete
    );
    assert_eq!(
        classify(&Err(EdgeError::NotFound("closed".to_owned())), &signal()),
        AttemptVerdict::Complete
    );
    assert_eq!(
        classify(
            &Err(EdgeError::NamespaceNotFound("gone".to_owned())),
            &signal()
        ),
        AttemptVerdict::Retryable
    );
    assert_eq!(
        classify(&answer(Outcome::Other), &update_options()),
        AttemptVerdict::Retryable
    );
}

/// A terminate refused as busy for five seconds succeeds within one attempt: the SDK
/// waits 400 ms, 800 ms, 1.6 s, then its longest wait of one tenth of the 30 s it
/// began with.
#[tokio::test(start_paused = true)]
async fn a_busy_terminate_is_retried_inside_one_attempt() {
    let (pace, _ended) = alone();
    let began = Instant::now();
    let calls = RefCell::new(Vec::new());
    let result = call_with_client_retry(
        BatchClient::Sdk,
        began + ITEM_ATTEMPT_TIMEOUT,
        &pace,
        |_| {
            calls.borrow_mut().push(began.elapsed());
            let busy = began.elapsed() < Duration::from_secs(5);
            std::future::ready(attempt(if busy { Outcome::Busy } else { Outcome::Ok }))
        },
    )
    .await;
    assert!(matches!(result, Some(Ok(()))));
    assert_eq!(
        calls.into_inner(),
        [0, 400, 1200, 2800, 5800].map(Duration::from_millis)
    );
}

/// An `INTERNAL` answer is retried by the frontend client and not by the SDK, which
/// v1.32.0's `InternalErrorDifferentiation` capability switches off.
#[tokio::test(start_paused = true)]
async fn only_the_frontend_client_retries_an_internal_answer() {
    for (client, expected_calls) in [(BatchClient::Frontend, 2), (BatchClient::Sdk, 1)] {
        let (pace, _ended) = alone();
        let calls = Cell::new(0);
        let deadline = Instant::now() + ITEM_ATTEMPT_TIMEOUT;
        let result = call_with_client_retry(client, deadline, &pace, |_| {
            calls.set(calls.get() + 1);
            std::future::ready(attempt(if calls.get() == 1 {
                Outcome::Internal
            } else {
                Outcome::Ok
            }))
        })
        .await
        .expect("the batch goes on");
        assert_eq!(calls.get(), expected_calls, "{client:?}");
        assert_eq!(
            result.is_ok(),
            client == BatchClient::Frontend,
            "{client:?}"
        );
    }
}

/// While no node answers for a target's workflow, its shard may be moving, and while the
/// store doesn't answer, nobody can change the workflow. Neither says anything about the
/// target, so one attempt goes on until one of them does, whatever the operation.
#[tokio::test(start_paused = true)]
async fn an_attempt_waits_for_an_owner_and_the_store_until_its_deadline() {
    let away: [fn() -> EdgeError; 5] = [
        || {
            let lost = backend_fault::<()>(StoreFault::TimeoutBeforeApply);
            lost.expect_err("a fault").into()
        },
        || anyhow::Error::new(StorageClosed).into(),
        || EdgeError::ServiceUnavailable(SHARD_UNAVAILABLE.to_owned()),
        || EdgeError::RemoteRouteUnsupported {
            target: "dead:7233".to_owned(),
        },
        || EdgeError::NotShardOwner {
            bundle_id: ShardId(3),
            current_epoch: ShardEpoch::ZERO,
            current_owner_node_id: None,
        },
    ];
    for client in [BatchClient::Frontend, BatchClient::Sdk] {
        for error in away {
            for (back, calls, found) in [(20, 10, true), (40, 13, false)] {
                let (pace, _ended) = alone();
                let began = Instant::now();
                let made = Cell::new(0);
                let result =
                    call_with_client_retry(client, began + ITEM_ATTEMPT_TIMEOUT, &pace, |_| {
                        made.set(made.get() + 1);
                        let owned = began.elapsed() >= Duration::from_secs(back);
                        std::future::ready(Some(if owned { Ok(()) } else { Err(error().into()) }))
                    })
                    .await
                    .expect("the batch goes on");
                assert_eq!((made.get(), result.is_ok()), (calls, found), "{client:?}");
                assert!(began.elapsed() < ITEM_ATTEMPT_TIMEOUT);
            }
        }
    }
}

/// The model of both clients, written from the v1.32.0 and SDK sources: the times of
/// each call and the outcome the attempt ends with.
fn reference_client(
    client: BatchClient,
    start: Duration,
    deadline: Duration,
    script: &[Outcome],
) -> (Vec<Duration>, Outcome) {
    let longest = (deadline.saturating_sub(start) / 10).max(Duration::from_millis(200));
    let mut now = start;
    let mut calls = Vec::new();
    for (index, outcome) in script
        .iter()
        .copied()
        .chain(std::iter::repeat(Outcome::Ok))
        .enumerate()
    {
        calls.push(now);
        let retried = match outcome {
            Outcome::Overloaded => true,
            Outcome::Busy => client == BatchClient::Sdk,
            Outcome::Internal => client == BatchClient::Frontend,
            _ => false,
        };
        if !retried {
            return (calls, outcome);
        }
        let retry = index as u32 + 1;
        let wait = match client {
            BatchClient::Sdk => Duration::from_millis(200)
                .saturating_mul(2u32.saturating_pow(retry))
                .min(longest),
            BatchClient::Frontend if retry < 2 => Duration::from_millis(200),
            BatchClient::Frontend => return (calls, outcome),
        };
        if now + wait >= deadline {
            return (calls, outcome);
        }
        now += wait;
    }
    unreachable!("the script ends in success")
}

fn arb_call_outcome() -> impl Strategy<Value = Outcome> {
    prop_oneof![
        4 => Just(Outcome::Busy),
        4 => Just(Outcome::Overloaded),
        2 => Just(Outcome::Internal),
        1 => Just(Outcome::Other),
        1 => Just(Outcome::Ok),
    ]
}

// Feature: v132-batch-operations-and-workers, Property 5a: retries inside an attempt follow the client timings
proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn property_retries_inside_an_attempt_follow_the_client_timings(
        sdk in any::<bool>(),
        // In steps that keep a tenth of the time left a whole number of
        // milliseconds, which is as fine as tokio's timers are.
        pacing in 0u64..200,
        script in proptest::collection::vec(arb_call_outcome(), 0..40),
    ) {
        let client = if sdk { BatchClient::Sdk } else { BatchClient::Frontend };
        let pacing = Duration::from_millis(pacing * 10);
        let (instants, result) = paused(async {
            let (pace, _ended) = alone();
            let began = Instant::now();
            tokio::time::sleep(pacing).await;
            let instants = RefCell::new(Vec::new());
            let result = call_with_client_retry(client, began + ITEM_ATTEMPT_TIMEOUT, &pace, |_| {
                let next = instants.borrow().len();
                instants.borrow_mut().push(began.elapsed());
                std::future::ready(attempt(script.get(next).copied().unwrap_or(Outcome::Ok)))
            })
            .await
            .expect("the batch goes on");
            (instants.into_inner(), result)
        });
        let (expected_calls, expected_outcome) =
            reference_client(client, pacing, ITEM_ATTEMPT_TIMEOUT, &script);
        prop_assert_eq!(&instants, &expected_calls);
        prop_assert!(instants.iter().all(|instant| *instant < ITEM_ATTEMPT_TIMEOUT));
        prop_assert_eq!(result.is_ok(), expected_outcome == Outcome::Ok);
    }
}

/// One item's attempt outcomes: a prefix, then one outcome repeated.
#[derive(Clone, Debug)]
struct ItemScript {
    prefix: Vec<Outcome>,
    rest: Outcome,
}

impl ItemScript {
    fn attempt(&self, index: usize) -> Outcome {
        self.prefix.get(index).copied().unwrap_or(self.rest)
    }

    /// The attempts v1.32.0's batcher makes at this item, and whether it completes.
    fn reference(&self, options: bool) -> (usize, bool) {
        for attempt in 0..=50 {
            match self.attempt(attempt) {
                Outcome::Ok | Outcome::NotFound => return (attempt + 1, true),
                Outcome::PinnedAbsent if options => return (attempt + 1, false),
                _ => {}
            }
        }
        (51, false)
    }
}

fn arb_attempt_outcome() -> impl Strategy<Value = Outcome> {
    prop_oneof![
        Just(Outcome::Ok),
        Just(Outcome::NotFound),
        Just(Outcome::Other),
        Just(Outcome::PinnedAbsent),
    ]
}

fn arb_item() -> impl Strategy<Value = ItemScript> {
    (
        proptest::collection::vec(arb_attempt_outcome(), 0..6),
        arb_attempt_outcome(),
    )
        .prop_map(|(prefix, rest)| ItemScript { prefix, rest })
}

/// What a page's calls looked like from outside.
#[derive(Clone, Debug, Default)]
struct Observed {
    began: Rc<RefCell<Vec<Instant>>>,
    in_flight: Rc<Cell<usize>>,
    most_in_flight: Rc<Cell<usize>>,
}

impl Observed {
    /// One call that takes `takes`.
    async fn call(&self, takes: Duration) {
        self.began.borrow_mut().push(Instant::now());
        self.in_flight.set(self.in_flight.get() + 1);
        self.most_in_flight
            .set(self.most_in_flight.get().max(self.in_flight.get()));
        tokio::time::sleep(takes).await;
        self.in_flight.set(self.in_flight.get() - 1);
    }

    fn calls(&self) -> usize {
        self.began.borrow().len()
    }

    fn closest(&self) -> Duration {
        self.began
            .borrow()
            .windows(2)
            .map(|pair| pair[1] - pair[0])
            .min()
            .unwrap_or(Duration::MAX)
    }
}

// Feature: v132-batch-operations-and-workers, Property 5: item counts follow the attempt outcomes
proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn property_a_page_counts_whole_or_not_at_all(
        items in proptest::collection::vec(arb_item(), 0..12),
        options in any::<bool>(),
        takes in 0u64..200,
        stop_after in proptest::option::of(1usize..200),
        // Before the attempt with this index, so many calls reach a node that doesn't
        // know them.
        unknown in proptest::collection::vec((0usize..55, 0usize..3), 12),
    ) {
        let params = if options { update_options() } else { signal() };
        let expected: Vec<_> = items.iter().map(|item| item.reference(options)).collect();
        let expected_calls: usize = expected
            .iter()
            .zip(&unknown)
            .map(|((calls, _), (before, times))| calls + if before < calls { *times } else { 0 })
            .sum();
        let (page, observed, attempts) = paused(async {
            let (pace, ended) = alone();
            let observed = Observed::default();
            let attempts: Vec<_> = items.iter().map(|_| Cell::new(0)).collect();
            let absent: Vec<_> = items.iter().map(|_| Cell::new(0)).collect();
            let page = apply_page(&pace, (0..items.len()).collect(), |index: usize, retries| {
                let (params, pace, ended, unknown) = (&params, &pace, &ended, &unknown);
                let (observed, attempts, absent, items) = (&observed, &attempts, &absent, &items);
                async move {
                    run_item(params, pace, retries, |_| async move {
                        if stop_after == Some(observed.calls() + 1) {
                            ended.cancel();
                        }
                        let made = attempts[index].get();
                        let (before, times) = unknown[index];
                        if made == before && absent[index].get() < times {
                            absent[index].set(absent[index].get() + 1);
                            observed.call(Duration::from_millis(takes)).await;
                            return Some(Err(BatchTargetError::UnknownCall));
                        }
                        attempts[index].set(made + 1);
                        observed.call(Duration::from_millis(takes)).await;
                        attempt(items[index].attempt(made))
                    })
                    .await
                }
            })
            .await;
            let attempts: Vec<_> = attempts.into_iter().map(Cell::into_inner).collect();
            (page, observed, attempts)
        });
        match page {
            Some(counts) => {
                let completed = expected.iter().filter(|(_, completed)| *completed).count() as u64;
                prop_assert_eq!(counts, PageCounts {
                    completed,
                    failed: items.len() as u64 - completed,
                });
                prop_assert_eq!(&attempts, &expected.iter().map(|(calls, _)| *calls).collect::<Vec<_>>());
            }
            // Only a stop gives a page up, and then something was left undone, or a target
            // failed for the last time after the stop.
            None => {
                prop_assert!(stop_after.is_some_and(|stop| stop <= observed.calls()));
                let one_failed = expected.iter().any(|(_, completed)| !completed);
                prop_assert!(observed.calls() < expected_calls || one_failed);
            }
        }
        prop_assert!(observed.most_in_flight.get() <= 5);
        prop_assert!(observed.closest() >= ATTEMPT_INTERVAL);
    }
}

/// An options batch whose merge refuses spends every attempt on each item and counts
/// each item once as a failure.
#[tokio::test(start_paused = true)]
async fn an_options_batch_the_merge_refuses_fails_each_item_after_51_attempts() {
    let (pace, _ended) = alone();
    let calls = Cell::new(0);
    let params = update_options();
    let counts = apply_page(&pace, vec![(); 3], |(), retries| {
        run_item(&params, &pace, retries, |_| {
            calls.set(calls.get() + 1);
            std::future::ready(attempt(Outcome::Other))
        })
    })
    .await;
    assert_eq!(calls.get(), 3 * 51);
    assert_eq!(
        counts,
        Some(PageCounts {
            completed: 0,
            failed: 3
        })
    );
}

/// A call can fail because its node shuts down. Even after a target's last attempt that
/// counts for nothing. The page would otherwise be recorded, and with the last page the
/// batch as completed, and no other node would try the target again.
#[tokio::test(start_paused = true)]
async fn a_last_attempt_that_fails_in_a_shutdown_fails_no_target() {
    let (pace, ended) = alone();
    let params = signal();
    let counts = apply_page(&pace, vec![()], |(), _| {
        run_item(&params, &pace, ITEM_RETRY_LIMIT, |_| {
            ended.cancel();
            std::future::ready(attempt(Outcome::Other))
        })
    })
    .await;
    assert_eq!(counts, None);
}

/// Send `targets` targets through `pace`, each in a call that takes `takes`, and return
/// how many attempts each needed.
async fn send(pace: Arc<BatchPace>, targets: usize, takes: Duration, seen: Observed) -> usize {
    let params = signal();
    let counts = apply_page(&pace, (0..targets).collect(), |_, retries| {
        run_item(&params, &pace, retries, |_| async {
            seen.call(takes).await;
            Some(Ok(()))
        })
    })
    .await
    .expect("the batch goes on");
    assert_eq!(counts.failed, 0);
    usize::try_from(counts.completed).expect("a small count")
}

/// `BatcherRPS` is 50 and `BatcherConcurrency` 5
/// (`common/dynamicconfig/constants.go:3438-3447 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_batch_starts_fifty_attempts_a_second_and_runs_five_at_a_time() {
    let (pace, _ended) = alone();
    let began = Instant::now();
    let quick = Observed::default();
    send(pace, 101, Duration::ZERO, quick.clone()).await;
    assert_eq!(began.elapsed(), Duration::from_secs(2));
    assert_eq!(quick.closest(), ATTEMPT_INTERVAL);

    let (pace, _ended) = alone();
    let began = Instant::now();
    let slow = Observed::default();
    send(pace, 25, Duration::from_secs(1), slow.clone()).await;
    assert_eq!(slow.most_in_flight.get(), 5);
    // Five rounds of a second, and the 80 ms over which the first round began.
    assert_eq!(began.elapsed(), Duration::from_millis(5_080));
}

/// A node that can't renew its lease stops sending ten seconds before the lease could
/// lapse, and a renewal in time costs a target nothing.
#[tokio::test(start_paused = true)]
async fn an_attempt_is_not_charged_for_a_pause_of_the_lease() {
    let claim = LeaseClaim {
        owner: "node".to_owned(),
        epoch: 1,
    };
    let began = Instant::now();
    let lease = HeldLease::new(claim, began);
    let pace = BatchPace::new(
        Arc::new(NodePace::new(None)),
        lease.clone(),
        CancellationToken::new(),
    );
    let calls = RefCell::new(Vec::new());
    let attempt = call_with_client_retry(
        BatchClient::Sdk,
        began + ITEM_ATTEMPT_TIMEOUT,
        &pace,
        |deadline| {
            calls.borrow_mut().push((began.elapsed(), deadline - began));
            let busy = began.elapsed() < Duration::from_secs(25);
            std::future::ready(attempt(if busy { Outcome::Busy } else { Outcome::Ok }))
        },
    );
    let renewal = async {
        tokio::time::sleep(Duration::from_secs(27)).await;
        lease.confirm(Instant::now());
    };
    let (result, ()) = tokio::join!(attempt, renewal);
    assert!(matches!(result, Some(Ok(()))));
    let calls = calls.into_inner();
    let (last, before) = calls.split_last().expect("calls were made");
    assert!(before.iter().all(|(at, _)| *at < Duration::from_secs(20)));
    assert_eq!(last.0, Duration::from_secs(27));
    assert!(last.1 > ITEM_ATTEMPT_TIMEOUT);
}

fn request_for(
    params: BatchOperationParams,
    kind: BatchOperationType,
) -> StartBatchOperationRequest {
    StartBatchOperationRequest {
        namespace: "default".to_owned(),
        job_id: JobId("job".to_owned()),
        reason: "reason".to_owned(),
        visibility_query: Some("WorkflowType='a' OR WorkflowType='b'".to_owned()),
        executions: None,
        operation_type: kind,
        operation_params: params,
    }
}

/// The IDs of a signal and a reset are the batcher's
/// (`service/worker/batcher/activities.go:605-615, 698-699, 743 @ v1.32.0`), computed
/// apart from this crate with Python's `uuid.uuid5(uuid.UUID(int=0), name)`. The other
/// operations have none there. Here they have one that a job created again doesn't
/// share.
#[test]
fn each_target_keeps_its_request_id_for_the_life_of_the_job() {
    let target = WorkflowExecutionRef {
        workflow_id: "wf".to_owned(),
        run_id: Some("run".to_owned()),
    };
    let (life, next_life) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let signal = request_for(signal(), BatchOperationType::Signal);
    assert_eq!(
        target_request_id(&signal, life, &target).0,
        "0f1ebe12-fbe1-5258-b0f4-6b3d0f82ab83"
    );
    assert_eq!(
        target_request_id(&signal, life, &target),
        target_request_id(&signal, next_life, &target)
    );
    let terminate = request_for(
        BatchOperationParams::Terminate {
            details: None,
            identity: String::new(),
        },
        BatchOperationType::Terminate,
    );
    let cancel = request_for(
        BatchOperationParams::Cancel {
            identity: String::new(),
        },
        BatchOperationType::Cancel,
    );
    let ids: BTreeSet<_> = [&terminate, &cancel]
        .into_iter()
        .flat_map(|request| {
            [life, next_life].map(|life| target_request_id(request, life, &target).0)
        })
        .collect();
    assert_eq!(ids.len(), 4);
}

/// v1.32.0's batcher calls through the internal frontend, so what it does carries the
/// server's name and not that of the client that started it
/// (`common/authorization/claim_mapper.go:73`,
/// `common/authorization/principal.go:7-8 @ v1.32.0`).
#[test]
fn a_batch_acts_in_the_name_of_the_server() {
    let target = WorkflowExecutionRef {
        workflow_id: "wf".to_owned(),
        run_id: None,
    };
    let starter = EventPrincipal {
        principal_type: "jwt".to_owned(),
        name: "alice".to_owned(),
    };
    for (starter, expected) in [
        (Some(&starter), Some(("temporal", "internal"))),
        (None, None),
    ] {
        let request = request_for(signal(), BatchOperationType::Signal);
        let batch = host::LoadedBatch::new(request, "op".to_owned(), starter);
        let context = batch.context(NAMESPACE, Uuid::from_u128(1), &target);
        let request = context.request(OffsetDateTime::UNIX_EPOCH);
        let named = request
            .principal
            .as_ref()
            .map(|named| (named.principal_type.as_str(), named.name.as_str()));
        assert_eq!(named, expected);
        assert_eq!(request.caller_identity.as_deref(), Some("op"));
    }
}

/// `adjustQueryBatchTypeEnum` and `buildUnpauseActivityVisibilityQuery`
/// (`service/worker/batcher/activities.go:530-549`,
/// `service/frontend/workflow_handler.go:5933-5966 @ v1.32.0`).
#[test]
fn a_query_finds_open_workflows_except_for_a_deletion_and_a_reset() {
    let given = "WorkflowType='a' OR WorkflowType='b'";
    let open = "(ExecutionStatus='Running' OR ExecutionStatus='Paused')";
    let query = |params, kind| target_query(&request_for(params, kind));
    assert_eq!(
        query(signal(), BatchOperationType::Signal),
        Some(format!("({given}) AND {open}"))
    );
    let delete = BatchOperationParams::Delete {
        identity: String::new(),
    };
    assert_eq!(
        query(delete, BatchOperationType::Delete).as_deref(),
        Some(given)
    );
    let unpause = |target| BatchOperationParams::UnpauseActivity {
        identity: String::new(),
        target,
        reset_attempts: false,
        reset_heartbeat: false,
        jitter: None,
    };
    let by_type = tokeira_kernel::ActivityControlTarget::Type(r"it's a\b".to_owned());
    let narrowed = query(unpause(by_type), BatchOperationType::UnpauseActivity)
        .expect("a query batch has a query");
    assert_eq!(
        narrowed,
        format!(
            r"(TemporalPauseInfo = 'property:activityType=it\'s a\\b' AND ({given})) AND {open}"
        )
    );
    tokeira_projection::validate_batch_query_syntax(&narrowed).expect("the query parses");
    assert_eq!(
        query(
            unpause(tokeira_kernel::ActivityControlTarget::All),
            BatchOperationType::UnpauseActivity
        ),
        Some(format!("({given}) AND {open}"))
    );
    let listed = StartBatchOperationRequest {
        visibility_query: None,
        ..request_for(signal(), BatchOperationType::Signal)
    };
    assert_eq!(target_query(&listed), None);
}

const NAMESPACE: NamespaceId = NamespaceId(Uuid::from_u128(7));

/// Store a batch that started `started` seconds after the epoch, and close it at
/// `closed` if that is given.
async fn store_batch(store: &InMemoryStore, job: &str, started: i64, closed: Option<i64>) {
    let at = |seconds| OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(seconds);
    let record = BatchOperationRecord {
        incarnation: Uuid::new_v4(),
        operation_type: BatchOperationType::Cancel,
        state: BatchOperationState::Running,
        start_time: at(started),
        close_time: None,
        total: None,
        completed: 0,
        failed: 0,
        cursor: BatchCursor::default(),
        stop: None,
    };
    let new = NewBatchOperation {
        key: BatchOperationKey {
            namespace_id: NAMESPACE,
            job_id: job.to_owned(),
        },
        owner: "node".to_owned(),
        request: StoredBatchRequest {
            start_request: Vec::new(),
            identity: String::new(),
            principal: None,
        },
        record: record.clone(),
    };
    let tokeira_storage::BatchOperationCreate::Created(row) =
        store.create_batch_operation(&new).await.expect("create")
    else {
        panic!("the job exists");
    };
    if let Some(closed) = closed {
        let record = BatchOperationRecord {
            state: BatchOperationState::Completed,
            close_time: Some(at(closed)),
            ..record
        };
        let claim = LeaseClaim {
            owner: "node".to_owned(),
            epoch: row.lease.epoch,
        };
        store
            .commit_batch_operation(&row.version(), &claim, &record, LeaseAfterWrite::Keep)
            .await
            .expect("commit")
            .applied()
            .expect("the lease is held");
    }
}

async fn list_page(
    store: &InMemoryStore,
    page_size: usize,
    token: &[u8],
) -> EdgeResult<(Vec<BatchOperationInfo>, Option<Vec<u8>>)> {
    super::list::list(store, NAMESPACE, page_size, token).await
}

// Feature: v132-batch-operations-and-workers, Property 4: a default list returns every job up to the cap
proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]
    // Pages of any size show every batch once, running ones first and then the last
    // closed, however many rows one read of the store brings.
    #[test]
    fn property_pages_show_every_batch_once_in_order(
        jobs in prop_oneof![
            9 => proptest::collection::vec((0i64..4, proptest::option::of(0i64..4)), 0..30),
            1 => proptest::collection::vec((0i64..4, proptest::option::of(0i64..4)), 995..1010),
        ],
        page_size in prop_oneof![1usize..40, Just(1000)],
    ) {
        paused(async {
            let store = InMemoryStore::default();
            let mut expected = Vec::new();
            for (index, (started, after)) in jobs.iter().enumerate() {
                let job = format!("job-{:04}", (index * 7919) % 10_007);
                let closed = after.map(|after| started + after);
                store_batch(&store, &job, *started, closed).await;
                expected.push((closed.map_or(i64::MIN, |closed| -closed), -started, job));
            }
            expected.sort();
            let (mut seen, mut token) = (Vec::new(), Vec::new());
            loop {
                let (page, next) = list_page(&store, page_size, &token).await.expect("list");
                assert!(page.len() <= page_size);
                assert!(next.is_none() || page.len() == page_size);
                seen.extend(page.into_iter().map(|info| info.job_id.0));
                match next {
                    Some(next) => token = next,
                    None => break,
                }
            }
            let expected: Vec<_> = expected.into_iter().map(|(_, _, job)| job).collect();
            assert_eq!(seen, expected);
        });
    }
}

#[tokio::test]
async fn a_list_refuses_a_token_it_did_not_give() {
    let store = InMemoryStore::default();
    let refused = list_page(&store, 10, b"other").await;
    assert!(
        matches!(refused, Err(EdgeError::BadRequest(_))),
        "{refused:?}"
    );
}
