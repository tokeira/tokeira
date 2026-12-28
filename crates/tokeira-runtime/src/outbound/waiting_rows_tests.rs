//! A shard in which thousands of operations wait for a place at their endpoint. Whatever
//! else the shard has to send mustn't wait with them.

use std::future::pending;

use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    task::JoinHandle,
    time::{timeout, timeout_at},
};

use tokeira_kernel::DispatchOp;

use super::*;
use crate::{
    circuit_breaker::Breakers,
    nexus::{
        NexusDeliveryAuthority, NexusTaskBroker, NexusTaskRequest, NexusWorkflowAttempt,
        WorkerCallPlaces,
    },
};

const CROWD: usize = 20_000;

/// How long a worker has to answer.
const WINDOW: Duration = Duration::from_secs(9);

const HOME: ShardId = ShardId(0);

/// The driver looks at eight rows of a kind in each tick of 100 ms.
fn one_pass(rows: usize) -> Duration {
    TICK * (rows / ROWS_PER_VISIT) as u32 + Duration::from_secs(1)
}

struct Sent {
    key: OperationKey,
    attempt: Attempt,
    at: Instant,
}

/// Has no place for the operations of one run, and sends all others.
struct FullEndpoint {
    crowd: RunKey,
    places: WorkerCallPlaces,
    held: Mutex<Vec<Arc<WorkerCallPlace>>>,
    looked: AtomicUsize,
    /// How many deliveries still fail after they were sent.
    failures: AtomicUsize,
    breakers: Breakers,
    /// Whether what is sent goes to the broker.
    publishes: AtomicBool,
    broker: NexusTaskBroker,
    wake: Arc<tokio::sync::Notify>,
    sent: UnboundedSender<Sent>,
}

#[async_trait]
impl Executor for FullEndpoint {
    fn wakeup(&self) -> Option<Arc<tokio::sync::Notify>> {
        Some(self.wake.clone())
    }
    fn breakers(&self) -> Option<&Breakers> {
        Some(&self.breakers)
    }
    fn operation_kinds(&self) -> &'static [OperationKind] {
        &[OperationKind::NexusStart, OperationKind::ExternalSignal]
    }
    fn accepts_intent(&self, _: IntentKind) -> bool {
        false
    }
    async fn deliver(&self, work: Work, attempt: Attempt) -> Result<()> {
        let Work::Operation(row) = work else {
            panic!("the store has operations only");
        };
        let key = row.incarnation.key;
        if key.source_run == self.crowd {
            self.looked.fetch_add(1, Ordering::SeqCst);
            let place = match &attempt.place {
                Some(place) => place.clone(),
                None => Arc::new(self.places.take(caller(), "full", false)?),
            };
            self.held.lock().unwrap().push(place);
        }
        self.sent
            .send(Sent {
                key,
                attempt: attempt.clone(),
                at: Instant::now(),
            })
            .unwrap();
        if self.publishes.load(Ordering::SeqCst) {
            self.publish(row, attempt).await?;
        }
        let fails = self
            .failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        anyhow::ensure!(fails.is_err(), "injected failure");
        Ok(())
    }
}

impl FullEndpoint {
    /// Put the task of `row` before the workers of this node. None of them polls.
    async fn publish(&self, row: OperationRow, attempt: Attempt) -> Result<()> {
        let request = NexusTaskRequest::CancelOperation {
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
            operation_id: "retry".into(),
            operation_token: "token".into(),
        };
        let queue = tokeira_types::TaskQueueName("queue".into());
        let queue = self.broker.dispatch_queue(caller(), queue).await?;
        let key = row.incarnation.key;
        let number = NexusWorkflowAttempt {
            generation: row.incarnation.attempt,
            requested_event_id: None,
        };
        let sent_at = OffsetDateTime::UNIX_EPOCH;
        let delivery =
            NexusDeliveryAuthority::new(row, attempt, sent_at, WINDOW + Duration::from_secs(1));
        self.broker
            .publish_recoverable_workflow(
                queue,
                key.source_run,
                "retry".into(),
                key.initiating_event,
                number,
                request,
                delivery,
                Default::default(),
            )
            .await;
        Ok(())
    }
}

fn caller() -> tokeira_types::NamespaceId {
    tokeira_types::NamespaceId(uuid::Uuid::from_u128(1))
}

struct Shard {
    repo: Arc<Repo>,
    clock: Arc<dyn Clock>,
    endpoint: Arc<FullEndpoint>,
    sent: UnboundedReceiver<Sent>,
    cancel: CancellationToken,
    driver: JoinHandle<()>,
}

impl Shard {
    async fn with_crowd(rows: usize) -> Self {
        let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
        let repo = Arc::new(Repo::with_inner(
            InMemoryStore::default().with_clock(clock.clone()),
        ));
        let crowd = commit_starts(&repo, HOME, 1, clock.now(), rows, 0).await;
        let places = WorkerCallPlaces::default();
        let held = std::iter::from_fn(|| places.take(caller(), "full", false).ok())
            .map(Arc::new)
            .collect();
        let (sent, received) = unbounded_channel();
        let endpoint = Arc::new(FullEndpoint {
            crowd,
            places,
            held: Mutex::new(held),
            looked: AtomicUsize::new(0),
            failures: AtomicUsize::new(0),
            breakers: Breakers::default(),
            publishes: AtomicBool::new(false),
            broker: NexusTaskBroker::default(),
            wake: Arc::default(),
            sent,
        });
        let cancel = CancellationToken::new();
        let driver = tokio::spawn(run(
            repo.clone(),
            endpoint.clone(),
            owner(),
            cancel.clone(),
            clock.clone(),
        ));
        Self {
            repo,
            clock,
            endpoint,
            sent: received,
            cancel,
            driver,
        }
    }

    /// Commit another run of the shard, with what `add` gives it to send.
    async fn commit(&self, add: impl FnOnce(&mut tokeira_kernel::WorkflowState)) -> OperationRow {
        self.commit_where(|_| true, add).await
    }

    /// As [`Self::commit`], for a run whose key `fits`. The keys are random, and the scan
    /// goes by them.
    async fn commit_where(
        &self,
        fits: impl Fn(RunKey) -> bool,
        add: impl FnOnce(&mut tokeira_kernel::WorkflowState),
    ) -> OperationRow {
        let mut start = std::iter::repeat_with(|| start_on_home(HOME, 1, self.clock.now()))
            .find(|start| fits(start.next_state.run_key))
            .expect("the keys never end");
        add(&mut start.next_state);
        let run = start.next_state.run_key;
        let CommitResult::Applied { new_state } = self
            .repo
            .commit_transition(run, start, WriteFence::Unfenced)
            .await
            .unwrap()
        else {
            panic!("the run is new");
        };
        let mut rows = tokeira_storage::derive_operations(&new_state, HOME).unwrap();
        assert_eq!(rows.len(), 1);
        rows.remove(0)
    }

    async fn commit_start(&self, fits: impl Fn(RunKey) -> bool) -> OperationRow {
        let mut operation = deadline_operation(self.clock.now());
        operation.next_attempt_at = None;
        self.commit_where(fits, |run| {
            run.pending_nexus_operations
                .insert(operation.operation_id.clone(), operation);
        })
        .await
    }

    async fn commit_signal(&self) -> OperationRow {
        self.commit(|run| {
            insert(run, 100);
            run.pending_external_cancels.clear();
        })
        .await
    }

    /// Tell the driver of all starts of `run`, as the publication after their commit does.
    async fn name(&self, run: RunKey) {
        let LoadedRun::Existing(state) = self.repo.load_run(run).await.unwrap() else {
            panic!("the run is stored");
        };
        let ops = state
            .pending_nexus_operations
            .values()
            .map(|start| DispatchOp::ScheduleNexusOperation {
                operation_id: start.operation_id.clone(),
                endpoint: start.endpoint.clone(),
                service: start.service.clone(),
                operation: start.operation.clone(),
                input: start.input.clone(),
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
                originator_run_key: run,
                scheduled_event_id: start.scheduled_event_id,
                scheduled_at: start.scheduled_at,
            })
            .collect::<Vec<_>>();
        self.endpoint
            .breakers
            .publish_committed(&state, HOME, &ops, self.clock.now())
            .unwrap();
        self.endpoint.wake.notify_one();
    }

    /// Commit a start and tell the driver of it.
    async fn commit_named_start(&self) -> OperationRow {
        let row = self.commit_start(|_| true).await;
        self.name(row.incarnation.key.source_run).await;
        row
    }

    /// The next time that `row` is sent, `within` this time at most.
    async fn sent(&mut self, row: &OperationRow, within: Duration) -> Sent {
        let limit = Instant::now() + within;
        loop {
            let sent = timeout_at(limit, self.sent.recv())
                .await
                .unwrap_or_else(|_| panic!("{row:?} isn't sent within {within:?}"))
                .expect("the driver runs");
            assert_ne!(sent.key.source_run, self.endpoint.crowd, "no place is free");
            if sent.key == row.incarnation.key {
                return sent;
            }
        }
    }

    async fn stop(self) {
        self.cancel.cancel();
        self.driver.await.unwrap();
    }
}

async fn pass(time: Duration) {
    let _ = timeout(time, pending::<()>()).await;
}

fn assert_about(actual: Duration, expected: Duration) {
    let late = Duration::from_millis(300);
    assert!(
        (expected..=expected + late).contains(&actual),
        "{actual:?} instead of {expected:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_crowd_leaves_room_for_other_kinds_of_work() {
    let mut shard = Shard::with_crowd(CROWD).await;
    for _ in 0..10 {
        pass(Duration::from_millis(1_370)).await;
        let row = shard.commit_signal().await;
        shard.sent(&row, Duration::from_millis(500)).await;
    }
    assert!(shard.endpoint.looked.load(Ordering::SeqCst) > 0);
    shard.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_named_row_is_sent_at_once_behind_a_crowd() {
    let mut shard = Shard::with_crowd(CROWD).await;
    for _ in 0..10 {
        pass(Duration::from_millis(1_370)).await;
        let row = shard.commit_named_start().await;
        shard.sent(&row, Duration::from_millis(50)).await;
    }
    shard.stop().await;
}

// The driver learns only from the run of each row that its endpoint is full. A named row
// behind thousands of others waits for those looks, and not for as many ticks.
#[tokio::test(start_paused = true)]
async fn a_burst_of_named_rows_holds_up_no_other_endpoint() {
    const BURST: usize = 4_000;
    let mut shard = Shard::with_crowd(BURST).await;
    // The scan meets a few of them before they are named.
    pass(Duration::from_secs(2)).await;
    shard.name(shard.endpoint.crowd).await;
    let row = shard.commit_named_start().await;
    assert!(shard.endpoint.looked.load(Ordering::SeqCst) < BURST / 2);
    shard.sent(&row, Duration::from_millis(500)).await;
    shard.stop().await;
}

// A pass ends at the last row that was there when it began, so that new rows can't prolong
// it. A new row behind that one waits for the end of the next pass, and no longer.
#[tokio::test(start_paused = true)]
async fn an_unnamed_row_is_sent_within_two_passes() {
    const ROWS: usize = 2_000;
    for (behind, passes) in [(false, 1), (true, 2)] {
        let mut shard = Shard::with_crowd(ROWS).await;
        pass(Duration::from_secs(1)).await;
        let crowd = shard.endpoint.crowd;
        let row = shard.commit_start(|run| (run > crowd) == behind).await;
        shard.sent(&row, one_pass(ROWS) * passes).await;
        shard.stop().await;
    }
}

// A task without an answer needs its failure written, and the driver does that when it
// comes back to the row.
#[tokio::test(start_paused = true)]
async fn a_row_comes_back_when_its_workers_time_is_over() {
    let mut shard = Shard::with_crowd(CROWD).await;
    pass(Duration::from_secs(1)).await;
    shard.endpoint.publishes.store(true, Ordering::SeqCst);
    let row = shard.commit_named_start().await;
    let first = shard.sent(&row, Duration::from_millis(50)).await.at;
    let ended = shard.sent(&row, WINDOW * 2).await.at;
    assert_about(ended - first, WINDOW);
    shard.stop().await;
}

// The end of a worker's time comes from the row's own timer. While storage fails, the
// timer goes off again each second, and a failed delivery comes back after its delay.
#[tokio::test(start_paused = true)]
async fn a_failure_costs_no_pass_over_a_crowd() {
    let mut shard = Shard::with_crowd(CROWD).await;
    pass(Duration::from_secs(1)).await;
    let row = shard.commit_named_start().await;

    let first = shard.sent(&row, Duration::from_millis(50)).await;
    first.attempt.wake_at(first.at + WINDOW);
    let ended = shard.sent(&row, WINDOW * 2).await;
    assert_about(ended.at - first.at, WINDOW);

    // The read at the end of the time fails, and so do those of the next seconds.
    ended.attempt.wake_at(ended.at + WINDOW);
    pass(WINDOW - Duration::from_millis(500)).await;
    shard.repo.fail_outbound_reads.store(true, Ordering::SeqCst);
    pass(Duration::from_millis(3_700)).await;
    shard
        .repo
        .fail_outbound_reads
        .store(false, Ordering::SeqCst);
    shard.endpoint.failures.store(3, Ordering::SeqCst);
    let mut last = shard.sent(&row, Duration::from_secs(1)).await.at;

    for delay in [2, 4, 8].map(Duration::from_secs) {
        let next = shard.sent(&row, delay * 2).await.at;
        assert_about(next - last, delay);
        last = next;
    }
    shard.stop().await;
}

// The read after a failed delivery's delay can fail as well.
#[tokio::test(start_paused = true)]
async fn a_failed_read_after_a_failed_delivery_is_repeated() {
    let mut shard = Shard::with_crowd(CROWD).await;
    pass(Duration::from_secs(1)).await;
    shard.endpoint.failures.store(1, Ordering::SeqCst);
    let row = shard.commit_named_start().await;
    shard.sent(&row, Duration::from_millis(50)).await;
    shard.repo.fail_outbound_reads.store(true, Ordering::SeqCst);
    pass(Duration::from_millis(4_500)).await;
    shard
        .repo
        .fail_outbound_reads
        .store(false, Ordering::SeqCst);
    shard.sent(&row, Duration::from_secs(1)).await;
    shard.stop().await;
}

// A waiting row is delivered once to learn that it has no place. From then on the driver
// passes over it, until there is a place for it.
#[tokio::test(start_paused = true)]
async fn waiting_costs_no_deliveries_and_ends_within_one_pass() {
    const ROWS: usize = 2_000;
    let mut shard = Shard::with_crowd(ROWS).await;
    let looked = |shard: &Shard| shard.endpoint.looked.load(Ordering::SeqCst);
    pass(one_pass(ROWS)).await;
    assert_eq!(looked(&shard), ROWS);
    pass(one_pass(ROWS)).await;
    assert_eq!(looked(&shard), ROWS);
    assert!(shard.sent.try_recv().is_err(), "no place was free");

    let freed = std::mem::take(&mut *shard.endpoint.held.lock().unwrap());
    let places = freed.len();
    drop(freed);
    pass(one_pass(ROWS)).await;
    let sent = std::iter::from_fn(|| shard.sent.try_recv().ok())
        .map(|sent| sent.key)
        .collect::<BTreeSet<_>>();
    assert_eq!(sent.len(), places);
    shard.stop().await;
}
