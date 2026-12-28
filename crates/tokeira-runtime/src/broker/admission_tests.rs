//! Generated acquisition and retention contracts, independent of discovery ticks.

use super::*;
use crate::{
    discovery::{DiscoveryRegistry, PlacementQueueHomes},
    shard::ShardOwner,
};
use proptest::prelude::*;
use std::{
    future::{Future, poll_fn},
    task::Poll,
};
use tokeira_types::{
    ShardEpoch, ShardId, TaskKind, bundle_for_partition, workflow_queue_partition,
};
use tokio_util::sync::CancellationToken;

fn queue(index: u32) -> QueueKey {
    QueueKey {
        namespace_id: NamespaceId(uuid::Uuid::nil()),
        task_queue: TaskQueueName(format!("admission-{index}")),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    }
}

fn home_id(queue: &QueueKey) -> ShardId {
    bundle_for_partition(
        workflow_queue_partition(queue.namespace_id, &queue.task_queue.0, 8),
        8,
    )
}

pub(super) fn fixture() -> (InMemoryBroker, Arc<PlacementQueueHomes>) {
    let mut owner = ShardOwner::new(8);
    for id in 0..8 {
        owner.record_acquired(ShardId(id), ShardEpoch::ZERO);
        owner.mark_active(ShardId(id));
    }
    let homes = Arc::new(PlacementQueueHomes {
        owner: Arc::new(StdRwLock::new(owner)),
        counts: StdRwLock::new((8, 8)),
    });
    (InMemoryBroker::with_discovery(homes.clone()), homes)
}

fn task(queue: &QueueKey, id: u32) -> DispatchableWorkflowTask {
    DispatchableWorkflowTask {
        run_key: RunKey(uuid::Uuid::from_u128(u128::from(id) + 1)),
        logical_seq: LogicalTaskSeq(1),
        queue: queue.clone(),
        sticky_preferred: None,
        normal_queue: None,
        sticky_deadline: None,
        priority: None,
        order: None,
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

// While offers lie ready the workers are the bottleneck. New tasks then leave the last
// page of their queue's room to the older ones, which discovery brings.
#[tokio::test]
async fn new_tasks_leave_a_page_of_room_while_offers_lie_ready() {
    use crate::{discovery::PASS_ADMISSIONS, workflow_offers::QUEUE_CAPACITY};
    let (broker, _) = fixture();
    let queue = queue(1);
    let worker = WorkerIdentity("worker".into());
    let offer = async |id: u32, source, sticky: bool| {
        let mut task = task(&queue, id);
        if sticky {
            task.sticky_preferred = Some(worker.clone());
            task.sticky_deadline = Some(OffsetDateTime::now_utc() + time::Duration::seconds(5));
        }
        broker
            .admit_workflow_offer(task, source, None, None, false)
            .await
    };
    let for_new = u32::try_from(QUEUE_CAPACITY - PASS_ADMISSIONS).unwrap();
    for id in 0..for_new {
        let admitted = offer(id, OfferSource::Local, false).await;
        assert_eq!(admitted, OfferAdmission::Admitted);
    }
    for source in [OfferSource::Local, OfferSource::Pushed] {
        assert_eq!(offer(1_000, source, false).await, OfferAdmission::Full);
        assert_eq!(offer(0, source, false).await, OfferAdmission::Known);
    }
    for (id, source, sticky) in [
        (1_000, OfferSource::Discovered, false),
        (1_001, OfferSource::Local, true),
    ] {
        assert_eq!(
            offer(id, source, sticky).await,
            OfferAdmission::Admitted,
            "{source:?}, sticky: {sticky}"
        );
    }

    // Once every offer is in the hands of a poll, the next poll waits, and a new task
    // may have any place that is left.
    let taken = async || {
        let wait = std::time::Duration::ZERO;
        let polled = broker.poll_workflow_task(&queue, &worker, wait).await;
        polled.unwrap().is_some()
    };
    while taken().await {}
    let admitted = offer(1_002, OfferSource::Local, false).await;
    assert_eq!(admitted, OfferAdmission::Admitted);
}

/// The first `count` offers of `queue`, each of a new task that has just been committed.
async fn push_new(broker: &InMemoryBroker, queue: &QueueKey, count: usize) {
    for id in 0..u32::try_from(count).unwrap() {
        let admitted = broker
            .admit_workflow_offer(task(queue, id), OfferSource::Local, None, None, false)
            .await;
        assert_eq!(admitted, OfferAdmission::Admitted);
    }
}

async fn take_one(broker: &InMemoryBroker, queue: &QueueKey) -> Option<RunKey> {
    let worker = WorkerIdentity("worker".into());
    let polled = broker
        .poll_workflow_task(queue, &worker, std::time::Duration::ZERO)
        .await
        .unwrap()?;
    let WorkflowPollResult::Queued(offered, _) = polled else {
        panic!("no start hands a task over here");
    };
    Some(offered.run_key)
}

fn of_priority(queue: &QueueKey, id: u32, priority_key: i32) -> DispatchableWorkflowTask {
    DispatchableWorkflowTask {
        priority: Some(tokeira_kernel::Priority {
            priority_key,
            fairness_key: String::new(),
            fairness_weight: 1.0,
        }),
        ..task(queue, id)
    }
}

/// Have `queue` hold all the offers that it may: new tasks with the ids from 0 on, and a
/// page of older ones with those from 1,000 on.
async fn fill(broker: &InMemoryBroker, homes: &PlacementQueueHomes, queue: &QueueKey) {
    use crate::{discovery::PASS_ADMISSIONS, workflow_offers::QUEUE_CAPACITY};
    push_new(broker, queue, QUEUE_CAPACITY - PASS_ADMISSIONS).await;
    let home = homes.local_home(queue).unwrap();
    let mut page = broker.reserve_offers(&home, PASS_ADMISSIONS).await;
    for id in 1_000..1_000 + u32::try_from(PASS_ADMISSIONS).unwrap() {
        let older = task(queue, id);
        let admitted = broker
            .publish_discovered(older, OffsetDateTime::UNIX_EPOCH, &mut page)
            .await;
        assert_eq!(admitted, OfferAdmission::Admitted);
    }
}

/// Have `count` polls wait on `polled`, which take the tasks of `normal` too.
async fn park(
    broker: &InMemoryBroker,
    polled: &QueueKey,
    normal: Option<&QueueKey>,
    count: u32,
) -> tokio::task::JoinSet<Result<Option<WorkflowPollResult>>> {
    let mut polls = tokio::task::JoinSet::new();
    for _ in 0..count {
        let (broker, polled, normal) = (broker.clone(), polled.clone(), normal.cloned());
        polls.spawn(async move {
            let worker = WorkerIdentity("worker".into());
            broker
                .poll_workflow_activation(
                    &polled,
                    normal.as_ref(),
                    &worker,
                    Duration::from_secs(60),
                )
                .await
        });
    }
    while broker.workflow_waiter_counts().await.get(polled) != Some(&count) {
        tokio::task::yield_now().await;
    }
    polls
}

// A poll whose client goes is dropped where it stands. If it were still taken for one
// that waits, new tasks would have every place from then on, and older ones none.
#[tokio::test]
async fn polls_that_are_gone_let_no_new_task_have_a_kept_place() {
    use crate::{discovery::PASS_ADMISSIONS, workflow_offers::QUEUE_CAPACITY};
    let (normal, sticky) = (queue(1), queue(2));
    for (polled, alias) in [(&sticky, Some(&normal)), (&normal, None)] {
        let (broker, _) = fixture();
        let count = u32::try_from(QUEUE_CAPACITY).unwrap();
        park(&broker, polled, alias, count).await.shutdown().await;

        push_new(&broker, &normal, QUEUE_CAPACITY - PASS_ADMISSIONS).await;
        let next = task(&normal, 1_000);
        let refused = broker
            .admit_workflow_offer(next, OfferSource::Local, None, None, false)
            .await;
        assert_eq!(refused, OfferAdmission::Full, "polls on {polled:?}");
        assert!(no_poll_waits(&broker).await);
    }
}

async fn no_poll_waits(broker: &InMemoryBroker) -> bool {
    let counted = !broker.workflow_waiter_counts().await.is_empty();
    let waiters = &broker.inner.lock().await.workflow_waiters;
    !counted && waiters.values().all(VecDeque::is_empty)
}

// A start hands its poll back after the poll's client has gone and its note was read.
// Nobody would take off a waiter that is parked then.
#[tokio::test]
async fn a_reserved_poll_that_is_gone_is_not_parked_again() {
    let (broker, _) = fixture();
    let queue = queue(1);
    let mut polls = park(&broker, &queue, None, 1).await;
    let reserved = broker.try_reserve_poller(&queue).await.unwrap();
    polls.shutdown().await;
    assert!(no_poll_waits(&broker).await);
    broker.return_reserved_poller(reserved).await;
    assert!(no_poll_waits(&broker).await);
}

// A poll takes its waiter off as it takes a task. That it ends after this takes no
// other one off.
#[tokio::test]
async fn a_poll_that_has_had_a_task_is_taken_off_once() {
    let (normal, sticky) = (queue(1), queue(2));
    for (polled, alias) in [(&sticky, Some(&normal)), (&normal, None)] {
        let (broker, _) = fixture();
        let mut polls = park(&broker, polled, alias, 3).await;
        push_new(&broker, &normal, 1).await;
        let taken = polls.join_next().await.unwrap().unwrap().unwrap();
        assert!(taken.is_some());
        assert_eq!(broker.workflow_waiter_counts().await[&normal], 2);
        polls.shutdown().await;
        assert!(no_poll_waits(&broker).await);
    }
}

struct AtEnd<F: FnMut()>(F);

impl<F: FnMut()> Drop for AtEnd<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

// A task that waits again keeps its place in the order and its offer, and the polls
// that may take it hear of it: those of its queue, and those of a sticky queue that
// falls back to it.
#[tokio::test(start_paused = true)]
async fn a_task_whose_poll_went_away_goes_to_the_next_poll() {
    let (normal, sticky) = (queue(1), queue(2));
    let worker = WorkerIdentity("worker".into());
    for (tier, polled, alias) in [
        (&normal, &normal, None),
        (&normal, &sticky, Some(&normal)),
        (&sticky, &sticky, Some(&normal)),
    ] {
        let (broker, _) = fixture();
        broker.record_workflow_poller(&sticky, &worker).await;
        for id in 0..2 {
            let task = DispatchableWorkflowTask {
                sticky_preferred: (tier == &sticky).then(|| worker.clone()),
                ..task(tier, id)
            };
            broker.publish_workflow_task(task, None).await;
        }
        let take = async || {
            let had = broker
                .poll_workflow_activation(polled, alias, &worker, Duration::ZERO)
                .await
                .unwrap();
            let Some(WorkflowPollResult::Queued(task, stamp)) = had else {
                panic!("no task for a poll of {polled:?}");
            };
            (task, stamp)
        };
        let (first, stamp) = take().await;
        let (second, other_stamp) = take().await;
        let mut polls = park(&broker, polled, alias, 1).await;

        let from = Instant::now();
        for (task, stamp) in [(&second, &other_stamp), (&first, &stamp)] {
            // The next start must find that nobody waits for this one, so this one has to
            // end before its task can be given out again.
            let (given_up, saw) = (broker.given_up.clone(), Arc::new(StdMutex::new(None)));
            let already = given_up.lock().unwrap().len();
            let at_end = AtEnd({
                let saw = saw.clone();
                move || *saw.lock().unwrap() = Some(given_up.lock().unwrap().len())
            });
            let start = async move |_| {
                let _at_end = at_end;
                std::future::pending::<()>().await;
            };
            drop(broker.start_taken(task.clone(), stamp, start));
            assert_eq!(*saw.lock().unwrap(), Some(already));
        }
        // The discovery loop hears of them and does this.
        let heard = broker.offer_capacity_changed();
        let heard = tokio::time::timeout(Duration::from_secs(1), heard).await;
        heard.expect("discovery isn't told");
        broker.expire_offers(Instant::now()).await;

        let next = polls.join_next().await.unwrap().unwrap().unwrap();
        assert_eq!(from.elapsed(), Duration::ZERO);
        let Some(WorkflowPollResult::Queued(task, next_stamp)) = next else {
            panic!("no task for the poll that waits: {next:?}");
        };
        assert_eq!((task, next_stamp.entered_at), (first, stamp.entered_at));
        assert_eq!(take().await.0, second);
    }
}

// The start of a task has its answer, or the offer has ended since. Nobody else may have
// the task from this offer.
#[tokio::test]
async fn only_the_offer_a_poll_still_holds_waits_again() {
    let (broker, _) = fixture();
    let queue = queue(1);
    let worker = WorkerIdentity("worker".into());
    push_new(&broker, &queue, 3).await;
    let mut taken = Vec::new();
    for _ in 0..3 {
        let took = broker.try_take(&queue, None, false, &worker, None, Instant::now());
        taken.push(took.await.unwrap().unwrap());
    }
    let (answered, stamp) = &taken[0];
    let answer = |_| std::future::ready(());
    broker.start_taken(answered.clone(), stamp, answer).await;
    let starts = [1, 2].map(|index: usize| {
        let (task, stamp) = &taken[index];
        broker.start_taken(task.clone(), stamp, |_| std::future::pending::<()>())
    });
    let (finished, stamp) = &taken[1];
    let key = (finished.run_key, finished.logical_seq);
    broker.finish_offer(key, stamp.entered_at).await;
    // The third task has been offered anew meanwhile.
    let (replaced, stamp) = &taken[2];
    let key = (replaced.run_key, replaced.logical_seq);
    broker.finish_offer(key, stamp.entered_at).await;
    let again = broker
        .admit_workflow_offer(replaced.clone(), OfferSource::Local, None, None, false)
        .await;
    assert_eq!(again, OfferAdmission::Admitted);
    drop(starts);
    broker.expire_offers(Instant::now()).await;
    // A take would pass over an old copy. It would count as waiting work all the same.
    let inner = broker.inner.lock().await;
    let ready = inner.general_ready.get(&queue).map(|ready| ready.len());
    drop(inner);
    assert_eq!(ready, Some(1));

    let mut offered = Vec::new();
    while let Some((task, _)) = broker
        .try_take(&queue, None, false, &worker, None, Instant::now())
        .await
        .unwrap()
    {
        offered.push(task.run_key);
    }
    assert_eq!(offered, [replaced.run_key]);
}

// A poll that has taken a task and then waits for something else would take the task
// along if its client went just then. Here the broker's lock is wanted all the time, so
// each time the poll asks for it again it has to wait.
#[tokio::test]
async fn a_poll_has_nothing_to_wait_for_once_it_has_a_task() {
    let queue = queue(1);
    for waits_already in [true, false] {
        let (broker, _) = fixture();
        let mut polls = tokio::task::JoinSet::new();
        if waits_already {
            polls = park(&broker, &queue, None, 1).await;
        }
        push_new(&broker, &queue, 1).await;
        if !waits_already {
            let (broker, queue) = (broker.clone(), queue.clone());
            polls.spawn(async move {
                let worker = WorkerIdentity("worker".into());
                broker
                    .poll_workflow_activation(&queue, None, &worker, Duration::ZERO)
                    .await
            });
        }
        let ended = loop {
            let inner = broker.inner.lock().await;
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            let ready = inner.general_ready.get(&queue);
            if ready.is_none_or(|ready| ready.is_empty()) {
                break polls.try_join_next();
            }
        };
        let had = ended.expect("the poll still waits").unwrap().unwrap();
        assert!(matches!(had, Some(WorkflowPollResult::Queued(..))));
    }
}

// Priority comes first, also in a queue that has no place left: the task that would go
// last gives up its own. That one goes on waiting in storage, where a pass finds it.
#[tokio::test]
async fn an_urgent_task_has_a_place_in_a_full_queue() {
    use crate::{discovery::PASS_ADMISSIONS, workflow_offers::QUEUE_CAPACITY};
    let (broker, homes) = fixture();
    let queue = queue(1);
    fill(&broker, &homes, &queue).await;
    let push = async |id, priority_key| {
        let task = of_priority(&queue, id, priority_key);
        broker
            .admit_workflow_offer(task, OfferSource::Local, None, None, false)
            .await
    };
    let ready = async || broker.with_offers(|offers| offers.ready(&queue)).await;

    assert_eq!(ready().await, QUEUE_CAPACITY);
    for not_urgent in [3, 4, 5] {
        assert_eq!(push(2_000, not_urgent).await, OfferAdmission::Full);
    }
    assert_eq!(push(2_001, 2).await, OfferAdmission::Admitted);
    assert_eq!(push(2_002, 1).await, OfferAdmission::Admitted);
    assert_eq!(ready().await, QUEUE_CAPACITY, "the limit holds");
    let last = u32::try_from(QUEUE_CAPACITY - PASS_ADMISSIONS).unwrap() - 1;
    for (id, known) in [(last, false), (last - 1, false), (last - 2, true)] {
        let task = task(&queue, id);
        let key = (task.run_key, task.logical_seq);
        assert_eq!(broker.knows_offer(key).await, known, "{id}");
    }
    for next in [2_002, 2_001, 1_000] {
        let taken = take_one(&broker, &queue).await;
        assert_eq!(taken, Some(task(&queue, next).run_key));
    }
}

// The queues of a home share a limit. A task that finds it reached has a place from the
// less urgent ones of its own queue, also if that could have more.
#[tokio::test]
async fn an_urgent_task_has_a_place_in_a_full_home() {
    use crate::workflow_offers::HOME_CAPACITY;
    let (broker, homes) = fixture();
    let queue = queue(1);
    push_new(&broker, &queue, 3).await;
    let home = homes.local_home(&queue).unwrap();
    let others = broker.reserve_offers(&home, HOME_CAPACITY).await;
    assert_eq!(others.remaining(), HOME_CAPACITY - 3);
    for (id, priority_key, admitted) in [
        (10, 3, OfferAdmission::Full),
        (11, 1, OfferAdmission::Admitted),
    ] {
        let task = of_priority(&queue, id, priority_key);
        let result = broker
            .admit_workflow_offer(task, OfferSource::Local, None, None, false)
            .await;
        assert_eq!(result, admitted, "{id}");
    }
    for (id, known) in [(0, true), (1, true), (2, false), (11, true)] {
        let task = task(&queue, id);
        let key = (task.run_key, task.logical_seq);
        assert_eq!(broker.knows_offer(key).await, known, "{id}");
    }
}

// An offer gives up its place only to a task that has it then.
#[tokio::test]
async fn no_offer_gives_way_to_a_task_that_is_refused() {
    use crate::workflow_offers::{BYTE_CAPACITY, QUEUE_CAPACITY, serialized_hint_bytes};
    let (broker, homes) = fixture();
    let (queue, other) = (queue(1), queue(2));
    fill(&broker, &homes, &queue).await;
    let last = task(&queue, 191);
    let has_last = async || broker.knows_offer((last.run_key, last.logical_seq)).await;
    let push = async |task: &DispatchableWorkflowTask| {
        broker
            .admit_workflow_offer(task.clone(), OfferSource::Local, None, None, false)
            .await
    };
    let urgent = of_priority(&queue, 2_000, 1);
    let too_late = DispatchableWorkflowTask {
        sticky_deadline: Some(OffsetDateTime::UNIX_EPOCH),
        ..urgent.clone()
    };
    assert_eq!(push(&too_late).await, OfferAdmission::Expired);
    assert!(has_last().await);

    // A hint of another queue has all the bytes but those of the urgent task and of the
    // offers that stay beside it. First it has one more.
    let bytes = |task| serialized_hint_bytes(task, BYTE_CAPACITY);
    let left = BYTE_CAPACITY - (QUEUE_CAPACITY - 1) * bytes(&last) - bytes(&urgent);
    let home = homes.local_home(&other).unwrap();
    let key = (RunKey::new(), LogicalTaskSeq(1));
    for (bytes, admitted, stays) in [
        (left + 1, OfferAdmission::Full, true),
        (left, OfferAdmission::Admitted, false),
    ] {
        let now = Instant::now();
        let (result, revision, _) = broker.inner.lock().await.offers.admit(OfferAdmissionInput {
            key,
            queue: other.clone(),
            home: &home,
            now,
            reserved: false,
            bytes,
            deadline: None,
            retarget: false,
        });
        assert_eq!(result, OfferAdmission::Admitted);
        assert_eq!(push(&urgent).await, admitted);
        assert_eq!(has_last().await, stays);
        let offers = &mut broker.inner.lock().await.offers;
        assert!(offers.take(key, revision, now).is_some());
        assert!(offers.finish(key, revision));
    }
}

// A poll that waits takes the next offer, so the new task doesn't stand in the way of
// the older ones. A poll that waits on a sticky queue takes from the normal one too.
#[tokio::test]
async fn a_new_task_has_any_place_while_more_polls_wait_than_offers_lie_ready() {
    use crate::{discovery::PASS_ADMISSIONS, workflow_offers::QUEUE_CAPACITY};
    let (broker, _) = fixture();
    let (normal, sticky) = (queue(1), queue(2));
    push_new(&broker, &normal, QUEUE_CAPACITY - PASS_ADMISSIONS).await;
    while take_one(&broker, &normal).await.is_some() {}
    let worker = WorkerIdentity("worker".into());
    let mut waiting = Vec::new();
    for (queue, alias) in [(&normal, None), (&normal, None), (&sticky, Some(&normal))] {
        let parked = broker
            .insert_workflow_waiter(queue, alias, alias.is_some(), worker.clone())
            .await;
        waiting.push(parked);
    }
    for (id, admitted) in [
        (1_000, OfferAdmission::Admitted),
        (1_001, OfferAdmission::Admitted),
        (1_002, OfferAdmission::Admitted),
        (1_003, OfferAdmission::Full),
    ] {
        let task = task(&normal, id);
        let result = broker
            .admit_workflow_offer(task, OfferSource::Local, None, None, false)
            .await;
        assert_eq!(result, admitted, "{id}");
    }
}

// A sticky task that finds its worker gone goes to the normal queue. Its row stays a
// sticky one, and no pass reads those, so it isn't left to storage. For the same reason
// it doesn't give up its place to a task that is more urgent.
#[tokio::test]
async fn a_task_that_fell_back_from_its_sticky_queue_has_any_place() {
    use crate::{discovery::PASS_ADMISSIONS, workflow_offers::QUEUE_CAPACITY};
    let (broker, _) = fixture();
    let queue = queue(1);
    push_new(&broker, &queue, QUEUE_CAPACITY - PASS_ADMISSIONS).await;
    let deadline = OffsetDateTime::now_utc() + time::Duration::seconds(5);
    let push = async |task| {
        broker
            .admit_workflow_offer(task, OfferSource::Pushed, None, None, false)
            .await
    };
    let fell_back = |id| DispatchableWorkflowTask {
        sticky_deadline: Some(deadline),
        ..task(&queue, id)
    };
    for id in 1_000..1_000 + u32::try_from(PASS_ADMISSIONS).unwrap() {
        assert_eq!(push(fell_back(id)).await, OfferAdmission::Admitted);
    }
    assert_eq!(push(fell_back(2_000)).await, OfferAdmission::Full);

    // The new tasks give way, and then nothing is left that may.
    for id in 0..u32::try_from(QUEUE_CAPACITY - PASS_ADMISSIONS).unwrap() {
        let urgent = of_priority(&queue, 3_000 + id, 1);
        assert_eq!(push(urgent).await, OfferAdmission::Admitted);
    }
    let urgent = of_priority(&queue, 4_000, 1);
    assert_eq!(push(urgent).await, OfferAdmission::Full);
    for id in 1_000..1_000 + u32::try_from(PASS_ADMISSIONS).unwrap() {
        let task = fell_back(id);
        assert!(broker.knows_offer((task.run_key, task.logical_seq)).await);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: queue-home-delivery, Property 4: only the sticky home judges availability.
    #[test]
    fn property_4_off_home_sticky_never_selects_local_fallback(index in 0u32..100) {
        runtime().block_on(async {
            let (broker, homes) = fixture();
            let sticky = queue(index);
            let normal = (index + 1..index + 100).map(queue).find(|q| home_id(q) != home_id(&sticky)).unwrap();
            homes.owner.write().unwrap().remove(home_id(&sticky));
            let mut offer = task(&sticky, index);
            offer.sticky_preferred = Some(WorkerIdentity("absent-here".into()));
            offer.normal_queue = Some(normal.clone());
            offer.sticky_deadline = Some(OffsetDateTime::now_utc() + time::Duration::seconds(30));
            prop_assert_eq!(broker.admit_workflow_offer(offer, OfferSource::Pushed, None, None, false).await, OfferAdmission::NotHome);
            prop_assert_eq!(broker.backlog_stats(&normal).await.count, 0);
            Ok(())
        })?;
    }

    // Feature: queue-home-delivery, Property 5: cancellation fences dequeue before cleanup.
    #[test]
    fn property_5_cancelled_generation_cannot_dequeue(index in 0u32..100, copies in 1..8usize) {
        runtime().block_on(async {
            let (broker, homes) = fixture();
            let queue = queue(index);
            let task = task(&queue, index);
            for _ in 0..copies { broker.publish_workflow_task(task.clone(), None).await; }
            homes.local_home(&queue).unwrap().cancel.cancel();
            prop_assert!(broker.try_claim_workflow_task(&queue, task.run_key).await.is_none(), "retired acquisition still exposes a ready offer");
            Ok(())
        })?;
    }

    // Feature: queue-home-delivery, Property 2: colocated homes retain independent copies.
    #[test]
    fn property_2_colocated_distinct_homes(index in 0u32..100) {
        runtime().block_on(async {
            let (broker, _) = fixture();
            let first = queue(index);
            let second = (index + 1..index + 100).map(queue).find(|q| home_id(q) != home_id(&first)).unwrap();
            let task = task(&first, index);
            broker.publish_workflow_task(task.clone(), None).await;
            broker.publish_workflow_task(DispatchableWorkflowTask { queue: second.clone(), ..task.clone() }, None).await;
            prop_assert!(broker.try_claim_workflow_task(&first, task.run_key).await.is_some());
            prop_assert!(broker.try_claim_workflow_task(&second, task.run_key).await.is_some(), "another colocated home suppressed admission");
            Ok(())
        })?;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: queue-home-delivery, Property 2: every publication source shares one retained incarnation.
    #[test]
    fn property_2_publication_discovery_races(sources in prop::collection::vec(0u8..3, 3..24), index in 0u32..100) {
        runtime().block_on(async {
            let (broker, homes) = fixture();
            let queue = queue(index);
            let task = task(&queue, index);
            let home = homes.local_home(&queue).unwrap();
            let sources = [vec![0, 1, 2], sources].concat();
            let barrier = Arc::new(tokio::sync::Barrier::new(sources.len()));
            let mut attempts = tokio::task::JoinSet::new();
            for source in sources {
                let broker = broker.clone();
                let task = task.clone();
                let home = home.clone();
                let barrier = barrier.clone();
                attempts.spawn(async move {
                    barrier.wait().await;
                    match source {
                        0 => broker.publish_workflow_task(task, None).await,
                        1 => {
                            let mut reservation = broker.reserve_offers(&home, 1).await;
                            assert!(matches!(broker.publish_discovered(task, OffsetDateTime::UNIX_EPOCH, &mut reservation).await, OfferAdmission::Known | OfferAdmission::Admitted));
                        }
                        _ => { assert!(matches!(broker.admit_workflow_offer(task, OfferSource::Pushed, None, None, false).await, OfferAdmission::Known | OfferAdmission::Admitted)); }
                    }
                });
            }
            while let Some(result) = attempts.join_next().await { result.unwrap(); }
            let stamp = broker.try_take(&queue, None, false, &WorkerIdentity("worker".into()), None, Instant::now()).await.unwrap().unwrap().1;
            prop_assert_eq!(broker.admit_workflow_offer(task.clone(), OfferSource::Pushed, None, None, false).await, OfferAdmission::Known);
            prop_assert!(broker.try_claim_workflow_task(&queue, task.run_key).await.is_none());
            broker.finish_offer((task.run_key, task.logical_seq), stamp.entered_at).await;
            prop_assert!(!broker.knows_offer((task.run_key, task.logical_seq)).await);
            prop_assert_eq!(broker.inner.lock().await.offers.available(home.id), crate::workflow_offers::HOME_CAPACITY);
            Ok(())
        })?;
    }

    // Feature: queue-home-delivery, Property 2: a current fallback replaces one revision; old peer hints/results cannot undo it.
    #[test]
    fn property_2_same_home_retarget_and_late_result(index in 0u32..100, in_flight in any::<bool>(), copies in 1usize..8) {
        runtime().block_on(async {
            let (broker, _) = fixture();
            let sticky = queue(index);
            let normal = (index + 1..index + 1000).map(queue).find(|q| home_id(q) == home_id(&sticky)).unwrap();
            let worker = WorkerIdentity("sticky-worker".into());
            broker.record_workflow_poller(&sticky, &worker).await;
            let sticky_task = DispatchableWorkflowTask {
                sticky_preferred: Some(worker.clone()), normal_queue: Some(normal.clone()),
                sticky_deadline: Some(OffsetDateTime::now_utc() + time::Duration::seconds(2)),
                ..task(&sticky, index)
            };
            prop_assert_eq!(broker.admit_workflow_offer(sticky_task.clone(), OfferSource::Pushed, None, None, false).await, OfferAdmission::Admitted);
            let old = if in_flight {
                broker.try_take(&sticky, None, true, &worker, None, Instant::now()).await.unwrap().unwrap().1
            } else {
                broker.inner.lock().await.sticky_ready.get(&sticky).unwrap().front().unwrap().entered_at.into()
            };
            let normal_task = DispatchableWorkflowTask { queue: normal.clone(), sticky_preferred: None, normal_queue: None, ..sticky_task.clone() };
            for _ in 0..copies { broker.publish_workflow_task(normal_task.clone(), None).await; }
            if let Some(cancel) = old.cancel { prop_assert!(cancel.is_cancelled()); }
            prop_assert_eq!(broker.admit_workflow_offer(sticky_task.clone(), OfferSource::Pushed, None, None, false).await, OfferAdmission::Known);
            let current = broker.try_take(&normal, None, false, &worker, None, Instant::now()).await.unwrap().unwrap().1;
            prop_assert_ne!(current.entered_at, old.entered_at);
            broker.finish_offer((normal_task.run_key, normal_task.logical_seq), old.entered_at).await;
            prop_assert_eq!(broker.admit_workflow_offer(normal_task.clone(), OfferSource::Pushed, None, None, false).await, OfferAdmission::Known);
            prop_assert!(broker.try_claim_workflow_task_for_worker(&sticky, sticky_task.run_key, Some(&worker)).await.is_none());
            broker.expire_offers(Instant::now() + Duration::from_secs(2)).await;
            prop_assert!(current.cancel.unwrap().is_cancelled());
            prop_assert!(!broker.knows_offer((normal_task.run_key, normal_task.logical_seq)).await);
            Ok(())
        })?;
    }

    // Feature: queue-home-delivery, Property 2: a byte refusal returns the entire unused page reservation.
    #[test]
    fn property_2_full_releases_reservations(index in 0u32..100, slots in 1usize..65, bytes_full in any::<bool>()) {
        runtime().block_on(async {
            let (broker, homes) = fixture();
            let queue = queue(index);
            let home = homes.local_home(&queue).unwrap();
            let mut reservation = broker.reserve_offers(&home, slots).await;
            let count = if bytes_full { 1 } else { crate::workflow_offers::QUEUE_CAPACITY };
            for id in 0..count {
                let hint = task(&queue, id as u32);
                prop_assert_eq!(broker.inner.lock().await.offers.admit(OfferAdmissionInput {
                    key: (hint.run_key, hint.logical_seq), queue: queue.clone(), home: &home, now: Instant::now(), reserved: false,
                    bytes: if bytes_full { crate::workflow_offers::BYTE_CAPACITY } else { crate::workflow_offers::serialized_hint_bytes(&hint, crate::workflow_offers::BYTE_CAPACITY) },
                    deadline: None, retarget: true,
                }).0, OfferAdmission::Admitted);
            }
            prop_assert_eq!(broker.publish_discovered(task(&queue, 10000), OffsetDateTime::UNIX_EPOCH, &mut reservation).await, OfferAdmission::Full);
            prop_assert_eq!(reservation.remaining(), 0);
            prop_assert_eq!(broker.inner.lock().await.offers.available(home.id), crate::workflow_offers::HOME_CAPACITY - count);
            Ok(())
        })?;
    }

    // Feature: queue-home-delivery, Property 5: Known and new admissions recheck the receiver's captured acquisition under the lock.
    #[test]
    fn property_5_admission_rechecks_acquisition(index in 0u32..100, ending in 0u8..3, known in any::<bool>()) {
        runtime().block_on(async {
            let (broker, homes) = fixture();
            let queue = queue(index);
            let task = task(&queue, index);
            if known { broker.publish_workflow_task(task.clone(), None).await; }
            let lock = broker.inner.lock().await;
            let mut admission = Box::pin(broker.admit_workflow_offer(task, OfferSource::Pushed, None, None, false));
            poll_fn(|cx| { assert!(admission.as_mut().poll(cx).is_pending()); Poll::Ready(()) }).await;
            if ending == 0 {
                let mut owner = homes.owner.write().unwrap();
                owner.record_acquired(home_id(&queue), ShardEpoch::ZERO);
                owner.mark_active(home_id(&queue));
            } else if ending == 1 { homes.local_home(&queue).unwrap().cancel.cancel(); }
            else { *homes.local_home(&queue).unwrap().deadline.lock().unwrap() = Some(Instant::now()); }
            drop(lock);
            prop_assert_eq!(admission.await, OfferAdmission::NotHome);
            Ok(())
        })?;
    }

    // Feature: queue-home-delivery, Property 5: loss/deadline cleanup is independent of discovery and isolated from replacements.
    #[test]
    fn property_5_cleanup_without_discovery(index in 0u32..100, deadline in any::<bool>(), replace in any::<bool>(), slots in 1usize..65) {
        runtime().block_on(async {
            tokio::time::pause();
            let (broker, homes) = fixture();
            let registry = DiscoveryRegistry::default();
            let queue = queue(index);
            let old_home = homes.local_home(&queue).unwrap();
            if deadline { *old_home.deadline.lock().unwrap() = Some(Instant::now() + Duration::from_secs(1)); }
            let hint = task(&queue, index);
            let ready_hint = task(&queue, index + 1000);
            broker.publish_workflow_task(hint.clone(), None).await;
            broker.publish_workflow_task(ready_hint.clone(), None).await;
            let stamp = broker.try_take(&queue, None, false, &WorkerIdentity("worker".into()), None, Instant::now()).await.unwrap().unwrap().1;
            let old_reservation = broker.reserve_offers(&old_home, slots).await;
            let _old_demand = registry.register_poll(queue.clone(), old_home.clone(), Instant::now());
            let stop = CancellationToken::new();
            let worker = tokio::spawn(broker.clone().run_retirement(registry.clone(), stop.clone()));
            let retired = broker.capacity_changed.notified();
            tokio::pin!(retired);
            retired.as_mut().enable();
            if deadline { tokio::time::advance(Duration::from_secs(1)).await; }
            else { homes.owner.write().unwrap().mark_draining(old_home.id); }
            if replace {
                let mut owner = homes.owner.write().unwrap();
                owner.record_acquired(old_home.id, ShardEpoch::ZERO);
                owner.mark_active(old_home.id);
            }
            let replacement = if replace {
                let new_home = homes.local_home(&queue).unwrap();
                broker.publish_workflow_task(hint.clone(), None).await;
                Some((broker.reserve_offers(&new_home, slots).await, registry.register_poll(queue.clone(), new_home, Instant::now())))
            } else { None };
            tokio::time::timeout(Duration::from_secs(2), retired).await.unwrap();
            prop_assert!(stamp.cancel.unwrap().is_cancelled());
            prop_assert!(!broker.inner.lock().await.acquisitions.contains_key(&(old_home.id, old_home.generation)));
            prop_assert_eq!(registry.registered_ranges(), usize::from(replace));
            prop_assert!(!broker.inner.lock().await.general_ready.get(&queue).unwrap().iter().any(|entry| entry.task.run_key == ready_hint.run_key));
            broker.retire_acquisition(&old_home, "cancelled").await;
            drop(old_reservation);
            broker.finish_offer((hint.run_key, hint.logical_seq), stamp.entered_at).await;
            if replace {
                prop_assert!(broker.try_claim_workflow_task(&queue, hint.run_key).await.is_some());
                prop_assert_eq!(broker.inner.lock().await.offers.available(old_home.id), crate::workflow_offers::HOME_CAPACITY - slots - 1);
            } else { prop_assert!(!broker.inner.lock().await.offers.contains((hint.run_key, hint.logical_seq))); }
            drop(replacement);
            stop.cancel();
            worker.await.unwrap();
            Ok(())
        })?;
    }

    // Feature: queue-home-delivery, Property 5: a remote sticky alias cannot claim a locally retained normal offer.
    #[test]
    fn property_5_sticky_poll_requires_its_home(index in 0u32..100) {
        runtime().block_on(async {
            let (broker, homes) = fixture();
            let normal = queue(index);
            let sticky = (index + 1..index + 100).map(queue).find(|q| home_id(q) != home_id(&normal)).unwrap();
            homes.owner.write().unwrap().mark_draining(home_id(&sticky));
            let hint = task(&normal, index);
            broker.publish_workflow_task(hint.clone(), None).await;
            let worker = WorkerIdentity("worker".into());
            prop_assert!(broker.try_take(&sticky, Some(&normal), true, &worker, None, Instant::now()).await.unwrap().is_none());
            prop_assert!(broker.try_claim_workflow_task_for_worker_with_normal(&sticky, Some(&normal), hint.run_key, Some(&worker)).await.is_none());
            prop_assert!(broker.try_claim_workflow_task(&normal, hint.run_key).await.is_some());
            Ok(())
        })?;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: queue-home-delivery, Property 5: renewal postpones cleanup, but its absolute deadline still wakes it.
    #[test]
    fn property_5_renewed_deadline(index in 0u32..100, extension in 2u64..5) {
        runtime().block_on(async {
            tokio::time::pause();
            let (broker, homes) = fixture();
            let queue = queue(index);
            let home = homes.local_home(&queue).unwrap();
            let origin = Instant::now();
            *home.deadline.lock().unwrap() = Some(origin + Duration::from_secs(1));
            broker.publish_workflow_task(task(&queue, index), None).await;
            let stop = CancellationToken::new();
            let work = tokio::spawn(broker.clone().run_retirement(DiscoveryRegistry::default(), stop.clone()));
            let mut deadline_wait = Box::pin(home.retired());
            poll_fn(|cx| { assert!(deadline_wait.as_mut().poll(cx).is_pending()); Poll::Ready(()) }).await;
            *home.deadline.lock().unwrap() = Some(origin + Duration::from_secs(extension));
            tokio::time::advance(Duration::from_secs(1)).await;
            poll_fn(|cx| { assert!(deadline_wait.as_mut().poll(cx).is_pending()); Poll::Ready(()) }).await;
            prop_assert!(broker.inner.lock().await.offers.contains((task(&queue, index).run_key, LogicalTaskSeq(1))));
            let changed = broker.capacity_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            tokio::time::advance(Duration::from_secs(extension - 1)).await;
            prop_assert_eq!(deadline_wait.await, "deadline");
            tokio::time::timeout(Duration::from_secs(1), changed).await.unwrap();
            prop_assert!(!broker.inner.lock().await.offers.contains((task(&queue, index).run_key, LogicalTaskSeq(1))));
            stop.cancel();
            work.await.unwrap();
            Ok(())
        })?;
    }

    // Feature: queue-home-delivery, Property 5: a caller's stale page reservation cannot authorize the receiver's new acquisition.
    #[test]
    fn property_5_stale_page_reservation(index in 0u32..100, slots in 1usize..65) {
        runtime().block_on(async {
            let (broker, homes) = fixture();
            let queue = queue(index);
            let old = homes.local_home(&queue).unwrap();
            let mut reservation = broker.reserve_offers(&old, slots).await;
            {
                let mut owner = homes.owner.write().unwrap();
                owner.record_acquired(old.id, ShardEpoch::ZERO);
                owner.mark_active(old.id);
            }
            let hint = task(&queue, index);
            prop_assert_eq!(broker.publish_discovered(hint.clone(), OffsetDateTime::UNIX_EPOCH, &mut reservation).await, OfferAdmission::NotHome);
            prop_assert_eq!(reservation.remaining(), 0);
            prop_assert_eq!(broker.admit_workflow_offer(hint, OfferSource::Pushed, None, None, false).await, OfferAdmission::Admitted);
            broker.retire_acquisition(&old, "cancelled").await;
            prop_assert_eq!(broker.inner.lock().await.offers.available(old.id), crate::workflow_offers::HOME_CAPACITY - 1);
            Ok(())
        })?;
    }
}

async fn notification_pending(notify: &Notify) -> bool {
    let mut notified = Box::pin(notify.notified());
    poll_fn(|cx| Poll::Ready(notified.as_mut().poll(cx).is_ready())).await
}

#[tokio::test]
async fn retirement_wakes_only_for_new_acquisitions() {
    let (broker, homes) = fixture();
    let queue = queue(0);
    let home = homes.local_home(&queue).unwrap();
    drop(broker.reserve_offers(&home, 1).await);
    assert!(notification_pending(&broker.retirement_changed).await);
    drop(broker.reserve_offers(&home, 1).await);
    assert!(
        !notification_pending(&broker.retirement_changed).await,
        "repeat reservation woke retirement"
    );
    broker.publish_workflow_task(task(&queue, 0), None).await;
    assert!(
        !notification_pending(&broker.retirement_changed).await,
        "admission on a watched home woke retirement"
    );
    {
        let mut owner = homes.owner.write().unwrap();
        owner.record_acquired(home.id, ShardEpoch::ZERO);
        owner.mark_active(home.id);
    }
    broker.publish_workflow_task(task(&queue, 0), None).await;
    assert!(notification_pending(&broker.retirement_changed).await);
    broker.publish_workflow_task(task(&queue, 0), None).await;
    assert!(!notification_pending(&broker.retirement_changed).await);
    let registry = DiscoveryRegistry::default();
    let home = homes.local_home(&queue).unwrap();
    let _first = registry.register_poll(queue.clone(), home.clone(), Instant::now());
    assert!(notification_pending(&registry.retirement_wake).await);
    let _second = registry.register_poll(queue, home, Instant::now());
    assert!(!notification_pending(&registry.retirement_wake).await);
}

#[derive(Debug)]
struct CountingHomes {
    homes: Arc<PlacementQueueHomes>,
    calls: AtomicUsize,
}

impl QueueHomeProvider for CountingHomes {
    fn local_home(&self, queue: &QueueKey) -> Option<QueueHome> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.homes.local_home(queue)
    }
}

#[tokio::test]
async fn expiry_does_not_query_placement_per_offer() {
    let (_, homes) = fixture();
    let counted = Arc::new(CountingHomes {
        homes: homes.clone(),
        calls: AtomicUsize::new(0),
    });
    let broker = InMemoryBroker::with_discovery(counted.clone());
    let queue = queue(0);
    for id in 0..32 {
        broker.publish_workflow_task(task(&queue, id), None).await;
    }
    counted.calls.store(0, Ordering::SeqCst);
    broker.expire_offers(Instant::now()).await;
    assert_eq!(
        counted.calls.load(Ordering::SeqCst),
        0,
        "expiry queried placement"
    );
    broker.publish_workflow_task(task(&queue, 32), None).await;
    assert_eq!(
        counted.calls.load(Ordering::SeqCst),
        2,
        "publication inspected other offers' homes"
    );
    let old = homes.local_home(&queue).unwrap();
    {
        let mut owner = homes.owner.write().unwrap();
        owner.record_acquired(old.id, ShardEpoch::ZERO);
        owner.mark_active(old.id);
    }
    assert!(
        broker
            .try_claim_workflow_task(&queue, task(&queue, 0).run_key)
            .await
            .is_none()
    );
    broker.retire_acquisition(&old, "cancelled").await;
    assert_eq!(
        broker.inner.lock().await.offers.available(old.id),
        crate::workflow_offers::HOME_CAPACITY
    );
}

#[derive(Debug)]
struct ElapsedClock {
    origin: Instant,
    wall: OffsetDateTime,
}

impl Clock for ElapsedClock {
    fn now(&self) -> OffsetDateTime {
        self.wall + time::Duration::try_from(self.origin.elapsed()).unwrap()
    }
}

#[tokio::test(start_paused = true)]
async fn local_fallback_preserves_absolute_sticky_deadline() {
    let (broker, _) = fixture();
    let wall = OffsetDateTime::UNIX_EPOCH;
    let broker = broker.with_clock(Arc::new(ElapsedClock {
        origin: Instant::now(),
        wall,
    }));
    let sticky = queue(0);
    let normal = queue(1);
    let deadline = wall + time::Duration::seconds(3);
    let hint = DispatchableWorkflowTask {
        sticky_preferred: Some(WorkerIdentity("unavailable".into())),
        normal_queue: Some(normal.clone()),
        sticky_deadline: Some(deadline),
        ..task(&sticky, 0)
    };
    broker.publish_workflow_task(hint.clone(), None).await;
    let revision = {
        let inner = broker.inner.lock().await;
        let entry = inner.general_ready.get(&normal).unwrap().front().unwrap();
        assert_eq!(entry.task.sticky_deadline, Some(deadline));
        assert!(entry.task.sticky_preferred.is_none());
        entry.entered_at
    };
    tokio::time::advance(Duration::from_secs(2)).await;
    broker.publish_workflow_task(hint.clone(), None).await;
    {
        let inner = broker.inner.lock().await;
        let entry = inner.general_ready.get(&normal).unwrap().front().unwrap();
        assert_eq!(entry.entered_at, revision);
        assert_eq!(entry.task.sticky_deadline, Some(deadline));
    }
    tokio::time::advance(Duration::from_secs(1)).await;
    broker.expire_offers(Instant::now()).await;
    assert!(
        broker
            .inner
            .lock()
            .await
            .general_ready
            .get(&normal)
            .unwrap()
            .is_empty()
    );
    assert!(!broker.knows_offer((hint.run_key, hint.logical_seq)).await);
    assert_eq!(
        broker
            .admit_workflow_offer(hint, OfferSource::Local, None, None, true)
            .await,
        OfferAdmission::Expired
    );
}

#[tokio::test(start_paused = true)]
async fn poll_skips_retired_entries_before_current_generation() {
    for sticky in [false, true] {
        let (broker, homes) = fixture();
        let queue = queue(0);
        let worker = WorkerIdentity("worker".into());
        broker.record_workflow_poller(&queue, &worker).await;
        for id in 0..2 {
            let hint = DispatchableWorkflowTask {
                sticky_preferred: sticky.then(|| worker.clone()),
                ..task(&queue, id)
            };
            broker.publish_workflow_task(hint, None).await;
        }
        let old = homes.local_home(&queue).unwrap();
        {
            let mut owner = homes.owner.write().unwrap();
            owner.record_acquired(old.id, ShardEpoch::ZERO);
            owner.mark_active(old.id);
        }
        let current = DispatchableWorkflowTask {
            sticky_preferred: sticky.then(|| worker.clone()),
            ..task(&queue, 2)
        };
        broker.publish_workflow_task(current.clone(), None).await;
        let result = broker
            .poll_workflow_task(&queue, &worker, Duration::ZERO)
            .await
            .unwrap();
        assert!(
            matches!(result, Some(WorkflowPollResult::Queued(ref task, _)) if task.run_key == current.run_key),
            "a single poll stopped at retired entries: {result:?}"
        );
    }
}

// A refused start commits nothing, so discovery rereads the same row on every
// pass. Matching drops such a task once
// (service/matching/matching_engine.go:809-819 @ v1.32.0).
#[tokio::test]
async fn discovery_does_not_readmit_an_offer_refused_on_its_queue() {
    let (broker, homes) = fixture();
    let refused_queue = queue(0);
    let offer = task(&refused_queue, 0);
    let key = (offer.run_key, offer.logical_seq);
    let home = homes.local_home(&refused_queue).unwrap();
    let mut reservation = broker.reserve_offers(&home, 2).await;
    assert_eq!(
        broker
            .publish_discovered(offer.clone(), OffsetDateTime::UNIX_EPOCH, &mut reservation)
            .await,
        OfferAdmission::Admitted
    );
    let worker = WorkerIdentity("worker".into());
    let (_, stamp) = broker
        .try_take(&refused_queue, None, false, &worker, None, Instant::now())
        .await
        .unwrap()
        .unwrap();
    broker.refuse_offer(key, refused_queue.clone()).await;
    broker.finish_offer(key, stamp.entered_at).await;
    assert_eq!(
        broker
            .publish_discovered(offer.clone(), OffsetDateTime::UNIX_EPOCH, &mut reservation)
            .await,
        OfferAdmission::Known
    );
    assert_eq!(reservation.remaining(), 1);
    assert!(!broker.knows_offer(key).await);

    // Another queue, or a commit that publishes the task again, still admits it.
    let other_queue = queue(1);
    let other_home = homes.local_home(&other_queue).unwrap();
    let mut other = broker.reserve_offers(&other_home, 1).await;
    assert_eq!(
        broker
            .publish_discovered(
                task(&other_queue, 0),
                OffsetDateTime::UNIX_EPOCH,
                &mut other
            )
            .await,
        OfferAdmission::Admitted
    );
    let (_, stamp) = broker
        .try_take(&other_queue, None, false, &worker, None, Instant::now())
        .await
        .unwrap()
        .unwrap();
    broker.finish_offer(key, stamp.entered_at).await;
    assert_eq!(
        broker
            .admit_workflow_offer(offer, OfferSource::Local, None, None, false)
            .await,
        OfferAdmission::Admitted
    );
}

#[test]
fn refused_offers_forget_the_oldest_beyond_their_bound() {
    let mut refused = RefusedOffers::default();
    let refused_queue = queue(0);
    let key = |id: u32| (task(&refused_queue, id).run_key, LogicalTaskSeq(1));
    let capacity = u32::try_from(RefusedOffers::CAPACITY).unwrap();
    for id in 0..=capacity {
        refused.insert(key(id), refused_queue.clone());
    }
    assert!(!refused.contains(key(0), &refused_queue));
    assert!(refused.contains(key(1), &refused_queue));
    assert!(refused.contains(key(capacity), &refused_queue));

    // A second refusal does not renew the first, so it is still forgotten next.
    refused.insert(key(1), refused_queue.clone());
    refused.insert(key(capacity + 1), refused_queue.clone());
    assert!(!refused.contains(key(1), &refused_queue));
    assert!(refused.contains(key(2), &refused_queue));
    assert!(refused.contains(key(capacity + 1), &refused_queue));
    assert_eq!(refused.order.len(), RefusedOffers::CAPACITY);
    assert_eq!(refused.queues.len(), RefusedOffers::CAPACITY);
}
