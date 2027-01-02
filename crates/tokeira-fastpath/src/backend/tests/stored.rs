//! What the store has of a workflow beside the log: its copy, when that is looked at next, and what
//! a start with the same workflow ID finds.

use std::collections::BTreeSet;

use anyhow::bail;
use tokeira_kernel::{OnConflictOptions, ParentClosePolicy, WorkflowIdConflictPolicy};
use tokeira_runtime::{UpdateWaitPolicy, decisions::recorded_request};
use tokeira_storage::fast_path::{FastPathStore as _, Place};
use tokeira_types::Uuid;

use super::{
    super::retention::{SPREAD, UNKNOWN},
    children::child,
    *,
};
use crate::{
    stored::{Decides, LastRunBody},
    testing::workflows::{complete_workflow, schedule_activity, start_request},
};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// A registry of namespaces that keep their workflows for `time`, if there are such namespaces. It
/// doesn't answer the next questions, `fails` of them.
#[derive(Default)]
struct Registry {
    time: Option<Duration>,
    fails: AtomicUsize,
}

#[async_trait]
impl NamespaceRetention for Registry {
    async fn retention(&self, namespace_id: NamespaceId) -> Result<Option<Duration>> {
        assert_eq!(namespace_id, NAMESPACE_ID);
        let one_less = |left: usize| left.checked_sub(1);
        let (relaxed, fails) = (Ordering::Relaxed, &self.fails);
        if fails.try_update(relaxed, relaxed, one_less).is_ok() {
            bail!("the registry is away");
        }
        Ok(self.time)
    }
}

impl Server {
    /// One that stores each run at once and asks `registry` how long to keep it.
    fn that_asks(registry: Option<Arc<Registry>>) -> Self {
        let store = InMemoryFastPathStore::default();
        Self::keeps(SHORT, store, clock(), |config| {
            config.retention = registry.map(|it| it as Arc<dyn NamespaceRetention>);
        })
    }

    /// What memory has `run` as. `None` if it is only in the store.
    pub(super) fn version_in_memory(&self, run: RunKey) -> Option<u64> {
        let tables = (0..LOGS).map(|log| self.logs().residents().table(log));
        let mut found = tables.filter_map(|table| table.get(run).map(Resident::version));
        found.next()
    }

    /// Where the copy of `run` is, once there is one of the run as it is now.
    pub(super) async fn copied_to(&self, run: RunKey) -> Place {
        let copy = async || self.store.run(run).await.unwrap();
        let is_there = async || {
            // It can only have left memory once there is such a copy.
            let now = self.version_in_memory(run);
            copy()
                .await
                .is_some_and(|row| now.is_none_or(|now| row.version == now))
        };
        self.until("the copy of a run", is_there).await;
        copy().await.unwrap().place
    }

    /// When the copy of [`WORKFLOW`] says that it needs something next.
    async fn is_due(&self) -> OffsetDateTime {
        match self.copied_to(run_key(WORKFLOW, RUN)).await {
            Place::Active { due_at } => due_at,
            Place::Finished { .. } => panic!("it has finished"),
        }
    }

    /// A new workflow begins in `log`. A copy goes to its next place only together with a change.
    pub(super) async fn another_begins(&self, log: u8) {
        for id in ids_in(log, 200) {
            let run = run_key(&id, RUN);
            let is_stored = self.store.run(run).await.unwrap().is_some();
            if is_stored || self.version_in_memory(run).is_some() {
                continue;
            }
            let start = StartRequest {
                task_queue: TaskQueueName(OTHERS.into()),
                ..start_request(&id, RUN, self.now())
            };
            self.send(start).await.unwrap();
            return;
        }
        panic!("all of them have run");
    }

    /// What the store's row of `workflow_id`, whose last run is `run`, has for a start.
    pub(super) async fn decides(&self, workflow_id: &str, run: RunKey) -> Decides {
        let rows = self.store.last_runs(&[hash_of(workflow_id)]).await.unwrap();
        let row = rows.into_iter().next().unwrap().unwrap();
        assert_eq!(row.run, run);
        let LastRunBody { key, decides } = LastRunBody::read(&row.body).unwrap();
        assert_eq!(key.business_id, workflow_id);
        decides.unwrap()
    }

    /// `run` has finished and is in `log`. Let it leave memory, so that only the store has it.
    pub(super) async fn forgets(&self, log: u8, run: RunKey) {
        self.deletes_at(log, run).await;
        self.logs().residents().let_go(log).await;
        assert_eq!(self.version_in_memory(run), None, "somebody uses it");
    }

    /// When the store may delete `run`, which has finished and is in `log`. Its visibility record is
    /// written now, and after that it has nothing left to do.
    pub(super) async fn deletes_at(&self, log: u8, run: RunKey) -> OffsetDateTime {
        let residents = self.logs().residents();
        residents.table(log).visibility_written(run);
        self.another_begins(log).await;
        match self.copied_to(run).await {
            Place::Finished { delete_at } => delete_at,
            Place::Active { due_at } => panic!("it has something to do at {due_at}"),
        }
    }
}

/// Where the copy of a run is that has finished and still owes something.
pub(super) const OVERDUE: Place = Place::Active {
    due_at: OffsetDateTime::UNIX_EPOCH,
};

/// `time` as the store keeps it.
fn in_microseconds(time: OffsetDateTime) -> OffsetDateTime {
    time - Duration::from_nanos((time.nanosecond() % 1_000).into())
}

#[tokio::test(start_paused = true)]
async fn a_finished_workflow_stays_as_long_as_its_namespace_wants_it() {
    let registry = |time| {
        Some(Arc::new(Registry {
            time,
            fails: 0.into(),
        }))
    };
    let three_days = 3 * DAY;
    let cases = [
        (None, UNKNOWN),
        (registry(None), UNKNOWN),
        (registry(Some(three_days)), three_days),
    ];
    for (registry, stays) in cases {
        let server = Server::that_asks(registry);
        let mut spread = BTreeSet::new();
        let day = time::Duration::days(1);
        for run in server.begin_others(0, 5, day).await {
            let terminate = server.terminate_request("terminate");
            server.terminate(run, terminate).await.unwrap();
            let closed_at = server.state_of(run).await.closed_at.unwrap();
            assert_eq!(server.copied_to(run).await, OVERDUE);
            let more = server.deletes_at(0, run).await - closed_at - stays;
            let most = time::Duration::try_from(SPREAD).unwrap();
            assert!((time::Duration::ZERO..=most).contains(&more), "{more}");
            spread.insert(more);
        }
        assert_eq!(spread.len(), 5, "they are all deleted together");
    }
}

// Later nobody knows when it was that the workflow has closed with what its namespace said then
// (`getRetention`, `service/history/workflow/task_generator.go:280-293 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_workflow_closes_once_somebody_knows_how_long_it_stays() {
    let registry = Arc::new(Registry {
        time: Some(DAY),
        fails: 1.into(),
    });
    let server = Server::that_asks(Some(registry.clone()));
    let ends = StartRequest {
        workflow_run_timeout: Some(time::Duration::seconds(60)),
        ..server.start_request()
    };
    server.send(ends).await.unwrap();
    server.task().await;
    let events = server.kinds().await;
    let closes = async || server.try_complete(vec![complete_workflow()]).await;
    let error = closes().await.unwrap_err();
    assert!(error.to_string().contains("the registry is away"));
    assert_eq!(server.kinds().await, events);
    // The worker still has its task. But nobody closes the workflow in time, and then the first
    // attempts to do so at its deadline fail as well.
    server.complete(Vec::new()).await;
    registry.fails.store(2, Ordering::Relaxed);
    let is_over = async || !server.run().await.is_open();
    time_passes(Duration::from_secs(60)).await;
    server.until("the end of the workflow", is_over).await;
    assert_eq!(server.status().await, ExecutionStatus::TimedOut);
    assert_eq!(registry.fails.load(Ordering::Relaxed), 0);
    let run = run_key(WORKFLOW, RUN);
    let closed_at = server.run().await.closed_at.unwrap();
    let stays = server.deletes_at(log_of(WORKFLOW), run).await - closed_at;
    assert!(stays >= DAY && stays <= DAY + SPREAD, "{stays}");
}

#[tokio::test(start_paused = true)]
async fn a_copy_says_when_its_run_needs_something() {
    let server = Server::of(SHORT);
    let began = in_microseconds(server.now());
    server.begin().await;
    time_passes(Duration::from_secs(1)).await;
    // Its task waits for a worker since then.
    assert_eq!(server.is_due().await, began);
    server.task().await;
    let task = server.run().await.pending_workflow_task.unwrap();
    let ends = task.started_at.unwrap() + time::Duration::seconds(10);
    assert_eq!(server.is_due().await, in_microseconds(ends));
    let fire_at = server.now() + time::Duration::seconds(60);
    let timer = WorkflowCommand::StartTimer {
        timer_id: "t1".into(),
        fire_at,
    };
    server.complete(vec![timer]).await;
    assert_eq!(server.is_due().await, in_microseconds(fire_at));
    time_passes(Duration::from_secs(60)).await;
    server.task().await;
    server.complete(vec![schedule_activity()]).await;
    let activities = server.run().await.activities;
    let waits_since = activities.values().next().unwrap().scheduled_at;
    assert_eq!(server.is_due().await, in_microseconds(waits_since));
    server.activity_task().await.unwrap();
    assert!(server.is_due().await > server.now());
}

// Nobody can write into a closed run that it has done what it owed. As long as the store doesn't
// say it either, the next server does it again, so the child has to know that it has heard of it.
#[tokio::test(start_paused = true)]
async fn what_a_closed_run_has_done_counts_once_the_store_says_so() {
    let policy = ParentClosePolicy::RequestCancel;
    for is_stored in [false, true] {
        let server = Server::parent_and_child_in(SHORT, policy).await;
        let parent = run_key(WORKFLOW, RUN);
        server.a_client_asks_the_child().await;
        server.terminates(parent).await;
        assert_eq!(server.copied_to(parent).await, OVERDUE);
        let is_noted = async || server.notes(child()).await == 1;
        server.until("the policy of the parent", is_noted).await;
        turns().await;
        assert_eq!(server.copied_to(parent).await, OVERDUE);
        if is_stored {
            server.deletes_at(log_of(WORKFLOW), parent).await;
        }
        let next = server.child_goes_on().await;
        assert_eq!(server.notes(next).await, usize::from(!is_stored));
    }
}

// The child forgets the call of its parent once the parent's copy is among the finished runs. So the
// copy has to stay there, also while more visibility records are owed than the log has room for.
// Otherwise the next server would ask the child's next run to cancel, and nobody has asked for that.
#[tokio::test(start_paused = true)]
async fn a_parent_that_has_ended_its_child_does_not_do_it_again_while_visibility_is_owed() {
    let bound = (16 * 1024, 1_000);
    let policy = ParentClosePolicy::RequestCancel;
    let server = Server::parent_and_child_in(bound, policy).await;
    let (parent, log) = (run_key(WORKFLOW, RUN), log_of(WORKFLOW));
    server.a_client_asks_the_child().await;
    server.terminates(parent).await;
    let is_noted = async || server.notes(child()).await == 1;
    server.until("the policy of the parent", is_noted).await;
    turns().await;
    assert!(server.store.run(parent).await.unwrap().is_none());

    let day = time::Duration::days(1);
    let mut others = server.begin_others(log, 500, day).await.into_iter();
    let is_stored = async || {
        let row = server.store.run(parent).await.unwrap();
        row.is_some_and(|row| matches!(row.place, Place::Finished { .. }))
    };
    while !is_stored().await {
        server.terminates(others.next().unwrap()).await;
    }
    let next = server.child_goes_on().await;
    assert_eq!(server.notes(next).await, 0);

    // Such records get a quarter of what the log has room for. Once they have it, the beginning of
    // the log comes to the one that says of the parent what is still owed.
    let (mut is_full, mut last, mut turns) = (false, None, 0);
    for other in others {
        server.terminates(other).await;
        let table = server.logs().residents().table(log);
        let from = table.get(parent).unwrap().needed_from();
        turns += usize::from(is_full && from != last);
        last = from;
        is_full |= 4 * table.visibility_owed() as u64 >= bound.0;
    }
    assert!(turns > 0, "its turn never comes");
    let server = server.restarted().await;
    server.ready().await.unwrap();
    nothing_follows().await;
    let asked = "WorkflowExecutionCancelRequested";
    assert_eq!(server.count_of(next, asked).await, 0);
    let table = server.logs().residents().table(log);
    assert!(table.get(parent).unwrap().owes_visibility());
}

// A start asks what `recorded_request` says of the last run, and it gets the same answer from the
// row of the workflow ID.
#[tokio::test(start_paused = true)]
async fn the_row_of_a_workflow_id_says_what_a_start_decides_by() {
    let server = Server::of(SHORT);
    let workflow = async || {
        let run = run_key(WORKFLOW, RUN);
        server.copied_to(run).await;
        (server.decides(WORKFLOW, run).await, server.run().await)
    };
    let start = server.start_request();
    let started_by = start.request.request_id.0.clone();
    server.send(start).await.unwrap();
    let again = StartRequest {
        request: request("start-again", server.now()),
        conflict_policy: WorkflowIdConflictPolicy::UseExisting,
        on_conflict_options: Some(OnConflictOptions {
            attach_request_id: true,
            attach_completion_callbacks: false,
            attach_links: false,
        }),
        ..start_request(WORKFLOW, 9, server.now())
    };
    server.send(again).await.unwrap();
    server.nudge("a signal").await;
    let mut update = server.update_call("u1");
    update.policy = UpdateWaitPolicy::Admitted;
    update.update.request_id = "an update".into();
    let run = run_key(WORKFLOW, RUN);
    server.update(run, update).await.unwrap();
    server.task().await;
    let accept = server.accept("u1").await;
    server.complete(vec![accept]).await;

    for closes in [false, true] {
        if closes {
            server.terminates(run).await;
        }
        let (decides, state) = workflow().await;
        let status = state.status.to_db_smallint();
        assert_eq!(
            (decides.status, decides.first_run),
            (status, Uuid::from_u128(RUN))
        );
        assert_eq!(decides.started_by, started_by);
        assert!(!decides.has_taken);
        let asked = [
            "start-again",
            "a signal",
            "an update",
            "nobody's",
            &started_by,
        ];
        for request in asked {
            let expected = recorded_request(&state, &started_by, request, None);
            assert_eq!(answer(&decides, request), expected, "{request}");
        }
        assert_eq!(answer(&decides, "start-again"), Some(false));
        assert_eq!(answer(&decides, "a signal"), None);
        assert_eq!(answer(&decides, &started_by), Some(true));
    }
}

/// What the row of a workflow ID says of a request.
fn answer(decides: &Decides, request: &str) -> Option<bool> {
    let known = decides.requests.as_ref().expect("they are few");
    let known = known.iter().find(|(id, _)| id == request);
    let is_start = decides.started_by == request;
    known.map(|(_, began)| *began).or(is_start.then_some(true))
}
