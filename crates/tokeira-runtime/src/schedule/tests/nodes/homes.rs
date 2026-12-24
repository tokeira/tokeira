//! Workflows whose home another node owns. Who starts and stops them, and what is left when
//! a call or its answer is lost, late or repeated, when the home moves, and when the owner
//! runs an older release.
//!
//! The node that drives the schedule owns no home here unless a test gives it one. The calls
//! between nodes go through [`Network`], which does to each what the test asks for.

use std::sync::Mutex;

use anyhow::{Context as _, Result, bail};
use tokeira_types::{Payload, ShardId};
use tokio::time::{Instant, sleep};

use super::*;
use crate::schedule::{
    ScheduleActionForwarder, ScheduleActionOutcome, ScheduleActionRef, tests::search_limit::Logs,
};

type Runtime = TokeiraRuntime<Repository>;

/// The only home there is, and so that of every workflow.
const HOME: ShardId = ShardId(0);

/// What becomes of one call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    Through,
    /// The owner does it, and its answer never arrives.
    LoseAnswer,
    /// The owner gets the call twice.
    Twice,
    /// The owner never gets it.
    Lose,
    /// The node that gets it doesn't know such calls.
    Unknown,
    /// The node that gets it finds nothing in the store.
    Gone,
}

#[derive(Debug, Default)]
struct Network {
    /// The node that the caller takes for the owner of the home.
    owner: Mutex<Option<(Arc<Schedules>, Arc<Runtime>)>>,
    ways: Mutex<VecDeque<Way>>,
    calls: Mutex<Vec<(ScheduleActionRef, Instant)>>,
}

impl Network {
    fn route(&self, schedules: &Arc<Schedules>, runtime: &Arc<Runtime>) {
        *self.owner.lock().unwrap() = Some((schedules.clone(), runtime.clone()));
    }

    fn call(&self, nth: usize) -> ScheduleActionRef {
        self.calls.lock().unwrap()[nth].0.clone()
    }

    fn count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }

    /// The seconds between one call and the next.
    fn gaps(&self) -> Vec<u64> {
        let calls = self.calls.lock().unwrap();
        let gaps = calls.windows(2).map(|pair| pair[1].1 - pair[0].1);
        gaps.map(|gap| gap.as_secs()).collect()
    }

    async fn deliver(&self, action: &ScheduleActionRef) -> Result<ScheduleActionOutcome> {
        let owner = self.owner.lock().unwrap().clone();
        let (schedules, runtime) = owner.context("no node owns the workflow's home")?;
        Ok(schedules.apply_forwarded(&runtime, action).await)
    }
}

#[async_trait]
impl ScheduleActionForwarder for Network {
    async fn send(
        &self,
        action: &ScheduleActionRef,
        _: StdDuration,
    ) -> Result<ScheduleActionOutcome> {
        (self.calls.lock().unwrap()).push((action.clone(), Instant::now()));
        let way = self.ways.lock().unwrap().pop_front();
        match way.unwrap_or(Way::Through) {
            Way::Through => {}
            Way::LoseAnswer => {
                self.deliver(action).await?;
                std::future::pending().await
            }
            Way::Twice => {
                self.deliver(action).await?;
            }
            Way::Lose => std::future::pending().await,
            Way::Unknown => bail!("unknown method"),
            Way::Gone => return Ok(ScheduleActionOutcome::Gone),
        }
        self.deliver(action).await
    }
}

/// A runtime over the cluster's store that owns no home.
fn homeless(cluster: &Cluster) -> Arc<Runtime> {
    Arc::new(TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
        cluster.runtime.repo(),
        1,
        crate::LaneConfig::default(),
        crate::TimerScannerConfig::default(),
        crate::WorkflowTimeoutScannerConfig::default(),
        crate::ActivityTimeoutScannerConfig::default(),
        crate::NexusTimeoutScannerConfig::default(),
        crate::NexusEndpointRegistry::default(),
        Arc::new(crate::NoopNexusHttpClient),
        crate::NexusCompletionDeps::default(),
        1,
        "homeless".into(),
        "homeless".into(),
        false,
        None,
        cluster.clock.clone(),
    ))
}

struct Homes {
    /// Its runtime owns the home at first.
    cluster: Cluster,
    network: Arc<Network>,
    /// The runtime of the node that drives the schedule.
    driving: Arc<Runtime>,
    node: Node,
}

impl Homes {
    async fn new(
        ways: impl IntoIterator<Item = Way>,
        edit: impl FnOnce(&mut ScheduleEntry),
    ) -> Self {
        let cluster = Cluster::new(NIGHT, edit).await;
        let network = Arc::new(Network::default());
        network.ways.lock().unwrap().extend(ways);
        // An owner that passed a call on would send it here.
        cluster.front.set_forwarder(network.clone());
        network.route(&cluster.front, &cluster.runtime);
        let driving = homeless(&cluster);
        let node = Self::follow(&cluster, &network, &driving, "node");
        Self {
            cluster,
            network,
            driving,
            node,
        }
    }

    /// Without times of its own, so that only a trigger starts a workflow.
    async fn triggered(ways: impl IntoIterator<Item = Way>) -> Self {
        let homes = Self::new(ways, |entry| entry.spec.end_time = Some(NIGHT)).await;
        homes.cluster.trigger("trigger").await;
        homes
    }

    /// One more node that drives with `runtime`.
    fn follow(
        cluster: &Cluster,
        network: &Arc<Network>,
        runtime: &Arc<Runtime>,
        name: &str,
    ) -> Node {
        let mut node = cluster.idle_node(name);
        node.schedules.set_forwarder(network.clone());
        node.drive_with(runtime);
        node
    }

    async fn pass(&self, seconds: u64) {
        self.cluster.pass(seconds, &[&self.node]).await;
    }

    /// Wait until `count` calls were made. This only sleeps, because a pass that waits for an
    /// answer isn't at rest.
    async fn called(&self, count: usize) {
        while self.network.count() < count {
            sleep(StdDuration::from_millis(10)).await;
        }
    }

    /// The history of each run. What no two clusters have alike is replaced.
    async fn histories(&self) -> Vec<String> {
        let repo = self.cluster.runtime.repo();
        let requests: Vec<_> = {
            let requests = repo.requests.lock().unwrap();
            requests.iter().map(|(id, _)| id.0.clone()).collect()
        };
        let mut histories = Vec::new();
        for run in self.cluster.runs().await {
            let events = repo.read_history_to_end(run.run_key, 0).await.unwrap();
            assert!(!events.is_empty());
            let mut text = format!("{events:#?}").replace(&run.run_id.0.to_string(), "the run");
            for id in &requests {
                text = text.replace(id, "the request");
            }
            if !histories.is_empty() {
                // It waited for the first run to close. A node that doesn't own that run's
                // home sees the close at its next look, a second later.
                let started = format!("happened_at: {},", events[0].happened_at);
                text = text.replace(&started, "happened_at: the start,");
            }
            histories.push(text);
        }
        histories
    }

    async fn stop(self) {
        self.node.stop().await;
        self.network.owner.lock().unwrap().take();
        let mut driving = self.driving;
        shutdown(Arc::get_mut(&mut driving).expect("nothing uses the runtime")).await;
        self.cluster.stop().await;
    }
}

/// An action starts a run, and the next one meets it. Returns what is left and the history
/// of each run without what a worker did.
async fn two_actions(
    policy: OverlapPolicy,
    elsewhere: bool,
    ways: impl IntoIterator<Item = Way>,
) -> (Outcome, Vec<String>) {
    let homes = Homes::new(ways, |entry| {
        entry.policies.overlap_policy = policy;
        entry.last_completion_result = Some(Payloads(vec![Payload::new("last result")]));
        let action = &mut entry.action.start_workflow;
        action.input = Payloads(vec![Payload::new("input")]);
        (action.memo.0).insert("memo".into(), Payload::new("memo"));
        action.priority = Some(tokeira_kernel::Priority {
            priority_key: 1,
            fairness_key: "tenant".into(),
            fairness_weight: 2.0,
        });
        action.workflow_run_timeout = Some(Duration::HOUR * 5);
    })
    .await;
    let owner = if elsewhere {
        homes.cluster.runtime.clone()
    } else {
        homes.cluster.runtime.relinquish_shard(HOME).await;
        homes.driving.take_home(HOME);
        homes.driving.clone()
    };
    homes.pass(12).await;
    assert_eq!(homes.cluster.runs().await.len(), 1);
    advance(StdDuration::from_secs(3_600)).await;
    homes.pass(35).await;
    let mut histories = homes.histories().await;
    if homes.cluster.runs().await[0].is_open() {
        let queue = TaskQueueName("q".into());
        complete_next_task(&owner, homes.cluster.key.0, &queue, |_| {
            WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }
        })
        .await;
    }
    drop(owner);
    homes.pass(15).await;
    let later = homes.histories().await.split_off(histories.len());
    histories.extend(later);
    let sent = homes.cluster.sent().len();
    assert_eq!(homes.network.count() > 0, elsewhere, "{sent} were sent");
    let outcome = homes.cluster.outcome().await;
    homes.stop().await;
    (outcome, histories)
}

// Feature: v132-lifecycle-fidelity, Property 49
// Who owns a workflow's home, and what goes wrong between the nodes, changes nothing that a
// client can see.
#[test]
fn a_home_on_another_node_changes_no_outcome() {
    with_room(|| async {
        let faults = [Way::LoseAnswer, Way::Twice, Way::Lose, Way::Unknown];
        for policy in POLICIES {
            let (expected, histories) = two_actions(policy, false, []).await;
            let runs = if policy == OverlapPolicy::Skip { 1 } else { 2 };
            assert_eq!((expected.runs.len(), histories.len()), (runs, runs));
            for wanted in ["last result", "memo", "tenant", "temporal-scheduler-"] {
                let bytes = format!("{:#?}", wanted.as_bytes());
                let found = |text: &String| {
                    // Payloads print as lists of numbers.
                    let flat = |text: &str| text.split_whitespace().collect::<String>();
                    text.contains(wanted) || flat(text).contains(&flat(&bytes))
                };
                assert!(found(&histories[0]), "{wanted}: {}", histories[0]);
            }
            let (found, same) = two_actions(policy, true, []).await;
            assert_eq!(found, expected, "{policy:?}");
            for (same, history) in same.iter().zip(&histories) {
                let pairs = same.lines().zip(history.lines());
                let differ: Vec<_> = pairs.filter(|(a, b)| a != b).collect();
                assert_eq!(differ, [], "{policy:?}");
                assert_eq!(same.len(), history.len(), "{policy:?}");
            }
            for (before, fault) in (0..3).flat_map(|before| faults.map(|fault| (before, fault))) {
                let ways = std::iter::repeat_n(Way::Through, before).chain([fault]);
                let (found, _) = two_actions(policy, true, ways).await;
                assert_eq!(found, expected, "{policy:?}, {before}, {fault:?}");
            }
        }
    });
}

/// The node that drives the schedule stops while its call is on its way, and another one
/// sends the same start. The first call arrives before that is done, or after it.
#[test]
fn a_call_that_arrives_after_the_lease_has_moved_makes_no_second_run() {
    for during in [true, false] {
        with_room(move || async move {
            let second_way = if during { Way::Lose } else { Way::Through };
            let mut homes = Homes::triggered([Way::Lose, second_way]).await;
            homes.called(1).await;
            let second = Homes::follow(&homes.cluster, &homes.network, &homes.driving, "second");
            std::mem::replace(&mut homes.node, second).crash().await;
            homes.called(2).await;
            assert_eq!(homes.network.call(0), homes.network.call(1));
            if !during {
                homes.pass(5).await;
            }
            let late = homes.network.deliver(&homes.network.call(0)).await.unwrap();
            let runs = homes.cluster.runs().await;
            assert_eq!(runs.len(), 1);
            let done = ScheduleActionOutcome::Done(Some(runs[0].run_id));
            let expected = if during {
                done
            } else {
                ScheduleActionOutcome::Gone
            };
            assert_eq!(late, expected);
            homes.pass(35).await;
            assert_eq!(homes.cluster.runs().await.len(), 1);
            assert_eq!(homes.cluster.describe().await.info.action_count, 1);
            // The lookup by request ID finds the run, so nothing more is sent.
            assert_eq!(homes.network.count(), 2);
            homes.stop().await;
        });
    }
}

/// Why the first calls fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owner {
    None,
    /// It has given the home up, and the caller hasn't heard of that.
    Gone,
    /// Its release doesn't know such calls.
    Older,
}

#[test]
fn a_start_follows_its_home() {
    for owner in [Owner::None, Owner::Gone, Owner::Older] {
        for to_the_caller in [true, false] {
            with_room(move || async move {
                let old = if owner == Owner::Older { 100 } else { 0 };
                let homes = Homes::triggered(vec![Way::Unknown; old]).await;
                if owner != Owner::Older {
                    homes.cluster.runtime.relinquish_shard(HOME).await;
                }
                if owner == Owner::None {
                    homes.network.owner.lock().unwrap().take();
                }
                homes.called(4).await;
                // An owner that passed a call on would have made another at once.
                assert_eq!(homes.network.gaps(), [1, 2, 4], "{owner:?}");
                assert_eq!(homes.network.call(3), homes.network.call(0));
                assert!(homes.cluster.runs().await.is_empty());
                assert_eq!(homes.cluster.stored().await.record.starting.len(), 1);

                homes.cluster.runtime.relinquish_shard(HOME).await;
                homes.network.ways.lock().unwrap().clear();
                let other = homeless(&homes.cluster);
                let to = if to_the_caller {
                    &homes.driving
                } else {
                    &other
                };
                to.take_home(HOME);
                homes.network.route(&homes.cluster.front, to);
                let after = homes.cluster.time_to_count(1).await;
                assert!(after <= StdDuration::from_secs(8), "{owner:?}: {after:?}");
                assert_eq!(homes.cluster.runs().await.len(), 1);
                assert_eq!(homes.network.count(), 5 - usize::from(to_the_caller));
                homes.stop().await;
                let mut other = other;
                shutdown(Arc::get_mut(&mut other).expect("nothing uses the runtime")).await;
            });
        }
    }
}

/// A single node can drive a schedule before it has its homes. It has no others to ask.
#[test]
fn a_node_without_others_waits_for_the_home_and_says_why() {
    with_room(|| async {
        let (logs, _guard) = Logs::capture();
        let cluster = Cluster::new(NIGHT, |entry| entry.spec.end_time = Some(NIGHT)).await;
        cluster.trigger("trigger").await;
        let driving = homeless(&cluster);
        let mut node = cluster.idle_node("alone");
        node.drive_with(&driving);
        sleep(StdDuration::from_secs(10)).await;
        assert!(cluster.runs().await.is_empty());
        let text = logs.text();
        assert_eq!(text.matches("is repeated").count(), 1, "{text}");
        assert!(text.contains("doesn't own the workflow's home"), "{text}");
        cluster.runtime.relinquish_shard(HOME).await;
        driving.take_home(HOME);
        cluster.time_to_count(1).await;
        assert_eq!(cluster.runs().await.len(), 1);
        node.stop().await;
        let mut driving = driving;
        shutdown(Arc::get_mut(&mut driving).expect("nothing uses the runtime")).await;
        cluster.stop().await;
    });
}

#[test]
fn a_call_for_a_deleted_schedule_starts_nothing() {
    for again in [false, true] {
        with_room(move || async move {
            let homes = Homes::new([Way::Lose; 50], |entry| {
                entry.spec.end_time = Some(NIGHT);
            })
            .await;
            let created = homes.cluster.describe().await;
            homes.cluster.trigger("trigger").await;
            homes.called(1).await;
            let (namespace, id) = &homes.cluster.key;
            let deleted = homes.cluster.front.delete(*namespace, id).await;
            deleted.expect("delete");
            if again {
                homes.cluster.front.create(created).await.expect("create");
            }
            let late = homes.network.deliver(&homes.network.call(0)).await;
            assert_eq!(late.unwrap(), ScheduleActionOutcome::Gone);
            homes.pass(35).await;
            assert!(homes.cluster.runs().await.is_empty());
            assert_eq!(homes.node.holds(), 0);
            homes.stop().await;
        });
    }
}

#[test]
fn an_owner_does_only_what_the_schedule_has_in_flight() {
    with_room(|| async {
        let homes = Homes::triggered([Way::Lose]).await;
        homes.called(1).await;
        let asked = homes.network.call(0);
        let mut other_request = asked.clone();
        other_request.request_id = RequestId("other".into());
        let mut other_run = asked.clone();
        other_run.target_run = Some(RunId::new());
        let mut other_id = asked.clone();
        other_id.schedule_id = ScheduleId("other".into());
        let mut other_key = asked.clone();
        other_key.key = Uuid::from_u128(1);
        for unknown in [other_request, other_run, other_id, other_key] {
            let answer = homes.network.deliver(&unknown).await.unwrap();
            assert_eq!(answer, ScheduleActionOutcome::Gone, "{unknown:?}");
        }
        let mut other_home = asked.clone();
        other_home.home = ShardId(1);
        let answer = homes.network.deliver(&other_home).await.unwrap();
        assert!(matches!(answer, ScheduleActionOutcome::Retry(_)));
        assert!(homes.cluster.runs().await.is_empty());

        let first = homes.network.deliver(&asked).await.unwrap();
        let runs = homes.cluster.runs().await;
        assert_eq!(first, ScheduleActionOutcome::Done(Some(runs[0].run_id)));
        assert_eq!(homes.network.deliver(&asked).await.unwrap(), first);
        homes.pass(10).await;
        assert_eq!(homes.cluster.runs().await.len(), 1);
        homes.stop().await;
    });
}

/// Such an answer is no verdict on the start. The caller reads the store again.
#[test]
fn an_owner_that_finds_nothing_decides_nothing() {
    with_room(|| async {
        let homes = Homes::triggered([Way::Gone]).await;
        homes.pass(35).await;
        assert_eq!(homes.network.count(), 2);
        assert_eq!(homes.network.call(1), homes.network.call(0));
        assert_eq!(homes.cluster.runs().await.len(), 1);
        assert_eq!(homes.cluster.describe().await.info.action_count, 1);
        homes.stop().await;
    });
}

/// The workflow ID of the second start has an open run.
#[test]
fn a_start_that_the_owner_refuses_is_not_sent_again() {
    with_room(|| async {
        let homes = Homes::new([], |_| {}).await;
        homes.pass(12).await;
        let before = homes.cluster.outcome().await;
        let again = patch(SchedulePatch {
            trigger_immediately: Some(TriggerImmediately {
                overlap_policy: Some(OverlapPolicy::AllowAll),
                scheduled_time: Some(before.actions[0].0),
            }),
            ..Default::default()
        });
        let accepted = homes.cluster.change(&homes.cluster.front, again, "again");
        accepted.await.expect("trigger");
        homes.pass(10).await;
        assert_eq!(homes.network.count(), 2);
        let after = homes.cluster.outcome().await;
        assert_eq!(after.runs, before.runs);
        assert_eq!(after.counts, before.counts);
        homes.stop().await;
    });
}
