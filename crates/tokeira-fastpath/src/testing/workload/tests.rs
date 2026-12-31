//! What the checks of a workload have to see. The fast path never does these things, so each is
//! made up here, beside the like of it that is right.

use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::atomic::{AtomicUsize, Ordering},
};

use tokeira_kernel::WorkflowTaskType;
use tokeira_runtime::UpdateAbortedByServer;
use tokeira_types::{RunKey, Uuid};

use super::{
    duties::{Heard, are_recorded},
    world::name,
    *,
};
use crate::testing::{LONG, on_a_paused_clock};

const WORKFLOW: usize = 0;
const THINKS: Duration = Duration::from_secs(1);

/// A world in which the workflow runs.
async fn world() -> Arc<World> {
    let world = World::new(LONG).await;
    let start = Start {
        name: WORKFLOW,
        uses_existing: false,
        attempts: None,
        runs_at_most: None,
        has_callback: false,
    };
    world.does(Act::Start(start)).await;
    world.everybody_is_done().await;
    world
}

/// Wait until workers have begun to think about `tasks` tasks. The last of them has a second left
/// then in which others can do something.
async fn has_thought_about(world: &World, tasks: usize) {
    let mut thinks = world.thought_about.subscribe();
    let thinks = thinks.wait_for(|thought| *thought >= tasks);
    let thinks = timeout(Duration::from_secs(60), thinks).await;
    assert!(thinks.is_ok(), "no worker gets task {tasks}");
}

fn plan(wants: Vec<Want>, updates: Reply) -> Act {
    let plan = Plan {
        thinks: THINKS,
        wants,
        updates,
        ends: End::Waits,
    };
    Act::Work(WORKFLOW % NAMESPACES, plan)
}

// A worker has the task of the workflow when an update comes, and what it says then can't be done.
// So the server lets go of the update, and its client sends it again. The second time nothing is
// wrong any more.
#[test]
fn a_mistake_explains_one_lost_update_and_not_the_next() {
    let calls = AtomicUsize::new(0);
    let test = async {
        let world = world().await;
        let asks_and_cancels = vec![Want::Child(1, ParentClosePolicy::Abandon), Want::Cancel(1)];
        world.does(plan(asks_and_cancels, Reply::Does)).await;
        has_thought_about(&world, 1).await;
        let name = name(WORKFLOW);
        let run = world.finds_the_last(&name).await.unwrap();
        let asks = world.asks_for_an_update(Some((&name, "update")), |fast| {
            let earlier = calls.fetch_add(1, Ordering::Relaxed);
            let call = world.update_of("update", UpdateWaitPolicy::Accepted);
            async move {
                match earlier {
                    0 => fast.update(run, call).await,
                    1 => Err(UpdateAbortedByServer.into()),
                    _ => panic!("the first mistake explains everything"),
                }
            }
        });
        asks.await.what
    };
    let found = catch_unwind(AssertUnwindSafe(|| on_a_paused_clock(test)));
    let found = found.expect_err("nobody has seen the second mistake");
    let found = found.downcast_ref::<String>().unwrap();
    assert!(found.contains("for no reason"), "{found}");
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

// A worker refuses an update with a task that is only there for it, and that leaves nothing in the
// history. If somebody has terminated the workflow before that, nobody can have heard of it.
#[test]
fn a_refusal_that_comes_too_late_is_none() {
    for comes_late in [false, true] {
        on_a_paused_clock(async {
            let world = world().await;
            world.does(plan(Vec::new(), Reply::Does)).await;
            world.everybody_is_done().await;
            let asked = world.ask(|_| async { Ok(()) }).await.asked;
            let update = Act::Update(WORKFLOW, UpdateWaitPolicy::Completed);
            world.does(update).await;
            // This worker waits until there is a task for the update.
            world.does(plan(Vec::new(), Reply::Rejects)).await;
            has_thought_about(&world, 2).await;
            if comes_late {
                world.does(Act::Terminate(WORKFLOW)).await;
            }
            world.everybody_is_done().await;

            let (truth, sent) = (world.truth(), world.sent());
            let it = truth.all_of(&name(WORKFLOW)).next().unwrap();
            let waited = it.versions.iter().find_map(|version| {
                let task = version.state.pending_workflow_task.as_ref()?;
                let is_for_it = task.task_type == WorkflowTaskType::Speculative;
                let update = version.state.admitted_updates.iter().next()?;
                is_for_it.then(|| update.clone())
            });
            let id = waited.expect("there was a task for the update alone");
            let is_refused = sent
                .answers
                .has_refused((it, it.now()), asked, &id, |_| true);
            assert_eq!(is_refused, !comes_late);
        });
    }
}

#[test]
fn a_server_makes_an_attempt_at_a_callback_only_once() {
    let is_right = |calls: &[(i64, u64, usize)], recorded: &[i64]| {
        let run = RunKey(Uuid::nil());
        let heard = |&(at, by, after)| Heard { at, by, run, after };
        let calls: Vec<_> = calls.iter().map(heard).collect();
        are_recorded(&calls, recorded)
    };
    // The first attempt is recorded, and the second one comes from the same server or from the
    // next.
    assert!(is_right(&[(10, 1, 0), (20, 1, 1)], &[10, 20]));
    assert!(is_right(&[(10, 1, 0), (20, 2, 1)], &[10, 20]));
    // The first server is replaced before it can record its attempt, and the next one makes it
    // again.
    assert!(is_right(&[(10, 1, 0), (15, 2, 0)], &[15]));
    assert!(is_right(&[(10, 1, 0), (15, 2, 0), (20, 2, 1)], &[15, 20]));

    // The first server calls twice, and is replaced after it has recorded the attempt, or before.
    assert!(!is_right(&[(10, 1, 0), (10, 1, 0), (20, 2, 1)], &[10, 20]));
    assert!(!is_right(&[(10, 1, 0), (10, 1, 0), (15, 2, 0)], &[15]));
    // The record is of a call that another one came after.
    assert!(!is_right(&[(10, 1, 0), (15, 2, 0)], &[10]));
    // A call has no record, and a record no call.
    assert!(!is_right(&[(10, 1, 0), (20, 1, 1)], &[10]));
    assert!(!is_right(&[(10, 1, 0)], &[10, 20]));
}
