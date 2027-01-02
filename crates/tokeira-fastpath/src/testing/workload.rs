//! Clients and workers that use the fast path all at once, a store and a server that fail them,
//! and a model that says of each answer whether they may get it.
//!
//! A [`Script`] is a list of [`Act`]s. [`run`] carries them out on Tokio's paused clock, on
//! workflows of two namespaces that have the same IDs. An act doesn't wait for the one before it,
//! so calls meet each other, an outage and the end of a server at every point.
//!
//! **The model is what the store holds** ([`Truth`](super::truth::Truth)), as it was at each
//! change. An answer is checked when it comes: whatever it says has to be durable by then. It may
//! not be older than what anybody has been told before the call was sent. A refusal has to be
//! right for a state that the run has had since then, and an `UNAVAILABLE` needs an outage. If a
//! refusal comes from what a worker has said, a worker has to have sent that ([`answers`]). After
//! each start of a server, its memory has to be exactly what the store holds.
//!
//! **What has to come of it is what was sent.** A worker's commands have to be in the history, in
//! their order, and no task is done without a worker's word. What one run says of another has to be
//! in the store ([`causes`](super::truth::causes)), and what a server owes ([`duties`]) comes from
//! the calls and from the histories, never from what the fast path has noted for itself.
//!
//! **In the end everything is done.** The store works again, and nobody works for a minute. Then
//! nothing may be overdue: no timer, no message to another workflow, no child, no callback. Then
//! workers finish what still runs, all of it closes, another start finds the same, and the server
//! does nothing at all for an hour.
//!
//! No workflow is deleted here yet, because the fast path has no such call. A deletion will be an
//! act of its own.

use std::{ops::Range, sync::Arc, time::Duration};

use proptest::prelude::*;
use tokeira_kernel::ParentClosePolicy;
use tokeira_runtime::UpdateWaitPolicy;
use tokio::time::{sleep, timeout};

pub(crate) use world::{Mishap, World};

use super::TailBound;

mod answers;
mod asks;
mod calls;
mod duties;
mod history;
mod tests;
mod workers;
mod world;

/// The workflow IDs that each of the two namespaces has.
const IDS: [&str; 4] = ["a", "b", "c", "d"];
const NAMESPACES: usize = 2;
/// How many workflows there are to choose from.
const NAMES: usize = NAMESPACES * IDS.len();

/// One thing that a client, a worker or the world does. A workflow is given by its number, and a
/// worker by that of its namespace.
#[derive(Clone, Debug)]
pub(crate) enum Act {
    Start(Start),
    /// An update that starts its workflow if need be.
    StartAndUpdate(usize),
    Signal(usize),
    Cancel(usize),
    Terminate(usize),
    Update(usize, UpdateWaitPolicy),
    /// Read everything about the last run.
    Look(usize),
    /// A worker waits for a workflow task and answers it.
    Work(usize, Plan),
    /// A worker waits for an activity and does it.
    Do(usize, Doing),
    /// Nothing new happens for so long.
    Wait(Duration),
    Trouble(Trouble),
}

/// How a client starts a workflow.
#[derive(Clone, Debug)]
pub(crate) struct Start {
    name: usize,
    /// Whether a workflow that runs is good enough.
    uses_existing: bool,
    /// How often its policy has it tried, if it has one.
    attempts: Option<u32>,
    runs_at_most: Option<Duration>,
    has_callback: bool,
}

/// What a worker does with a workflow task.
#[derive(Clone, Debug)]
pub(crate) struct Plan {
    /// How long it needs.
    thinks: Duration,
    wants: Vec<Want>,
    /// What it does with the updates that it gets.
    updates: Reply,
    ends: End,
}

/// A command. One for another workflow has the number of an ID in the worker's own namespace,
/// because v1.32.0 lets no command reach another one unless an operator allows it.
#[derive(Clone, Debug)]
enum Want {
    /// One that is tried so many times.
    Activity(u32),
    Timer(Duration),
    CancelTimers,
    Child(usize, ParentClosePolicy),
    Signal(usize),
    Cancel(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Does,
    Accepts,
    Rejects,
    Ignores,
}

/// How a worker leaves a workflow task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// The workflow waits for more.
    Waits,
    Completes,
    Fails,
    GoesOn,
    /// The workflow completes as soon as it waits for nothing.
    CompletesOnceIdle,
    /// The worker says that it can't do it.
    FailsTheTask,
    /// The worker is gone.
    NeverAnswers,
}

/// What a worker does with an activity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Doing {
    Completes,
    /// It reports once, and completes later.
    Reports,
    Fails,
    NeverAnswers,
}

/// What goes wrong.
#[derive(Clone, Debug)]
pub(crate) enum Trouble {
    /// Nobody can reach the store for so long.
    Down(Duration),
    /// The store does so many of the next things, and nobody hears of it.
    LosesAnswers(u32),
    /// An append takes two seconds for so long.
    Slow(Duration),
    /// The store refuses so many of the next appends, whatever is in them.
    Refuses(u32),
    /// After so many more steps of the store the server is gone, and another one comes.
    Crash(u32, Afterwards),
    /// The server stops in good order, and another one comes.
    Restart,
}

/// What is left of a server that has lost its clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Afterwards {
    Nothing,
    /// It reaches the store again once another server has the logs.
    Returns,
    /// It has reached the store the whole time.
    GoesOn,
}

/// The acts, and the milliseconds between each and the next.
pub(crate) type Script = Vec<(Act, u64)>;

/// What a workload has more of than others.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Mix {
    /// Children, next runs and callbacks.
    pub(crate) families: bool,
    /// Servers that go and come.
    pub(crate) restarts: bool,
    /// Outages, slow appends, lost answers and refusals.
    pub(crate) outages: bool,
}

const NAME: Range<usize> = 0..NAMES;
const NAMESPACE: Range<usize> = 0..NAMESPACES;

fn seconds(range: Range<u64>) -> impl Strategy<Value = Duration> + Clone {
    range.prop_map(Duration::from_secs)
}

fn more(is_so: bool, weight: u32) -> u32 {
    if is_so { 4 * weight } else { weight }
}

fn start(mix: Mix) -> impl Strategy<Value = Start> {
    let parts = (
        NAME,
        prop::bool::weighted(0.2),
        prop::option::weighted(0.2, 1..4_u32),
        prop::option::weighted(0.2, seconds(1..60)),
        prop::bool::weighted(if mix.families { 0.6 } else { 0.2 }),
    );
    parts.prop_map(
        |(name, uses_existing, attempts, runs_at_most, has_callback)| Start {
            name,
            uses_existing,
            attempts,
            runs_at_most,
            has_callback,
        },
    )
}

fn plan(mix: Mix) -> impl Strategy<Value = Plan> {
    let policy = prop::sample::select(vec![
        ParentClosePolicy::Terminate,
        ParentClosePolicy::RequestCancel,
        ParentClosePolicy::Abandon,
    ]);
    let id = 0..IDS.len();
    let child = (id.clone(), policy).prop_map(|(id, policy)| Want::Child(id, policy));
    let want = prop_oneof![
        3 => (1..4_u32).prop_map(Want::Activity),
        3 => seconds(1..40).prop_map(Want::Timer),
        1 => Just(Want::CancelTimers),
        more(mix.families, 2) => child,
        1 => id.clone().prop_map(Want::Signal),
        1 => id.prop_map(Want::Cancel),
    ];
    // Some need about as long as the task may take.
    let thinks = prop_oneof![
        6 => 0..50_u64,
        1 => 9_900..11_000_u64,
    ];
    let updates = prop_oneof![
        5 => Just(Reply::Does),
        1 => Just(Reply::Accepts),
        1 => Just(Reply::Rejects),
        1 => Just(Reply::Ignores),
    ];
    let ends = prop_oneof![
        12 => Just(End::Waits),
        3 => Just(End::Completes),
        2 => Just(End::Fails),
        more(mix.families, 2) => Just(End::GoesOn),
        1 => Just(End::FailsTheTask),
        1 => Just(End::NeverAnswers),
    ];
    let wants = prop::collection::vec(want, 0..3);
    (thinks, wants, updates, ends).prop_map(|(thinks, wants, updates, ends)| Plan {
        thinks: Duration::from_millis(thinks),
        wants,
        updates,
        ends,
    })
}

fn trouble(mix: Mix) -> impl Strategy<Value = Trouble> {
    let afterwards = prop::sample::select(vec![
        Afterwards::Nothing,
        Afterwards::Returns,
        Afterwards::GoesOn,
    ]);
    let crash = (0..12_u32, afterwards);
    prop_oneof![
        more(mix.outages, 1) => seconds(1..12).prop_map(Trouble::Down),
        more(mix.outages, 1) => (1..4_u32).prop_map(Trouble::LosesAnswers),
        more(mix.outages, 1) => seconds(1..12).prop_map(Trouble::Slow),
        more(mix.outages, 1) => (1..4_u32).prop_map(Trouble::Refuses),
        more(mix.restarts, 1) => crash.prop_map(|(steps, then)| Trouble::Crash(steps, then)),
        more(mix.restarts, 1) => Just(Trouble::Restart),
    ]
}

/// Any workload with this mix.
pub(crate) fn scripts(mix: Mix) -> impl Strategy<Value = Script> {
    let policy = prop::sample::select(vec![
        UpdateWaitPolicy::Accepted,
        UpdateWaitPolicy::Completed,
    ]);
    let doing = prop_oneof![
        3 => Just(Doing::Completes),
        1 => Just(Doing::Reports),
        1 => Just(Doing::Fails),
        1 => Just(Doing::NeverAnswers),
    ];
    let act = prop_oneof![
        6 => start(mix).prop_map(Act::Start),
        1 => NAME.prop_map(Act::StartAndUpdate),
        4 => NAME.prop_map(Act::Signal),
        1 => NAME.prop_map(Act::Cancel),
        2 => NAME.prop_map(Act::Terminate),
        3 => (NAME, policy).prop_map(|(name, policy)| Act::Update(name, policy)),
        2 => NAME.prop_map(Act::Look),
        14 => (NAMESPACE, plan(mix)).prop_map(|(at, plan)| Act::Work(at, plan)),
        8 => (NAMESPACE, doing).prop_map(|(at, doing)| Act::Do(at, doing)),
        2 => (100..20_000_u64).prop_map(|ms| Act::Wait(Duration::from_millis(ms))),
        3 => trouble(mix).prop_map(Act::Trouble),
    ];
    prop::collection::vec((act, 0..30_u64), 1..80)
}

/// Carry `script` out, check every answer, and see everything through to its end. The servers have
/// so much room in their tails. Gives what has come of it.
pub(crate) async fn run(script: &Script, tail: TailBound) -> Arc<World> {
    let world = until_all_has_ended(script, tail).await;
    in_time(&world, world.rests()).await;
    world
}

/// The first part of [`run`]. The last server that the script has had is still there.
pub(crate) async fn until_all_has_ended(script: &Script, tail: TailBound) -> Arc<World> {
    let world = World::new(tail).await;
    let whole = async {
        for (act, pause) in script {
            world.does(act.clone()).await;
            sleep(Duration::from_millis(*pause)).await;
        }
        world.heals();
        world.everybody_is_done().await;
        world.has_nothing_overdue().await;
        world.finishes().await;
        world.has_nothing_overdue().await;
    };
    in_time(&world, whole).await;
    world
}

/// Nothing in a script takes that long, so whoever is still at it waits for ever.
async fn in_time(world: &World, work: impl Future<Output = ()>) {
    let in_time = timeout(Duration::from_secs(24 * 3600), work).await;
    assert!(in_time.is_ok(), "it never ends: {:#?}", world.open());
}
