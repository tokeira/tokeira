//! The words are tested on views that the tests make up, the reads on a store
//! that gives scripted looks, and the wiring on a node with its sockets on
//! loopback.

use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use anyhow::{Result, bail};
use async_trait::async_trait;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode, body::Bytes};
use proptest::prelude::*;
use time::Duration as StoreDuration;
use tokeira_clock::{Clock, system_clock};
use tokeira_observability::{ObservabilityHttpState, http::handle_observability};
use tokeira_projection::{InMemoryVisibilityStore, VisibilitySink};
use tokeira_runtime::construction::RuntimeConstruction;
use tokeira_storage::{
    BundleLease, ClaimHolder, FailedTake, FailingShard, GenerationAdvanceResult,
    InMemoryChasmNodeStore, InMemoryStore, LastTake, LeaseOutcome, LeaseRepository, NodeSighting,
    SharedForms, SightingRow, SightingWrite, UpgradeRows, WaitingShard,
    dsql::{EMBEDDED_OWNER, TOKEIRAD_OWNER},
    tokio_store_clock,
};
use tokeira_types::{
    GenerationCounter, IncarnationId, ShardEpoch,
    data_version::{DATA_VERSION, DataVersion},
};
use tracing::{Level, field::Field, subscriber::DefaultGuard};
use tracing_subscriber::{EnvFilter, Layer, layer::SubscriberExt, reload};
use uuid::Uuid;

use super::*;
use crate::{
    ChasmExtensions, ConstructedStack, NoConnectionHeadroom, ServerStack, StackTransport,
    TokeiraConfig,
    alone::{AloneStart, Part, ShardTake, ShardTakes},
    build_service_stack_with_storage,
    membership_stop::MembershipStop,
    membership_stop_tests::{Controller, SHARDS, node_config, sized_config},
    observability::TokeiradReadiness,
    peer,
};

mod shared_forms;

const START: OffsetDateTime = OffsetDateTime::UNIX_EPOCH;

#[test]
fn production_upgrade_checks_and_handover_have_fixed_deadlines() {
    for (actual, millis) in [
        (READ_EVERY, 5000),
        (READ_WITHIN, 5000),
        (MOVING_READ_EVERY, 2000),
        (MOVING_READ_WITHIN, 2000),
        (RECORD_WITHIN, 5000),
        (LOOK_AGAIN, 1000),
        (crate::successor::TAKE_BACK_AFTER, 10000),
        (crate::successor::SUCCESSOR_LOOK_INTERVAL, 250),
        (crate::successor::LOOK_LIMIT, 5000),
        (crate::successor::HANDOVER_REQUEST_INTERVAL, 5000),
        (crate::node_claim::RELEASE_DRAIN_TIMEOUT, 30000),
        (crate::node_claim::ACQUIRE_WINDOW, 80000),
        (crate::node_claim::ACQUIRE_RETRY_INTERVAL, 5000),
    ] {
        assert_eq!(actual, std::time::Duration::from_millis(millis));
    }
    assert_eq!(LONGEST_GAP, time::Duration::seconds(15));
    assert_eq!(TOO_LONG, time::Duration::seconds(60));
}

fn node(n: u8) -> IncarnationId {
    IncarnationId(Uuid::from_u128(n.into()))
}

fn rows() -> UpgradeRows {
    UpgradeRows {
        now: START,
        prepared: true,
        recorded: false,
        leases: Vec::new(),
        sightings: Vec::new(),
        failures: Vec::new(),
        claim: None,
        finished: false,
    }
}

/// So many shards have moved and are served, and node 1 holds the others.
fn view(moved: u32, shards: u32) -> UpgradeView {
    let mut view = UpgradeView::new(&rows(), shards);
    view.moved = moved;
    view.free.clear();
    (view.old_nodes, view.new_nodes) = (3, 3);
    stay(&mut view, moved..shards, 1, false);
    view
}

fn stay(view: &mut UpgradeView, shards: impl IntoIterator<Item = u32>, owner: u8, heard: bool) {
    for shard in shards.into_iter().map(ShardId) {
        view.waiting.retain(|waiting| waiting.shard != shard);
        view.waiting.push(WaitingShard {
            shard,
            owner: node(owner).to_string(),
            heard,
        });
    }
}

/// Nobody holds the shard, and it may have moved or not.
fn free(view: &mut UpgradeView, shards: impl IntoIterator<Item = u32>) {
    for shard in shards.into_iter().map(ShardId) {
        view.waiting.retain(|waiting| waiting.shard != shard);
        view.free.push(shard);
    }
}

fn failure(shard: u32, by: u8, second: i64, error: &str) -> TakeFailure {
    TakeFailure {
        shard: ShardId(shard),
        node_id: node(by),
        failed_at: START + StoreDuration::seconds(second),
        error: error.to_owned(),
    }
}

fn failing(view: &mut UpgradeView, shard: u32, failures: Vec<TakeFailure>) {
    let shard = ShardId(shard);
    view.failing.push(FailingShard { shard, failures });
}

fn held(claim_name: &'static str, owner: &str) -> ClaimHolder {
    ClaimHolder {
        claim_name,
        owner_id: owner.to_owned(),
        expires_at: START,
        wait_until: START,
    }
}

fn recorded(mut view: UpgradeView) -> UpgradeView {
    view.recorded = true;
    view
}

/// What a node knows after these looks at the store, each at its second, with
/// the migrations recorded.
fn looked(looks: impl IntoIterator<Item = (i64, UpgradeView)>) -> Progress {
    let looks = looks.into_iter();
    looked_unrecorded(looks.map(|(second, view)| (second, recorded(view))))
}

/// The same, with only a moved shard to prove the recording.
fn looked_unrecorded(looks: impl IntoIterator<Item = (i64, UpgradeView)>) -> Progress {
    looks
        .into_iter()
        .fold(None, |before, (second, view)| {
            let at = START + StoreDuration::seconds(second);
            Some(Progress::after(before.as_ref(), view, at))
        })
        .expect("a look")
}

/// The same view, first seen a minute ago.
fn for_a_minute(view: UpgradeView) -> Progress {
    looked([(0, view.clone()), (60, view)])
}

/// A node that has just learned all this.
fn told(
    controllers: ControllerRelease,
    serves_a_shard: bool,
    progress: Option<&Progress>,
) -> NodeUpgrade {
    NodeUpgrade {
        controllers: watch::channel(controllers).1,
        progress: watch::channel(progress.cloned()).1,
        serves_a_shard: Arc::new(move || serves_a_shard),
        recorded: false,
    }
}

fn text(progress: &Progress) -> String {
    let (status, text) = told(ControllerRelease::Current, false, Some(progress)).answer();
    assert_eq!(status, ReadinessStatus::Ready, "{text:?}");
    text.expect("an upgrade that isn't finished has words")
}

#[test]
fn each_text_is_exactly_the_documented_one() {
    let not_ready = |text: &str| (ReadinessStatus::NotReady, Some(text.to_owned()));
    let ready = |text: &str| (ReadinessStatus::Ready, Some(text.to_owned()));
    let current =
        |progress: &Progress| told(ControllerRelease::Current, false, Some(progress)).answer();

    for progress in [None, Some(&looked_unrecorded([(0, view(0, 32))]))] {
        assert_eq!(
            told(ControllerRelease::Older, false, progress).answer(),
            not_ready("waiting for controllers of this release")
        );
    }
    for view in [view(0, 32), view(12, 32)] {
        assert_eq!(
            told(ControllerRelease::Older, false, Some(&looked([(0, view)]))).answer(),
            ready(
                "controllers of an older release answer and give this node no shard; replace them \
                 with controllers of this release"
            )
        );
    }
    for controllers in [ControllerRelease::Older, ControllerRelease::Current] {
        assert_eq!(
            told(controllers, true, None).answer(),
            ready("the upgrade can't be read from the store yet")
        );
    }
    let mut finished = view(32, 32);
    finished.finished = true;
    assert_eq!(
        current(&looked([(0, finished)])),
        (ReadinessStatus::Ready, None)
    );
    for controllers in [ControllerRelease::Unknown, ControllerRelease::Current] {
        assert_eq!(
            told(controllers, false, None).answer(),
            not_ready("waiting for the first look at the upgrade")
        );
    }

    for claim_name in ["tokeirad-owner", "embedded-owner"] {
        let mut claimed = view(0, 32);
        claimed.new_nodes = 1;
        claimed.claim = Some(held(claim_name, "tokeirad-5"));
        assert_eq!(
            current(&looked_unrecorded([(0, claimed)])),
            not_ready(&format!(
                "waiting for the process that holds {claim_name} to stop: tokeirad-5"
            ))
        );
    }
    for (new, old, counts) in [(1, 3, "1 of 3"), (0, 3, "0 of 3"), (0, 0, "0 of 1")] {
        let mut few = view(0, 32);
        (few.new_nodes, few.old_nodes) = (new, old);
        assert_eq!(
            current(&looked_unrecorded([(0, few)])),
            not_ready(&format!("waiting for nodes: {counts} on this release"))
        );
    }
    let mut unrecorded = looked_unrecorded([(0, view(0, 32))]);
    unrecorded.recording_error = Some("the store is away".to_owned());
    assert_eq!(
        text(&unrecorded),
        "moving: 0 of 32 shards on this release; its migrations can't be recorded: the store is \
         away"
    );

    let (one, two, eight, nine) = (node(1), node(2), node(8), node(9));
    let mut silent = view(12, 32);
    failing(
        &mut silent,
        7,
        vec![failure(7, 8, 20, "no room"), failure(7, 9, 10, "too slow")],
    );
    let since_a_minute = |later: UpgradeView| {
        let mut moves_on = later.clone();
        moves_on.moved -= 1;
        looked([(0, moves_on), (60, later)])
    };
    assert_eq!(
        text(&since_a_minute(silent.clone())),
        format!(
            "moving: 12 of 32 shards on this release; shard 7 answers nothing: node {eight} \
             failed to take it: no room"
        )
    );
    free(&mut silent, [2]);
    assert_eq!(
        text(&since_a_minute(silent.clone())),
        format!(
            "moving: 12 of 32 shards on this release; shard 2 answers nothing: no take of it has \
             failed; shard 7 answers nothing: node {eight} failed to take it: no room"
        )
    );
    free(&mut silent, [4, 5]);
    failing(&mut silent, 9, vec![failure(9, 8, 30, "no room")]);
    failing(&mut silent, 10, vec![failure(10, 9, 30, "no room")]);
    assert_eq!(
        text(&since_a_minute(silent)),
        format!(
            "moving: 12 of 32 shards on this release; shards 2, 4 and 5 answer nothing: no take \
             of them has failed; shards 7 and 9 answer nothing: node {eight} failed to take them: \
             no room; shard 10 answers nothing: node {nine} failed to take it: no room"
        )
    );

    let mut stalled = view(30, 32);
    stay(&mut stalled, [3, 7], 1, false);
    stalled.waiting.retain(|waiting| waiting.shard.0 < 30);
    assert_eq!(
        text(&for_a_minute(stalled)),
        format!(
            "stalled: 30 of 32 shards on this release; shards 3 and 7 stay on node {one}, which \
             no controller of this release hears"
        )
    );
    let mut stalled = view(12, 32);
    stay(&mut stalled, [12, 20], 2, true);
    assert_eq!(
        text(&for_a_minute(stalled)),
        format!(
            "stalled: 12 of 32 shards on this release; shards 12 and 20 stay on node {two}, which \
             a controller of this release hears; shards 13 to 19 and 21 to 31 stay on node {one}, \
             which no controller of this release hears"
        )
    );
    assert_eq!(
        text(&for_a_minute(view(3, 4))),
        format!(
            "stalled: 3 of 4 shards on this release; shard 3 stays on node {one}, which no \
             controller of this release hears"
        )
    );

    let mut both = view(1, 4);
    free(&mut both, [2]);
    assert_eq!(
        text(&for_a_minute(both)),
        format!(
            "moving: 1 of 4 shards on this release; shard 2 answers nothing: no take of it has \
             failed; shards 1 and 3 stay on node {one}, which no controller of this release hears"
        )
    );

    for progress in [
        looked([(0, view(12, 32))]),
        since_a_minute(view(12, 32)),
        looked([(0, view(11, 32)), (300, view(12, 32)), (359, view(12, 32))]),
    ] {
        assert_eq!(text(&progress), "moving: 12 of 32 shards on this release");
    }
    // Ready before the first shard moves, so that clients come in time.
    let settling = looked_unrecorded([(0, view(0, 32))]);
    assert!(matches!(settling.stage, MoveStage::Settling { .. }));
    let recording = looked_unrecorded([0, 15, 30].map(|second| (second, view(0, 32))));
    assert_eq!(recording.stage, MoveStage::Recording);
    let recorded = looked([(0, view(0, 32))]);
    assert_eq!(recorded.stage, MoveStage::Moving);
    for progress in [settling, recording, recorded] {
        assert_eq!(text(&progress), "moving: 0 of 32 shards on this release");
    }

    assert_eq!(
        text(&for_a_minute(view(32, 32))),
        "no shard can go back to an older node; the older nodes can be removed"
    );
}

#[test]
fn a_list_names_every_shard_once() {
    for (shards, name) in [
        (vec![7], "shard 7"),
        (vec![3, 7], "shards 3 and 7"),
        (vec![7, 8], "shards 7 and 8"),
        (vec![3, 7, 9, 10], "shards 3, 7, 9 and 10"),
        (vec![0, 1, 2], "shards 0 to 2"),
        (
            [vec![3, 7], (9..=21).collect()].concat(),
            "shards 3, 7 and 9 to 21",
        ),
        (
            [(9..=21).collect(), vec![30]].concat(),
            "shards 9 to 21 and 30",
        ),
    ] {
        let shards = shards.into_iter().map(ShardId).collect::<Vec<_>>();
        assert_eq!(named(&shards), name);
    }
    assert_eq!(
        named(&(0..512).map(ShardId).collect::<Vec<_>>()),
        "shards 0 to 511"
    );
}

#[test]
fn a_minute_is_a_minute() {
    let mut silent = view(4, 4);
    free(&mut silent, [2]);
    for second in [59, 60, 61] {
        let silent = text(&looked([(0, silent.clone()), (second, silent.clone())]));
        assert_eq!(silent.contains("shard 2 "), second >= 60, "{silent}");
        let stalled = text(&looked([(0, view(3, 4)), (second, view(3, 4))]));
        assert_eq!(stalled.starts_with("stalled"), second >= 60, "{stalled}");
    }

    // A shard that answered in between has been silent only since then.
    let again = looked([
        (0, silent.clone()),
        (30, view(4, 4)),
        (40, silent.clone()),
        (99, silent.clone()),
    ]);
    assert_eq!(
        text(&again),
        "no shard can go back to an older node; 1 shard has no live owner"
    );
    let mut failed = view(4, 4);
    failing(&mut failed, 2, vec![failure(2, 8, 30, "no room")]);
    let words = text(&looked([(0, silent), (30, failed.clone()), (60, failed)]));
    assert!(words.contains("shard 2 answers nothing: node"), "{words}");
}

/// The first nodes of a release can wait for the others for hours. The move
/// hasn't stood still in that time: it couldn't begin.
#[test]
fn a_move_that_could_not_begin_is_not_stalled() {
    let mut alone = view(0, 4);
    alone.new_nodes = 1;
    let looks = [(0, alone.clone()), (3600, alone), (3700, view(0, 4))];
    for (wait, word) in [(0, "moving"), (59, "moving"), (60, "stalled")] {
        let now = [(3700 + wait, view(0, 4))];
        let words = text(&looked(looks.clone().into_iter().chain(now)));
        assert!(words.starts_with(word), "{wait} s: {words}");
    }
}

/// A stalled move names all that is left, also a shard that lost its owner less
/// than a minute ago.
#[test]
fn a_stalled_move_also_names_a_shard_that_nobody_holds() {
    let mut released = view(2, 4);
    free(&mut released, [3]);
    let progress = looked([(0, view(2, 4)), (50, released.clone()), (60, released)]);
    assert_eq!(
        text(&progress),
        format!(
            "stalled: 2 of 4 shards on this release; shard 3 answers nothing: no take of it has \
             failed; shard 2 stays on node {}, which no controller of this release hears",
            node(1)
        )
    );
}

/// Every shard is served until the migrations are recorded, however long that
/// takes.
#[test]
fn a_move_is_not_stalled_before_the_recording() {
    let looks = (0..=3600).step_by(15).map(|second| (second, view(0, 4)));
    let unrecorded = looked_unrecorded(looks);
    assert_eq!(text(&unrecorded), "moving: 0 of 4 shards on this release");
    assert_eq!(unrecorded.stage, MoveStage::Recording);
    let at = |second| START + StoreDuration::seconds(second);
    let mut progress = Progress::after(Some(&unrecorded), recorded(view(0, 4)), at(3605));
    for (second, word) in [(3664, "moving"), (3665, "stalled")] {
        progress = Progress::after(Some(&progress), recorded(view(0, 4)), at(second));
        let words = text(&progress);
        assert!(words.starts_with(word), "{second}: {words}");
    }
}

#[test]
fn a_failed_recording_is_named_until_it_is_made() {
    let mut failed = looked_unrecorded([(0, view(0, 4))]);
    failed.recording_error = Some("token expired".to_owned());
    let next = |view| Progress::after(Some(&failed), view, START + StoreDuration::minutes(5));
    assert_eq!(
        text(&next(view(0, 4))),
        "moving: 0 of 4 shards on this release; its migrations can't be recorded: [redacted]"
    );
    for (moved, view) in [(0, recorded(view(0, 4))), (1, view(1, 4))] {
        assert_eq!(
            text(&next(view)),
            format!("moving: {moved} of 4 shards on this release")
        );
    }
}

#[test]
fn the_end_of_the_way_back_is_logged_once() {
    let (log, _logging) = Log::start();
    let mut news = Told::default();
    news.log(&looked_unrecorded([(0, view(0, 4))]));
    assert!(log.lines().is_empty());
    for _ in 0..3 {
        news.log(&looked([(5, view(0, 4))]));
    }
    news.log(&looked([(10, view(1, 4))]));
    assert_eq!(log.lines(), [format!("INFO {NO_WAY_BACK}")]);
}

#[tokio::test]
async fn after_the_recording_no_count_and_no_claim_makes_a_node_unready() {
    let mut few = view(0, 4);
    few.new_nodes = 2;
    let mut claimed = view(0, 4);
    claimed.claim = Some(held("tokeirad-owner", "tokeirad-5"));
    for (view, reason) in [
        (few, "waiting for nodes: 2 of 3 on this release"),
        (
            claimed,
            "waiting for the process that holds tokeirad-owner to stop: tokeirad-5",
        ),
    ] {
        for (progress, status, text) in [
            (
                looked_unrecorded([(0, view.clone())]),
                StatusCode::SERVICE_UNAVAILABLE,
                reason.to_owned(),
            ),
            (
                looked([(0, view)]),
                StatusCode::OK,
                if reason.contains("holds") {
                    format!("{reason}; {KEEP_SHARDS}; {NO_WAY_BACK}")
                } else {
                    format!("{reason}; {NO_WAY_BACK}")
                },
            ),
        ] {
            let upgrade = told(ControllerRelease::Current, false, Some(&progress));
            let readiness = TokeiradReadiness::new();
            readiness.mark_started(Some(upgrade), CancellationToken::new());
            assert_eq!(readyz(&readiness).await, (status, text.into()));
        }
    }
}

#[test]
fn a_failing_shard_after_the_last_mark_keeps_the_count() {
    let mut last = view(32, 32);
    failing(&mut last, 7, vec![failure(7, 8, 0, "no room")]);
    assert_eq!(
        text(&looked([(0, last.clone())])),
        "moving: 32 of 32 shards on this release"
    );
    assert_eq!(
        text(&for_a_minute(last)),
        format!(
            "moving: 32 of 32 shards on this release; shard 7 answers nothing: node {} failed to \
             take it: no room",
            node(8)
        )
    );
}

#[test]
fn a_lost_new_node_after_the_first_mark_changes_no_status() {
    for (moved, status) in [(0, ReadinessStatus::NotReady), (1, ReadinessStatus::Ready)] {
        let mut lost = view(moved, 4);
        lost.new_nodes = 0;
        let mut claimed = view(moved, 4);
        claimed.claim = Some(held("tokeirad-owner", "tokeirad-5"));
        for worse in [lost, claimed] {
            let progress = looked_unrecorded([(0, view(moved, 4)), (5, worse)]);
            let answer = told(ControllerRelease::Current, false, Some(&progress)).answer();
            assert_eq!(answer.0, status, "{answer:?}");
        }
    }
}

#[tokio::test]
async fn an_error_that_names_a_token_hides_only_itself() {
    let mut silent = view(4, 4);
    failing(&mut silent, 2, vec![failure(2, 8, 0, "token expired")]);
    let progress = for_a_minute(silent);
    let upgrade = told(ControllerRelease::Current, true, Some(&progress));
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(Some(upgrade), CancellationToken::new());
    let words = format!(
        "moving: 4 of 4 shards on this release; shard 2 answers nothing: node {} failed to take \
         it: [redacted]",
        node(8)
    );
    assert_eq!(
        check(&readiness).await,
        (ReadinessStatus::Ready, Some(words.clone()))
    );

    let (log, _logging) = Log::start();
    Told::default().log(&progress);
    let (_, silence) = words.split_once("; ").expect("a count and a silence");
    assert_eq!(log.lines()[1..], [format!("WARN {silence}")]);
}

#[derive(Clone, Debug)]
struct Shard {
    moved: bool,
    held: bool,
    owner: u8,
    /// The second and the error of each node's last failed take.
    failures: BTreeMap<u8, (i64, String)>,
}

impl Shard {
    fn on_an_old_node(&self) -> bool {
        self.held && !self.moved
    }

    fn silent(&self) -> bool {
        !self.held || (self.moved && !self.failures.is_empty())
    }

    fn cause(&self) -> String {
        match self.failures.iter().max_by_key(|(by, (at, _))| (*at, **by)) {
            Some((by, (_, error))) => format!("node {} failed to take it: {error}", node(*by)),
            None => "no take of it has failed".to_owned(),
        }
    }
}

#[derive(Clone, Debug)]
struct Look {
    second: i64,
    shards: Vec<Shard>,
    old: u32,
    new: u32,
    claimed: bool,
    recorded: bool,
    finished: bool,
}

impl Look {
    fn no_way_back(&self) -> bool {
        self.recorded || self.moved() > 0
    }

    fn moved(&self) -> usize {
        self.shards.iter().filter(|shard| shard.moved).count()
    }

    fn waits(&self) -> bool {
        self.claimed || self.moved() == 0 && (self.new == 0 || self.new < self.old)
    }

    fn view(&self, heard: &[bool]) -> UpgradeView {
        let shards = u32::try_from(self.shards.len()).unwrap();
        let mut view = view(shards, shards);
        view.moved = u32::try_from(self.moved()).unwrap();
        (view.old_nodes, view.new_nodes) = (self.old, self.new);
        (view.recorded, view.finished) = (self.recorded, self.finished);
        view.claim = self.claimed.then(|| held("tokeirad-owner", "tokeirad-5"));
        for (id, shard) in (0..).zip(&self.shards) {
            if shard.on_an_old_node() {
                stay(
                    &mut view,
                    [id],
                    shard.owner,
                    heard[usize::from(shard.owner)],
                );
            } else if !shard.held {
                free(&mut view, [id]);
            }
            if !shard.failures.is_empty() && !shard.on_an_old_node() {
                let failures = shard.failures.iter();
                let failures = failures.map(|(by, (at, error))| failure(id, *by, *at, error));
                failing(&mut view, id, failures.collect());
            }
        }
        view
    }
}

/// `true` if the last look and those before it, back over a minute, all have
/// it. Only a look can end a minute.
fn a_minute_of(looks: &[Look], has: impl Fn(&Look) -> bool) -> bool {
    let run = looks.iter().rev().take_while(|look| has(look)).last();
    run.is_some_and(|first| looks.last().unwrap().second - first.second >= 60)
}

/// The shards that a part of the answer names.
fn shards_in(names: &str) -> Vec<u32> {
    names
        .trim_start_matches("shards ")
        .trim_start_matches("shard ")
        .replace(" and ", ", ")
        .split(", ")
        .flat_map(|run| {
            let (first, last) = run.split_once(" to ").unwrap_or((run, run));
            first.parse().unwrap()..=last.parse::<u32>().unwrap()
        })
        .collect()
}

#[derive(Clone, Debug)]
struct Step {
    seconds: i64,
    look: bool,
    old: u32,
    new: u32,
    claimed: bool,
    controllers: ControllerRelease,
    serves_a_shard: bool,
    record: bool,
    recording_fails: bool,
    finish: bool,
    changes: Vec<(prop::sample::Index, u8, u8)>,
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    let controllers = prop::sample::select(vec![
        ControllerRelease::Unknown,
        ControllerRelease::Older,
        ControllerRelease::Current,
        ControllerRelease::Current,
    ]);
    let step = (
        prop::sample::select(vec![1i64, 5, 29, 30, 59, 60, 61]),
        prop::bool::weighted(0.75),
        (0u32..4, 0u32..5),
        prop::bool::weighted(0.1),
        controllers,
        any::<bool>(),
        (prop::bool::weighted(0.2), prop::bool::weighted(0.3)),
        prop::bool::weighted(0.1),
        prop::collection::vec((any::<prop::sample::Index>(), 0u8..8, 0u8..3), 0..4),
    )
        .prop_map(
            |(
                seconds,
                look,
                (old, new),
                claimed,
                controllers,
                serves_a_shard,
                (record, recording_fails),
                finish,
                changes,
            )| {
                Step {
                    seconds,
                    look,
                    old,
                    new,
                    claimed,
                    controllers,
                    serves_a_shard,
                    record,
                    recording_fails,
                    finish,
                    changes,
                }
            },
        );
    prop::collection::vec(step, 1..24)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    // Feature: online-upgrades, Property 11: Readiness follows the stage
    // A node is not ready exactly while nobody will give it a shard and it knows of no
    // recording, and names what is awaited.
    #[test]
    fn readiness_follows_the_stage(
        count in 1usize..9,
        heard in prop::collection::vec(any::<bool>(), 3),
        steps in steps(),
    ) {
        let mut now = Look {
            second: 0,
            shards: (0..count)
                .map(|id| Shard {
                    moved: false,
                    held: true,
                    owner: u8::try_from(id % 3).unwrap(),
                    failures: BTreeMap::new(),
                })
                .collect(),
            old: 0,
            new: 0,
            claimed: false,
            recorded: false,
            finished: false,
        };
        let mut recording_failed = false;
        let mut looks: Vec<Look> = Vec::new();
        let mut progress: Option<Progress> = None;
        let (controllers_tx, controllers) = watch::channel(ControllerRelease::Unknown);
        let (seen, looks_rx) = watch::channel(None);
        let serves = Arc::new(AtomicBool::new(false));
        let served = Arc::clone(&serves);
        let mut node_upgrade = NodeUpgrade {
            controllers,
            progress: looks_rx,
            serves_a_shard: Arc::new(move || served.load(Ordering::SeqCst)),
            recorded: false,
        };
        let mut knows = false;
        let mut told = node_upgrade.answer();
        for step in steps {
            now.second += step.seconds;
            (now.old, now.new, now.claimed) = (step.old, step.new, step.claimed);
            for (index, change, by) in step.changes {
                let shard = &mut now.shards[index.index(count)];
                match change {
                    0 | 1 => shard.held = false,
                    // An older controller can place only what hasn't moved.
                    2 if !shard.moved => (shard.held, shard.owner) = (true, by),
                    3 | 4 => {
                        (shard.moved, shard.held) = (true, true);
                        shard.failures.clear();
                    }
                    5 => (shard.moved, shard.held) = (true, true),
                    6 | 7 => {
                        let error = format!("error {change}");
                        shard.failures.insert(by, (now.second, error));
                    }
                    _ => {}
                }
            }
            now.recorded |= step.record;
            now.finished |= step.finish && now.shards.iter().all(|s| s.moved && !s.silent());
            if step.look {
                looks.push(now.clone());
                let at = START + StoreDuration::seconds(now.second);
                let view = now.view(&heard);
                progress = Some(Progress::after(progress.as_ref(), view, at));
                if step.recording_fails {
                    recording_failed = true;
                    progress.as_mut().unwrap().recording_error = Some("no room".to_owned());
                }
            }

            let changed = controllers_tx.send_if_modified(|controllers| {
                std::mem::replace(controllers, step.controllers) != step.controllers
            });
            seen.send_replace(progress.clone());
            serves.store(step.serves_a_shard, Ordering::SeqCst);
            // Nothing announces what the node serves.
            if changed || step.look || node_upgrade.looks_again() {
                told = node_upgrade.answer();
            }
            let (status, words) = told.clone();
            // The node may know from an earlier step what its last look at the
            // store doesn't say yet.
            knows |= step.serves_a_shard || looks.last().is_some_and(Look::no_way_back);
            let older = step.controllers == ControllerRelease::Older && !step.serves_a_shard;
            let awaited = match looks.last() {
                Some(last) if last.claimed => {
                    let wait = "the process that holds tokeirad-owner to stop: tokeirad-5";
                    Some(if knows { format!("{wait}; {KEEP_SHARDS}") } else { wait.to_owned() })
                }
                _ if older => Some("controllers of this release".to_owned()),
                None => Some("the first look at the upgrade".to_owned()),
                Some(last) if last.finished || !last.waits() => None,
                Some(last) => Some(format!(
                    "nodes: {} of {} on this release", last.new, last.old.max(1)
                )),
            };
            if let Some(awaited) = awaited {
                let (expected, text) = match knows {
                    false => (ReadinessStatus::NotReady, format!("waiting for {awaited}")),
                    true if older && !looks.last().is_some_and(|last| last.claimed) => (
                        ReadinessStatus::Ready,
                        "controllers of an older release answer and give this node no shard; \
                         replace them with controllers of this release".to_owned(),
                    ),
                    true if looks.is_empty() => (
                        ReadinessStatus::Ready,
                        "the upgrade can't be read from the store yet".to_owned(),
                    ),
                    true => (
                        ReadinessStatus::Ready,
                        format!(
                            "waiting for {awaited}; older releases can no longer start on this store"
                        ),
                    ),
                };
                prop_assert_eq!(status, expected);
                prop_assert_eq!(words, Some(text));
                continue;
            }
            prop_assert_eq!(status, ReadinessStatus::Ready);
            let last = looks.last().unwrap();
            if last.finished {
                prop_assert_eq!(words, None);
                continue;
            }
            let words = words.unwrap();
            if last.shards.iter().all(|shard| shard.moved && !shard.silent()) {
                prop_assert_eq!(words, OLDER_NODES_CAN_GO);
                continue;
            }

            // The move stands still while the count stays and no look says
            // that it can't begin.
            let stalled = last.moved() < count
                && a_minute_of(&looks, |look| {
                    look.no_way_back() && !look.waits() && look.moved() == last.moved()
                });
            let mut silent: BTreeMap<_, _> = (0u32..)
                .zip(&last.shards)
                .filter(|(id, _)| {
                    a_minute_of(&looks, |look| look.shards[*id as usize].silent())
                })
                .map(|(id, shard)| (id, shard.cause()))
                .collect();
            let word = if stalled && silent.is_empty() { "stalled" } else { "moving" };
            let mut left = BTreeMap::new();
            if stalled {
                for (id, shard) in (0u32..).zip(&last.shards) {
                    if shard.on_an_old_node() {
                        let hears = if heard[usize::from(shard.owner)] { "a" } else { "no" };
                        left.insert(id, format!(
                            "{}, which {hears} controller of this release hears", node(shard.owner)
                        ));
                    }
                }
                if last.shards.iter().any(|shard| !shard.moved && !shard.held) {
                    silent.extend((0u32..).zip(&last.shards)
                        .filter(|(_, shard)| !shard.held)
                        .map(|(id, shard)| (id, shard.cause())));
                }
            }

            let unrecorded = recording_failed && silent.is_empty() && !knows;
            let mut parts = words.split("; ");
            let free = last.shards.iter().filter(|s| !s.held).count();
            if last.moved() == count && free > 0 {
                prop_assert_eq!(parts.next(), Some("no shard can go back to an older node"));
                let expected = if free == 1 { "1 shard has no live owner".to_owned() }
                    else { format!("{free} shards have no live owner") };
                prop_assert_eq!(parts.next(), Some(expected.as_str()));
            } else {
                let count = format!("{word}: {} of {count} shards on this release", last.moved());
                prop_assert_eq!(parts.next(), Some(count.as_str()), "{}", words);
            }
            let (mut told_silent, mut told_left) = (BTreeMap::new(), BTreeMap::new());
            let mut recording_named = false;
            for part in parts {
                if unrecorded {
                    prop_assert_eq!(part, "its migrations can't be recorded: no room");
                    recording_named = true;
                    continue;
                }
                let silence = part
                    .split_once(" answers nothing: ")
                    .or_else(|| part.split_once(" answer nothing: "));
                if let Some((shards, cause)) = silence {
                    prop_assert!(told_left.is_empty(), "the silent shards come first: {}", words);
                    let cause = cause.replace(" them", " it");
                    told_silent.extend(shards_in(shards).into_iter().map(|s| (s, cause.clone())));
                } else {
                    let (shards, owner) = part
                        .split_once(" stays on node ")
                        .or_else(|| part.split_once(" stay on node "))
                        .unwrap();
                    told_left.extend(shards_in(shards).into_iter().map(|s| (s, owner.to_owned())));
                }
            }
            prop_assert_eq!(told_silent, silent, "{}", words);
            prop_assert_eq!(told_left, left, "{}", words);
            prop_assert_eq!(recording_named, unrecorded, "{}", words);
        }
    }
}

/// The warnings and the news of this module, with their level in front.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn start() -> (Self, DefaultGuard) {
        let log = Self::default();
        let logging =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(log.clone()));
        (log, logging)
    }

    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl<S: tracing::Subscriber> Layer<S> for Log {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let metadata = event.metadata();
        if metadata.target() == "tokeira_engine::upgrade_readiness"
            && *metadata.level() <= Level::INFO
        {
            let mut line = metadata.level().to_string();
            event.record(&mut |field: &Field, value: &dyn fmt::Debug| {
                if field.name() == "message" {
                    line.push_str(&format!(" {value:?}"));
                }
            });
            self.0.lock().unwrap().push(line);
        }
    }
}

enum Read {
    Rows(UpgradeRows),
    Fails,
    Hangs,
}

/// A store that gives these answers in turn and counts the reads.
struct Script {
    claim: Mutex<Option<ClaimHolder>>,
    /// The reads of the claim alone fail.
    claim_away: AtomicBool,
    answers: Mutex<VecDeque<Read>>,
    reads: AtomicUsize,
    clock: Arc<dyn Clock>,
}

impl Script {
    fn new(answers: impl IntoIterator<Item = Read>) -> Arc<Self> {
        Arc::new(Self {
            answers: Mutex::new(answers.into_iter().collect()),
            claim: Mutex::default(),
            claim_away: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            clock: tokio_store_clock(),
        })
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ControlRepository for Script {
    async fn placement_claim(&self) -> Result<Option<ClaimHolder>> {
        if self.claim_away.load(Ordering::SeqCst) {
            bail!("the store is away");
        }
        Ok(self.claim.lock().unwrap().clone())
    }

    async fn record_upgrade_finished(&self) -> Result<tokeira_storage::FinishWrite> {
        unreachable!("a node only reads")
    }

    async fn upgrade_rows(&self) -> Result<UpgradeRows> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let next = self.answers.lock().unwrap().pop_front();
        match next.expect("no read after the last answer") {
            Read::Rows(mut rows) => {
                rows.now = self.clock.now();
                for sighting in &mut rows.sightings {
                    sighting.heard_at = rows.now;
                }
                Ok(rows)
            }
            Read::Fails => bail!("the store is away"),
            Read::Hangs => std::future::pending().await,
        }
    }

    async fn record_sighting(&self, _: &NodeSighting, _: &[FailedTake]) -> Result<SightingWrite> {
        unreachable!("a node only reads")
    }

    async fn clear_take_failures(&self, _: ShardId, _: IncarnationId) -> Result<()> {
        unreachable!("a node only reads")
    }

    async fn forget_old_sightings(&self) -> Result<()> {
        unreachable!("a node only reads")
    }

    async fn advance_generation(&self, _: GenerationCounter) -> Result<GenerationAdvanceResult> {
        unreachable!("a node only reads")
    }

    async fn current_generation(&self) -> Result<GenerationCounter> {
        unreachable!("a node only reads")
    }
}

fn lease(shard: u32, owner: Option<u8>, moved: bool) -> BundleLease {
    BundleLease {
        bundle_id: ShardId(shard),
        owner_node_id: owner.map(|owner| node(owner).to_string()),
        epoch: ShardEpoch(1),
        lease_until: START + StoreDuration::days(100_000),
        data_version: if moved { DATA_VERSION } else { DataVersion(0) },
        node_endpoint: None,
    }
}

fn sighting(id: u8, new: bool) -> SightingRow {
    SightingRow {
        stream_open: true,
        node_id: node(id),
        data_version: if new { DATA_VERSION } else { DataVersion(0) },
        stream: 0,
        endpoint: String::new(),
        places_free: 1,
        offers: Vec::new(),
        last_take: LastTake::None,
        heard_since: START,
        heard_at: START,
    }
}

#[tokio::test(start_paused = true)]
async fn readiness_names_the_open_contact_without_counting_it_as_live() {
    let mut rows = moved(1, 1);
    let live = Progress::from_rows(None, &rows, 1);
    assert_eq!(text(&live), OLDER_NODES_CAN_GO);
    let (log, _logging) = Log::start();
    let mut news = Told::default();
    news.log(&live);
    news.log(&live);
    let moved = format!("INFO {OLDER_NODES_CAN_GO}");
    assert_eq!(&log.lines()[1..], std::slice::from_ref(&moved));
    rows.now += StoreDuration::minutes(19);
    let progress = Progress::from_rows(Some(&live), &rows, 1);
    assert_eq!(progress.stage, MoveStage::AllMoved);
    assert_eq!(progress.view.old_nodes, 0);
    let upgrade = told(ControllerRelease::Current, true, Some(&progress));
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(Some(upgrade), CancellationToken::new());
    let message = format!(
        "{OLDER_NODES_CAN_GO}. The upgrade waits for an older node whose controller has not confirmed its departure, last heard 1140 s ago"
    );
    assert_eq!(
        readyz(&readiness).await,
        (StatusCode::OK, message.clone().into())
    );
    news.log(&progress);
    rows.now += StoreDuration::SECOND;
    news.log(&Progress::from_rows(Some(&progress), &rows, 1));
    let silent = format!("INFO {message}");
    assert_eq!(&log.lines()[1..], &[moved.clone(), silent.clone()]);
    rows.sightings[0].heard_at = rows.now;
    let back = Progress::from_rows(Some(&progress), &rows, 1);
    news.log(&back);
    rows.now += StoreDuration::minutes(19);
    let again = Progress::from_rows(Some(&back), &rows, 1);
    news.log(&again);
    rows.now += StoreDuration::SECOND;
    news.log(&Progress::from_rows(Some(&again), &rows, 1));
    assert_eq!(
        log.lines()[1..],
        [moved.clone(), silent.clone(), moved, silent]
    );
    rows.now += StoreDuration::seconds(59);
    assert_eq!(
        text(&Progress::from_rows(None, &rows, 1)),
        OLDER_NODES_CAN_GO
    );
    rows.now = START;
    rows.sightings[0].stream_open = false;
    assert_eq!(
        text(&Progress::from_rows(None, &rows, 1)),
        OLDER_NODES_CAN_GO
    );
}

fn finished() -> UpgradeRows {
    UpgradeRows {
        recorded: true,
        finished: true,
        ..rows()
    }
}

/// Node 1 is an old one and holds all but the first shards, which node 8 has
/// taken. The migrations are recorded if there are any.
fn moved(moved: u32, shards: u32) -> UpgradeRows {
    let leases = (0..shards).map(|shard| {
        let owner = if shard < moved { 8 } else { 1 };
        lease(shard, Some(owner), shard < moved)
    });
    UpgradeRows {
        recorded: moved > 0,
        leases: leases.collect(),
        sightings: vec![sighting(1, false), sighting(8, true)],
        ..rows()
    }
}

/// Let every task run that isn't waiting for a later time.
async fn settle() {
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
}

async fn check(readiness: &TokeiradReadiness) -> (ReadinessStatus, Option<String>) {
    let checks = readiness.registry.check_all().await;
    let [others @ .., upgrade] = &checks[..] else {
        panic!("the checks of a node");
    };
    assert!(others.iter().all(|c| c.status == ReadinessStatus::Ready));
    assert_eq!(upgrade.name, "upgrade");
    (upgrade.status, upgrade.message.clone())
}

fn not_ready(text: &str) -> (ReadinessStatus, Option<String>) {
    (ReadinessStatus::NotReady, Some(text.to_owned()))
}

/// The parts of a node that reads four shards' upgrade from `store`, and whose
/// start found it unfinished. No controller hears it, so it doesn't record.
fn bystander(
    store: Arc<dyn ControlRepository>,
    controllers: watch::Receiver<ControllerRelease>,
) -> UpgradeParts {
    UpgradeParts {
        store,
        leases: Arc::new(InMemoryStore::default()),
        shared_forms: SharedFormsHandle::new(SharedForms::Previous),
        unmoved_shards: UnmovedShards::default(),
        shards: 4,
        node_id: node(99),
        controllers,
        serves_a_shard: Arc::new(|| false),
        recorded: false,
        drain: Arc::default(),
        stopping: CancellationToken::new(),
    }
}

/// A node that serves no shard, with controllers of its own release.
fn watched(
    store: Arc<dyn ControlRepository>,
) -> (
    RuntimeShutdownHandle,
    watch::Sender<ControllerRelease>,
    NodeUpgrade,
) {
    let tasks = RuntimeShutdownHandle::new();
    let (release, controllers) = watch::channel(ControllerRelease::Current);
    let upgrade = NodeUpgrade::watch(&tasks, bystander(store, controllers));
    (tasks, release, upgrade)
}

#[tokio::test(start_paused = true)]
async fn the_node_is_not_ready_between_listening_and_the_first_view() {
    let unprepared = UpgradeRows {
        prepared: false,
        ..moved(0, 4)
    };
    let store = Script::new([
        Read::Hangs,
        Read::Fails,
        Read::Rows(unprepared.clone()),
        Read::Rows(UpgradeRows {
            claim: Some(held("tokeirad-owner", "server-7")),
            recorded: false,
            ..unprepared.clone()
        }),
        Read::Rows(unprepared),
        Read::Rows(finished()),
    ]);
    let (tasks, _release, mut upgrade) = watched(store.clone());
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(Some(upgrade.clone()), tasks.cancellation_token());

    let waiting = not_ready("waiting for the first look at the upgrade");
    assert_eq!(check(&readiness).await, waiting);
    for reads in 1..=3 {
        settle().await;
        assert_eq!(store.reads(), reads);
        assert_eq!(check(&readiness).await, waiting);
        tokio::time::advance(READ_EVERY).await;
    }
    upgrade.progress.changed().await.expect("the holder");
    settle().await;
    assert_eq!(
        check(&readiness).await,
        not_ready("waiting for the process that holds tokeirad-owner to stop: server-7")
    );
    tokio::time::advance(READ_EVERY).await;
    upgrade.progress.changed().await.expect("the release");
    settle().await;
    assert_eq!(check(&readiness).await, waiting);
    tokio::time::advance(READ_EVERY).await;
    upgrade.progress.changed().await.expect("a look");
    settle().await;
    assert_eq!(check(&readiness).await, (ReadinessStatus::Ready, None));
}

/// A shard between two owners still counts: nobody takes work for it then.
#[tokio::test(start_paused = true)]
async fn each_look_says_which_shards_have_yet_to_move() {
    let store = shared_forms::previous_store().await;
    let tasks = RuntimeShutdownHandle::new();
    let (_release, controllers) = watch::channel(ControllerRelease::Current);
    let unmoved = UnmovedShards::default();
    let parts = UpgradeParts {
        unmoved_shards: unmoved.clone(),
        ..bystander(Arc::new(store.clone()), controllers)
    };
    // The node can serve before its first look, and then keeps back the same.
    assume_no_shard_has_moved(&parts.shared_forms, &unmoved, parts.shards);
    assert_eq!(unmoved.get(), Some((0..4).map(ShardId).collect()));
    let mut upgrade = NodeUpgrade::watch(&tasks, parts);
    let mut look = async || {
        upgrade.progress.changed().await.expect("a look");
        let shards = unmoved.get()?;
        Some(shards.into_iter().map(|shard| shard.0).collect::<Vec<_>>())
    };
    assert_eq!(look().await, Some(vec![0, 1, 2, 3]));
    store.prepare_to_take().await.expect("the store records");
    shared_forms::gives_up(&store, ShardId(2)).await;
    assert_eq!(look().await, Some(vec![0, 1, 2, 3]));
    shared_forms::takes(&store, ShardId(2)).await;
    assert_eq!(look().await, Some(vec![0, 1, 3]));
    shared_forms::moves(&store, [0, 1, 3]).await;
    assert_eq!(look().await, Some(vec![]));
    shared_forms::finish(&store).await;
    assert_eq!(look().await, None);
}

#[tokio::test(start_paused = true)]
async fn a_failed_read_keeps_the_last_answer() {
    let (log, _logging) = Log::start();
    // For longer than a minute, in which the node doesn't see whether the move
    // stands still.
    let mut reads = vec![Read::Rows(moved(1, 4)), Read::Hangs];
    reads.extend((0..30).map(|_| Read::Fails));
    reads.extend([Read::Rows(moved(2, 4)), Read::Fails, Read::Rows(finished())]);
    let store = Script::new(reads);
    let (tasks, _release, mut upgrade) = watched(store.clone());
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(Some(upgrade.clone()), tasks.cancellation_token());

    let started = tokio::time::Instant::now();
    upgrade.progress.changed().await.expect("a look");
    while store.reads() < 32 {
        settle().await;
        let (status, words) = check(&readiness).await;
        assert_eq!(status, ReadinessStatus::Ready);
        assert_eq!(
            words.as_deref(),
            Some("moving: 1 of 4 shards on this release")
        );
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    assert!(started.elapsed() > Duration::from_secs(60));
    assert_eq!(log.lines().len(), 2, "{:?}", log.lines());
    assert!(log.lines()[1].starts_with("WARN failed to read"));

    upgrade.progress.changed().await.expect("a look");
    assert_eq!(
        log.lines()[2..],
        ["INFO reading how far the upgrade has got works again"]
    );
    upgrade.progress.changed().await.expect("a look");
    assert_eq!(log.lines().len(), 6, "{:?}", log.lines());
}

#[tokio::test(start_paused = true)]
async fn only_the_claims_are_read_after_the_finish() {
    let (log, _logging) = Log::start();
    let store = Script::new([Read::Rows(finished())]);
    let tasks = RuntimeShutdownHandle::new();
    let (_release, controllers) = watch::channel(ControllerRelease::Current);
    let parts = UpgradeParts {
        serves_a_shard: Arc::new(|| true),
        // Its start has found the same.
        shared_forms: SharedFormsHandle::new(SharedForms::Current),
        ..bystander(store.clone(), controllers)
    };
    let unmoved = parts.unmoved_shards.clone();
    assume_no_shard_has_moved(&parts.shared_forms, &unmoved, parts.shards);
    assert_eq!(unmoved.get(), None);
    let mut upgrade = NodeUpgrade::watch(&tasks, parts);
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(Some(upgrade.clone()), tasks.cancellation_token());

    upgrade.progress.changed().await.expect("a look");
    tokio::time::advance(Duration::from_secs(3600)).await;
    settle().await;
    assert_eq!(store.reads(), 1);
    assert!(!upgrade.progress.has_changed().unwrap());
    let seen = upgrade.progress.borrow().clone().expect("the last look");
    assert_eq!(seen.stage, MoveStage::Finished);
    assert_eq!(check(&readiness).await, (ReadinessStatus::Ready, None));
    // The start of a node that isn't being upgraded is no news.
    assert!(log.lines().is_empty(), "{:?}", log.lines());
    *store.claim.lock().unwrap() = Some(held("embedded-owner", "engine-5"));
    tokio::time::advance(READ_EVERY).await;
    settle().await;
    let wait = "waiting for the process that holds embedded-owner to stop: engine-5";
    assert_eq!(
        check(&readiness).await,
        (
            ReadinessStatus::Ready,
            Some(format!("{wait}; {KEEP_SHARDS}; {NO_WAY_BACK}"))
        )
    );
    assert_eq!(log.lines(), [format!("INFO {wait}; {KEEP_SHARDS}")]);
    *store.claim.lock().unwrap() = None;
    tokio::time::advance(READ_EVERY).await;
    settle().await;
    assert_eq!(check(&readiness).await, (ReadinessStatus::Ready, None));
    assert_eq!(store.reads(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_failed_read_after_the_finish_is_told_once() {
    let (log, _logging) = Log::start();
    let store = Script::new([Read::Rows(finished())]);
    let (tasks, _release, mut upgrade) = watched(store.clone());
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(Some(upgrade.clone()), tasks.cancellation_token());
    upgrade.progress.changed().await.expect("a look");
    *store.claim.lock().unwrap() = Some(held("embedded-owner", "engine-5"));
    tokio::time::advance(READ_EVERY).await;
    settle().await;
    let last = check(&readiness).await;
    assert!(last.1.as_ref().unwrap().contains("engine-5"), "{last:?}");
    let told = log.lines().len();

    // The holder leaves while the node can't see it.
    *store.claim.lock().unwrap() = None;
    store.claim_away.store(true, Ordering::SeqCst);
    for _ in 0..5 {
        tokio::time::advance(READ_EVERY).await;
        settle().await;
        assert_eq!(check(&readiness).await, last);
    }
    let lines = log.lines()[told..].to_vec();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].starts_with("WARN failed to read who holds the store"));

    store.claim_away.store(false, Ordering::SeqCst);
    tokio::time::advance(READ_EVERY).await;
    settle().await;
    assert_ne!(check(&readiness).await, last);
    assert_eq!(
        log.lines()[told + 1..],
        [
            "INFO reading who holds the store works again",
            "INFO the ownership claims are clear; this node can take shards again"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn the_reads_stop_with_the_background_tasks() {
    for (second, reads) in [(Read::Rows(moved(1, 4)), 1), (Read::Hangs, 2)] {
        let store = Script::new([Read::Rows(moved(1, 4)), second, Read::Fails]);
        let (tasks, _release, mut upgrade) = watched(store.clone());
        upgrade.progress.changed().await.expect("a look");
        if reads == 2 {
            tokio::time::advance(READ_EVERY).await;
            settle().await;
        }
        assert_eq!(store.reads(), reads);
        let stopped = tokio::time::Instant::now();
        tasks.begin_shutdown();
        tasks.join().await;
        assert!(upgrade.progress.changed().await.is_err());
        assert_eq!(stopped.elapsed(), Duration::ZERO);
        assert_eq!(store.reads(), reads);
    }
}

/// A node whose upgrade is read from `store`, with its controllers and whether
/// it serves a shard.
fn serving(
    store: Arc<Script>,
    serves_a_shard: bool,
) -> (
    watch::Sender<ControllerRelease>,
    Arc<AtomicBool>,
    TokeiradReadiness,
) {
    let tasks = RuntimeShutdownHandle::new();
    let (release, controllers) = watch::channel(ControllerRelease::Current);
    let serves = Arc::new(AtomicBool::new(serves_a_shard));
    let served = Arc::clone(&serves);
    let parts = UpgradeParts {
        serves_a_shard: Arc::new(move || served.load(Ordering::SeqCst)),
        ..bystander(store, controllers)
    };
    let upgrade = NodeUpgrade::watch(&tasks, parts);
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(Some(upgrade), tasks.cancellation_token());
    (release, serves, readiness)
}

#[tokio::test(start_paused = true)]
async fn a_node_that_serves_a_shard_is_ready_without_a_look() {
    let unread = (
        ReadinessStatus::Ready,
        Some("the upgrade can't be read from the store yet".to_owned()),
    );
    for hangs in [true, false] {
        let store = Script::new((0..9).map(|_| if hangs { Read::Hangs } else { Read::Fails }));
        let (release, serves, readiness) = serving(store.clone(), true);
        assert_eq!(check(&readiness).await, unread);
        for reads in 1..=4 {
            settle().await;
            assert_eq!(store.reads(), reads);
            assert_eq!(check(&readiness).await, unread);
            // It has lost its shard, and still knows what that proved.
            serves.store(false, Ordering::SeqCst);
            release.send_replace(ControllerRelease::Current);
            tokio::time::advance(READ_EVERY).await;
        }
    }
}

/// No shard has moved, so only the store itself can tell the node.
#[tokio::test(start_paused = true)]
async fn a_look_at_a_recorded_store_keeps_a_node_ready() {
    let mut alone = moved(0, 4);
    alone.recorded = true;
    alone.sightings.pop();
    let (_release, _serves, readiness) = serving(Script::new([Read::Rows(alone)]), false);
    settle().await;
    let words = "waiting for nodes: 0 of 1 on this release; older releases can no longer start on \
                 this store";
    let ready = (ReadinessStatus::Ready, Some(words.to_owned()));
    assert_eq!(check(&readiness).await, ready);
}

#[tokio::test(start_paused = true)]
async fn the_first_served_shard_makes_a_node_ready() {
    let mut alone = moved(0, 4);
    alone.sightings.pop();
    for (first, before, after) in [
        (
            Read::Hangs,
            "waiting for the first look at the upgrade",
            "the upgrade can't be read from the store yet",
        ),
        (
            Read::Rows(alone),
            "waiting for nodes: 0 of 1 on this release",
            "waiting for nodes: 0 of 1 on this release; older releases can no longer start on \
             this store",
        ),
    ] {
        let reads = std::iter::once(first).chain((0..9).map(|_| Read::Fails));
        let store = Script::new(reads);
        let (release, serves, readiness) = serving(store.clone(), false);
        settle().await;
        assert_eq!(check(&readiness).await, not_ready(before));

        // Neither the controllers nor the store say anything new. The node
        // itself looks once a second, and not more often.
        serves.store(true, Ordering::SeqCst);
        tokio::time::advance(Duration::from_millis(999)).await;
        settle().await;
        assert_eq!(check(&readiness).await, not_ready(before));
        tokio::time::advance(Duration::from_millis(1)).await;
        settle().await;
        assert_eq!(store.reads(), 1);
        let ready = (ReadinessStatus::Ready, Some(after.to_owned()));
        assert_eq!(check(&readiness).await, ready);

        serves.store(false, Ordering::SeqCst);
        release.send_replace(ControllerRelease::Current);
        for _ in 0..3 {
            tokio::time::advance(READ_EVERY).await;
            settle().await;
            assert_eq!(check(&readiness).await, ready);
        }
    }
}

/// The node was ready all along, but only that shard proves the recording.
#[tokio::test(start_paused = true)]
async fn a_shard_served_for_a_moment_proves_the_recording() {
    let reads = std::iter::once(Read::Rows(moved(0, 4))).chain((0..9).map(|_| Read::Fails));
    let (release, serves, readiness) = serving(Script::new(reads), false);
    settle().await;
    let settling = (ReadinessStatus::Ready, Some(NONE_MOVED.to_owned()));
    assert_eq!(check(&readiness).await, settling);

    serves.store(true, Ordering::SeqCst);
    tokio::time::advance(Duration::from_secs(1)).await;
    settle().await;
    serves.store(false, Ordering::SeqCst);
    release.send_replace(ControllerRelease::Older);
    settle().await;
    let (status, words) = check(&readiness).await;
    assert_eq!(status, ReadinessStatus::Ready, "{words:?}");
}

/// No look has worked since the start, and the node has served no shard.
#[tokio::test(start_paused = true)]
async fn a_node_that_starts_after_the_recording_is_ready_at_once() {
    for (controllers, words) in [
        (
            ControllerRelease::Unknown,
            "the upgrade can't be read from the store yet",
        ),
        (
            ControllerRelease::Current,
            "the upgrade can't be read from the store yet",
        ),
        (
            ControllerRelease::Older,
            "controllers of an older release answer and give this node no shard; replace them \
             with controllers of this release",
        ),
    ] {
        let tasks = RuntimeShutdownHandle::new();
        let (_release, controllers) = watch::channel(controllers);
        let parts = UpgradeParts {
            recorded: true,
            ..bystander(Script::new((0..9).map(|_| Read::Hangs)), controllers)
        };
        let upgrade = NodeUpgrade::watch(&tasks, parts);
        let readiness = TokeiradReadiness::new();
        readiness.mark_started(Some(upgrade), tasks.cancellation_token());
        let ready = (ReadinessStatus::Ready, Some(words.to_owned()));
        assert_eq!(check(&readiness).await, ready);
        for _ in 0..3 {
            tokio::time::advance(READ_EVERY).await;
            settle().await;
            assert_eq!(check(&readiness).await, ready);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn older_controllers_put_back_leave_every_node_ready() {
    let tasks = RuntimeShutdownHandle::new();
    let (release, controllers) = watch::channel(ControllerRelease::Current);
    let nodes = [2usize, 0].map(|shards| {
        let serves = Arc::new(AtomicBool::new(shards > 0));
        let served = Arc::clone(&serves);
        let parts = UpgradeParts {
            serves_a_shard: Arc::new(move || served.load(Ordering::SeqCst)),
            ..bystander(Script::new([Read::Rows(finished())]), controllers.clone())
        };
        let upgrade = NodeUpgrade::watch(&tasks, parts);
        let readiness = TokeiradReadiness::new();
        readiness.mark_started(Some(upgrade), tasks.cancellation_token());
        (serves, readiness)
    });
    let [(serves, serving), (_, idle)] = &nodes;
    let ready = (ReadinessStatus::Ready, None);
    let replace = (
        ReadinessStatus::Ready,
        Some(
            "controllers of an older release answer and give this node no shard; replace them with \
             controllers of this release"
                .to_owned(),
        ),
    );
    settle().await;
    assert_eq!(check(serving).await, ready);
    assert_eq!(check(idle).await, ready);

    release.send_replace(ControllerRelease::Older);
    settle().await;
    assert_eq!(check(serving).await, ready);
    assert_eq!(check(idle).await, replace);

    // Nothing tells the check that the node has lost its shards.
    serves.store(false, Ordering::SeqCst);
    tokio::time::advance(LOOK_AGAIN).await;
    settle().await;
    assert_eq!(check(serving).await, replace);

    release.send_replace(ControllerRelease::Current);
    settle().await;
    assert_eq!(check(serving).await, ready);
    assert_eq!(check(idle).await, ready);
}

#[tokio::test(start_paused = true)]
async fn each_change_is_logged_once() {
    let (log, _logging) = Log::start();
    let mut alone = moved(0, 3);
    alone.sightings.pop();
    let mut unheard = moved(1, 3);
    unheard.sightings.remove(0);
    // Its old owner has released shard 1, and no node can take it.
    let mut released = unheard.clone();
    released.leases[1] = lease(1, None, false);
    let mut failed = released.clone();
    failed.failures = vec![failure(1, 8, 0, "no room")];
    let mut failed_twice = failed.clone();
    failed_twice.failures.push(failure(1, 9, 1, "too slow"));
    let mut last_is_free = moved(3, 3);
    last_is_free.leases[2] = lease(2, None, true);
    let looks = [
        (13, alone),
        (3, moved(0, 3)),
        // Every two seconds from here on, so for a little more than a minute.
        (33, moved(1, 3)),
        (3, unheard),
        (33, released),
        (3, failed.clone()),
        (3, failed_twice),
        // The first error again is no news.
        (3, failed),
        (2, last_is_free.clone()),
        (3, moved(3, 3)),
        // A node restarts: its shard is silent, and not for long.
        (3, last_is_free),
        (3, moved(3, 3)),
        (1, finished()),
    ];
    let count = looks.iter().map(|(times, _)| times).sum::<usize>();
    let store = Script::new(looks.into_iter().flat_map(|(times, rows)| {
        std::iter::repeat_with(move || Read::Rows(rows.clone())).take(times)
    }));
    let (_release, controllers) = watch::channel(ControllerRelease::Current);
    let parts = UpgradeParts {
        shards: 3,
        ..bystander(store.clone(), controllers)
    };
    let mut upgrade = NodeUpgrade::watch(&RuntimeShutdownHandle::new(), parts);
    // The watch stays open for claim changes after the last full read.
    // Even at the slower cadence each scripted reply gets a turn.
    let until_finished = upgrade.progress.wait_for(|seen| {
        seen.as_ref()
            .is_some_and(|progress| progress.stage == MoveStage::Finished)
    });
    drop(
        tokio::time::timeout(READ_EVERY * u32::try_from(count).unwrap(), until_finished)
            .await
            .expect("all scripted reads fit")
            .expect("the node observes the finish"),
    );
    assert_eq!(store.reads(), count);

    let (one, eight, nine) = (node(1), node(8), node(9));
    let stalled = "WARN stalled: 1 of 3 shards on this release";
    assert_eq!(
        log.lines(),
        [
            format!("INFO {NO_WAY_BACK}"),
            format!(
                "{stalled}; shards 1 and 2 stay on node {one}, which a controller of this release \
                 hears"
            ),
            format!(
                "{stalled}; shards 1 and 2 stay on node {one}, which no controller of this \
                 release hears"
            ),
            format!(
                "{stalled}; shard 1 answers nothing: no take of it has failed; shard 2 stays on \
                 node {one}, which no controller of this release hears"
            ),
            "WARN shard 1 answers nothing: no take of it has failed".to_owned(),
            format!("WARN shard 1 answers nothing: node {eight} failed to take it: no room"),
            format!("WARN shard 1 answers nothing: node {nine} failed to take it: too slow"),
            format!("INFO {MARKED}; 1 shard has no live owner"),
            format!("INFO {OLDER_NODES_CAN_GO}"),
            format!("INFO {MARKED}; 1 shard has no live owner"),
            format!("INFO {OLDER_NODES_CAN_GO}"),
            "INFO the upgrade is finished; shared data now has its new form".to_owned(),
        ]
    );
}

fn heartbeat(by: u8, data_version: DataVersion) -> NodeSighting {
    NodeSighting {
        stream_open: true,
        node_id: node(by),
        data_version,
        stream: 0,
        endpoint: String::new(),
        places_free: 1,
        offers: Vec::new(),
        last_take: LastTake::None,
        heartbeat_age: Duration::ZERO,
    }
}

/// A store from 0.9.1 whose four shards are on node 1, and the nodes that a
/// controller hears each second. The store has no claims, so the test makes
/// them up.
struct Fleet {
    store: InMemoryStore,
    heard: Mutex<BTreeMap<u8, NodeSighting>>,
    claim: Mutex<Option<ClaimHolder>>,
    reads: AtomicUsize,
    /// Whether the store answers no more reads.
    away: AtomicBool,
}

impl Fleet {
    async fn start(old: &[u8], new: &[u8]) -> Arc<Self> {
        let store = InMemoryStore::with_shard_count(4)
            .with_lease_duration(StoreDuration::days(1))
            .with_clock(tokio_store_clock());
        store.make_previous_store().await;
        if !old.is_empty() {
            let previous = store.previous_lease_repository();
            for shard in (0..4).map(ShardId) {
                let owner = node(1).to_string();
                let taken = previous.try_acquire_bundle(shard, owner, String::new());
                assert!(matches!(taken.await, Ok(LeaseOutcome::Acquired { .. })));
            }
        }
        let fleet = Self {
            store,
            heard: Mutex::default(),
            claim: Mutex::default(),
            reads: AtomicUsize::new(0),
            away: AtomicBool::new(false),
        };
        fleet.hear(old, DataVersion(0));
        fleet.hear(new, DATA_VERSION);
        Arc::new(fleet)
    }

    fn hear(&self, nodes: &[u8], version: DataVersion) {
        let nodes = nodes.iter().map(|node| (*node, heartbeat(*node, version)));
        self.heard.lock().unwrap().extend(nodes);
    }

    fn has_places(&self, node: u8, places_free: u32) {
        let mut heard = self.heard.lock().unwrap();
        heard.get_mut(&node).expect("a node").places_free = places_free;
    }

    fn lose(&self, node: u8) {
        self.heard.lock().unwrap().remove(&node);
    }

    fn claim(&self, holder: Option<ClaimHolder>) {
        *self.claim.lock().unwrap() = holder;
    }

    async fn is_recorded(&self) -> bool {
        self.store.upgrade_rows().await.unwrap().recorded
    }

    async fn report(&self) {
        let heard = self.heard.lock().unwrap().clone();
        for heard in heard.values() {
            self.store.record_sighting(heard, &[]).await.unwrap();
        }
    }

    async fn pass(&self, seconds: u64) {
        for _ in 0..seconds {
            self.report().await;
            tokio::time::advance(Duration::from_secs(1)).await;
            settle().await;
        }
    }

    /// Start a node of this release. It has looked at the store once when this
    /// returns.
    async fn join(self: &Arc<Self>, id: u8) -> Member {
        self.report().await;
        let tries = Arc::new(Tries {
            fleet: self.clone(),
            count: AtomicUsize::new(0),
            answer: Mutex::new(Answer::Recorded),
        });
        let tasks = RuntimeShutdownHandle::new();
        let (release, controllers) = watch::channel(ControllerRelease::Current);
        let drain = Arc::<RuntimeDrain>::default();
        let stopping = CancellationToken::new();
        let parts = UpgradeParts {
            leases: tries.clone(),
            node_id: node(id),
            drain: drain.clone(),
            stopping: stopping.clone(),
            ..bystander(self.clone(), controllers)
        };
        let upgrade = NodeUpgrade::watch(&tasks, parts);
        let readiness = TokeiradReadiness::new();
        readiness.mark_started(Some(upgrade), tasks.cancellation_token());
        settle().await;
        Member {
            tries,
            tasks,
            release,
            drain,
            stopping,
            readiness,
        }
    }
}

#[async_trait]
impl ControlRepository for Fleet {
    async fn record_upgrade_finished(&self) -> Result<tokeira_storage::FinishWrite> {
        unreachable!("a node only reads")
    }

    async fn upgrade_rows(&self) -> Result<UpgradeRows> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.away.load(Ordering::SeqCst) {
            bail!("the store is away");
        }
        let claim = self.claim.lock().unwrap().clone();
        let rows = self.store.upgrade_rows().await?;
        Ok(UpgradeRows { claim, ..rows })
    }

    async fn record_sighting(&self, _: &NodeSighting, _: &[FailedTake]) -> Result<SightingWrite> {
        unreachable!("a node only reads")
    }

    async fn clear_take_failures(&self, _: ShardId, _: IncarnationId) -> Result<()> {
        unreachable!("a node only reads")
    }

    async fn forget_old_sightings(&self) -> Result<()> {
        unreachable!("a node only reads")
    }

    async fn advance_generation(&self, _: GenerationCounter) -> Result<GenerationAdvanceResult> {
        unreachable!("a node only reads")
    }

    async fn current_generation(&self) -> Result<GenerationCounter> {
        unreachable!("a node only reads")
    }
}

/// A node of a [`Fleet`].
struct Member {
    tries: Arc<Tries>,
    tasks: RuntimeShutdownHandle,
    release: watch::Sender<ControllerRelease>,
    drain: Arc<RuntimeDrain>,
    stopping: CancellationToken,
    readiness: TokeiradReadiness,
}

impl Member {
    fn tries(&self) -> usize {
        self.tries.count.load(Ordering::SeqCst)
    }

    fn hears(&self, controllers: ControllerRelease) {
        self.release.send_replace(controllers);
    }

    fn gets(&self, answer: Answer) {
        *self.tries.answer.lock().unwrap() = answer;
    }
}

/// How a node's try to record the migrations ends.
#[derive(Clone, Copy)]
enum Answer {
    Recorded,
    /// The same, and the store answers nothing after that.
    RecordedAndAway,
    Error(&'static str),
    Hangs,
}

/// One node's tries to record the migrations.
struct Tries {
    fleet: Arc<Fleet>,
    count: AtomicUsize,
    answer: Mutex<Answer>,
}

#[async_trait]
impl LeaseRepository for Tries {
    async fn prepare_to_take(&self) -> Result<()> {
        self.count.fetch_add(1, Ordering::SeqCst);
        // Let the other nodes look too before this one commits.
        tokio::task::yield_now().await;
        let answer = *self.answer.lock().unwrap();
        match answer {
            Answer::Recorded => self.fleet.store.prepare_to_take().await,
            Answer::RecordedAndAway => {
                self.fleet.away.store(true, Ordering::SeqCst);
                self.fleet.store.prepare_to_take().await
            }
            Answer::Error(error) => bail!("{error}"),
            Answer::Hangs => std::future::pending().await,
        }
    }

    fn bundle_lease_duration(&self) -> Option<StoreDuration> {
        unreachable!("this task takes no shard")
    }

    async fn try_acquire_bundle(&self, _: ShardId, _: String, _: String) -> Result<LeaseOutcome> {
        unreachable!("this task takes no shard")
    }

    async fn renew_bundle(
        &self,
        _: ShardId,
        _: String,
        _: ShardEpoch,
        _: String,
        _: Option<tokio::time::Instant>,
    ) -> Result<LeaseOutcome> {
        unreachable!("this task takes no shard")
    }

    async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>> {
        unreachable!("this task takes no shard")
    }

    async fn relinquish_bundle(
        &self,
        _: ShardId,
        _: String,
        _: ShardEpoch,
    ) -> Result<LeaseOutcome> {
        unreachable!("this task takes no shard")
    }
}

const NONE_MOVED: &str = "moving: 0 of 4 shards on this release";

#[tokio::test(start_paused = true)]
async fn a_node_records_only_when_everything_holds() {
    type Change = fn(&Fleet, &Member);
    type Case = (
        &'static str,
        &'static [u8],
        &'static [u8],
        Change,
        Change,
        u64,
    );
    // A claim or too few nodes begin the 30 seconds again. The other
    // conditions are the node's own, and its next look is enough.
    let cases: [Case; 6] = [
        (
            "a process running alone holds a claim",
            &[1],
            &[8],
            |fleet, _| fleet.claim(Some(held("embedded-owner", "embedded-5"))),
            |fleet, _| fleet.claim(None),
            35,
        ),
        (
            "there are fewer new nodes than old ones",
            &[1, 2],
            &[8],
            |_, _| {},
            |fleet, _| fleet.hear(&[9], DATA_VERSION),
            35,
        ),
        (
            "older controllers answer",
            &[1],
            &[8],
            |_, node| node.hears(ControllerRelease::Older),
            |_, node| node.hears(ControllerRelease::Current),
            5,
        ),
        (
            "no controller has answered yet",
            &[1],
            &[8],
            |_, node| node.hears(ControllerRelease::Unknown),
            |_, node| node.hears(ControllerRelease::Current),
            5,
        ),
        (
            "no controller hears the node itself",
            &[1],
            &[9],
            |_, _| {},
            |fleet, _| fleet.hear(&[8], DATA_VERSION),
            5,
        ),
        // So the store shows a node that is to give up its shards.
        (
            "the node has no place free",
            &[1],
            &[8],
            |fleet, _| fleet.has_places(8, 0),
            |fleet, _| fleet.has_places(8, 1),
            5,
        ),
    ];
    for (missing, old, new, spoil, mend, wait) in cases {
        let fleet = Fleet::start(old, new).await;
        let node = fleet.join(8).await;
        spoil(&fleet, &node);
        fleet.pass(60).await;
        assert_eq!(node.tries(), 0, "{missing}");
        assert!(!fleet.is_recorded().await, "{missing}");

        mend(&fleet, &node);
        fleet.pass(wait - 1).await;
        assert_eq!(node.tries(), 0, "{missing}");
        fleet.pass(1).await;
        assert_eq!(node.tries(), 1, "{missing}");
        assert!(fleet.is_recorded().await, "{missing}");

        // And never again.
        fleet.pass(60).await;
        assert_eq!(node.tries(), 1, "{missing}");
    }
}

/// It can be the only new node, and when it has gone, the older ones must still
/// be able to start. The node hears of it before the store shows it.
#[tokio::test(start_paused = true)]
async fn a_node_told_to_drain_leaves_the_recording_to_others() {
    let fleet = Fleet::start(&[1], &[8]).await;
    let drained = fleet.join(8).await;
    fleet.pass(29).await;
    drained.drain.begin();
    fleet.pass(60).await;
    assert_eq!(drained.tries(), 0);
    assert!(!fleet.is_recorded().await);

    fleet.hear(&[9], DATA_VERSION);
    let other = fleet.join(9).await;
    fleet.pass(60).await;
    assert_eq!((drained.tries(), other.tries()), (0, 1));
    assert!(fleet.is_recorded().await);
}

/// A claim, or the loss of a node, can come and go while a node can't look.
#[tokio::test(start_paused = true)]
async fn the_30_seconds_begin_again_after_a_gap_in_the_looks() {
    // Three looks fit in 15 seconds, so two may fail.
    for (failing, records_after) in [(2, 30), (3, 55)] {
        let fleet = Fleet::start(&[1], &[8]).await;
        let node = fleet.join(8).await;
        fleet.pass(5).await;
        fleet.away.store(true, Ordering::SeqCst);
        fleet.pass(5 * failing).await;
        fleet.away.store(false, Ordering::SeqCst);
        fleet.pass(records_after - 5 - 5 * failing - 1).await;
        assert_eq!(node.tries(), 0, "{failing}");
        fleet.pass(1).await;
        assert_eq!(node.tries(), 1, "{failing}");
    }
}

/// Also if the 30 seconds were over before the gap, and a try has failed.
#[tokio::test(start_paused = true)]
async fn a_failed_try_is_not_repeated_right_after_a_gap_in_the_looks() {
    let fleet = Fleet::start(&[1], &[8]).await;
    let node = fleet.join(8).await;
    node.gets(Answer::Error("connection reset"));
    fleet.pass(30).await;
    assert_eq!(node.tries(), 1);
    fleet.away.store(true, Ordering::SeqCst);
    fleet.pass(15).await;
    fleet.away.store(false, Ordering::SeqCst);
    node.gets(Answer::Recorded);
    // The look after 50 seconds works again.
    fleet.pass(5 + 29).await;
    assert_eq!(node.tries(), 1);
    fleet.pass(1).await;
    assert_eq!(node.tries(), 2);
    assert!(fleet.is_recorded().await);
}

/// Until the 30 seconds are over the operator can take the new nodes away.
#[tokio::test(start_paused = true)]
async fn new_nodes_that_leave_in_time_leave_the_way_back_open() {
    let fleet = Fleet::start(&[1, 2, 3], &[7, 8, 9]).await;
    let mut nodes = Vec::new();
    for id in 7..=9 {
        nodes.push(fleet.join(id).await);
    }
    fleet.pass(29).await;
    for (id, node) in (7..).zip(&nodes) {
        node.stopping.cancel();
        node.tasks.begin_shutdown();
        fleet.lose(id);
    }
    fleet.pass(3600).await;
    assert!(nodes.iter().all(|node| node.tries() == 0));
    assert!(!fleet.is_recorded().await);
}

#[tokio::test(start_paused = true)]
async fn a_stopping_node_does_not_record() {
    let fleet = Fleet::start(&[1], &[8]).await;
    let stops_first = fleet.join(8).await;
    fleet.pass(29).await;
    stops_first.stopping.cancel();
    fleet.pass(60).await;
    assert_eq!(stops_first.tries(), 0);

    // It also gives up a try that is under way.
    let stops_meanwhile = fleet.join(8).await;
    stops_meanwhile.gets(Answer::Hangs);
    fleet.pass(31).await;
    assert_eq!(stops_meanwhile.tries(), 1);
    stops_meanwhile.stopping.cancel();
    fleet.pass(60).await;
    assert_eq!(stops_meanwhile.tries(), 1);
    assert_eq!(
        check(&stops_meanwhile.readiness).await,
        (ReadinessStatus::Ready, Some(NONE_MOVED.to_owned()))
    );
    assert!(!fleet.is_recorded().await);
}

#[tokio::test(start_paused = true)]
async fn three_nodes_record_at_once() {
    let (log, _logging) = Log::start();
    let fleet = Fleet::start(&[1, 2, 3], &[7, 8, 9]).await;
    let mut nodes = Vec::new();
    for id in 7..=9 {
        nodes.push(fleet.join(id).await);
    }
    fleet.pass(29).await;
    assert!(!fleet.is_recorded().await);
    fleet.pass(1).await;
    assert!(fleet.is_recorded().await);
    fleet.pass(29).await;
    for node in &nodes {
        assert_eq!(node.tries(), 1);
        assert_eq!(
            check(&node.readiness).await,
            (ReadinessStatus::Ready, Some(NONE_MOVED.to_owned()))
        );
    }
    // The one that recorded says it too: before its commit it could only say
    // that it was about to.
    assert_eq!(log.lines(), vec![format!("INFO {NO_WAY_BACK}"); 3]);
}

#[tokio::test(start_paused = true)]
async fn a_claim_that_comes_back_refuses_the_recording() {
    let (log, _logging) = Log::start();
    let fleet = Fleet::start(&[1], &[8]).await;
    let node = fleet.join(8).await;
    let taken = "embedded-5 holds embedded-owner";
    node.gets(Answer::Error(taken));
    fleet.pass(30).await;
    assert_eq!(node.tries(), 1);
    assert_eq!(
        check(&node.readiness).await,
        (
            ReadinessStatus::Ready,
            Some(format!(
                "{NONE_MOVED}; its migrations can't be recorded: {taken}"
            ))
        )
    );

    fleet.claim(Some(held("embedded-owner", "embedded-5")));
    fleet.pass(60).await;
    assert_eq!(node.tries(), 1);
    assert_eq!(
        check(&node.readiness).await,
        not_ready("waiting for the process that holds embedded-owner to stop: embedded-5")
    );

    fleet.claim(None);
    node.gets(Answer::Recorded);
    fleet.pass(35).await;
    assert_eq!(node.tries(), 2);
    assert!(fleet.is_recorded().await);
    let [refused, held, clear, recorded] = &log.lines()[..] else {
        panic!("{:?}", log.lines());
    };
    assert!(refused.starts_with("WARN failed to record"), "{refused}");
    assert_eq!(
        *held,
        format!(
            "INFO waiting for the process that holds embedded-owner to stop: embedded-5; {KEEP_SHARDS}"
        )
    );
    assert_eq!(
        clear,
        "INFO the ownership claims are clear; this node can take shards again"
    );
    assert_eq!(*recorded, format!("INFO {NO_WAY_BACK}"));
}

#[tokio::test(start_paused = true)]
async fn a_failed_or_hanging_recording_is_tried_again() {
    for (answer, error) in [
        (Answer::Error("the store is away"), "the store is away"),
        (Answer::Hangs, "the store didn't answer within 5s"),
    ] {
        let (log, _logging) = Log::start();
        let fleet = Fleet::start(&[1], &[8]).await;
        let node = fleet.join(8).await;
        node.gets(answer);
        fleet.pass(35).await;
        assert_eq!(node.tries(), 2);
        let (ready, reads) = (ReadinessStatus::Ready, fleet.reads.load(Ordering::SeqCst));
        let words = format!("{NONE_MOVED}; its migrations can't be recorded: {error}");
        assert_eq!(check(&node.readiness).await, (ready, Some(words.clone())));

        // However long it takes: every shard is served.
        fleet.pass(120).await;
        assert_eq!(node.tries(), 26);
        assert_eq!(fleet.reads.load(Ordering::SeqCst), reads + 24);
        assert_eq!(check(&node.readiness).await, (ready, Some(words)));
        assert_eq!(log.lines().len(), 1, "{:?}", log.lines());

        node.gets(Answer::Recorded);
        fleet.pass(10).await;
        assert!(fleet.is_recorded().await);
        assert_eq!(
            check(&node.readiness).await,
            (ready, Some(NONE_MOVED.to_owned()))
        );
    }
}

/// Its own recording is enough for a node, whatever its next looks say.
#[tokio::test(start_paused = true)]
async fn the_node_that_recorded_knows_it_at_once() {
    let (log, _logging) = Log::start();
    let fleet = Fleet::start(&[1], &[8]).await;
    let node = fleet.join(8).await;
    node.gets(Answer::RecordedAndAway);
    fleet.pass(29).await;
    let looks = fleet.reads.load(Ordering::SeqCst);
    fleet.pass(1).await;
    assert_eq!(node.tries(), 1);
    // The look after the recording came at once, and failed.
    assert_eq!(fleet.reads.load(Ordering::SeqCst), looks + 2);
    let [recorded, failed] = &log.lines()[..] else {
        panic!("{:?}", log.lines());
    };
    assert_eq!(*recorded, format!("INFO {NO_WAY_BACK}"));
    assert!(failed.starts_with("WARN failed to read"), "{failed}");
    node.hears(ControllerRelease::Older);
    settle().await;
    let (status, words) = check(&node.readiness).await;
    assert_eq!(status, ReadinessStatus::Ready, "{words:?}");
}

#[tokio::test(start_paused = true)]
async fn the_recorder_is_lost_right_after() {
    let fleet = Fleet::start(&[1, 2], &[8, 9]).await;
    let first = fleet.join(8).await;
    fleet.pass(3).await;
    let other = fleet.join(9).await;
    fleet.pass(27).await;
    assert_eq!((first.tries(), other.tries()), (1, 0));
    first.tasks.begin_shutdown();
    fleet.lose(8);

    fleet.pass(60).await;
    assert_eq!(other.tries(), 0);
    let words = "waiting for nodes: 1 of 2 on this release; older releases can no longer start on \
                 this store";
    assert_eq!(
        check(&other.readiness).await,
        (ReadinessStatus::Ready, Some(words.to_owned()))
    );
}

/// No older node serves the shards, so the first take is soon enough.
#[tokio::test(start_paused = true)]
async fn without_old_nodes_the_first_take_records() {
    let fleet = Fleet::start(&[], &[8]).await;
    let node = fleet.join(8).await;
    fleet.pass(120).await;
    assert_eq!(node.tries(), 0);
    assert!(!fleet.is_recorded().await);
}

/// The status of `/readyz`, and what its `upgrade` check says there.
pub(crate) async fn readyz(readiness: &TokeiradReadiness) -> (StatusCode, serde_json::Value) {
    let (_layer, reload) = reload::Layer::new(EnvFilter::new("info"));
    let response = handle_observability(
        Request::builder()
            .method(Method::GET)
            .uri("/readyz")
            .body(Full::new(Bytes::new()))
            .unwrap(),
        ObservabilityHttpState {
            metrics: None,
            reload,
            readiness: readiness.registry.clone(),
            config_snapshot: None,
        },
    )
    .await
    .unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let checks = body["checks"].as_array().unwrap();
    let upgrade = checks.iter().find(|check| check["name"] == "upgrade");
    (status, upgrade.unwrap()["message"].clone())
}

#[tokio::test(start_paused = true)]
async fn readyz_tells_how_far_a_move_has_got() {
    let store = InMemoryStore::with_shard_count(4)
        .with_lease_duration(StoreDuration::HOUR)
        .with_clock(tokio_store_clock());
    store.make_previous_store().await;
    let report = async |by: u8, data_version| {
        let heard = heartbeat(by, data_version);
        store.record_sighting(&heard, &[]).await.unwrap();
    };
    let previous = store.previous_lease_repository();
    let mut epoch = ShardEpoch(0);
    for shard in (0..4).map(ShardId) {
        let taken = previous.try_acquire_bundle(shard, node(1).to_string(), String::new());
        let LeaseOutcome::Acquired { epoch: taken } = taken.await.unwrap() else {
            panic!("the shard is free");
        };
        epoch = taken;
    }
    report(1, DataVersion(0)).await;
    report(2, DataVersion(0)).await;
    report(8, DATA_VERSION).await;

    let (tasks, _release, mut upgrade) = watched(Arc::new(store.clone()));
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(Some(upgrade.clone()), tasks.cancellation_token());
    let mut next = async || {
        upgrade.progress.changed().await.expect("a look");
        settle().await;
        readyz(&readiness).await
    };
    let answer = |status, words: &str| (status, serde_json::Value::from(words));
    assert_eq!(
        next().await,
        answer(
            StatusCode::SERVICE_UNAVAILABLE,
            "waiting for nodes: 1 of 2 on this release"
        )
    );

    report(9, DATA_VERSION).await;
    assert_eq!(
        next().await,
        answer(StatusCode::OK, "moving: 0 of 4 shards on this release")
    );

    let (shard, new) = (ShardId(3), node(8).to_string());
    previous
        .relinquish_bundle(shard, node(1).to_string(), epoch)
        .await
        .unwrap();
    store.prepare_to_take().await.unwrap();
    let taken = store.try_acquire_bundle(shard, new, String::new()).await;
    assert!(matches!(taken, Ok(LeaseOutcome::Acquired { .. })));
    assert_eq!(
        next().await,
        answer(StatusCode::OK, "moving: 1 of 4 shards on this release")
    );
}

#[test]
fn each_text_of_a_process_alone_is_exactly_the_documented_one() {
    let now = Instant::now();
    let not_yet = [
        (Stage::Working, "component is still starting"),
        (
            Stage::WaitsForHolder {
                claim: TOKEIRAD_OWNER,
                owner: "tokeirad-0195d4c2".into(),
            },
            "waiting for the process that holds tokeirad-owner to stop: tokeirad-0195d4c2",
        ),
        (
            Stage::WaitsForHolder {
                claim: EMBEDDED_OWNER,
                owner: "engine-holder".into(),
            },
            "waiting for the process that holds embedded-owner to stop: engine-holder",
        ),
        (
            Stage::WaitsOut {
                claim: TOKEIRAD_OWNER,
                until: START + StoreDuration::milliseconds(3_661_999),
            },
            "waiting until 1970-01-01T01:01:01Z: the process that held tokeirad-owner ended \
             without releasing it",
        ),
        (
            Stage::WaitsOutOwn {
                claim: TOKEIRAD_OWNER,
                until: START + StoreDuration::minutes(1),
            },
            "waiting until 1970-01-01T00:01:00Z: this process's own last hold on tokeirad-owner \
             ended without a release",
        ),
        (
            Stage::StoreAway {
                error: "connection refused".into(),
            },
            "the store can't be reached; trying again: connection refused",
        ),
        (
            Stage::StoreAway {
                error: "postgres://admin:hunter2@host/store refused".into(),
            },
            "the store can't be reached; trying again: [redacted]",
        ),
    ];
    let ready = |text: &str| (ReadinessStatus::Ready, Some(text.to_owned()));
    for (stage, text) in not_yet {
        assert_eq!(answer_alone(&stage, None, now), not_ready(text));
        // A stand-in listens for it.
        let text = match stage {
            Stage::Working => "taking shards: 0 of 32 answer",
            _ => text,
        };
        assert_eq!(answer_alone(&stage, Some(32), now), ready(text));
    }

    // So many shards answer, and these have failed since so many seconds.
    let says_when = |listening, answering: std::ops::Range<u32>, failed: &[(u32, &str, u64)]| {
        let mut takes = ShardTakes::all_waiting(32);
        for shard in answering {
            takes.set(ShardId(shard), ShardTake::Recovered);
        }
        for &(shard, error, seconds) in failed {
            let since = now - Duration::from_secs(seconds);
            let error = error.to_owned();
            takes.set(ShardId(shard), ShardTake::Failed { error, since });
        }
        answer_alone(&Stage::Taking(takes), listening, now)
    };
    for (listening, status) in [
        (None, ReadinessStatus::NotReady),
        (Some(32), ReadinessStatus::Ready),
    ] {
        for (answering, failed, text) in [
            (0, &[][..], "taking shards: 0 of 32 answer"),
            (
                12,
                &[(12, "refused", 3_600)][..],
                "taking shards: 12 of 32 answer",
            ),
        ] {
            assert_eq!(
                says_when(listening, 0..answering, failed),
                (status, Some(text.to_owned()))
            );
        }
        assert_eq!(
            says_when(listening, 0..32, &[]),
            (ReadinessStatus::Ready, None)
        );
    }
    // From here on the two are the same.
    let says = |answering: std::ops::Range<u32>, failed: &[(u32, &str, u64)]| {
        let answer = says_when(None, answering.clone(), failed);
        assert_eq!(says_when(Some(32), answering, failed), answer);
        answer
    };
    for (seconds, text) in [
        (0, "31 of 32 shards answer"),
        (59, "31 of 32 shards answer"),
        (
            60,
            "31 of 32 shards answer; shard 7 answers nothing: the store is away",
        ),
        (
            61,
            "31 of 32 shards answer; shard 7 answers nothing: the store is away",
        ),
    ] {
        let failed = [(7, "the store is away", seconds)];
        assert_eq!(says(0..32, &failed), ready(text), "{seconds}");
    }
    let several = [
        (3, "refused", 61),
        (7, "the store is away", 61),
        (8, "the store is away", 59),
        (9, "the store is away", 60),
    ];
    assert_eq!(
        says(0..32, &several),
        ready(
            "28 of 32 shards answer; shard 3 answers nothing: refused; shards 7 and 9 answer \
             nothing: the store is away"
        )
    );
    let secret = [(7, "postgres://admin:hunter2@host/store refused", 60)];
    assert_eq!(
        says(0..32, &secret),
        ready("31 of 32 shards answer; shard 7 answers nothing: [redacted]")
    );
}

/// A platform restarts a process that isn't ready, and then no shard answers.
#[tokio::test(start_paused = true)]
async fn a_failing_shard_never_makes_a_ready_process_unready() {
    let (start, readiness) = (AloneStart::default(), TokeiradReadiness::new());
    let telling = readiness.follow_start(&start);
    let answer = |status, words: &str| (status, serde_json::Value::from(words));
    let unready = |words| answer(StatusCode::SERVICE_UNAVAILABLE, words);
    settle().await;
    let starting = unready("component is still starting");
    assert_eq!(readyz(&readiness).await, starting);

    start.recorded(32);
    settle().await;
    let taking = unready("taking shards: 0 of 32 answer");
    assert_eq!(readyz(&readiness).await, taking);

    let mut takes = ShardTakes::all_waiting(32);
    for shard in (0..32).map(ShardId) {
        takes.set(shard, ShardTake::Recovered);
    }
    start.publish(takes.clone());
    readiness.mark_started(None, CancellationToken::new());
    readiness.tell_start(&start);
    let served = (StatusCode::OK, serde_json::Value::Null);
    assert_eq!(readyz(&readiness).await, served);
    settle().await;
    assert_eq!(readyz(&readiness).await, served);

    let failing = ShardTake::Failed {
        error: "the store is away".into(),
        since: Instant::now(),
    };
    let lost = {
        let mut takes = takes.clone();
        takes.set(ShardId(7), failing);
        takes
    };
    start.publish(lost);
    tokio::time::advance(Duration::from_secs(59)).await;
    settle().await;
    let soon = answer(StatusCode::OK, "31 of 32 shards answer");
    assert_eq!(readyz(&readiness).await, soon);
    // Nothing else happens at that moment.
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_secs(60)).await;
        settle().await;
        let words = "31 of 32 shards answer; shard 7 answers nothing: the store is away";
        assert_eq!(readyz(&readiness).await, answer(StatusCode::OK, words));
    }

    start.publish(takes);
    settle().await;
    assert_eq!(readyz(&readiness).await, served);
    drop(start);
    telling.await.expect("it ends with the start");
}

/// From the moment in which its stand-in listens it can be the only process that
/// is left, whatever it still waits for.
#[tokio::test(start_paused = true)]
async fn a_successor_never_turns_unready() {
    let (start, readiness) = (AloneStart::default(), TokeiradReadiness::new());
    let telling = readiness.follow_start(&start);
    let says = async |status, words: &str| {
        settle().await;
        let answer = readyz(&readiness).await;
        assert_eq!(answer, (status, serde_json::Value::from(words)));
    };
    let ready = async |words: &str| says(StatusCode::OK, words).await;
    says(
        StatusCode::SERVICE_UNAVAILABLE,
        "component is still starting",
    )
    .await;

    let any = "127.0.0.1:0".parse().expect("an address");
    start.listen(any, 32).await.expect("a loopback port");
    ready("taking shards: 0 of 32 answer").await;
    start.enter(Part::Claim);
    start.waits_for(TOKEIRAD_OWNER, "tokeirad-old");
    ready("waiting for the process that holds tokeirad-owner to stop: tokeirad-old").await;
    // The store fails under the first build. That it is asked again doesn't say
    // that it answers.
    start.enter(Part::Build);
    start.store_away("connection refused".into());
    let away = "the store can't be reached; trying again: connection refused";
    ready(away).await;
    start.enter(Part::Claim);
    ready(away).await;
    // An embedded engine is quicker, and the next build is given up for it.
    start.enter(Part::Build);
    ready("taking shards: 0 of 32 answer").await;
    start.enter(Part::Claim);
    start.waits_for(EMBEDDED_OWNER, "an-engine");
    ready("waiting for the process that holds embedded-owner to stop: an-engine").await;
    start.enter(Part::Quiescence);
    start.waits_out(EMBEDDED_OWNER, START + StoreDuration::minutes(5));
    let waits_out = "waiting until 1970-01-01T00:05:00Z: the process that held embedded-owner \
                     ended without releasing it";
    ready(waits_out).await;
    start.enter(Part::Build);
    start.enter(Part::Record);
    ready("taking shards: 0 of 32 answer").await;
    start.recorded(32);
    ready("taking shards: 0 of 32 answer").await;

    let mut takes = ShardTakes::all_waiting(32);
    let failing = ShardTake::Failed {
        error: "the store is away".into(),
        since: Instant::now(),
    };
    takes.set(ShardId(0), failing);
    for shard in (1..13).map(ShardId) {
        takes.set(shard, ShardTake::Recovered);
    }
    start.publish(takes.clone());
    ready("taking shards: 12 of 32 answer").await;
    for shard in (13..32).map(ShardId) {
        takes.set(shard, ShardTake::Recovered);
    }
    start.publish(takes);
    ready("31 of 32 shards answer").await;
    // This follows once the first round of takes is over.
    readiness.mark_started(None, CancellationToken::new());
    readiness.tell_start(&start);
    ready("31 of 32 shards answer").await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    ready("31 of 32 shards answer; shard 0 answers nothing: the store is away").await;

    drop(start);
    telling.await.expect("it ends with the start");
}

/// The end can come just when the stand-in listens. A load balancer must not go
/// on sending new clients then.
#[tokio::test(start_paused = true)]
async fn a_successor_that_is_told_to_stop_is_not_ready() {
    let (start, readiness) = (AloneStart::default(), TokeiradReadiness::new());
    let _telling = readiness.follow_start(&start);
    settle().await;
    let any = "127.0.0.1:0".parse().expect("an address");
    start.listen(any, 32).await.expect("a loopback port");
    start.stop().cancel();
    readiness.mark_stopping();
    settle().await;
    let (status, _) = readyz(&readiness).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

/// Start a listener-backed node on `store` whose upgrade is read from
/// `control`, and which has found the migrations `recorded` or not. It goes on
/// serving for as long as the caller keeps the stack.
async fn start_stack(
    config: TokeiraConfig,
    store: InMemoryStore,
    control: Arc<dyn ControlRepository>,
    recorded: bool,
) -> ServerStack {
    let visibility = InMemoryVisibilityStore::default();
    let client_sink = Arc::new(VisibilitySink::new(visibility.clone()));
    let peer =
        config.infrastructure.peer.is_some().then(|| {
            peer::bootstrap(config.infrastructure.peer.as_ref()).expect("a peer credential")
        });
    let stack = Box::pin(build_service_stack_with_storage(
        StackTransport::Network("127.0.0.1:0".parse().expect("an address")),
        Arc::new(config),
        Arc::new(store.clone()),
        control,
        recorded,
        Arc::new(store.clone()),
        None,
        Arc::new(store.clone()),
        Arc::new(store.clone()),
        Arc::new(store.clone()),
        store.shared_forms().clone(),
        Arc::new(store.clone()),
        Arc::new(store.clone()),
        Arc::new(store.clone()),
        store,
        visibility.clone(),
        move || VisibilitySink::new(visibility.clone()),
        client_sink,
        None,
        None,
        Arc::new(InMemoryChasmNodeStore::new()),
        false,
        Arc::new(NoConnectionHeadroom),
        None,
        ChasmExtensions::default(),
        peer,
        system_clock(),
        RuntimeConstruction::default(),
        CancellationToken::new(),
        AloneStart::default(),
    ))
    .await
    .expect("the node starts");
    let ConstructedStack::Network(stack) = stack else {
        panic!("a node with a listener");
    };
    stack
}

/// The parts of [`start_stack`] that outlive its server.
async fn start(
    config: TokeiraConfig,
    store: InMemoryStore,
    control: Arc<Script>,
    recorded: bool,
) -> (MembershipStop, Option<NodeUpgrade>) {
    let (.., membership_stop, upgrade) = start_stack(config, store, control, recorded).await;
    (membership_stop, upgrade)
}

#[tokio::test]
async fn a_process_without_a_controller_is_ready_at_once() {
    let mut config = sized_config();
    config.policy.nexus_completion.http_addr = "127.0.0.1:0".to_owned();
    config.policy.nexus_completion.system_callback_url = "http://127.0.0.1:0".to_owned();
    let store = Script::new([]);
    let (_, upgrade) = start(config, InMemoryStore::default(), store.clone(), true).await;
    assert!(upgrade.is_none());
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(upgrade, CancellationToken::new());
    assert_eq!(check(&readiness).await, (ReadinessStatus::Ready, None));
    settle().await;
    assert_eq!(store.reads(), 0);
}

#[tokio::test]
async fn a_node_with_a_controller_is_wired_to_its_upgrade() {
    let directory = tempfile::tempdir().expect("a directory");
    let directory = directory.path().canonicalize().expect("its real path");
    let mut controller = Controller::start().await;
    let config = node_config(&controller, &directory);
    let store = Script::new([Read::Rows(finished())]);
    let leases = InMemoryStore::with_shard_count(SHARDS);
    let (_, upgrade) = start(config, leases, store.clone(), true).await;
    let mut upgrade = upgrade.expect("a controller");
    assert!(upgrade.recorded, "known from the start");
    let looked = upgrade.progress.wait_for(Option::is_some);
    drop(looked.await.expect("the node reads"));
    let current = upgrade
        .controllers
        .wait_for(|release| *release == ControllerRelease::Current);
    drop(current.await.expect("the node asks its controller"));

    assert!(!(upgrade.serves_a_shard)());
    let mut membership = controller.membership().await;
    membership.offer(0..SHARDS);
    membership.all_serve().await;
    assert!((upgrade.serves_a_shard)());
    assert_eq!(store.reads(), 1);
}

/// On its own store and under its own id, but not once it gives up its shards,
/// be it because the process stops or because the controller says so.
#[tokio::test]
async fn a_node_with_a_controller_records_until_it_gives_up_its_shards() {
    #[derive(Debug, PartialEq)]
    enum End {
        None,
        Stop,
        Drain,
    }
    for end in [End::None, End::Stop, End::Drain] {
        // If they shared one, the node before would connect to it again.
        let mut controller = Controller::start().await;
        let directory = tempfile::tempdir().expect("a directory");
        let directory = directory.path().canonicalize().expect("its real path");
        let config = node_config(&controller, &directory);
        let store = InMemoryStore::with_shard_count(SHARDS);
        let mut settling = moved(0, SHARDS);
        settling
            .sightings
            .extend([sighting(2, false), sighting(9, true)]);
        let looks = Script::new([Read::Rows(settling)]);
        let started = start(config, store.clone(), looks.clone(), false).await;
        let (membership_stop, upgrade) = started;
        let mut upgrade = upgrade.expect("a controller");
        assert!(!upgrade.recorded);
        let looked = upgrade.progress.wait_for(Option::is_some);
        drop(looked.await.expect("the node reads"));
        let current = upgrade
            .controllers
            .wait_for(|release| *release == ControllerRelease::Current);
        drop(current.await.expect("the node asks its controller"));
        let mut membership = controller.membership().await;
        membership.offer(0..SHARDS);
        membership.all_serve().await;
        // Only a lease tells the id that the node has given itself.
        let lease = store.list_bundle_leases().await.unwrap().remove(0);
        let itself = lease.owner_node_id.expect("an owner").parse().unwrap();

        store.make_previous_store().await;
        // One of the two older nodes has left, which ends the 30 seconds.
        let mut left = moved(0, SHARDS);
        left.sightings.push(SightingRow {
            node_id: itself,
            ..sighting(9, true)
        });
        let next = [Read::Rows(left), Read::Rows(finished())];
        looks.answers.lock().unwrap().extend(next);
        match end {
            End::None => {}
            End::Stop => membership_stop.begin(),
            End::Drain => membership.drain().await,
        }
        tokio::time::pause();
        tokio::time::advance(READ_EVERY).await;
        settle().await;
        tokio::time::resume();
        assert!(looks.reads() > 1, "{end:?}");
        let recorded = store.upgrade_rows().await.unwrap().recorded;
        assert_eq!(recorded, end == End::None, "{end:?}");
    }
}

#[tokio::test]
async fn readiness_and_log_name_the_recovering_node_after_a_minute() {
    let mut pending = view(4, 4);
    pending.recovering.insert(ShardId(2), node(8));
    let before = looked([(0, pending.clone()), (59, pending.clone())]);
    assert_eq!(text(&before), "moving: 4 of 4 shards on this release");
    let progress = for_a_minute(pending);
    let upgrade = told(ControllerRelease::Current, true, Some(&progress));
    let readiness = TokeiradReadiness::new();
    readiness.mark_started(Some(upgrade), CancellationToken::new());
    let message = format!("shard 2 answers nothing: node {} is recovering it", node(8));
    assert_eq!(
        readyz(&readiness).await,
        (
            StatusCode::OK,
            format!("moving: 4 of 4 shards on this release; {message}").into()
        )
    );
    let (log, _logging) = Log::start();
    let mut told = Told::default();
    told.log(&progress);
    told.log(&progress);
    assert_eq!(log.lines()[1..], [format!("WARN {message}")]);
}

#[test]
fn a_mark_survives_expiry_without_promising_service() {
    let mut rows = moved(3, 3);
    let (log, _guard) = Log::start();
    let mut told = Told::default();
    for (index, words) in ["1 shard has no live owner", "2 shards have no live owner"]
        .into_iter()
        .enumerate()
    {
        rows.leases[index].lease_until = rows.now;
        let progress = Progress::from_rows(None, &rows, 3);
        assert_eq!(progress.view.moved, 3);
        assert_eq!(
            text(&progress),
            format!("no shard can go back to an older node; {words}")
        );
        told.log(&progress);
        told.log(&progress);
        assert_eq!(
            log.lines()
                .iter()
                .filter(|line| line.contains(words))
                .count(),
            1
        );
    }
}
