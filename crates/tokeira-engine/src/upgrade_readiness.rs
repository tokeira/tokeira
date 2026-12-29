//! What a node says about the upgrade of its cluster, on `/readyz` and in its
//! log.
//!
//! An operator starts nodes of a new release beside the old ones and runs no
//! command. The new nodes therefore say what they wait for, how many shards
//! have moved, which shard is in trouble and why, and when the old nodes can
//! go. A load balancer goes by the same answer, so a node is "not ready" while
//! nobody will give it a shard, and "ready" before the first one moves.
//!
//! Before the first shard moves, a node records this release's migrations, and
//! from then on older releases can't start on the store. Many platforms take a
//! release back whose nodes turn "not ready". Until the recording that is
//! right: the older nodes carry on. After it the platform would remove the only
//! nodes that can still start. So a node that knows of the recording is never
//! "not ready" again for the upgrade's sake, whoever is lost and whichever
//! controllers answer. It knows from the store, or because it serves a shard:
//! no node of this release takes one before the recording.
//!
//! [`NodeUpgrade::watch`] reads progress, then just the ownership claims, and
//! [`answer`] puts what was read into words. Neither decides anything about
//! placement: the stage is the one that the controllers go by.
//!
//! The read that shows the end also lets the node's writers use the forms of
//! this release, so the calls that waited for it work without a restart. Only
//! the recorded finish does that. Even when every shard has moved, an older node
//! may be left that reads shared data.
//!
//! # The recording
//!
//! The same task records the migrations, because its looks tell it when. It
//! mustn't be earlier than needed: until then the operator can take the new
//! nodes away, and the older release goes on. It mustn't be later than the
//! first handover either, or a shard would be silent while it waits. So the
//! nodes record in the stage between the two, [`MoveStage::Recording`], in
//! which the older nodes still serve every shard and controllers move none.
//!
//! Every new node tries, and nobody is elected. That is safe:
//!
//! | What happens | What follows |
//! |---|---|
//! | Several nodes record at once | One transaction commits. The others conflict with it, look again, find the work done and write nothing |
//! | A process running alone takes its claim back after the look | The transaction reads the claims itself, writes nothing and fails with the holder's name. The next look shows the claim, and the nodes wait |
//! | Such a process checked its schema before the recording and asks for its claim after it | The recording has marked both claims, so it gets none |
//! | A controller has told the node to drain | It doesn't try. Another new node records, or nobody while there is no other |
//! | The node is lost before the commit | Nothing is written, and another node records |
//! | The node is lost after the commit | Every other node and controller sees the recording with its next look, and nobody waits 30 seconds again |
//! | The answer to the commit is lost | The next look shows the recording |
//!
//! If no older node is left, nobody serves the shards, and a stage of its own
//! would only make them wait longer. Then the first take of a shard records.
//!
//! # A process that runs alone
//!
//! It has no older process beside it that serves the shards meanwhile, and moves
//! none. The same check says what its start waits for, and then which of its
//! shards answer ([`answer_alone`], [`crate::alone`]). It is "not ready" until
//! each shard has been tried once, so a client that is sent to it finds its
//! shard, unless that one shard is in trouble. From then on it is ready for as
//! long as it runs: a platform that restarted it for one shard would silence all
//! the others.
//!
//! A successor is ready earlier, from the moment in which its stand-in listens,
//! with the same words for what it waits for. The platform may stop the old
//! process only then. Nor does any wait make the successor "not ready" again: it
//! can be the only process left, and a platform would stop it as well. The price
//! is that a load balancer sends it a share of the calls while it still refuses
//! them.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, anyhow};
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};
use tokeira_observability::{ReadinessHandle, ReadinessStatus, redaction::redact_message};
use tokeira_runtime::{ControllerRelease, RuntimeDrain, RuntimeShutdownHandle, UnmovedShards};
use tokeira_storage::{
    ClaimHolder, ControlRepository, FinishWait, LeaseRepository, SharedForms, SharedFormsHandle,
    TakeFailure, UpgradeRows, finish_wait, record_upgrade_view,
    upgrade_view::{MoveStage, StageSeen, UpgradeView, stage},
};
use tokeira_types::{IncarnationId, ShardId};
use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::alone::{Listening, Stage};

/// How often a node reads how far the upgrade has got until the migrations are
/// recorded. Every node of the release does, so it isn't more often than an
/// operator looks or a load balancer asks.
///
/// Another node may record them, so this one can learn of it five seconds late,
/// and a shard may have moved by then. No work waits for that look. Before the
/// recording no node of this release had a shard to send work from. What this
/// node has sent since can have failed twice at most, and after that it is tried
/// again within four seconds in any case.
const READ_EVERY: Duration = Duration::from_secs(5);

/// How long one of these reads may take. A store that doesn't answer it may
/// answer the next one.
const READ_WITHIN: Duration = Duration::from_secs(5);

/// How often from then on, counted from the start of one read to the start of
/// the next. The calls that wait for the end of the upgrade are to work within
/// five seconds of it, and the work that waits for a shard is to be tried within
/// five seconds of its move. If either comes just after a read has begun, the
/// next read shows it. That one begins two seconds later and takes no longer than
/// [`MOVING_READ_WITHIN`]. The driver may need the fifth second.
///
/// It begins with the recording and not with the first move, because a move is
/// only seen afterwards. It is 30 small reads a minute for each node, while
/// shards move and until the last older node counts as gone. That is two minutes
/// after it has left, or twenty if no controller could confirm that.
const MOVING_READ_EVERY: Duration = Duration::from_secs(2);

/// How long one of these reads may take. If it could take longer than
/// [`MOVING_READ_EVERY`], it would put off the next one.
///
/// It is for a store that keeps to it. One that needs longer for every read must
/// still get one through, or the node would go on refusing calls for good. So
/// after a read that has failed or taken longer, the next one may take
/// [`READ_WITHIN`], until the store is as fast again.
const MOVING_READ_WITHIN: Duration = Duration::from_secs(2);

/// How far apart two looks may be for the time in which the new nodes settle to
/// run on between them. That is three times [`READ_EVERY`], so a read may fail
/// or be late. In a longer gap a claim, or the loss of a node, can have come and
/// gone unseen. The new nodes then settle again, because the recording can't be
/// undone and a later one costs nothing: the older nodes serve every shard.
const LONGEST_GAP: time::Duration = time::Duration::seconds(15);

/// How long one try to record the migrations may take. The older nodes serve
/// every shard meanwhile, and the node tries again after its next look. A try
/// that is given up may still commit. Then that look shows it, or the next try
/// finds it done.
const RECORD_WITHIN: Duration = Duration::from_secs(5);

/// How often the check is set again from memory while nothing would announce
/// that the node has begun to serve a shard or has lost its last one.
const LOOK_AGAIN: Duration = Duration::from_secs(1);

/// How long the move may stand still, or a shard answer nothing, before the
/// node says so. A shard that changes its owner is silent for seconds, and one
/// whose node has crashed for 30 seconds, until its lease lapses. What lasts
/// longer needs the operator.
const TOO_LONG: time::Duration = time::Duration::MINUTE;

/// What every check says until its component has something to say.
pub(crate) const STILL_STARTING: &str = "component is still starting";

const MARKED: &str = "no shard can go back to an older node";
const OLDER_NODES_CAN_GO: &str =
    "no shard can go back to an older node; the older nodes can be removed";

const NO_WAY_BACK: &str = "older releases can no longer start on this store";

/// How far the upgrade had got when the store was last read, and since when.
///
/// The engine hands it on in a watch. There it is `None` until a read has
/// worked. Only the claim changes after [`MoveStage::Finished`]. Nothing
/// that writes goes by it: the node's [`SharedFormsHandle`] says what a write may
/// store, and what has to begin at the end of the upgrade waits for that.
///
/// All times are the store's, and a minute is counted from read to read. A node
/// that can't read the store thus goes on saying what it saw, and doesn't call
/// a move stalled that it can't see.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Progress {
    pub(crate) view: UpgradeView,
    pub(crate) stage: MoveStage,
    /// This release's migrations are recorded, so no older release can start on
    /// the store. No shard moves before that.
    recorded: bool,
    /// Why this node's last try to record them failed.
    recording_error: Option<String>,
    at: OffsetDateTime,
    unconfirmed_contact: Option<OffsetDateTime>,
    /// When the number of moved shards last grew, or shards could begin to
    /// move.
    still_since: OffsetDateTime,
    /// The shards that nobody serves, moved or not, and when each was first
    /// seen so.
    silent_since: BTreeMap<ShardId, OffsetDateTime>,
}

impl Progress {
    /// What `view`, read at the store's time `at`, adds to what the node knew.
    fn after(before: Option<&Self>, view: UpgradeView, at: OffsetDateTime) -> Self {
        let seen = before
            .filter(|before| at - before.at <= LONGEST_GAP)
            .map_or_else(StageSeen::default, |before| StageSeen {
                stage: before.stage,
                old_nodes: before.view.old_nodes,
            });
        let stage = stage(&view, &seen, at);
        // A shard that has moved proves the recording too.
        let recorded = view.recorded || view.moved > 0;
        // Nodes can wait for hours before the first shard may move. That is no
        // stalled move, and the minute begins when they needn't any more.
        let still_since = before
            .filter(|before| {
                recorded
                    && view.claim.is_none()
                    && stage != MoveStage::Waiting
                    && before.can_move()
                    && view.moved <= before.view.moved
            })
            .map_or(at, |before| before.still_since);
        let failing = view.failing.iter().map(|failing| failing.shard);
        let silent_since = view
            .free
            .iter()
            .copied()
            .chain(failing)
            .chain(view.recovering.keys().copied())
            .map(|shard| {
                let since = before.and_then(|before| before.silent_since.get(&shard));
                (shard, since.copied().unwrap_or(at))
            })
            .collect();
        Self {
            view,
            stage,
            recorded,
            recording_error: before.and_then(|before| before.recording_error.clone()),
            at,
            unconfirmed_contact: None,
            still_since,
            silent_since,
        }
    }

    fn from_rows(before: Option<&Self>, rows: &UpgradeRows, shards: u32) -> Self {
        let mut seen = Self::after(before, UpgradeView::new(rows, shards), rows.now);
        // While an older node is live, nobody can confirm that it has left, and
        // removing it is the operator's next step.
        //
        // A newer closed row can coexist with the open one that actually
        // blocks completion. Use the controller's choice from this snapshot.
        if seen.view.old_nodes == 0
            && let Some(FinishWait::OldNode { heard }) = finish_wait(&seen.view, rows.now)
            && rows.sightings.iter().any(|row| {
                row.data_version < tokeira_types::data_version::own_data_version()
                    && row.stream_open
                    && row.heard_at == heard
            })
        {
            seen.unconfirmed_contact = Some(heard);
        }
        seen
    }

    fn can_move(&self) -> bool {
        self.recorded && self.view.claim.is_none() && self.stage != MoveStage::Waiting
    }

    fn is_stalled(&self) -> bool {
        self.can_move()
            && self.view.moved < self.view.shards
            && self.at - self.still_since >= TOO_LONG
    }

    fn silent_too_long(&self) -> BTreeSet<ShardId> {
        self.silent_since
            .iter()
            .filter(|(_, since)| self.at - **since >= TOO_LONG)
            .map(|(shard, _)| *shard)
            .collect()
    }

    fn all_moved_and_served(&self) -> bool {
        self.stage == MoveStage::AllMoved && self.silent_since.is_empty()
    }

    /// The shards that haven't moved and that nobody holds. The view counts
    /// them and doesn't mark them, so with one of them this is every free shard:
    /// what is said of them is true of each.
    fn left_without_owner(&self) -> &[ShardId] {
        let left = self.view.shards.saturating_sub(self.view.moved);
        if left as usize > self.view.waiting.len() {
            &self.view.free
        } else {
            &[]
        }
    }

    fn last_failure(&self, shard: ShardId) -> Option<&TakeFailure> {
        let failing = self.view.failing.iter().find(|f| f.shard == shard)?;
        failing
            .failures
            .iter()
            .max_by_key(|failure| (failure.failed_at, failure.node_id.0))
    }

    fn count(&self) -> String {
        let UpgradeView { moved, shards, .. } = self.view;
        format!("{moved} of {shards} shards on this release")
    }

    /// Why each of these shards, given in order, answers nothing.
    fn silence(&self, shards: impl IntoIterator<Item = ShardId>) -> Vec<String> {
        let causes = shards.into_iter().map(|shard| {
            let failure = self.last_failure(shard);
            let cause = self
                .view
                .recovering
                .get(&shard)
                .map(|&node| (node, None))
                .or_else(|| failure.map(|f| (f.node_id, Some(f.error.as_str()))));
            (cause, shard)
        });
        in_groups(causes)
            .into_iter()
            .map(|(cause, shards)| {
                let (verb, them) = match shards.len() {
                    1 => ("answers", "it"),
                    _ => ("answer", "them"),
                };
                let shards = named(&shards);
                match cause {
                    Some((node, None)) => {
                        format!("{shards} {verb} nothing: node {node} is recovering {them}")
                    }
                    // The error comes from another node and can hold anything.
                    // Redact it separately to keep the shard number visible.
                    Some((node, Some(error))) => format!(
                        "{shards} {verb} nothing: node {node} failed to take {them}: {}",
                        redact_message(error)
                    ),
                    None => format!("{shards} {verb} nothing: no take of {them} has failed"),
                }
            })
            .collect()
    }

    /// Where the shards are that older nodes still serve.
    fn stays(&self) -> Vec<String> {
        let mut waiting = self.view.waiting.iter().collect::<Vec<_>>();
        waiting.sort_by_key(|waiting| waiting.shard);
        let owners = waiting
            .into_iter()
            .map(|waiting| ((waiting.owner.as_str(), waiting.heard), waiting.shard));
        in_groups(owners)
            .into_iter()
            .map(|((owner, heard), shards)| {
                let stay = if shards.len() == 1 { "stays" } else { "stay" };
                let shards = named(&shards);
                let hears = if heard {
                    "a controller of this release hears"
                } else {
                    "no controller of this release hears"
                };
                format!("{shards} {stay} on node {owner}, which {hears}")
            })
            .collect()
    }

    /// A move that stands still, with every shard that is left.
    fn stall(&self) -> String {
        let mut parts = vec![format!("stalled: {}", self.count())];
        parts.extend(self.silence(self.left_without_owner().iter().copied()));
        parts.extend(self.stays());
        parts.join("; ")
    }

    /// The answer from the moment when shards may move until the upgrade is
    /// finished. `recorded` can be newer than this view.
    fn moving(&self, recorded: bool) -> String {
        if self.all_moved_and_served() {
            if let Some(heard) = self.unconfirmed_contact {
                let age = (self.at - heard).whole_seconds().max(0);
                return format!(
                    "{OLDER_NODES_CAN_GO}. The upgrade waits for an older node whose controller has not confirmed its departure, last heard {age} s ago"
                );
            }
            return OLDER_NODES_CAN_GO.to_owned();
        }
        let mut silent = self.silent_too_long();
        if silent.is_empty() && self.is_stalled() {
            return self.stall();
        }
        // A mark survives a crash. Even an unexpired lease cannot prove
        // the holder is still answering, but expiry is visible at once.
        let mut parts = if self.stage == MoveStage::AllMoved && !self.view.free.is_empty() {
            let owners = match self.view.free.len() {
                1 => "1 shard has no live owner".to_owned(),
                n => format!("{n} shards have no live owner"),
            };
            vec![MARKED.to_owned(), owners]
        } else {
            vec![format!("moving: {}", self.count())]
        };
        if self.is_stalled() {
            silent.extend(self.left_without_owner());
            parts.extend(self.silence(silent));
            parts.extend(self.stays());
        } else if !silent.is_empty() {
            parts.extend(self.silence(silent));
        } else if !recorded && let Some(error) = &self.recording_error {
            // The store's words, which can hold anything, as in `silence`.
            parts.push(format!(
                "its migrations can't be recorded: {}",
                redact_message(error)
            ));
        }
        parts.join("; ")
    }
}

/// The shards of each cause or owner, by the lowest shard of each. `items` come
/// in the order of their shards.
fn in_groups<K: PartialEq>(
    items: impl IntoIterator<Item = (K, ShardId)>,
) -> Vec<(K, Vec<ShardId>)> {
    let mut groups: Vec<(K, Vec<ShardId>)> = Vec::new();
    for (key, shard) in items {
        match groups.iter_mut().find(|(known, _)| *known == key) {
            Some((_, shards)) => shards.push(shard),
            None => groups.push((key, vec![shard])),
        }
    }
    groups
}

/// `shard 7`, or `shards 3, 7 and 9 to 21`. No shard is left out: the operator
/// is promised the whole list, and in runs it stays short.
pub(crate) fn named(shards: &[ShardId]) -> String {
    let mut runs: Vec<(u32, u32)> = Vec::new();
    for ShardId(shard) in shards {
        match runs.last_mut() {
            Some((_, last)) if *last + 1 == *shard => *last = *shard,
            _ => runs.push((*shard, *shard)),
        }
    }
    let mut names = Vec::new();
    for (first, last) in runs {
        if last - first > 1 {
            names.push(format!("{first} to {last}"));
        } else {
            names.extend((first..=last).map(|shard| shard.to_string()));
        }
    }
    let last = names.pop().expect("a group has a shard");
    match (names.is_empty(), shards.len()) {
        (true, 1) => format!("shard {last}"),
        (true, _) => format!("shards {last}"),
        (false, _) => format!("shards {} and {last}", names.join(", ")),
    }
}

fn claim_wait(claim: &ClaimHolder) -> String {
    if claim.wait_until > claim.expires_at {
        format!(
            "waiting until {}: {} ended without releasing {}",
            to_the_second(claim.wait_until),
            claim.owner_id,
            claim.claim_name
        )
    } else {
        format!(
            "waiting for the process that holds {} to stop: {}",
            claim.claim_name, claim.owner_id
        )
    }
}

const KEEP_SHARDS: &str = "this node keeps its shards and takes no new ones";

/// A node's readiness and the reason, from all that it knows of the upgrade.
/// The first case that fits decides, so their order matters. Each case that is
/// "not ready" has a second form for a node that knows of the recording.
fn answer(
    controllers: ControllerRelease,
    serves_a_shard: bool,
    recorded: bool,
    progress: Option<&Progress>,
) -> (ReadinessStatus, Option<String>) {
    let ready = |reason: String| (ReadinessStatus::Ready, Some(reason));
    let not_ready = |reason: String| (ReadinessStatus::NotReady, Some(reason));
    if let Some(claim) = progress.and_then(|seen| seen.view.claim.as_ref()) {
        let reason = claim_wait(claim);
        return if recorded {
            ready(format!("{reason}; {KEEP_SHARDS}; {NO_WAY_BACK}"))
        } else {
            not_ready(reason)
        };
    }
    // Also after the upgrade: such controllers give this node no shard. If they
    // are put back after the move, every node hears them at once.
    if controllers == ControllerRelease::Older && !serves_a_shard {
        return if recorded {
            ready(
                "controllers of an older release answer and give this node no shard; replace them \
                 with controllers of this release"
                    .to_owned(),
            )
        } else {
            not_ready("waiting for controllers of this release".to_owned())
        };
    }
    let Some(progress) = progress else {
        return if recorded {
            ready("the upgrade can't be read from the store yet".to_owned())
        } else {
            not_ready("waiting for the first look at the upgrade".to_owned())
        };
    };
    let view = &progress.view;
    match progress.stage {
        MoveStage::Finished => (ReadinessStatus::Ready, None),
        MoveStage::Waiting => {
            let reason = format!(
                "waiting for nodes: {} of {} on this release",
                view.new_nodes,
                view.old_nodes.max(1)
            );
            if recorded {
                ready(format!("{reason}; {NO_WAY_BACK}"))
            } else {
                not_ready(reason)
            }
        }
        MoveStage::Settling { .. }
        | MoveStage::Recording
        | MoveStage::Moving
        | MoveStage::AllMoved => ready(progress.moving(recorded)),
    }
}

/// The readiness of a process that runs alone, and the reason, at `now`.
///
/// `listening` is the number of the store's shards once a stand-in listens for
/// the process.
pub(crate) fn answer_alone(
    stage: &Stage,
    listening: Option<u32>,
    now: Instant,
) -> (ReadinessStatus, Option<String>) {
    let status = match listening {
        Some(_) => ReadinessStatus::Ready,
        None => ReadinessStatus::NotReady,
    };
    let starting = |reason: String| (status, Some(reason));
    let takes = match stage {
        // A successor works here from its claim to its recording, and for the
        // moment before its first look at the claim.
        Stage::Working => {
            return starting(match listening {
                Some(shards) => format!("taking shards: 0 of {shards} answer"),
                None => STILL_STARTING.to_owned(),
            });
        }
        Stage::WaitsForHolder { claim, owner } => {
            return starting(format!(
                "waiting for the process that holds {claim} to stop: {owner}"
            ));
        }
        Stage::WaitsOut { claim, until } => {
            return starting(format!(
                "waiting until {}: the process that held {claim} ended without releasing it",
                to_the_second(*until)
            ));
        }
        // No process is named: whoever stopped that one would stop this one.
        Stage::WaitsOutOwn { claim, until } => {
            return starting(format!(
                "waiting until {}: this process's own last hold on {claim} ended without a release",
                to_the_second(*until)
            ));
        }
        // The store's words, which can hold anything.
        Stage::StoreAway { error } => {
            return starting(format!(
                "the store can't be reached; trying again: {}",
                redact_message(error)
            ));
        }
        Stage::Taking(takes) => takes,
    };
    let count = format!("{} of {}", takes.answering(), takes.len());
    if !takes.each_tried() {
        return starting(format!("taking shards: {count} answer"));
    }
    if takes.answering() == takes.len() {
        return (ReadinessStatus::Ready, None);
    }
    let mut parts = vec![format!("{count} shards answer")];
    let silent = takes
        .failed()
        .filter(|(_, _, since)| now.saturating_duration_since(*since) >= TOO_LONG)
        .map(|(shard, error, _)| (error, shard));
    for (error, shards) in in_groups(silent) {
        let verb = if shards.len() == 1 {
            "answers"
        } else {
            "answer"
        };
        // The store's words, which can hold anything.
        parts.push(format!(
            "{} {verb} nothing: {}",
            named(&shards),
            redact_message(error)
        ));
    }
    (ReadinessStatus::Ready, Some(parts.join("; ")))
}

/// `2026-12-24T10:16:07Z`. An operator compares it with a clock, not with a log.
fn to_the_second(at: OffsetDateTime) -> String {
    let at = at.to_offset(UtcOffset::UTC);
    at.replace_nanosecond(0)
        .unwrap_or(at)
        .format(&Rfc3339)
        .unwrap_or_else(|_| at.to_string())
}

/// When [`answer_alone`] says something new although the stage stays: a shard
/// has then failed for too long.
fn next_complaint(stage: &Stage, now: Instant) -> Option<Instant> {
    let Stage::Taking(takes) = stage else {
        return None;
    };
    takes
        .failed()
        .map(|(_, _, since)| since + TOO_LONG.unsigned_abs())
        .filter(|at| *at > now)
        .min()
}

/// Set `check` to what a process that runs alone has got to. `listening` is as
/// in [`answer_alone`].
pub(crate) fn tell_alone(check: &ReadinessHandle, stage: &Stage, listening: Option<u32>) {
    let (status, reason) = answer_alone(stage, listening, Instant::now());
    check.update(status, reason);
}

/// Keep `check` at what a process that runs alone has got to, from its first
/// change until the last handle on its start is gone. Call `listens` when
/// `listening` says that a stand-in listens for the process.
///
/// Not before that change: the stage of a process that has others beside it
/// never changes, and its check belongs to [`NodeUpgrade`].
pub(crate) async fn keep_telling_alone(
    check: ReadinessHandle,
    mut stage: watch::Receiver<Stage>,
    listening: Listening,
    listens: impl FnOnce(),
) {
    let mut listens = Some(listens);
    let mut change = stage.changed().await;
    while change.is_ok() {
        let listening = listening.get().copied();
        let complaint = {
            let stage = stage.borrow_and_update();
            tell_alone(&check, &stage, listening);
            next_complaint(&stage, Instant::now())
        };
        // After the check above, so that the process is never ready without
        // saying what it waits for.
        if listening.is_some()
            && let Some(listens) = listens.take()
        {
            listens();
        }
        change = tokio::select! {
            changed = stage.changed() => changed,
            () = async {
                match complaint {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => Ok(()),
        };
    }
}

/// What the log has said of the upgrade, so that it says each thing once.
#[derive(Debug, Default)]
struct Told {
    claim: Option<String>,
    recorded: bool,
    /// The shards of the last stalled move, with the owner of each and whether
    /// a controller hears it.
    left: Vec<(ShardId, Option<(String, bool)>)>,
    /// Remember recovery separately from failures so even an empty
    /// error on the recovering node gets a warning of its own.
    silent: BTreeMap<ShardId, BTreeMap<String, Option<String>>>,
    moved: Option<MovedNotice>,
}

// A live older node can fall silent long after the last shard moves.
// Its unconfirmed departure is news, but its increasing age isn't.
#[derive(Debug, PartialEq, Eq)]
enum MovedNotice {
    Removable,
    UnconfirmedContact,
    Free(usize),
}

impl Told {
    fn claim(&mut self, claim: Option<&ClaimHolder>) {
        // A renewal changes the expiry but leaves the operator's next step alone.
        let reason = claim.map(claim_wait);
        if reason != self.claim {
            if let Some(reason) = &reason {
                info!("{reason}; {KEEP_SHARDS}");
            } else {
                info!("the ownership claims are clear; this node can take shards again");
            }
            self.claim = reason;
        }
    }

    /// Log what is new in `progress`, while the upgrade isn't finished.
    fn log(&mut self, progress: &Progress) {
        if progress.recorded && !self.recorded {
            info!("{NO_WAY_BACK}");
            self.recorded = true;
        }

        self.claim(progress.view.claim.as_ref());
        if self.claim.is_some() {
            return;
        }

        // Nodes also wait for the first shard to move while one is silent.
        // Then only the log says so.
        for silence in progress.silence(self.newly_silent(progress)) {
            warn!("{silence}");
            // The operator may have been told before that all is well. When it
            // is so again, that is news.
            self.moved = None;
        }
        if progress.is_stalled() {
            let unowned = progress.left_without_owner().iter();
            let mut left = unowned.map(|shard| (*shard, None)).collect::<Vec<_>>();
            left.extend(progress.view.waiting.iter().map(|waiting| {
                let owner = (waiting.owner.clone(), waiting.heard);
                (waiting.shard, Some(owner))
            }));
            left.sort();
            if left != self.left {
                warn!("{}", progress.stall());
                self.left = left;
            }
        }
        if progress.all_moved_and_served()
            || (progress.stage == MoveStage::AllMoved && !progress.view.free.is_empty())
        {
            let notice = if !progress.view.free.is_empty() {
                MovedNotice::Free(progress.view.free.len())
            } else if progress.unconfirmed_contact.is_some() {
                MovedNotice::UnconfirmedContact
            } else {
                MovedNotice::Removable
            };
            if self.moved.as_ref() != Some(&notice) {
                info!("{}", progress.moving(progress.recorded));
                self.moved = Some(notice);
            }
        }
    }

    /// The shards whose silence has lasted too long or has a cause that the log
    /// doesn't have yet. The nodes that try a shard in turn may each fail it
    /// with an error of their own, and each error is told once.
    fn newly_silent(&mut self, progress: &Progress) -> BTreeSet<ShardId> {
        let mut silent = progress.silent_too_long();
        self.silent.retain(|shard, _| silent.contains(shard));
        silent.retain(|shard| {
            let (node, error) = match (
                progress.view.recovering.get(shard),
                progress.last_failure(*shard),
            ) {
                (Some(node), _) => (node.to_string(), None),
                (None, Some(failure)) => (failure.node_id.to_string(), Some(failure.error.clone())),
                (None, None) => Default::default(),
            };
            let errors = self.silent.entry(*shard).or_default();
            errors.insert(node, error.clone()) != Some(error)
        });
        silent
    }
}

/// The node's part in recording this release's migrations.
struct Recorder {
    leases: Arc<dyn LeaseRepository>,
    node_id: IncarnationId,
    controllers: watch::Receiver<ControllerRelease>,
    drain: Arc<RuntimeDrain>,
    stopping: CancellationToken,
}

impl Recorder {
    /// The node has seen the stage come, and a controller of this release has
    /// just heard it. A node joins its controller last, so whatever could have
    /// ended its start is behind it, and it can serve what the recording lets
    /// go.
    ///
    /// A node that is to give up its shards will soon be gone. If it was the only
    /// new one, the older nodes must still be able to start, so it leaves the
    /// recording to others. The store shows no free place for it once a
    /// controller has decided so, and the node knows once it is told. Either can
    /// come first.
    fn may_record(&self, seen: &Progress) -> bool {
        let places_free = seen.view.places_free.get(&self.node_id.0);
        seen.stage == MoveStage::Recording
            && *self.controllers.borrow() == ControllerRelease::Current
            && places_free.is_some_and(|places| *places > 0)
            && !self.drain.is_draining()
    }

    /// `None` if the process stops meanwhile: it mustn't close the way back any
    /// more. A controller's word to drain doesn't end a try that has begun.
    async fn record(&self) -> Option<Result<()>> {
        tokio::select! {
            biased;
            () = self.stopping.cancelled() => None,
            recorded = tokio::time::timeout(RECORD_WITHIN, self.leases.prepare_to_take()) => {
                Some(recorded.unwrap_or_else(|_| {
                    Err(anyhow!("the store didn't answer within {RECORD_WITHIN:?}"))
                }))
            }
        }
    }
}

/// Read the store now and then until the upgrade is finished, and record the
/// migrations when a look says that it is time. Each look tells the node's
/// outbound driver which shards have yet to move, so that it can send the work
/// that waited for one. The last look also lets the node's writers use the forms
/// of this release.
///
/// A read that fails or takes too long tells nothing, so the writers keep to the
/// older form, which is always right. None of them waits for a read.
///
/// A finished store needs no more full snapshots. A claim can still
/// appear between passes, so keep checking those two rows for readiness.
async fn watch_placement(
    store: Arc<dyn ControlRepository>,
    shards: u32,
    recorder: Recorder,
    shared_forms: SharedFormsHandle,
    unmoved_shards: UnmovedShards,
    progress: watch::Sender<Option<Progress>>,
) {
    let mut reads = tokio::time::interval(READ_EVERY);
    reads.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut within = READ_WITHIN;
    let mut told = Told::default();
    let mut last_read_failed = false;
    loop {
        reads.tick().await;
        let begun = Instant::now();
        let rows = tokio::time::timeout(within, store.upgrade_rows())
            .await
            .unwrap_or_else(|_| Err(anyhow!("the store didn't answer within {within:?}")));
        let took = begun.elapsed();
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => {
                if !std::mem::replace(&mut last_read_failed, true) {
                    warn!(
                        error = %format!("{error:#}"),
                        "failed to read how far the upgrade has got; the node keeps its last \
                         answer and goes on trying every {:?}",
                        reads.period()
                    );
                }
                within = READ_WITHIN;
                continue;
            }
        };
        if std::mem::take(&mut last_read_failed) {
            info!("reading how far the upgrade has got works again");
        }
        if !rows.prepared {
            // The original claim columns already identify a blocker.
            // Once it leaves we still know nothing about the upgrade.
            if rows.claim.is_some() || told.claim.is_some() {
                told.claim(rows.claim.as_ref());
                progress.send_replace(
                    rows.claim
                        .as_ref()
                        .map(|_| Progress::from_rows(None, &rows, shards)),
                );
            }
            continue;
        }
        let mut seen = Progress::from_rows(progress.borrow().as_ref(), &rows, shards);
        record_upgrade_view(&seen.view);
        // A shard without an owner counts, because nobody takes work for it yet.
        unmoved_shards.set((seen.stage != MoveStage::Finished).then(|| {
            let held = seen.view.waiting.iter().map(|waiting| waiting.shard);
            held.chain(seen.view.free.iter().copied()).collect()
        }));
        if seen.stage == MoveStage::Finished {
            // Before the view is out: whoever learns of the end from the node
            // must find that its calls work. A node that started after the end
            // has the new forms already, and no news.
            if shared_forms.finish() {
                info!("the upgrade is finished; shared data now has its new form");
            }
            told.claim(seen.view.claim.as_ref());
            progress.send_replace(Some(seen));
            let mut checks = tokio::time::interval_at(begun + READ_EVERY, READ_EVERY);
            checks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                checks.tick().await;
                let claim = tokio::time::timeout(READ_WITHIN, store.placement_claim())
                    .await
                    .unwrap_or_else(|_| {
                        Err(anyhow!("the store didn't answer within {READ_WITHIN:?}"))
                    });
                let claim = match claim {
                    Ok(claim) => claim,
                    Err(error) => {
                        // A failed read cannot establish that a holder left.
                        if !std::mem::replace(&mut last_read_failed, true) {
                            warn!(
                                error = %format!("{error:#}"),
                                "failed to read who holds the store; the node keeps its last \
                                 answer and goes on trying every {:?}",
                                checks.period()
                            );
                        }
                        continue;
                    }
                };
                if std::mem::take(&mut last_read_failed) {
                    info!("reading who holds the store works again");
                }
                told.claim(claim.as_ref());
                progress.send_if_modified(|seen| {
                    let view = &mut seen.as_mut().expect("the finish was published").view;
                    if view.claim == claim {
                        return false;
                    }
                    view.claim = claim;
                    true
                });
            }
        }
        // No shard moves before the recording, and any can from then on.
        if seen.recorded {
            if reads.period() != MOVING_READ_EVERY {
                // From the start of this read, so that a slow one doesn't make
                // the first gap longer than the others.
                reads = tokio::time::interval_at(begun + MOVING_READ_EVERY, MOVING_READ_EVERY);
                reads.set_missed_tick_behavior(MissedTickBehavior::Delay);
            }
            within = if took <= MOVING_READ_WITHIN {
                MOVING_READ_WITHIN
            } else {
                READ_WITHIN
            };
        }
        told.log(&seen);
        // Before the recording, which can take seconds.
        progress.send_replace(Some(seen.clone()));
        if !recorder.may_record(&seen) {
            continue;
        }
        match recorder.record().await {
            None => continue,
            Some(Ok(())) => {
                // The next look can fail, and the node must know it even so.
                seen.recorded = true;
                seen.recording_error = None;
                told.log(&seen);
                // Shards can move now.
                reads.reset_immediately();
            }
            Some(Err(error)) => {
                let error = Some(format!("{error:#}"));
                if seen.recording_error != error {
                    warn!(
                        error = error.as_deref(),
                        "failed to record this release's migrations; the older nodes go on \
                         serving, and this node tries again after its next look at the upgrade"
                    );
                }
                seen.recording_error = error;
            }
        }
        progress.send_replace(Some(seen));
    }
}

/// Count every shard as an older node's, unless every node read the newest form of shared
/// data when this node started.
///
/// The set holds back only what a node of 0.9.1 would alter or refuse for good. A store that
/// has finished the upgrade to that form has no such node, whatever upgrade runs there now.
///
/// A node that will [watch](NodeUpgrade::watch) the upgrade calls this before it
/// answers or sends anything, because its first look comes later and a node that
/// was given no set takes the upgrade for finished. Only a look takes the set away
/// again, so a node without a controller, which never looks, must not call this.
pub(crate) fn assume_no_shard_has_moved(
    shared_forms: &SharedFormsHandle,
    unmoved_shards: &UnmovedShards,
    shards: u32,
) {
    if shared_forms.get() == SharedForms::Previous {
        unmoved_shards.set(Some((0..shards).map(ShardId).collect()));
    }
}

/// What the rest of a node lends to [`NodeUpgrade::watch`].
pub(crate) struct UpgradeParts {
    pub(crate) store: Arc<dyn ControlRepository>,
    /// The same store, as the one on which the migrations are recorded.
    pub(crate) leases: Arc<dyn LeaseRepository>,
    /// The one handle that everything in this node goes by that writes shared
    /// data.
    pub(crate) shared_forms: SharedFormsHandle,
    /// The set by which this node's outbound driver and its Nexus callbacks go. See
    /// [`assume_no_shard_has_moved`] for what it holds until the first look.
    pub(crate) unmoved_shards: UnmovedShards,
    pub(crate) shards: u32,
    pub(crate) node_id: IncarnationId,
    pub(crate) controllers: watch::Receiver<ControllerRelease>,
    pub(crate) serves_a_shard: Arc<dyn Fn() -> bool + Send + Sync>,
    /// Whether the node's start found the migrations recorded.
    pub(crate) recorded: bool,
    /// Whether a controller has told the node to give up its shards.
    pub(crate) drain: Arc<RuntimeDrain>,
    /// Fires when the node begins to give up its shards because the process
    /// stops.
    pub(crate) stopping: CancellationToken,
}

/// All that a node with a placement controller knows of the upgrade, as it
/// changes. A node without one has no such thing: nobody gives it shards.
#[derive(Clone)]
pub(crate) struct NodeUpgrade {
    controllers: watch::Receiver<ControllerRelease>,
    /// See [`Progress`]. Another part of the engine can take a copy.
    pub(crate) progress: watch::Receiver<Option<Progress>>,
    serves_a_shard: Arc<dyn Fn() -> bool + Send + Sync>,
    /// This node has seen that the migrations are recorded, which nothing
    /// undoes. It doesn't forget it with its last shard, or while the store
    /// can't be read.
    recorded: bool,
}

impl fmt::Debug for NodeUpgrade {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeUpgrade")
            .field("controllers", &*self.controllers.borrow())
            .field("progress", &*self.progress.borrow())
            .field("recorded", &self.recorded)
            .finish_non_exhaustive()
    }
}

impl NodeUpgrade {
    /// Watch the upgrade, and take part in recording the migrations. The reads
    /// are one of `tasks` and stop with them. Nothing waits for the first.
    pub(crate) fn watch(tasks: &RuntimeShutdownHandle, parts: UpgradeParts) -> Self {
        let UpgradeParts {
            store,
            leases,
            shared_forms,
            unmoved_shards,
            shards,
            node_id,
            controllers,
            serves_a_shard,
            recorded,
            drain,
            stopping,
        } = parts;
        let (seen, progress) = watch::channel(None);
        let recorder = Recorder {
            leases,
            node_id,
            controllers: controllers.clone(),
            drain,
            stopping,
        };
        let stop = tasks.cancellation_token();
        let _reads = tasks.spawn(async move {
            tokio::select! {
                () = stop.cancelled() => {}
                () = watch_placement(
                    store, shards, recorder, shared_forms, unmoved_shards, seen
                ) => {}
            }
        });
        Self {
            controllers,
            progress,
            serves_a_shard,
            recorded,
        }
    }

    /// Whether the answer can change with what the node serves, which nothing
    /// announces. A served shard proves the recording for good, so a node that
    /// doesn't know of it yet mustn't miss a shard that it holds only briefly.
    /// Under older controllers the words depend on it too.
    fn looks_again(&self) -> bool {
        !self.recorded || *self.controllers.borrow() == ControllerRelease::Older
    }

    fn answer(&mut self) -> (ReadinessStatus, Option<String>) {
        let serves_a_shard = (self.serves_a_shard)();
        let controllers = *self.controllers.borrow_and_update();
        let progress = self.progress.borrow_and_update();
        let progress = progress.as_ref();
        self.recorded |= serves_a_shard || progress.is_some_and(|progress| progress.recorded);
        answer(controllers, serves_a_shard, self.recorded, progress)
    }

    /// Set the check to what the node knows now.
    pub(crate) fn tell(&mut self, check: &ReadinessHandle) {
        let (status, reason) = self.answer();
        check.update(status, reason);
    }

    /// Keep the check up to date until `stop`.
    pub(crate) async fn keep_telling(mut self, check: ReadinessHandle, stop: CancellationToken) {
        let (mut controllers_change, mut progress_changes) = (true, true);
        loop {
            self.tell(&check);
            let looks_again = self.looks_again();
            tokio::select! {
                () = stop.cancelled() => return,
                changed = self.controllers.changed(), if controllers_change => {
                    controllers_change = changed.is_ok();
                }
                changed = self.progress.changed(), if progress_changes => {
                    progress_changes = changed.is_ok();
                }
                // The reads can fail all the while.
                () = tokio::time::sleep(LOOK_AGAIN), if looks_again => {}
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
