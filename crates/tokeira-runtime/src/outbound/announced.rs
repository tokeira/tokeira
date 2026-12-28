//! Work that a commit on this node has just added, handed to the driver directly.
//!
//! The driver's round visits a few streams at a time, so with many homes a new row can
//! wait for many ticks until its turn. The lane that commits a transition knows which
//! rows it adds, and names them here. The driver tries them at once, without a read.
//!
//! The list is an aid and never the authority. The rows are in the store, and the round
//! finds every one that isn't named here, that a full list leaves out, or whose home
//! this node gives up. Only work that both begins and ends on this node's homes is
//! named: whatever crosses to another node keeps to the round.

use std::{
    collections::{BTreeMap, VecDeque},
    ops::Bound,
    sync::{Mutex, MutexGuard, RwLock},
};

use tokeira_kernel::{OperationKind, StartRequest, Transition, WorkflowState};
use tokeira_storage::{IntentDescriptor, derive_operations, written_close_intents};
use tokeira_types::{ShardId, execution_home_bundle};

use super::driver::Work;
use crate::shard::ShardOwner;

/// How many pieces wait here at most. The round finds what comes on top.
pub(crate) const ANNOUNCED_SLOTS: usize = super::driver::RETRY_SLOTS;

/// The announced work of one runtime, by the home that owes it.
#[derive(Debug, Default)]
pub(crate) struct Announced {
    waiting: Mutex<Waiting>,
    added: tokio::sync::Notify,
    #[cfg(test)]
    lost: Mutex<Option<Vec<Work>>>,
}

#[derive(Debug, Default)]
struct Waiting {
    homes: BTreeMap<ShardId, VecDeque<Work>>,
    /// The sum of all queues.
    count: usize,
    /// The home that was served last. The next one gets the next turn, so that a home
    /// with thousands of children doesn't hold up the others.
    last: Option<ShardId>,
}

impl Announced {
    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        self.waiting.lock().expect("announced work lock poisoned")
    }

    /// Name work that is committed, and wake the driver.
    pub(crate) fn add(&self, work: Vec<Work>) {
        #[cfg(test)]
        if let Some(lost) = &mut *self.lost.lock().unwrap() {
            lost.extend(work);
            return;
        }
        {
            let mut waiting = self.waiting();
            let free = ANNOUNCED_SLOTS - waiting.count;
            for work in work.into_iter().take(free) {
                waiting
                    .homes
                    .entry(work.home())
                    .or_default()
                    .push_back(work);
                waiting.count += 1;
            }
        }
        self.added.notify_one();
    }

    /// Wait until work has been added since the last wait.
    pub(super) async fn added(&self) {
        self.added.notified().await;
    }

    /// Take the oldest piece of the next home that has a free place. A piece that is
    /// `busy` stays: its attempt may have begun before the commit that named it here.
    pub(super) fn take(
        &self,
        has_place: impl Fn(ShardId) -> bool,
        busy: impl Fn(&Work) -> bool,
    ) -> Option<Work> {
        let mut waiting = self.waiting();
        let last = waiting.last.unwrap_or(ShardId(0));
        let (home, place) = waiting
            .homes
            .range((Bound::Excluded(last), Bound::Unbounded))
            .chain(waiting.homes.range(..=last))
            .filter(|(home, _)| has_place(**home))
            .find_map(|(home, queue)| Some((*home, queue.iter().position(|work| !busy(work))?)))?;
        let queue = waiting.homes.get_mut(&home)?;
        let work = queue.remove(place)?;
        if queue.is_empty() {
            waiting.homes.remove(&home);
        }
        waiting.count -= 1;
        waiting.last = Some(home);
        Some(work)
    }

    /// Forget the pieces of `home` that are `gone`.
    pub(super) fn forget(&self, home: ShardId, gone: impl Fn(&Work) -> bool) {
        let mut waiting = self.waiting();
        let Some(queue) = waiting.homes.get_mut(&home) else {
            return;
        };
        let before = queue.len();
        queue.retain(|work| !gone(work));
        let left = queue.len();
        if left == 0 {
            waiting.homes.remove(&home);
        }
        waiting.count -= before - left;
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.waiting().count
    }

    /// Lose every later hint. A test that drives each attempt itself also holds the round.
    #[cfg(test)]
    pub(crate) fn lose(&self) {
        self.lost.lock().unwrap().get_or_insert_default();
    }

    /// What has been lost since the last call.
    #[cfg(test)]
    pub(crate) fn take_lost(&self) -> Vec<Work> {
        let mut lost = self.lost.lock().unwrap();
        lost.as_mut().map(std::mem::take).unwrap_or_default()
    }
}

/// The work that `transition` adds to what its run owes, as far as the driver can try it
/// at once: child starts and releases, signals and cancellations to other workflows, and
/// what a close leaves behind.
///
/// `before` is the image that the transition applies to. Only a close of a run with open
/// children needs it, because the kernel drops them from the closed image. `successor` is
/// the start of the next run, if the store keeps it with the close because both runs don't
/// fit into one commit.
///
/// Nexus calls aren't among it. The circuit breakers announce those.
pub(crate) fn added_by(
    before: Option<&WorkflowState>,
    transition: &Transition,
    successor: Option<&StartRequest>,
    home: ShardId,
    owner: &RwLock<ShardOwner>,
) -> Vec<Work> {
    match rows_added_by(before, transition, successor, home) {
        Ok(rows) if rows.is_empty() => Vec::new(),
        Ok(rows) => {
            let owner = owner.read().expect("shard owner lock poisoned");
            rows.into_iter()
                .filter(|(target, _)| {
                    target.as_ref().is_some_and(|(namespace, workflow)| {
                        owner.is_active(execution_home_bundle(
                            namespace.0.as_bytes(),
                            workflow.0.as_bytes(),
                            owner.shard_count(),
                        ))
                    })
                })
                .map(|(_, work)| work)
                .collect()
        }
        // The store derives the same rows in the commit and reports what is wrong with
        // the run. A missing hint alone must not fail the commit.
        Err(error) => {
            let error = format_args!("{error:#}");
            tracing::debug!(%error, "new outbound work can't be named, relying on discovery");
            Vec::new()
        }
    }
}

type Target = Option<(tokeira_types::NamespaceId, tokeira_types::WorkflowId)>;

fn rows_added_by(
    before: Option<&WorkflowState>,
    transition: &Transition,
    successor: Option<&StartRequest>,
    home: ShardId,
) -> anyhow::Result<Vec<(Target, Work)>> {
    let state = &transition.next_state;
    // Every initiation and every confirmed start is an event of the run, and the commit
    // that writes it adds the work. An event that still waits behind a started workflow
    // task has no number yet, and its work is due only with the commit that gives it one.
    let Some(first) = transition.history_events.first() else {
        return Ok(Vec::new());
    };
    if state.is_open() {
        let releases = state.outbound.as_ref().map(|it| &it.child_releases);
        let is_new = |kind, initiation: i64| {
            let added_with = match kind {
                OperationKind::ChildStart
                | OperationKind::ExternalSignal
                | OperationKind::ExternalCancel => Some(initiation),
                OperationKind::ChildRelease => releases
                    .and_then(|releases| releases.get(&initiation))
                    .and_then(|release| release.parent_started_event_id),
                OperationKind::NexusStart | OperationKind::NexusCancel => None,
            };
            added_with.is_some_and(|event| event >= first.event_id)
        };
        return Ok(derive_operations(state, home)?
            .into_iter()
            .filter(|row| {
                is_new(
                    row.incarnation.key.kind,
                    row.incarnation.key.initiating_event,
                )
            })
            .map(|row| (row.target.clone(), Work::Operation(row)))
            .collect());
    }
    // The rows of too many children for one commit are written as one batch, which has no
    // target and so is left to the round. The round splits it, and until then none of the
    // children has a row that could be named.
    let rows = written_close_intents(before, transition, home, successor)?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let work = Work::Intent(IntentDescriptor::from(&row));
            (row.target, work)
        })
        .collect())
}
