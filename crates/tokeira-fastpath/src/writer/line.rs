//! The changes that no append has yet, in the order in which they came.
//!
//! The writer asks for each append how many bytes wait and which runs are to be deleted. Thousands
//! can wait while the store is slow. So both are kept as entries come and go, and nobody goes
//! through the line for them.

use std::{
    collections::{HashMap, VecDeque},
    mem,
};

use tokeira_types::RunKey;

use super::Waiting;

/// Changes that wait for an append.
#[derive(Debug, Default)]
pub(super) struct Line {
    waiting: VecDeque<Waiting>,
    /// How many bytes their frames have.
    bytes: usize,
    /// The runs that they delete, and how many of them do so for each. Two callers can both want a
    /// run deleted.
    deletions: HashMap<RunKey, usize>,
}

impl Line {
    pub(super) fn push_back(&mut self, waiting: Waiting) {
        self.comes(&waiting);
        self.waiting.push_back(waiting);
    }

    /// For one that was in an append already, or was to be.
    pub(super) fn push_front(&mut self, waiting: Waiting) {
        self.comes(&waiting);
        self.waiting.push_front(waiting);
    }

    pub(super) fn front(&self) -> Option<&Waiting> {
        self.waiting.front()
    }

    pub(super) fn pop_front(&mut self) -> Option<Waiting> {
        let waiting = self.waiting.pop_front()?;
        self.goes(&waiting);
        Some(waiting)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    /// How many bytes the changes have.
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Whether one of them deletes `run`.
    pub(super) fn deletes(&self, run: RunKey) -> bool {
        self.deletions.contains_key(&run)
    }

    /// All of them. None is left.
    pub(super) fn take_all(&mut self) -> VecDeque<Waiting> {
        mem::take(self).waiting
    }

    /// Those that nobody waits for any more, without the first `sent`.
    pub(super) fn take_abandoned(&mut self, sent: usize) -> Vec<Waiting> {
        let sent = sent.min(self.waiting.len());
        if !self.waiting.iter().skip(sent).any(Waiting::is_abandoned) {
            return Vec::new();
        }
        let mut abandoned = Vec::new();
        for waiting in self.waiting.split_off(sent) {
            // A caller can go at any moment, so each of them is asked once.
            if waiting.is_abandoned() {
                self.goes(&waiting);
                abandoned.push(waiting);
            } else {
                self.waiting.push_back(waiting);
            }
        }
        abandoned
    }

    fn comes(&mut self, waiting: &Waiting) {
        self.bytes += waiting.entry.frame.len();
        if let Some(read) = &waiting.entry.deletes {
            *self.deletions.entry(read.run).or_default() += 1;
        }
    }

    fn goes(&mut self, waiting: &Waiting) {
        self.bytes -= waiting.entry.frame.len();
        if let Some(read) = &waiting.entry.deletes
            && let Some(times) = self.deletions.get_mut(&read.run)
        {
            *times -= 1;
            if *times == 0 {
                self.deletions.remove(&read.run);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use tokeira_types::Uuid;
    use tokio::sync::oneshot;

    use super::*;
    use crate::{
        testing::{Step, World, namespace, only},
        writer::Entry,
    };

    const RUNS: u128 = 3;

    #[derive(Clone, Copy, Debug)]
    enum Happens {
        /// Something comes, which deletes this run if there is one. It is the first in the line
        /// then or the last.
        Comes(Option<u128>, bool),
        FirstGoes,
        /// The caller of this one goes.
        IsAbandoned(prop::sample::Index),
        /// Those are taken out whose callers have gone, behind this one.
        AbandonedGo(prop::sample::Index),
        AllGo,
    }

    fn happens() -> impl Strategy<Value = Happens> {
        let comes = (prop::option::of(0..RUNS), any::<bool>());
        prop_oneof![
            8 => comes.prop_map(|(run, is_first)| Happens::Comes(run, is_first)),
            3 => Just(Happens::FirstGoes),
            3 => any::<prop::sample::Index>().prop_map(Happens::IsAbandoned),
            2 => any::<prop::sample::Index>().prop_map(Happens::AbandonedGo),
            1 => Just(Happens::AllGo),
        ]
    }

    proptest! {
        /// What the line says of itself is what somebody finds who goes through it.
        #[test]
        fn the_line_knows_what_is_in_it(all in prop::collection::vec(happens(), 1..60)) {
            let (mut line, mut world) = (Line::default(), World::default());
            let mut callers = Vec::new();
            for (number, happens) in all.into_iter().enumerate() {
                match happens {
                    Happens::Comes(run, is_first) => {
                        let (answer, caller) = oneshot::channel();
                        let entry = if let Some(run) = run {
                            let run = only(RunKey(Uuid::from_u128(run)));
                            Entry::workflow_deletion(run, namespace(), None)
                        } else {
                            let step = Step { bytes: 10 * number, closes: false };
                            let (_, frame) = world.create(&number.to_string(), step, None);
                            Entry::change(frame, None)
                        };
                        callers.push(Some(caller));
                        let waiting = Waiting { entry, answer };
                        if is_first {
                            line.push_front(waiting);
                        } else {
                            line.push_back(waiting);
                        }
                    }
                    Happens::FirstGoes => drop(line.pop_front()),
                    Happens::IsAbandoned(which) if !callers.is_empty() => {
                        *which.get_mut(&mut callers) = None;
                    }
                    Happens::IsAbandoned(_) => {}
                    Happens::AbandonedGo(sent) => {
                        let sent = sent.index(line.waiting.len() + 1);
                        let gone = line.take_abandoned(sent);
                        prop_assert!(gone.iter().all(Waiting::is_abandoned));
                        prop_assert!(!line.waiting.iter().skip(sent).any(Waiting::is_abandoned));
                    }
                    Happens::AllGo => {
                        let count = line.waiting.len();
                        prop_assert_eq!(line.take_all().len(), count);
                    }
                }
                let entries = || line.waiting.iter().map(|waiting| &waiting.entry);
                let bytes: usize = entries().map(|entry| entry.frame.len()).sum();
                prop_assert_eq!(line.bytes(), bytes);
                for run in (0..RUNS).map(|run| RunKey(Uuid::from_u128(run))) {
                    let mut deletions = entries().filter_map(|entry| entry.deletes.as_ref());
                    prop_assert_eq!(line.deletes(run), deletions.any(|read| read.run == run));
                }
            }
        }
    }
}
