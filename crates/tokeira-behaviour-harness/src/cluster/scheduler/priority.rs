//! Seeded task priorities with finite, seeded priority-change points.
//!
//! Sampling only supplies indices to the ordinary store scheduler. Its random
//! state never enters replay: the consumed explicit vector is the complete input.

use super::*;

/// Stack-local sampling state; task keys break the unlikely random-priority ties.
#[derive(Debug)]
pub(super) struct PrioritySampler {
    random: u64,
    priorities: BTreeMap<TaskKey, (u64, u64)>,
    changes: BTreeSet<usize>,
    demotions: u64,
}

impl PrioritySampler {
    /// Select distinct change points inside a positive choice horizon.
    pub(super) fn new(seed: u64, changes: u32, horizon: u32) -> Result<Self, HarnessError> {
        if horizon == 0 || changes > horizon {
            return Err(input(
                "priority sampling requires 0 <= changes <= positive horizon",
            ));
        }
        let mut sample = Self {
            random: seed,
            priorities: BTreeMap::new(),
            changes: BTreeSet::new(),
            demotions: 0,
        };
        // Floyd's subset algorithm needs one draw per point, even when the
        // requested count fills the horizon; no rejection loop can stall setup.
        for upper in (horizon - changes)..horizon {
            let point = (sample.draw() % (u64::from(upper) + 1)) as usize;
            if !sample.changes.insert(point) {
                sample.changes.insert(upper as usize);
            }
        }
        Ok(sample)
    }

    fn draw(&mut self) -> u64 {
        // SplitMix64 fixes the sampler's sequence across platforms without
        // coupling it to the stack's identity allocator or host RNG.
        self.random = self.random.wrapping_add(0x9e3779b97f4a7c15);
        let mut value = self.random;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
        value ^ (value >> 31)
    }

    /// Prefer one runnable task, demoting it at a selected change point.
    pub(super) fn choose(&mut self, runnable: &[OperationKey], depth: usize) -> usize {
        for key in runnable {
            if !self.priorities.contains_key(&key.task) {
                let priority = self.draw();
                self.priorities.insert(key.task.clone(), (0, priority));
            }
        }
        let preferred = self.preferred(runnable);
        if self.changes.remove(&depth) {
            self.demotions += 1;
            self.priorities
                .get_mut(&runnable[preferred].task)
                .expect("runnable task has a priority")
                .0 = self.demotions;
        }
        self.preferred(runnable)
    }

    fn preferred(&self, runnable: &[OperationKey]) -> usize {
        runnable
            .iter()
            .enumerate()
            .min_by_key(|(_, key)| (self.priorities[&key.task], &key.task, key.ordinal))
            .expect("a decision has runnable work")
            .0
    }
}
