//! A gate for the wake-ups of the loops that rest, which lets one kind of them through.
//!
//! With it a test follows one way by which a loop can be woken. If that one passes, the loop has
//! to look at once. If none does, it may not look before its next regular look, or something
//! else wakes it. The gate also says what it was asked for, because a wake-up that goes past it
//! looks the same as one that it has let through.

use std::{collections::BTreeSet, sync::Mutex};

use tokeira_storage::test_hooks::{Hint, HintDelivery, HintGate};

/// The hints that wake the timer scanner, the outbound driver and the sticky sweep.
const OF_RESTING_LOOPS: [&str; 5] = [
    "timer_deadline",
    "outbound_announcement",
    "outbound_publication",
    "stored_outgoing_work",
    "stored_sticky_task",
];

/// Lets one kind of wake-up through, or none, and drops the others. All other hints pass.
#[derive(Debug, Default)]
pub(crate) struct OneWay {
    lets_through: Option<&'static str>,
    asked: Mutex<BTreeSet<String>>,
}

impl OneWay {
    pub(crate) fn new(lets_through: Option<&'static str>) -> Self {
        assert!(lets_through.is_none_or(|kind| OF_RESTING_LOOPS.contains(&kind)));
        Self {
            lets_through,
            asked: Mutex::default(),
        }
    }

    /// The kinds of wake-ups that came here since the last call.
    pub(crate) fn asked(&self) -> BTreeSet<String> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }
}

impl HintGate for OneWay {
    fn takes_unkeyed(&self) -> bool {
        true
    }

    fn send(&self, hint: Hint, delivery: HintDelivery) {
        if OF_RESTING_LOOPS.contains(&hint.kind.as_str()) {
            let passes = self.lets_through == Some(hint.kind.as_str());
            self.asked.lock().unwrap().insert(hint.kind);
            if !passes {
                return;
            }
        }
        delivery.deliver();
    }
}
