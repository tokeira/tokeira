//! Wake-ups that get lost or come late.
//!
//! The loops that rest are woken when a commit gives them work. A wake-up is only a hint:
//! without it the loop finds the work with its next look. [`Unreliable`] is the gate that
//! every wake-up of these loops goes through in a run that asks whether that is so
//! ([`Run::gate_wakes`](crate::topology::Run::gate_wakes)). All other hints of a node pass.
//!
//! A gate that lets no wake-up through also shows whether there are others. If one doesn't
//! go through the gate, its loop finds the work before its next look is due.

use std::{
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokeira_storage::test_hooks::{Hint, HintDelivery, HintGate};

use crate::{Trace, faults::Draw, observe};

/// The hints that wake the timer scanner, the outbound driver and the sticky sweep.
const OF_RESTING_LOOPS: [&str; 5] = [
    "timer_deadline",
    "outbound_announcement",
    "outbound_publication",
    "stored_outgoing_work",
    "stored_sticky_task",
];
/// The longest that a wake-up is held back.
const LATE_BY: Duration = Duration::from_secs(30);

/// What a gate does with the wake-ups of the loops that rest.
pub struct Unreliable {
    /// Where it draws the fate of each wake-up from, or `None` if it lets none through.
    draw: Option<Mutex<Draw>>,
    trace: Arc<Mutex<Trace>>,
}

impl Unreliable {
    /// Of three wake-ups one is lost, one comes up to half a minute late, and one comes at
    /// once.
    pub fn at_random(seed: u64, trace: Arc<Mutex<Trace>>) -> Arc<Self> {
        Arc::new(Self {
            draw: Some(Mutex::new(Draw::new(seed))),
            trace,
        })
    }

    /// Every wake-up is lost.
    pub fn never(trace: Arc<Mutex<Trace>>) -> Arc<Self> {
        Arc::new(Self { draw: None, trace })
    }
}

impl fmt::Debug for Unreliable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Unreliable").finish_non_exhaustive()
    }
}

impl HintGate for Unreliable {
    fn takes_unkeyed(&self) -> bool {
        true
    }

    fn send(&self, hint: Hint, delivery: HintDelivery) {
        if !OF_RESTING_LOOPS.contains(&hint.kind.as_str()) {
            delivery.deliver();
            return;
        }
        let late = self.draw.as_ref().and_then(|draw| {
            let mut draw = draw.lock().expect("no draw panics with this lock");
            match draw.below(3) {
                0 => None,
                1 => Some(draw.up_to(LATE_BY)),
                _ => Some(Duration::ZERO),
            }
        });
        match late {
            None => observe(&self.trace, format!("a wake-up is lost: {}", hint.kind)),
            Some(Duration::ZERO) => delivery.deliver(),
            Some(by) => {
                observe(
                    &self.trace,
                    format!("a wake-up is {} ms late: {}", by.as_millis(), hint.kind),
                );
                // On the host that sends it, so it goes with a host that crashes.
                tokio::spawn(async move {
                    tokio::time::sleep(by).await;
                    delivery.deliver();
                });
            }
        }
    }
}
