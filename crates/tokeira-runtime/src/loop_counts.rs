//! What the two metrics of the background loops say, for the tests of each loop.

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tokeira_observability::{
    BACKGROUND_LOOKS_TOTAL, BACKGROUND_PARTS_RESTING, BackgroundLoopLabel,
};

/// How many looks a loop has made, and how many of its parts rest now.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct LoopCounts {
    pub(crate) looks: usize,
    pub(crate) resting: usize,
}

/// Read both from `recorder`, which has to be the current thread's.
pub(crate) fn loop_counts(
    recorder: &DebuggingRecorder,
    background_loop: BackgroundLoopLabel,
) -> LoopCounts {
    let mut counts = LoopCounts::default();
    for (key, _, _, value) in recorder.snapshotter().snapshot().into_vec() {
        let key = key.key();
        let mut labels = key.labels();
        if !labels.any(|label| label.value() == background_loop.as_str()) {
            continue;
        }
        match (key.name(), value) {
            (BACKGROUND_LOOKS_TOTAL, DebugValue::Counter(looks)) => counts.looks = looks as usize,
            (BACKGROUND_PARTS_RESTING, DebugValue::Gauge(resting)) => {
                counts.resting = resting.into_inner() as usize;
            }
            _ => {}
        }
    }
    counts
}
