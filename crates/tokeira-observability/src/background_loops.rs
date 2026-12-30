//! How often the background loops look for work, and how much of it is at rest.
//!
//! A loop looks after many parts: shards, streams, partitions or task queues. A part without
//! work rests, so a quiet server looks seldom. These two metrics show that. The loops are in
//! several crates, so the names and the counting are here, once for all of them.

use metrics::{Counter, Gauge, counter, gauge};

use crate::{BackgroundLoopLabel, LabelCardinality, LabelDescriptor};

/// Looks that a loop has made, by `loop`.
pub const BACKGROUND_LOOKS_TOTAL: &str = "tokeira_background_loop_looks_total";
/// Parts of a loop that rest now, by `loop`.
pub const BACKGROUND_PARTS_RESTING: &str = "tokeira_background_loop_parts_resting";

pub(crate) const BACKGROUND_LOOP_LABEL: LabelDescriptor = LabelDescriptor {
    name: "loop",
    cardinality: LabelCardinality::BoundedEnum,
    allowed_values: &[
        "timers",
        "outgoing",
        "sticky",
        "visibility",
        "schedules",
        "workflow_tasks",
        "activity_tasks",
        "task_queue_settings",
        "batches",
        "namespaces",
    ],
    max_cardinality_hint: Some(10),
    description: "background loop",
};

/// One part of a background loop, as the metrics count it.
///
/// The loop keeps it together with the part. When the part goes away, with its shard for
/// example, this is dropped, and the part no longer counts as resting.
#[derive(Debug)]
pub struct LoopPart {
    // Both are kept, so that a part leaves the gauge that it was counted in.
    looks: Counter,
    resting: Gauge,
    rests: bool,
}

impl LoopPart {
    /// A part that doesn't rest, because nobody has looked at it yet.
    pub fn new(background_loop: BackgroundLoopLabel) -> Self {
        Self {
            looks: counter!(BACKGROUND_LOOKS_TOTAL, "loop" => background_loop.as_str()),
            resting: gauge!(BACKGROUND_PARTS_RESTING, "loop" => background_loop.as_str()),
            rests: false,
        }
    }

    /// Count a look. The loop calls this as it sends the look, so that one which fails or is
    /// given up counts too.
    pub fn look(&self) {
        self.looks.increment(1);
    }

    /// Say whether the part rests now. The loop calls this after each look.
    pub fn set_resting(&mut self, rests: bool) {
        if rests == self.rests {
            return;
        }
        self.rests = rests;
        if rests {
            self.resting.increment(1.0);
        } else {
            self.resting.decrement(1.0);
        }
    }
}

impl Drop for LoopPart {
    fn drop(&mut self) {
        self.set_resting(false);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use metrics::with_local_recorder;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    use super::*;

    // Dashboards name them, and the manifest has to know every one.
    #[test]
    fn the_names_of_the_loops_are_those_of_the_manifest() {
        use BackgroundLoopLabel::*;
        let loops = [
            Timers,
            Outgoing,
            Sticky,
            Visibility,
            Schedules,
            WorkflowTasks,
            ActivityTasks,
            TaskQueueSettings,
            Batches,
            Namespaces,
        ];
        let names = loops.map(BackgroundLoopLabel::as_str);
        assert_eq!(names, BACKGROUND_LOOP_LABEL.allowed_values);
        assert_eq!(BACKGROUND_LOOP_LABEL.max_cardinality_hint, Some(10));
    }

    #[test]
    fn a_part_counts_as_resting_until_it_works_or_goes_away() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        // The looks and the resting parts of a loop.
        let of = |background_loop: BackgroundLoopLabel| {
            let mut values = BTreeMap::new();
            for (key, _, _, value) in snapshotter.snapshot().into_vec() {
                let key = key.key();
                let mut labels = key.labels().map(|label| (label.key(), label.value()));
                if labels.next() == Some(("loop", background_loop.as_str())) {
                    let value = match value {
                        DebugValue::Counter(count) => count as f64,
                        DebugValue::Gauge(count) => count.into_inner(),
                        DebugValue::Histogram(_) => panic!("{key} is a histogram"),
                    };
                    values.insert(key.name().to_owned(), value);
                }
            }
            (
                values[BACKGROUND_LOOKS_TOTAL],
                values[BACKGROUND_PARTS_RESTING],
            )
        };
        let (timers, sticky) = (BackgroundLoopLabel::Timers, BackgroundLoopLabel::Sticky);
        with_local_recorder(&recorder, || {
            let mut parts = [LoopPart::new(timers), LoopPart::new(timers)];
            let mut other = LoopPart::new(sticky);
            assert_eq!(of(timers), (0.0, 0.0));

            for part in &mut parts {
                part.look();
                part.set_resting(true);
            }
            assert_eq!((of(timers), of(sticky)), ((2.0, 2.0), (0.0, 0.0)));

            // A second look that finds nothing doesn't count the part again.
            let [mut one, two] = parts;
            one.look();
            one.set_resting(true);
            other.look();
            other.set_resting(true);
            assert_eq!((of(timers), of(sticky)), ((3.0, 2.0), (1.0, 1.0)));

            one.look();
            one.set_resting(false);
            assert_eq!(of(timers), (4.0, 1.0));
            // Neither the part that works nor the one that rests is counted once it is gone.
            drop(one);
            assert_eq!(of(timers), (4.0, 1.0));
            drop(two);
            assert_eq!((of(timers), of(sticky)), ((4.0, 0.0), (1.0, 1.0)));
        });
    }
}
