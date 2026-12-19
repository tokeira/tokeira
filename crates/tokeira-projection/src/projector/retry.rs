//! A partition owner's retry deadlines. The log still holds the complete
//! image, so losing a deadline can only make another attempt eligible sooner.

use std::time::Duration;

use tokio::time::Instant;

use tokeira_storage::{PersistenceCapacityExhausted, ProjectionImageKey};
use uuid::Uuid;

use super::PAGE_SIZE;
use crate::metrics::{record_image_retry_overflow, record_image_retry_threshold};

// service/history/queues/executable.go:93-101,795-820 and
// common/dynamicconfig/constants.go:2860-2869 @ v1.32.0.
const RESUBMIT_ATTEMPTS: u16 = 10;
const UNEXPECTED_FAILURE_THRESHOLD: u16 = 70;

/// Retry state for one acquisition of one partition. Keep it across passes
/// and discard it on ownership change. The log alone determines what is pending.
#[derive(Debug, Default)]
pub struct ImageRetries {
    // Sorted by run, with at most one entry per run. A contiguous table
    // bounds the allocation even after repeated insertions and removals.
    attempts: Vec<Attempt>,
}

#[derive(Debug)]
struct Attempt {
    key: ProjectionImageKey,
    failures: u16,
    unexpected: u16,
    consecutive_limits: u16,
    due: Instant,
    seen: bool,
}

// One standard page covers a whole failed read. More failures indicate
// a sink outage, where pacing the partition bounds untracked retries.
// At most 48 bytes per entry costs 12 KiB per held partition, or 192 KiB
// for a node holding all 16 default partitions, plus one Vec per owner.
// Temporal pauses loading at a queue-wide count (10,000 by default).
// We keep scanning for healthy runs and pace overflow at the partition
// instead (common/dynamicconfig/constants.go:2043-2045,
// service/history/visibility_queue_factory.go:145-150 and
// service/history/queues/reader.go:441-446,531-533 @ v1.32.0).
const _: () = assert!(size_of::<Attempt>() <= 48);

pub(super) enum Retry {
    Immediate,
    Scheduled,
    Partition,
}

impl ImageRetries {
    fn index(&self, key: ProjectionImageKey) -> Result<usize, usize> {
        self.attempts
            .binary_search_by_key(&key.run_key, |a| a.key.run_key)
    }

    pub(super) fn ready(&mut self, key: ProjectionImageKey, now: Instant) -> bool {
        let Ok(index) = self.index(key) else {
            return true;
        };
        let attempt = &mut self.attempts[index];
        // A run can straddle pages. A superseded image on an earlier
        // page must never replace the newer image's failure history.
        // Workflow images and tombstones both come from storage's
        // projection_context at epoch zero. CHASM writes directly to
        // the sink. Thus for this run, key order agrees with newest_image
        // as long as the log has only that single authority epoch.
        if key != attempt.key {
            return key > attempt.key;
        }
        attempt.seen = true;
        now >= attempt.due
    }

    pub(super) fn forget(&mut self, key: ProjectionImageKey) {
        if let Ok(index) = self.index(key) {
            self.attempts.remove(index);
        }
    }

    pub(super) fn finish_pass(&mut self, complete: bool) {
        // An overlapping owner may have applied and deleted a tracked
        // image. Only a complete scan can establish that it disappeared.
        self.attempts.retain_mut(|attempt| {
            let seen = std::mem::take(&mut attempt.seen);
            seen || !complete
        });
    }

    pub(super) fn failed(
        &mut self,
        key: ProjectionImageKey,
        partition: u32,
        error: &anyhow::Error,
        now: Instant,
    ) -> Retry {
        let fresh = Attempt {
            key,
            failures: 0,
            unexpected: 0,
            consecutive_limits: 0,
            due: now,
            seen: true,
        };
        let index = match self.index(key) {
            Ok(index) => {
                if self.attempts[index].key != key {
                    self.attempts[index] = fresh;
                }
                index
            }
            Err(_) if self.attempts.len() == PAGE_SIZE => {
                // The next pass scans the same keys in order. Evicting
                // the next due entry here could reset every counter on
                // every pass during a sink outage.
                tracing::warn!(
                    ?error,
                    partition,
                    run_key = %key.run_key.0,
                    transition_seq = key.transition_seq.0,
                    "projection retry table full, backing off partition"
                );
                record_image_retry_overflow(partition);
                return Retry::Partition;
            }
            Err(index) => {
                if self.attempts.capacity() == 0 {
                    self.attempts.reserve_exact(PAGE_SIZE);
                }
                self.attempts.insert(index, fresh);
                index
            }
        };
        let attempt = &mut self.attempts[index];
        attempt.failures = attempt.failures.saturating_add(1);
        // Admission pressure is expected and has its own slower retry
        // policy (service/history/queues/executable.go:479-495,574-581,799-807,840-850 @ v1.32.0).
        let limited = error.is::<PersistenceCapacityExhausted>();
        if limited {
            attempt.consecutive_limits = attempt.consecutive_limits.saturating_add(1);
        } else {
            attempt.consecutive_limits = 0;
            attempt.unexpected = attempt.unexpected.saturating_add(1);
        }
        let delay = retry_delay(attempt.failures, attempt.consecutive_limits);
        attempt.due = now + delay;
        // Temporal marks the task for its DLQ here. Without a durable
        // handoff the log is our only repair source. Keep retrying, but
        // report crossing the threshold just once per retained attempt
        // history (service/history/queues/executable.go:367-384,613-620 @ v1.32.0).
        if !limited && attempt.unexpected == UNEXPECTED_FAILURE_THRESHOLD {
            tracing::error!(
                ?error,
                partition,
                run_key = %key.run_key.0,
                transition_seq = key.transition_seq.0,
                unexpected_failures = attempt.unexpected,
                "visibility image repeatedly failed to apply, retaining it for retry"
            );
            record_image_retry_threshold(partition);
        } else {
            tracing::warn!(
                ?error,
                partition,
                run_key = %key.run_key.0,
                transition_seq = key.transition_seq.0,
                "projection apply failed"
            );
        }
        if delay.is_zero() {
            Retry::Immediate
        } else {
            Retry::Scheduled
        }
    }
}

fn retry_delay(failures: u16, consecutive_limits: u16) -> Duration {
    // Attempts start at one and advance before resubmission. The first
    // nine failures can retry on the next pass. The tenth schedules
    // attempt eleven, so the exponent already includes those retries
    // (service/history/queues/executable.go:244,574,723-740,795-850,
    // common/util.go:69-71,84-86,250-255,275-280 @ v1.32.0).
    if failures < RESUBMIT_ATTEMPTS && consecutive_limits <= 1 {
        return Duration::ZERO;
    }
    let ordinary = jitter(1.1_f64.powi(i32::from(failures)).min(180.0));
    if consecutive_limits == 0 {
        return ordinary;
    }
    let pressure = 3.0 * 1.5_f64.powi(i32::from(consecutive_limits - 1));
    ordinary.max(jitter(pressure.min(300.0)))
}

// Jitter after capping, over the last fifth of the interval
// (common/backoff/retrypolicy.go:153-184 @ v1.32.0).
fn jitter(seconds: f64) -> Duration {
    let nanos = seconds * 1e9;
    let random = Uuid::new_v4().as_u128() as u64;
    Duration::from_nanos((0.8 * nanos) as u64 + random % (0.2 * nanos) as u64)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    use metrics::with_local_recorder;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use tracing::{Event, Level, Metadata, Subscriber, field::Field, span};

    use super::*;
    use crate::{
        metrics::{IMAGE_RETRY_OVERFLOW_TOTAL, IMAGE_RETRY_THRESHOLD_TOTAL},
        projector::tests::key,
    };

    #[test]
    fn resubmissions_count_toward_the_exponent_and_jitter_follows_the_cap() {
        for failures in 1..10 {
            assert_eq!(retry_delay(failures, 0), Duration::ZERO);
        }
        for (failures, ceiling) in [
            (10, 2.5937424601),
            (11, 2.85311670611),
            (54, 171.87194770116267),
            (55, 180.0),
            (u16::MAX, 180.0),
        ] {
            let delay = retry_delay(failures, 0);
            assert!(
                delay >= Duration::from_nanos((ceiling * 0.8e9) as u64),
                "{delay:?}"
            );
            assert!(delay < Duration::from_secs_f64(ceiling), "{delay:?}");
        }
        assert_eq!(retry_delay(1, 1), Duration::ZERO);
        assert!(
            (Duration::from_millis(3600)..Duration::from_millis(4500)).contains(&retry_delay(2, 2))
        );
        assert!(
            (Duration::from_secs(240)..Duration::from_secs(300)).contains(&retry_delay(80, 80))
        );
    }

    #[test]
    fn newer_failures_replace_older_deadlines_even_at_capacity() {
        let mut retries = ImageRetries::default();
        let now = Instant::now();
        let error = anyhow::anyhow!("failed");
        for run in 1..=PAGE_SIZE as u128 {
            retries.failed(key(run, 1), 0, &error, now);
        }
        for _ in 1..10 {
            retries.failed(key(1, 1), 0, &error, now);
        }
        let due = retries.attempts[0].due;
        assert!(!retries.ready(key(1, 1), due - Duration::from_nanos(1)));
        assert!(retries.ready(key(1, 1), due));
        assert!(retries.ready(key(1, 2), now));
        assert!(matches!(
            retries.failed(key(1, 2), 0, &error, now),
            Retry::Immediate
        ));
        assert_eq!(retries.attempts.len(), PAGE_SIZE);
        assert_eq!(retries.attempts[0].failures, 1);
        assert!(!retries.ready(key(1, 1), due));
        assert!(retries.ready(key(1, 2), now));
        retries.finish_pass(true);
        retries.finish_pass(false);
        assert_eq!(retries.attempts.len(), PAGE_SIZE);
        assert!(retries.ready(key(1, 2), now));
        retries.finish_pass(true);
        assert_eq!(retries.attempts.len(), 1);
    }

    #[test]
    fn overflow_counts_each_untracked_attempt_by_partition_only() {
        let mut retries = ImageRetries::default();
        let now = Instant::now();
        let error = anyhow::anyhow!("offline");
        let recorder = DebuggingRecorder::new();
        with_local_recorder(&recorder, || {
            for run in 1..=PAGE_SIZE as u128 {
                retries.failed(key(run, 1), 3, &error, now);
            }
            let untracked = key(PAGE_SIZE as u128 + 1, 1);
            for _ in 0..=UNEXPECTED_FAILURE_THRESHOLD {
                assert!(retries.ready(untracked, now));
                assert!(matches!(
                    retries.failed(untracked, 3, &error, now),
                    Retry::Partition
                ));
            }
            retries.forget(key(1, 1));
            assert!(matches!(
                retries.failed(untracked, 3, &error, now),
                Retry::Immediate
            ));
        });
        let counters = recorder.snapshotter().snapshot().into_vec();
        assert_eq!(counters.len(), 1);
        let metric = counters[0].0.key();
        assert_eq!(metric.name(), IMAGE_RETRY_OVERFLOW_TOTAL);
        let labels = metric
            .labels()
            .map(|label| (label.key(), label.value()))
            .collect::<Vec<_>>();
        assert_eq!(labels, [("partition_id", "3")]);
        assert_eq!(counters[0].3, DebugValue::Counter(71));
    }

    #[test]
    fn ordered_overflow_preserves_every_tracked_deadline_and_counter() {
        let mut retries = ImageRetries::default();
        let mut now = Instant::now();
        let error = anyhow::anyhow!("offline");
        for failure in 1..=11 {
            for run in 1..=PAGE_SIZE as u128 {
                let image = key(run, 1);
                assert!(retries.ready(image, now));
                let retry = retries.failed(image, 0, &error, now);
                assert_eq!(matches!(retry, Retry::Scheduled), failure >= 10);
            }
            assert!(matches!(
                retries.failed(key(PAGE_SIZE as u128 + 1, 1), 0, &error, now),
                Retry::Partition
            ));
            retries.finish_pass(true);
            assert_eq!(retries.attempts.len(), PAGE_SIZE);
            for (index, attempt) in retries.attempts.iter().enumerate() {
                assert_eq!(attempt.key, key(index as u128 + 1, 1));
                assert_eq!(attempt.unexpected, failure);
                assert_eq!(attempt.due > now, failure >= 10);
            }
            now = retries
                .attempts
                .iter()
                .map(|attempt| attempt.due)
                .max()
                .unwrap();
        }
    }

    #[derive(Clone, Default)]
    struct ErrorLog(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

    impl Subscriber for ErrorLog {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.level() == &Level::ERROR
        }

        fn event(&self, event: &Event<'_>) {
            let mut fields = BTreeMap::new();
            event.record(&mut |field: &Field, value: &dyn std::fmt::Debug| {
                fields.insert(field.name().to_owned(), format!("{value:?}"));
            });
            self.0.lock().unwrap().push(fields);
        }

        fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }
        fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
        fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
        fn enter(&self, _: &span::Id) {}
        fn exit(&self, _: &span::Id) {}
    }

    #[test]
    fn seventieth_unexpected_failure_logs_and_counts_once_and_keeps_retrying() {
        let mut retries = ImageRetries::default();
        let recorder = DebuggingRecorder::new();
        let log = ErrorLog::default();
        let image = key(9, 12);
        let mut now = Instant::now();
        tracing::subscriber::with_default(log.clone(), || {
            with_local_recorder(&recorder, || {
                for n in 1..=71 {
                    assert!(retries.ready(image, now));
                    retries.failed(image, 3, &anyhow::anyhow!("failure {n}"), now);
                    now = retries.attempts[0].due;
                    assert_eq!(log.0.lock().unwrap().len(), usize::from(n >= 70));
                    if n == 69 || n == 70 {
                        retries.failed(image, 3, &PersistenceCapacityExhausted.into(), now);
                        now = retries.attempts[0].due;
                    }
                }
            })
        });
        assert_eq!(log.0.lock().unwrap().len(), 1);
        let log = log.0.lock().unwrap();
        assert_eq!(log[0]["run_key"], image.run_key.0.to_string());
        assert_eq!(log[0]["transition_seq"], "12");
        assert_eq!(log[0]["error"], "failure 70");
        let counters = recorder.snapshotter().snapshot().into_vec();
        assert_eq!(counters.len(), 1);
        assert_eq!(counters[0].0.key().name(), IMAGE_RETRY_THRESHOLD_TOTAL);
        assert_eq!(counters[0].3, DebugValue::Counter(1));
    }
}
