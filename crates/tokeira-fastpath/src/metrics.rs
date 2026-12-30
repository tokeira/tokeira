//! The names of what the fast path measures.
//!
//! A server lists the names of all its crates when it starts, and doesn't start if one of them
//! breaks the naming rules. So a name that is used here is in [`METRIC_NAMES`] too.

use tokeira_types::MetricType;

/// Label `log`: how many bytes the log holds.
pub(crate) const LOG_TAIL_BYTES: &str = "tokeira_fastpath_log_tail_bytes";
/// Label `log`: how many segments the log holds.
pub(crate) const LOG_TAIL_SEGMENTS: &str = "tokeira_fastpath_log_tail_segments";
/// Label `log`: from the first attempt of an append until it is durable.
pub(crate) const LOG_APPEND_SECONDS: &str = "tokeira_fastpath_log_append_seconds";
/// Label `log`: from the end of an append until the next one is sent. It is only measured if
/// something was there to be sent, so a wait for work isn't in it.
pub(crate) const LOG_APPEND_PAUSE_SECONDS: &str = "tokeira_fastpath_log_append_pause_seconds";
/// Label `log`: how many changes count from this append on. A change that takes several appends
/// counts with the last one, and the others have none.
pub(crate) const LOG_APPEND_CHANGES: &str = "tokeira_fastpath_log_append_changes";
/// Label `log`: how many bytes an append adds to the log.
pub(crate) const LOG_APPEND_BYTES: &str = "tokeira_fastpath_log_append_bytes";
/// Labels `log` and `kind`: attempts of an append, and reads after them, that have failed.
pub(crate) const LOG_APPEND_FAILURES_TOTAL: &str = "tokeira_fastpath_log_append_failures_total";
/// Label `phase`: how long each part of the last start took.
pub(crate) const START_PHASE_SECONDS: &str = "tokeira_fastpath_start_phase_seconds";

/// Each name with its kind.
pub const METRIC_NAMES: &[(&str, MetricType)] = &[
    (LOG_TAIL_BYTES, MetricType::Gauge),
    (LOG_TAIL_SEGMENTS, MetricType::Gauge),
    (LOG_APPEND_SECONDS, MetricType::DurationHistogram),
    (LOG_APPEND_PAUSE_SECONDS, MetricType::DurationHistogram),
    (LOG_APPEND_CHANGES, MetricType::Histogram),
    (LOG_APPEND_BYTES, MetricType::SizeHistogram),
    (LOG_APPEND_FAILURES_TOTAL, MetricType::Counter),
    (START_PHASE_SECONDS, MetricType::Gauge),
];

#[cfg(test)]
mod tests {
    use tokeira_types::validate_metric_name;

    use super::*;

    #[test]
    fn a_server_can_list_the_names() {
        for (name, kind) in METRIC_NAMES {
            assert_eq!(validate_metric_name(name, *kind), Ok(()));
        }
    }
}
