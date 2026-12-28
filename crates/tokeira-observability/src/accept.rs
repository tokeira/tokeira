//! What a listener does after a connection that it could not accept.
//!
//! A failed accept says nothing about the next one, so it must not end a
//! listener: callers, and the platform that watches the process, would find a
//! process that runs and doesn't answer. Going on at once would be wrong too. A
//! process without a free file can't accept a connection, and its caller stays in
//! the listener's queue, so the next try fails as well. A listener that tries
//! without a pause keeps a processor busy until a file is free, and one that logs
//! each try fills the log.
//!
//! [`AcceptFailures`] is the one rule for every listener whose connections
//! Tokeira's own code accepts. The placement controller's gRPC listener isn't one
//! of them: its server library accepts for itself.

use std::{
    io,
    time::{Duration, Instant},
};

/// How long a listener waits when a connection stays in its queue: too short for
/// a caller to notice, and long enough to cost the process nothing.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

/// The shortest time between two warnings of one listener.
const WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// The connections that one listener could not accept.
#[derive(Debug)]
pub struct AcceptFailures {
    listener: String,
    /// How long the listener waits after a failure that can come again at once.
    pub(crate) retry: Duration,
    /// Attempts that failed since the last warning. One caller that waits for a
    /// free file costs ten a second.
    attempts: u64,
    warned: Option<Instant>,
}

impl AcceptFailures {
    /// None yet. `listener` names the listener in the warnings, as in "the
    /// listener on 0.0.0.0:7233".
    pub fn new(listener: impl Into<String>) -> Self {
        Self {
            listener: listener.into(),
            retry: ACCEPT_RETRY,
            attempts: 0,
            warned: None,
        }
    }

    /// Take note of `error`, the answer to an accept, and return how long the
    /// listener waits before it accepts again. The caller must end that wait when
    /// the listener stops.
    ///
    /// `None` means at once: the error was about one connection, which has left
    /// the queue. Any other failure is told in a warning, the first at once and
    /// then at most one a minute, with the attempts that failed since the last.
    pub fn note(&mut self, error: &io::Error) -> Option<Duration> {
        if of_one_connection(error) {
            tracing::debug!(%error, listener = self.listener, "a connection ended before it was accepted");
            return None;
        }
        if let Some(attempts) = self.count(Instant::now()) {
            tracing::warn!(
                %error,
                attempts,
                "{} could not accept a connection and goes on trying; until it can, it answers no \
                 new caller",
                self.listener
            );
        }
        Some(self.retry)
    }

    /// Count one more, and return how many a warning names if one is due.
    fn count(&mut self, now: Instant) -> Option<u64> {
        self.attempts += 1;
        if self
            .warned
            .is_some_and(|warned| now.duration_since(warned) < WARNING_INTERVAL)
        {
            return None;
        }
        self.warned = Some(now);
        Some(std::mem::take(&mut self.attempts))
    }
}

/// Whether `error` is about the connection that was being accepted. Its caller
/// has given up, or Linux passes on what had already gone wrong on it (accept(2),
/// "Error handling"). An error that isn't known to be one costs a short wait.
fn of_one_connection(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::TimedOut
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::NetworkDown
            | io::ErrorKind::Interrupted
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_failure_that_can_come_again_at_once_costs_a_wait() {
        let mut failures = AcceptFailures::new("the test's listener");
        for kind in [
            io::ErrorKind::ConnectionAborted,
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::HostUnreachable,
        ] {
            assert_eq!(failures.note(&kind.into()), None, "{kind}");
        }
        assert_eq!(failures.warned, None, "nobody needs to know of these");
        let no_free_file = io::Error::other("too many open files");
        assert_eq!(failures.note(&no_free_file), Some(ACCEPT_RETRY));
        assert!(failures.warned.is_some());
    }

    #[test]
    fn failures_are_told_once_a_minute() {
        let start = Instant::now();
        let mut failures = AcceptFailures::new("the test's listener");
        let mut told = Vec::new();
        for tenth in 0..1_500 {
            if let Some(number) = failures.count(start + tenth * ACCEPT_RETRY) {
                told.push((tenth, number));
            }
        }
        assert_eq!(told, [(0, 1), (600, 600), (1_200, 600)]);
    }
}
