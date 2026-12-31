//! A limit for the store's answer that leaves out the wait for a connection.
//!
//! A connection can fall silent without an error, so a caller that must not
//! wait on it for ever sets a limit. The call may first have to stand in line
//! for a connection, though, and how long that takes says nothing about the
//! store. A caller that gave up its place would only have to stand in line again
//! behind the others. So the clock of [`answer_within`] stands still while its
//! call waits in line.
//!
//! A caller that wants no answer any more has no reason to stand there, and
//! [`answer_unless`] takes its call out of the line.
//!
//! The limit belongs to the caller and the line to the store, and neither passes
//! anything to the other: the store marks its waits with `stand_in_line`, and the
//! mark reaches the limit through the task that both run in. A wait in another
//! task counts as the store's time.

use std::{
    future::{pending, poll_fn},
    pin::pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::Poll,
    time::Duration,
};

use tokio::time::{Instant, sleep};

/// DSQL fails a transaction that has run this long. So a commit whose answer was
/// lost is applied by then or never.
pub const DSQL_MAX_TRANSACTION: time::Duration = time::Duration::minutes(5);

tokio::task_local! {
    /// The time in line of the call that runs in this task, if it has a limit.
    static IN_LINE: Arc<TimeInLine>;
}

/// How long one call has waited for its connections.
#[derive(Debug, Default)]
struct TimeInLine(Mutex<Waits>);

#[derive(Debug, Default)]
struct Waits {
    /// All the waits that have ended.
    over: Duration,
    /// When the wait that goes on began. There is one at most: an operation that
    /// waited for a second connection while it had one could wait on itself.
    since: Option<Instant>,
}

impl TimeInLine {
    fn lock(&self) -> MutexGuard<'_, Waits> {
        // Nothing panics while it holds the lock.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A wait for a connection, until it is dropped.
#[cfg(any(test, feature = "dsql"))]
#[derive(Debug)]
pub(crate) struct Standing(Arc<TimeInLine>);

#[cfg(any(test, feature = "dsql"))]
impl Drop for Standing {
    fn drop(&mut self) {
        let mut waits = self.0.lock();
        if let Some(since) = waits.since.take() {
            waits.over += since.elapsed();
        }
    }
}

/// Mark that this task's call waits for a connection from here until the mark is
/// dropped, however the wait ends. `None` if the call has no limit.
#[cfg(any(test, feature = "dsql"))]
pub(crate) fn stand_in_line() -> Option<Standing> {
    let in_line = IN_LINE.try_with(Arc::clone).ok()?;
    in_line.lock().since = Some(Instant::now());
    Some(Standing(in_line))
}

/// What `call` answers, or `None` once the store has had `limit` to answer it.
/// The time in which the call waits in line for a connection doesn't count, and
/// has no limit here.
///
/// The call is dropped at its limit. Whether it has taken effect, or still will,
/// is unknown then, as for a call whose answer was lost with its connection.
pub async fn answer_within<T>(limit: Duration, call: impl Future<Output = T>) -> Option<T> {
    answer_unless(limit, call, pending()).await.ok()
}

/// Why a call that [`answer_unless`] watches has no answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unanswered {
    /// The store has had its time.
    Silent,
    /// Nobody wanted the answer any more while the call stood in line.
    LeftLine,
}

/// As [`answer_within`], for a call whose answer nobody wants any more once
/// `unwanted` ends.
///
/// The call then leaves the line that it stands in, or a later one as soon as it
/// comes to it. It is dropped there. It has no connection at that point, so no
/// transaction of it is cut short, and what it did over an earlier connection
/// stands. A call that has a connection keeps it until its answer or its limit,
/// because it may be in the middle of a transaction.
pub async fn answer_unless<T>(
    limit: Duration,
    call: impl Future<Output = T>,
    unwanted: impl Future<Output = ()>,
) -> Result<T, Unanswered> {
    let in_line = Arc::new(TimeInLine::default());
    let began = Instant::now();
    let mut call = pin!(IN_LINE.scope(Arc::clone(&in_line), call));
    let mut unwanted = pin!(unwanted);
    let mut limit_reached = pin!(sleep(limit));
    poll_fn(|cx| {
        // Before the call has its turn: its connection may have come at the same
        // moment, and it would begin a transaction on it. Dropped here, it
        // passes the connection on to the next in turn.
        if in_line.lock().since.is_some() && unwanted.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(Unanswered::LeftLine));
        }
        if let Poll::Ready(answer) = call.as_mut().poll(cx) {
            return Poll::Ready(Ok(answer));
        }
        let ends = {
            let waits = in_line.lock();
            if waits.since.is_some() {
                // A wait begins and ends only while the call is polled, so the
                // clock needs no look before the next time.
                None
            } else {
                Some(began + limit + waits.over)
            }
        };
        let Some(ends) = ends else {
            return unwanted
                .as_mut()
                .poll(cx)
                .map(|()| Err(Unanswered::LeftLine));
        };
        if limit_reached.deadline() != ends {
            limit_reached.as_mut().reset(ends);
        }
        limit_reached
            .as_mut()
            .poll(cx)
            .map(|()| Err(Unanswered::Silent))
    })
    .await
}

#[cfg(test)]
mod tests {
    use tokio::time::timeout;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(30);
    const LINE: Duration = Duration::from_secs(60);

    async fn stand(time: Duration) {
        let _standing = stand_in_line();
        sleep(time).await;
    }

    /// The answer of `call` within [`LIMIT`], and how long that took.
    async fn answer<T>(call: impl Future<Output = T>) -> (Option<T>, Duration) {
        let began = Instant::now();
        let answer = answer_within(LIMIT, call).await;
        (answer, began.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_in_line_does_not_count() {
        let work = Duration::from_secs(12);
        let (answered, took) = answer(async {
            for _ in 0..2 {
                stand(LINE).await;
                sleep(work).await;
            }
            "done"
        })
        .await;
        assert_eq!(answered, Some("done"));
        assert_eq!(took, 2 * (LINE + work));
    }

    #[tokio::test(start_paused = true)]
    async fn the_store_has_the_same_time_before_and_after_a_wait() {
        let before = Duration::from_secs(12);
        let (answered, took) = answer(async {
            sleep(before).await;
            stand(LINE).await;
            pending::<()>().await;
        })
        .await;
        assert_eq!(answered, None);
        assert_eq!(took, LINE + LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_that_is_given_up_is_over() {
        let (answered, took) = answer(async {
            assert!(timeout(LINE, stand(2 * LINE)).await.is_err());
            pending::<()>().await;
        })
        .await;
        assert_eq!(answered, None);
        assert_eq!(took, LINE + LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_that_never_waits_has_its_limit() {
        let (answered, took) = answer(pending::<()>()).await;
        assert_eq!(answered, None);
        assert_eq!(took, LIMIT);
        assert!(stand_in_line().is_none());
    }

    /// The end of `call`, whose answer nobody wants after `wanted`, and how long
    /// that took.
    async fn answer_wanted_for<T>(
        wanted: Duration,
        call: impl Future<Output = T>,
    ) -> (Result<T, Unanswered>, Duration) {
        let began = Instant::now();
        let answer = answer_unless(LIMIT, call, sleep(wanted)).await;
        (answer, began.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn an_unwanted_call_leaves_the_line_at_once() {
        let wanted = Duration::from_secs(12);
        let (answered, took) = answer_wanted_for(wanted, stand(LINE)).await;
        assert_eq!((answered, took), (Err(Unanswered::LeftLine), wanted));
    }

    #[tokio::test(start_paused = true)]
    async fn an_unwanted_call_with_a_connection_goes_on_but_not_into_another_line() {
        let (wanted, work) = (Duration::from_secs(12), Duration::from_secs(20));
        let (answered, took) = answer_wanted_for(wanted, sleep(work)).await;
        assert_eq!((answered, took), (Ok(()), work));

        let again = async {
            sleep(work).await;
            stand(LINE).await;
        };
        let (answered, took) = answer_wanted_for(wanted, again).await;
        assert_eq!((answered, took), (Err(Unanswered::LeftLine), work));

        let (answered, took) = answer_wanted_for(wanted, pending::<()>()).await;
        assert_eq!((answered, took), (Err(Unanswered::Silent), LIMIT));
    }

    /// The end of its line would let the call begin a transaction.
    #[tokio::test(start_paused = true)]
    async fn an_unwanted_call_does_not_begin_when_its_turn_comes_at_the_same_moment() {
        let began = &std::cell::Cell::new(false);
        let call = async {
            stand(LINE).await;
            began.set(true);
        };
        let (answered, took) = answer_wanted_for(LINE, call).await;
        assert_eq!((answered, took), (Err(Unanswered::LeftLine), LINE));
        assert!(!began.get());
    }
}
