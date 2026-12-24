//! The holder's half of a stored record's lease.
//!
//! The store decides who holds a record ([`tokeira_storage::RecordLease`]), and
//! refuses the writes of a node that has lost it. It can't call back what that
//! node has already sent elsewhere. So a holder also watches its own clock, and
//! stops sending [`RECORD_LEASE_MARGIN`] before its lease can end.
//!
//! - The clock is monotonic, and it runs on when the store can't be reached. A
//!   process that was stopped, or got no processor, finds its time gone when it goes
//!   on. A machine that was suspended may not: many clocks of this kind stand still
//!   meanwhile. What its holder then still sends is late, and only the store's refusals
//!   and the receiver's own checks stop it.
//! - The time counts from *before* the last accepted write was sent. The store
//!   starts the lease when the write reaches it, which is later, so the holder
//!   always believes in an end at or before the real one.
//! - Renewals run apart from the work, so no slow piece of it can hold one up.
//!
//! Nothing here knows what the record is or how it is stored.

use std::{
    future::{Future, pending},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context as _, Result};
use tokeira_storage::{
    LeaseClaim, RECORD_LEASE, RECORD_LEASE_MARGIN, RECORD_LEASE_RENEWAL, RecordWrite,
};
use tokio::{
    sync::watch,
    time::{Instant, sleep_until, timeout},
};

/// How long one renewal may take. With the pause below, one that gets no answer
/// is over, and the next one sent, before the holder has to stop sending. Two in
/// a row stop it.
const RENEWAL_LIMIT: Duration = Duration::from_secs(5);

/// The pause after a renewal that failed. A store that comes back finds the
/// holder within a second.
const RENEWAL_RETRY: Duration = Duration::from_secs(1);

/// How long any other call to the store may take. See [`answer`].
const ANSWER_LIMIT: Duration = Duration::from_secs(5);

/// Wait for the store's answer to `call`, for five seconds at most.
///
/// Every call goes through this that a look for records or the work on a held one
/// waits for. A connection can fall silent, and nothing below ends the wait. A look
/// would then find no record any more. The work on one would stand still while its
/// renewals go on, and no other node could take it.
///
/// No answer is an error like any other: a write may have been made.
pub async fn answer<T>(call: impl Future<Output = Result<T>>) -> Result<T> {
    timeout(ANSWER_LIMIT, call)
        .await
        .context("the store did not answer")?
}

/// One node's hold on a record, from a claim until the lease ends.
///
/// Clones share the hold. One of them runs [`Self::keep`], and the others ask
/// before they send.
#[derive(Clone, Debug)]
pub struct HeldLease {
    claim: Arc<LeaseClaim>,
    hold: Arc<watch::Sender<Hold>>,
}

#[derive(Clone, Copy, Debug)]
struct Hold {
    /// When the last write that extended the lease was sent.
    confirmed: Instant,
    /// The lease was lost, given up or allowed to run out.
    ended: bool,
}

impl Hold {
    fn may_send(&self, now: Instant) -> bool {
        !self.ended && now < self.end() - RECORD_LEASE_MARGIN.unsigned_abs()
    }

    fn end(&self) -> Instant {
        self.confirmed + RECORD_LEASE.unsigned_abs()
    }
}

impl HeldLease {
    /// Hold the lease that `claim` won. `sent` is the time before the claim was
    /// sent, not the time its answer came.
    pub fn new(claim: LeaseClaim, sent: Instant) -> Self {
        let hold = Hold {
            confirmed: sent,
            ended: false,
        };
        Self {
            claim: Arc::new(claim),
            hold: Arc::new(watch::Sender::new(hold)),
        }
    }

    /// What every write under this lease names.
    pub fn claim(&self) -> &LeaseClaim {
        &self.claim
    }

    /// Record that a write sent at `sent` extended the lease. A lease that has
    /// ended stays ended: its holder has let go of the work.
    pub fn confirm(&self, sent: Instant) {
        self.hold.send_if_modified(|hold| {
            let later = !hold.ended && sent > hold.confirmed;
            if later {
                hold.confirmed = sent;
            }
            later
        });
    }

    /// Let go, because the lease was lost or given up, or the work is over.
    pub fn end(&self) {
        self.hold
            .send_if_modified(|hold| !std::mem::replace(&mut hold.ended, true));
    }

    /// Whether something sent now would arrive while the lease still stands.
    /// Ask right before sending, with no wait in between.
    pub fn may_send(&self) -> bool {
        self.hold.borrow().may_send(Instant::now())
    }

    /// Wait until sending is allowed. `false` means that it never will be again.
    ///
    /// A holder whose renewals fail stops here for the last part of its lease. It
    /// goes on where it was if one succeeds in time.
    pub async fn wait_to_send(&self) -> bool {
        tokio::select! {
            biased;
            () = self.ended() => false,
            () = self.sendable() => true,
        }
    }

    /// Wait until the lease has ended, by an answer from the store or by this
    /// node's clock.
    pub async fn ended(&self) {
        let mut holds = self.hold.subscribe();
        loop {
            let hold = *holds.borrow_and_update();
            if hold.ended {
                return;
            }
            tokio::select! {
                biased;
                () = changed(&mut holds) => {}
                () = sleep_until(hold.end()) => {
                    // A renewal may have been accepted at this very moment.
                    self.hold.send_if_modified(|hold| {
                        let over = !hold.ended && Instant::now() >= hold.end();
                        hold.ended |= over;
                        over
                    });
                }
            }
        }
    }

    async fn sendable(&self) {
        let mut holds = self.hold.subscribe();
        while !holds.borrow_and_update().may_send(Instant::now()) {
            changed(&mut holds).await;
        }
    }

    /// Renew the lease every [`RECORD_LEASE_RENEWAL`] until it ends. Any other
    /// write that extends it, if [`Self::confirm`] was told, puts the next
    /// renewal off.
    ///
    /// Run this as a task of its own. `renew` sends one renewal; an error or no
    /// answer leaves open whether it arrived, and it is sent again.
    pub async fn keep<T, F>(&self, mut renew: impl FnMut() -> F)
    where
        F: Future<Output = Result<RecordWrite<T>>>,
    {
        let renewals = async {
            let mut retry_at = Instant::now();
            loop {
                let due = self.hold.borrow().confirmed + RECORD_LEASE_RENEWAL.unsigned_abs();
                let due = due.max(retry_at);
                if Instant::now() < due {
                    sleep_until(due).await;
                    continue;
                }
                let sent = Instant::now();
                match timeout(RENEWAL_LIMIT, renew()).await {
                    Ok(Ok(RecordWrite::Applied(_))) => self.confirm(sent),
                    Ok(Ok(RecordWrite::Conflict | RecordWrite::NotFound)) => return self.end(),
                    Ok(Err(error)) => {
                        tracing::warn!(%error, claim = ?self.claim, "a lease renewal failed");
                        retry_at = Instant::now() + RENEWAL_RETRY;
                    }
                    Err(_) => {
                        tracing::warn!(claim = ?self.claim, "a lease renewal got no answer");
                        retry_at = Instant::now() + RENEWAL_RETRY;
                    }
                }
            }
        };
        tokio::select! {
            biased;
            () = self.ended() => {}
            () = renewals => {}
        }
    }
}

/// The sender lives as long as the lease that is waited on, so an error here
/// can't happen. If it did, waiting forever would be the safe answer: a caller
/// then never sends, and its deadline still ends the wait.
async fn changed(holds: &mut watch::Receiver<Hold>) {
    if holds.changed().await.is_err() {
        pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use anyhow::anyhow;
    use tokio::time::{advance, sleep};

    use super::*;

    fn held() -> HeldLease {
        let claim = LeaseClaim {
            owner: "a".into(),
            epoch: 1,
        };
        HeldLease::new(claim, Instant::now())
    }

    const fn seconds(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
    }

    #[tokio::test(start_paused = true)]
    async fn sending_stops_ten_seconds_before_the_lease_ends() {
        let lease = held();
        advance(seconds(20) - Duration::from_millis(1)).await;
        assert!(lease.may_send());
        advance(Duration::from_millis(1)).await;
        assert!(!lease.may_send());

        // One second before the end, a renewal sent a second earlier succeeds.
        advance(seconds(9)).await;
        lease.confirm(Instant::now() - seconds(1));
        assert!(lease.may_send());
        assert!(lease.wait_to_send().await);
    }

    #[tokio::test(start_paused = true)]
    async fn the_deadline_counts_from_before_the_write_was_sent() {
        let sent = Instant::now();
        // The answer to the claim takes eight seconds.
        advance(seconds(8)).await;
        let lease = HeldLease::new(held().claim().clone(), sent);
        advance(seconds(12)).await;
        assert!(!lease.may_send());

        // Two writes answered out of order: the later one counts.
        lease.confirm(sent + seconds(15));
        lease.confirm(sent + seconds(11));
        advance(seconds(14)).await;
        assert!(lease.may_send());
        advance(seconds(1)).await;
        assert!(!lease.may_send());
    }

    #[tokio::test(start_paused = true)]
    async fn a_holder_the_store_never_answers_lets_go_when_the_lease_ends() {
        let lease = held();
        let start = Instant::now();
        // Every renewal hangs.
        tokio::join!(lease.keep(pending::<Result<RecordWrite<()>>>), async {
            sleep(seconds(21)).await;
            assert!(!lease.wait_to_send().await);
            assert_eq!(start.elapsed().as_secs(), 30);
        });
        assert_eq!(start.elapsed().as_secs(), 30);
        // An answer that comes now is too late: the work has been dropped.
        lease.confirm(Instant::now());
        assert!(!lease.may_send());
    }

    /// Runs `keep` against a store that answers renewals from `answers` and then
    /// accepts them all, for `length`. Returns when each was sent, and the longest
    /// time during which sending was not allowed.
    async fn keep_for(
        lease: &HeldLease,
        length: Duration,
        answers: Vec<fn() -> Option<Result<RecordWrite<()>>>>,
    ) -> (Vec<u64>, Duration) {
        let start = Instant::now();
        let sent = Mutex::new(Vec::new());
        let next = AtomicUsize::new(0);
        let renew = || {
            sent.lock().unwrap().push(start.elapsed().as_secs());
            let answer = match answers.get(next.fetch_add(1, Ordering::SeqCst)) {
                Some(answer) => answer(),
                None => Some(Ok(RecordWrite::Applied(()))),
            };
            async move {
                match answer {
                    Some(answer) => answer,
                    None => pending().await,
                }
            }
        };
        let work = async {
            let mut longest = Duration::ZERO;
            let mut last = Instant::now();
            while start.elapsed() < length && lease.wait_to_send().await {
                longest = longest.max(last.elapsed());
                sleep(Duration::from_millis(100)).await;
                last = Instant::now();
            }
            lease.end();
            longest
        };
        let ((), longest) = tokio::join!(lease.keep(renew), work);
        (sent.into_inner().unwrap(), longest)
    }

    #[tokio::test(start_paused = true)]
    async fn renewals_every_ten_seconds_keep_a_lease_through_long_work() {
        let (sent, longest) = keep_for(&held(), seconds(95), Vec::new()).await;
        assert_eq!(sent, [10, 20, 30, 40, 50, 60, 70, 80, 90]);
        assert_eq!(longest, Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_answer_does_not_lengthen_the_hold() {
        let lease = held();
        let start = Instant::now();
        let sent = Mutex::new(Vec::new());
        let renew = || {
            sent.lock().unwrap().push(start.elapsed().as_secs());
            async {
                sleep(seconds(4)).await;
                Ok(RecordWrite::Applied(()))
            }
        };
        tokio::join!(lease.keep(renew), async {
            sleep(seconds(35)).await;
            lease.end();
        });
        assert_eq!(sent.into_inner().unwrap(), [10, 20, 30]);
    }

    #[tokio::test(start_paused = true)]
    async fn one_renewal_without_an_answer_costs_nothing_and_two_pause_the_work() {
        let (sent, longest) = keep_for(&held(), seconds(30), vec![|| None]).await;
        assert_eq!(sent, [10, 16, 26]);
        assert_eq!(longest, Duration::ZERO);

        // The second gives up at 21 and the third succeeds at 22, so nothing is
        // sent from 20 until then.
        let (sent, longest) = keep_for(&held(), seconds(30), vec![|| None, || None]).await;
        assert_eq!(sent, [10, 16, 22]);
        assert_eq!(longest.as_millis().div_ceil(1000), 2, "{longest:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_renewal_that_fails_is_sent_again_within_a_second() {
        let fail: fn() -> Option<Result<RecordWrite<()>>> = || Some(Err(anyhow!("unreachable")));
        let (sent, longest) = keep_for(&held(), seconds(25), vec![fail, fail]).await;
        assert_eq!(sent, [10, 11, 12, 22]);
        assert_eq!(longest, Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_renewal_ends_the_hold_at_once() {
        let refusals: [fn() -> Option<Result<RecordWrite<()>>>; 2] = [
            || Some(Ok(RecordWrite::Conflict)),
            || Some(Ok(RecordWrite::NotFound)),
        ];
        for refusal in refusals {
            let lease = held();
            let start = Instant::now();
            let (sent, _) = keep_for(&lease, seconds(60), vec![refusal]).await;
            assert_eq!(sent, [10]);
            assert!(!lease.may_send());
            assert!(start.elapsed() < seconds(11));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn another_write_puts_the_next_renewal_off() {
        let lease = held();
        let commits = async {
            sleep(seconds(6)).await;
            lease.confirm(Instant::now());
        };
        let ((sent, _), ()) = tokio::join!(keep_for(&lease, seconds(20), Vec::new()), commits);
        assert_eq!(sent, [16]);
    }
}
