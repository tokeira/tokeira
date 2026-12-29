//! Until when a claim counts as this process's alone, and what the claim's task reports
//! for it.
//!
//! The task runs on virtual time here, and the confirmed claim reads the machine's clock.
//! So a test of the task compares moments of the machine's clock that it took itself.

use proptest::prelude::*;
use tokeira_storage::dsql::OwnershipAdmissionState;

use super::{
    test_row::{Failure, TestRow},
    *,
};

const LEASE: StdDuration = OWNER_LEASE_DURATION.unsigned_abs();

fn boot(millis: u64) -> BootInstant {
    BootInstant(StdDuration::from_millis(millis))
}

fn open_gate() -> OwnershipAdmissionGate {
    OwnershipAdmissionGate::new(OwnershipAdmissionState::Open)
}

/// Wait until the claim's task has sent `count` renewals and has dealt with the last one's
/// answer, after which it always publishes its phase.
///
/// The paused clock goes from each moment that the task waits for to the next one
/// meanwhile, so a renewal that comes too early is noted with its own time.
async fn renewals(count: usize, node: &mut NodeClaim, row: &TestRow) {
    let sent = |_: &Phase| row.renewals_sent().len() >= count;
    node.phase.wait_for(sent).await.expect("the task goes on");
}

/// When the last request was sent that `claim` counts from.
fn counted_from(claim: &ConfirmedClaim) -> Option<BootInstant> {
    let until = StdDuration::from_nanos(claim.until.load(Ordering::Relaxed));
    (!until.is_zero()).then(|| BootInstant(until - (LEASE - LEASE / 10)))
}

#[test]
fn a_claim_holds_for_nine_tenths_of_its_lease() {
    let claim = ConfirmedClaim::default();
    assert!(!claim.holds(), "nothing is confirmed yet");
    for (lease, holds_for) in [(60_000, 54_000), (6_000, 5_400)] {
        claim.confirmed(boot(1_000), StdDuration::from_millis(lease));
        assert!(claim.holds_at(boot(1_000 + holds_for - 1)));
        assert!(!claim.holds_at(boot(1_000 + holds_for)));
    }
    claim.ended();
    assert!(!claim.holds_at(boot(1_000)));
    claim.confirmed(boot(1_000), LEASE);
    assert!(
        claim.holds_at(boot(1_000)),
        "only an abandoned claim ends for good"
    );
}

/// The other tests give the moments themselves. Here the clock has to end a claim.
#[test]
fn the_clock_goes_on() {
    let first = BootInstant::now();
    let claim = ConfirmedClaim::default();
    claim.confirmed(first, LEASE);
    assert!(claim.holds());

    let brief = StdDuration::from_micros(1);
    claim.confirmed(first, brief);
    let began = Instant::now();
    while claim.holds() {
        assert!(began.elapsed() < LEASE, "the clock stands still");
        std::hint::spin_loop();
    }
    assert!(first < BootInstant::now());
}

/// What becomes of one renewal, in milliseconds.
#[derive(Clone, Debug)]
struct Renewal {
    /// From the last answer until it is sent. A sleep of the machine counts too.
    pause: u64,
    /// From then until the database carries it out.
    there: u64,
    /// From then until its answer comes.
    back: u64,
    answered: bool,
}

fn renewal() -> impl Strategy<Value = Renewal> {
    let delay = || prop_oneof![4 => 0_u64..200, 1 => 0_u64..70_000];
    (delay(), delay(), delay(), prop::bool::weighted(0.7)).prop_map(
        |(pause, there, back, answered)| Renewal {
            pause,
            there,
            back,
            answered,
        },
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]

    // Feature: fast-path, Property 6: the claim never holds when another process could have taken the store
    #[test]
    fn a_claim_holds_only_while_nobody_else_can_take_the_store(
        renewals in prop::collection::vec(renewal(), 0..20),
    ) {
        let claim = ConfirmedClaim::default();
        // The database's clock is a tenth faster than this machine's.
        let lease_here = u64::try_from(LEASE.as_millis()).unwrap() * 10 / 11;
        let mut now = 0;
        // Until when the database refuses everybody else.
        let mut expires = lease_here;
        claim.confirmed(boot(now), LEASE);
        for Renewal { pause, there, back, answered } in renewals {
            prop_assert!(!claim.holds_at(boot(expires)));
            let sent = now + pause;
            let carried_out = sent + there;
            now = carried_out + back;
            if carried_out >= expires {
                // Another process may have the store by then.
                prop_assert!(!claim.holds_at(boot(carried_out)));
                if answered {
                    claim.ended();
                    prop_assert!(!claim.holds_at(boot(now)));
                }
                break;
            }
            expires = carried_out + lease_here;
            if answered {
                claim.confirmed(boot(sent), LEASE);
                prop_assert_eq!(claim.holds_at(boot(now)), there + back < 54_000);
            }
        }
        prop_assert!(!claim.holds_at(boot(expires)));
    }
}

#[tokio::test(start_paused = true)]
async fn each_renewal_that_worked_counts_from_before_it_was_sent() {
    let row = TestRow::default();
    let started = BootInstant::now();
    let began = tokio::time::Instant::now();
    let mut node = row.claim(&open_gate());
    let acquired = counted_from(&node.confirmed).expect("the acquisition counts");
    assert!((started..=BootInstant::now()).contains(&acquired));

    let mut last = acquired;
    let mut due = Vec::new();
    for renewed in 1..=3 {
        renewals(renewed, &mut node, &row).await;
        due.push(OWNER_RENEW_INTERVAL.unsigned_abs() * renewed as u32);
        assert_eq!(row.renewals_since(began), due);
        let counted = counted_from(&node.confirmed).expect("the claim is held");
        assert!(last < counted && counted <= row.renewals_sent()[renewed - 1]);
        last = counted;
    }
    node.shut_down().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_renewal_that_failed_leaves_the_claim_to_run_out() {
    let row = TestRow::default();
    let began = tokio::time::Instant::now();
    let mut node = row.claim(&open_gate());
    let acquired = counted_from(&node.confirmed);
    row.lose_renewals();
    renewals(2, &mut node, &row).await;
    let first = OWNER_RENEW_INTERVAL.unsigned_abs();
    assert_eq!(
        row.renewals_since(began),
        [first, first + RENEW_RETRY_INTERVAL]
    );
    assert_eq!(counted_from(&node.confirmed), acquired);
}

/// The gate closes 14 seconds before the claim runs out by itself. Whoever hears of the
/// loss must not find the claim confirmed until then.
#[tokio::test(start_paused = true)]
async fn a_claim_that_nothing_confirmed_in_time_holds_no_more() {
    let row = TestRow::default();
    let mut node = row.claim(&open_gate());
    row.lose_renewals();
    assert!(node.confirmed.holds());
    assert_eq!(node.lost().await, Loss::Unconfirmed);
    assert_eq!(counted_from(&node.confirmed), None);
}

#[tokio::test(start_paused = true)]
async fn a_claim_that_another_process_took_holds_no_more() {
    let row = TestRow::default();
    let mut node = row.claim(&open_gate());
    row.give_away();
    assert_eq!(node.lost().await, Loss::Fenced);
    assert_eq!(counted_from(&node.confirmed), None);
}

/// The claim's task is told to stop, but it can be in the middle of a renewal that
/// succeeds. Whoever gave the claim up answers nothing from memory any more, whatever that
/// renewal says.
#[tokio::test(start_paused = true)]
async fn a_claim_that_was_abandoned_holds_no_more() {
    let row = TestRow::default();
    let mut node = row.claim(&open_gate());
    let confirmed = Arc::clone(&node.confirmed);
    assert!(confirmed.holds());
    node.abandon();
    assert!(!confirmed.holds(), "right after it, before the task runs");
    // A check that overlaps with this could still use a deadline that a renewal leaves
    // behind, so the value itself has to stay.
    let until = || confirmed.until.load(Ordering::Relaxed);
    confirmed.confirmed(BootInstant::now(), LEASE);
    assert_eq!(
        until(),
        ConfirmedClaim::GIVEN_UP,
        "a renewal was on its way"
    );
    // The task can still tell its phase, too. That isn't a way back for a renewal either.
    confirmed.ended();
    assert_eq!(until(), ConfirmedClaim::GIVEN_UP, "the task told its end");
    confirmed.confirmed(BootInstant::now(), LEASE);
    assert!(!confirmed.holds(), "a renewal came after the end");
}

/// Nobody can take the store while this process still renews its claim, so memory answers
/// until the work that was admitted has ended.
#[tokio::test(start_paused = true)]
async fn a_claim_holds_while_an_ordinary_drain_goes_on() {
    let row = TestRow::default();
    let gate = open_gate();
    let mut node = row.claim(&gate);
    let confirmed = Arc::clone(&node.confirmed);
    row.watch(&confirmed);
    let acquired = counted_from(&confirmed);
    let work = gate.admit().expect("the node serves");
    node.stop.cancel();
    renewals(1, &mut node, &row).await;
    assert_eq!(node.phase(), Phase::Draining);
    assert!(confirmed.holds());
    assert!(counted_from(&confirmed) > acquired);
    drop(work);
    node.shut_down().await.unwrap();
    assert_eq!(row.held_at_release(), [false]);
    assert!(!confirmed.holds());
}

/// The next process may have the store before the answer to a release comes, and also if
/// none comes. So nothing holds any more once a release is on its way, and a renewal
/// between two attempts doesn't bring it back.
#[tokio::test(start_paused = true)]
async fn a_claim_ends_before_its_release_is_sent() {
    for failures in [
        vec![],
        vec![Failure::Conflict; 2],
        vec![Failure::AnswerLost],
        vec![Failure::Unreachable; 100],
    ] {
        let tried = failures.len().min(2);
        let row = TestRow::failing(failures);
        let node = row.claim(&open_gate());
        let confirmed = Arc::clone(&node.confirmed);
        row.watch(&confirmed);
        assert!(confirmed.holds());
        node.shut_down().await.unwrap();
        let held = row.held_at_release();
        assert!(held.len() > tried, "{held:?}");
        assert!(held.iter().all(|held| !held), "{held:?}");
        assert!(!confirmed.holds());
    }
}
