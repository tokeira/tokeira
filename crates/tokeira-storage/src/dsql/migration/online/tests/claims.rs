//! Hand-driven interleavings of standalone starts, fleet offers and
//! earlier claim writers. A paused transaction publishes only at commit.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::{
    dsql::{
        ControlLeaseAcquireOutcome as Outcome, OWNER_LEASE_DURATION, TOKEIRAD_IDENTITY,
        control_lease::ownership::{
            ClaimsLook, Row, UnansweredTake, decide_look, decide_take, fences, take_locked,
            version_number,
        },
        previous_release,
        run_repository::{LeaseUpgrade, check_prefix},
    },
    lease::FAR_EXPIRY,
    lease_model::{Op, Step},
};

fn cluster(index: usize) -> ControlLeaseClusterIdentity {
    let id = if index == 0 {
        TOKEIRAD_IDENTITY
    } else {
        "cluster"
    };
    ControlLeaseClusterIdentity {
        cluster_id: id.into(),
        cluster_arn: id.into(),
    }
}

fn insert(rows: &mut Rows, index: usize, now: OffsetDateTime) {
    rows[index].get_or_insert_with(|| Row {
        cluster: cluster(index),
        owner: None,
        holder_release: None,
        fence: 0,
        expires_at: now,
        held_until: None,
        version: None,
    });
}

fn write_hold(row: &mut Row, expiry: OffsetDateTime) {
    if row.version.is_some() {
        row.held_until = Some(expiry);
    } else {
        row.expires_at = expiry;
    }
}

fn take(
    rows: &mut Rows,
    index: usize,
    owner: &str,
    now: OffsetDateTime,
    old: bool,
) -> Result<(Outcome, OwnershipClaim), ControlLeaseError> {
    let name = NAMES[index];
    let outcome = if old {
        previous_release::claim_outcome(rows[index].as_ref().unwrap(), &cluster(index), now)?
    } else {
        decide_take(rows, name, &cluster(index), None, now)?.0
    };
    let row = rows[index].as_mut().unwrap();
    row.fence += 1;
    row.owner = Some(owner.into());
    row.cluster = cluster(index);
    if old {
        row.expires_at = now + OWNER_LEASE_DURATION;
    } else {
        row.holder_release = Some("1.0.0".into());
        write_hold(row, now + OWNER_LEASE_DURATION);
    }
    Ok((
        outcome,
        OwnershipClaim {
            name: name.into(),
            owner: owner.into(),
            fence: row.fence,
        },
    ))
}

fn finish_hold(
    row: &mut Row,
    proof: &OwnershipClaim,
    now: OffsetDateTime,
    release: bool,
    old: bool,
) {
    if row.owner.as_ref() != Some(&proof.owner) || row.fence != proof.fence {
        return;
    }
    if old {
        if release {
            row.owner = None;
            row.expires_at = now;
        } else if row.expires_at > now {
            row.expires_at = now + OWNER_LEASE_DURATION;
        }
    } else if release {
        row.holder_release = None;
        row.owner = row.version.map(|_| "released".into());
        write_hold(
            row,
            if row.version.is_some() {
                FREE_SINCE
            } else {
                now
            },
        );
    } else if row.expiry() > now {
        write_hold(row, now + OWNER_LEASE_DURATION);
    }
}

#[test]
fn a_successor_that_came_and_went_between_looks_prevents_a_return() {
    let now = served().borrow().now();
    for index in 0..2 {
        let mut rows = [None, None];
        insert(&mut rows, 0, now);
        let (_, old) = take(&mut rows, 0, "old", now, false).unwrap();
        finish_hold(rows[0].as_mut().unwrap(), &old, now, true, false);
        let released = fences(&rows);
        let returning =
            |rows: &Rows| take_locked(rows, NAMES[0], &cluster(0), None, Some(released), now);
        assert_eq!(looked(&rows, 0, None, now).unwrap(), ClaimsLook::Free);
        insert(&mut rows, index, now);
        assert!(returning(&rows).is_ok());
        let (_, next) = take(&mut rows, index, "next", now, false).unwrap();
        finish_hold(rows[index].as_mut().unwrap(), &next, now, true, false);
        assert_eq!(looked(&rows, 0, None, now).unwrap(), ClaimsLook::Free);
        assert!(matches!(
            returning(&rows),
            Err(ControlLeaseError::TakenSinceRelease)
        ));
    }
}

#[test]
fn marks_preserve_the_renewing_owner_and_allow_a_clean_release() {
    let now = served().borrow().now();
    let mut rows = [None, None];
    insert(&mut rows, 0, now);
    let (_, own) = take(&mut rows, 0, "node", now, false).unwrap();
    let expiry = now + OWNER_LEASE_DURATION;
    for invalid in [
        OwnershipClaim {
            fence: 2,
            ..own.clone()
        },
        OwnershipClaim {
            owner: "other".into(),
            ..own.clone()
        },
        OwnershipClaim {
            name: NAMES[1].into(),
            ..own.clone()
        },
    ] {
        assert!(matches!(
            decide_marks(&rows, Some(&invalid), now),
            Err(Error::Fenced)
        ));
    }
    assert!(matches!(
        decide_marks(&rows, Some(&own), expiry),
        Err(Error::Fenced)
    ));
    assert!(
        matches!(decide_marks(&rows, None, now), Err(Error::ClaimHeld { wait_until, .. }) if wait_until == expiry)
    );
    let mut marked = decide_marks(&rows, Some(&own), now).unwrap().map(Some);
    let row = marked[0].as_mut().unwrap();
    assert_eq!(row.held_until, Some(expiry));
    finish_hold(row, &own, now + DbDuration::SECOND, false, false);
    assert_eq!(row.held_until, Some(expiry + DbDuration::SECOND));
    assert_eq!(row.expires_at, FAR_EXPIRY);
    finish_hold(row, &own, now, true, false);
    assert_eq!(
        (row.expires_at, row.held_until),
        (FAR_EXPIRY, Some(FREE_SINCE))
    );
    assert_eq!(row.owner.as_deref(), Some("released"));
    assert_eq!(
        take(&mut marked, 1, "engine", now, false).unwrap().0,
        Outcome::Clean
    );
    assert_eq!(marked[1].as_ref().unwrap().cluster, cluster(1));
}

#[test]
fn a_listener_leaves_the_inserted_embedded_identity_for_the_first_engine() {
    let now = served().borrow().now();
    let mut rows = decide_marks(&[None, None], None, now).unwrap().map(Some);
    let (_, proof) = take(&mut rows, 0, "node", now, false).unwrap();
    assert!(rows[1].as_ref().unwrap().cluster.cluster_id.is_empty());
    assert!(matches!(
        take(&mut rows, 1, "engine", now, false),
        Err(ControlLeaseError::Busy { .. })
    ));
    finish_hold(rows[0].as_mut().unwrap(), &proof, now, true, false);
    take(&mut rows, 1, "engine", now, false).unwrap();
    assert_eq!(rows[1].as_ref().unwrap().cluster, cluster(1));
    assert!(matches!(
        decide_take(&rows, NAMES[1], &cluster(0), None, now),
        Err(ControlLeaseError::ClusterIdentityMismatch)
    ));
}

#[test]
fn cross_kind_expiry_observes_the_remaining_transaction_lifetime() {
    let now = served().borrow().now();
    for minutes in [4, 5, 6] {
        let mut rows = [None, None];
        insert(&mut rows, 0, now);
        insert(&mut rows, 1, now);
        take(
            &mut rows,
            1,
            "old",
            now - DbDuration::minutes(minutes) - OWNER_LEASE_DURATION,
            true,
        )
        .unwrap();
        let marks = decide_marks(&rows, None, now);
        if minutes == 4 {
            assert!(
                matches!(marks, Err(Error::ClaimHeld { wait_until, owner_id, .. }) if wait_until == now + DbDuration::MINUTE && owner_id == "old")
            );
        } else {
            marks.unwrap();
        }
        let taken = |index: usize| {
            let decided = decide_take(&rows, NAMES[index], &cluster(index), None, now);
            decided.unwrap().0
        };
        assert_eq!(
            taken(0),
            if minutes < 5 {
                Outcome::ExpiredTakeover
            } else {
                Outcome::Clean
            }
        );
        assert_eq!(taken(1), Outcome::ExpiredTakeover);
    }
}

#[test]
fn a_newer_claim_refuses_even_a_free_take() {
    let now = served().borrow().now();
    let mut rows = decide_marks(&[None, None], None, now).unwrap().map(Some);
    rows[0].as_mut().unwrap().version = Some(version_number() + 1);
    assert!(matches!(
        take(&mut rows, 0, "new", now, false),
        Err(ControlLeaseError::NewerDataVersion { .. })
    ));
}

/// Until the newer process has recorded its migrations, the store is still the
/// older release's.
#[test]
fn a_newer_process_that_stops_before_recording_leaves_the_claim_to_the_older_one() {
    let now = served().borrow().now();
    let expired = now + OWNER_LEASE_DURATION;
    // The newer process is one of this release, and the claims have the version of
    // the one before.
    let mut marked = decide_marks(&[None, None], None, now).unwrap().map(Some);
    for row in marked.iter_mut().flatten() {
        row.version = Some(version_number() - 1);
    }
    // `decide_take` goes by this release's version. The one before decides like it
    // on rows whose versions are higher by one.
    let older_takes = |rows: &Rows, index, at| {
        let mut rows = rows.clone();
        for row in rows.iter_mut().flatten() {
            row.version = row.version.map(|version| version + 1);
        }
        take(&mut rows, index, "older", at, false).map(|(outcome, _)| outcome)
    };
    for index in [0, 1] {
        let mut rows = marked.clone();
        let (_, newer) = take(&mut rows, index, "newer", now, false).unwrap();
        // It was killed.
        assert_eq!(
            older_takes(&rows, index, expired).unwrap(),
            Outcome::ExpiredTakeover
        );
        // It was told to stop.
        let mut released = rows.clone();
        finish_hold(released[index].as_mut().unwrap(), &newer, now, true, false);
        assert_eq!(older_takes(&released, index, now).unwrap(), Outcome::Clean);

        let recorded = decide_marks(&rows, Some(&newer), now).unwrap().map(Some);
        for index in [0, 1] {
            assert!(matches!(
                older_takes(&recorded, index, expired),
                Err(ControlLeaseError::NewerDataVersion { .. })
            ));
        }
    }
}

/// The first take's row keeps nobody out who knows that nothing ran under it.
#[test]
fn an_unanswered_take_can_be_repeated_at_once() {
    let now = served().borrow().now();
    let later = now + DbDuration::SECOND;
    let mut rows = [None, None];
    insert(&mut rows, 0, now);
    take(&mut rows, 0, "previous", now - DbDuration::HOUR, false).unwrap();
    // Replaces an expired holder, whose writes are still to be waited out.
    let (outcome, first) = take(&mut rows, 0, "node", now, false).unwrap();
    assert_eq!(outcome, Outcome::ExpiredTakeover);
    let again = |rows: &Rows, first: &OwnershipClaim, outcome, at| {
        let unanswered = UnansweredTake {
            first: first.clone(),
            outcome,
        };
        let _ = looked(rows, 0, Some(&unanswered), at);
        decide_take(rows, NAMES[0], &cluster(0), Some(&unanswered), at).map(|(outcome, _)| outcome)
    };
    let expired = later + OWNER_LEASE_DURATION;
    for at in [later, expired] {
        assert_eq!(again(&rows, &first, outcome, at).unwrap(), outcome);
        // Had it been free, nobody's writes would be left. Its own row's expiry
        // adds none, because nothing ran under it.
        let clean = again(&rows, &first, Outcome::Clean, at).unwrap();
        assert_eq!(clean, Outcome::Clean);
    }

    let others = [
        OwnershipClaim {
            owner: "other".into(),
            ..first.clone()
        },
        OwnershipClaim {
            name: NAMES[1].into(),
            ..first.clone()
        },
        // The row is of an earlier hold, which was handed out.
        OwnershipClaim {
            fence: first.fence + 1,
            ..first.clone()
        },
    ];
    for other in &others {
        let refused = again(&rows, other, Outcome::Clean, later);
        assert!(
            matches!(&refused, Err(ControlLeaseError::Busy { owner_id, .. }) if owner_id == "node"),
            "{other:?}: {refused:?}"
        );
        let taken = again(&rows, other, Outcome::Clean, expired).unwrap();
        assert_eq!(taken, Outcome::ExpiredTakeover, "{other:?}");
    }

    // An engine that came once the row had expired.
    insert(&mut rows, 1, now);
    take(&mut rows, 1, "engine", expired, false).unwrap();
    let held = again(&rows, &first, Outcome::Clean, expired);
    assert!(
        matches!(&held, Err(ControlLeaseError::Busy { owner_id, .. }) if owner_id == "engine"),
        "{held:?}"
    );
    let gone = expired + OWNER_LEASE_DURATION;
    let taken = again(&rows, &first, Outcome::Clean, gone).unwrap();
    assert_eq!(taken, Outcome::ExpiredTakeover);
}

/// What a look for claim `index` says, which is what a take would find.
fn looked(
    rows: &Rows,
    index: usize,
    unanswered: Option<&UnansweredTake>,
    now: OffsetDateTime,
) -> Result<ClaimsLook, ControlLeaseError> {
    let look = decide_look(rows, NAMES[index], &cluster(index), unanswered, now);
    // A take inserts its own row first.
    let mut inserted = rows.clone();
    insert(&mut inserted, index, now);
    let take = decide_take(&inserted, NAMES[index], &cluster(index), unanswered, now);
    match (&look, &take) {
        (Ok(ClaimsLook::Free), Ok(_)) => {}
        (
            Ok(ClaimsLook::Held {
                owner_id: seen,
                expires_at: until,
                ..
            }),
            Err(ControlLeaseError::Busy {
                owner_id,
                expires_at,
            }),
        ) => assert_eq!((seen, until), (owner_id, expires_at)),
        (Err(look), Err(take)) => assert_eq!(look.to_string(), take.to_string()),
        _ => panic!("a look says {look:?} and a take {take:?} about {rows:?}"),
    }
    look
}

#[test]
fn both_rows_count() {
    let now = served().borrow().now();
    let expiry = now + OWNER_LEASE_DURATION;
    let marked = decide_marks(&[None, None], None, now).unwrap().map(Some);
    let held = |marks: bool, holder: usize| {
        let mut rows = if marks { marked.clone() } else { [None, None] };
        insert(&mut rows, holder, now);
        let proof = take(&mut rows, holder, "holder", now, false).unwrap().1;
        (rows, proof)
    };
    for index in [0, 1] {
        for (free, rows) in [("missing", &[None, None]), ("marked and free", &marked)] {
            assert_eq!(
                looked(rows, index, None, now).unwrap(),
                ClaimsLook::Free,
                "{free}"
            );
        }
        for (marks, holder) in [(false, 0), (false, 1), (true, 0), (true, 1)] {
            let (rows, proof) = held(marks, holder);
            assert_eq!(
                looked(&rows, index, None, expiry - DbDuration::MICROSECOND).unwrap(),
                ClaimsLook::Held {
                    claim_name: NAMES[holder],
                    owner_id: "holder".into(),
                    holder_release: Some("1.0.0".into()),
                    expires_at: expiry,
                }
            );
            assert_eq!(
                looked(&rows, index, None, expiry).unwrap(),
                ClaimsLook::Free,
                "expired"
            );
            // 0.9.1 can't hold a marked claim.
            for old in [false, true] {
                if marks && old {
                    continue;
                }
                let mut rows = rows.clone();
                finish_hold(rows[holder].as_mut().unwrap(), &proof, now, true, old);
                assert_eq!(
                    looked(&rows, index, None, now).unwrap(),
                    ClaimsLook::Free,
                    "released, by 0.9.1: {old}"
                );
            }
        }
    }
}

#[test]
fn a_previous_standalone_start_cannot_release_a_shard_after_recording() {
    let now = served().borrow().now();
    let rows = decide_marks(&[None, None], None, now).unwrap().map(Some);
    let initial = Step::at_base(Op::Insert, false).write(&None);
    let release = Step {
        owner: Step::at_base(Op::Insert, false).owner,
        epoch: 1,
        ..Step::at_base(Op::Release, true)
    };
    assert!(release.write(&initial).is_some());
    for (index, row) in rows.into_iter().enumerate() {
        let mut lease = initial.clone();
        if previous_release::claim_outcome(&row.unwrap(), &cluster(index), now).is_ok() {
            lease = release.write(&lease);
        }
        assert_eq!(lease, initial);
    }
}

#[test]
fn a_waiter_past_its_schema_check_loses_to_both_marks() {
    for index in [0, 1] {
        let model = served();
        finish(process(model.clone())).unwrap();
        let mut waiter = Box::pin(start(model.clone(), index, "old".into(), true));
        // Stop after validation, before the independently committed insert.
        assert!(poll(waiter.as_mut()).is_pending());
        assert!(poll(waiter.as_mut()).is_pending());
        assert_eq!(model.borrow().claims, [None, None]);
        finish(start(model.clone(), 4, "fleet".into(), true));
        let marks = model.borrow().claims.clone();
        assert!(model.borrow().marked_lease);
        finish(waiter);
        assert_eq!(model.borrow().claims, marks);
    }
}

#[test]
fn a_store_created_at_target_keeps_unmarked_claims() {
    let mut model = served();
    let runner = MigrationRunner::embedded();
    let mut db = model.borrow_mut();
    db.observed.applied_migrations = runner.discover().unwrap().iter().map(row).collect();
    db.observed.compatibility = None;
    let now = db.now();
    insert(&mut db.claims, 0, now);
    let before = db.claims.clone();
    drop(db);
    assert_eq!(
        finish(runner.record_with(&mut model, None)).unwrap().added,
        0
    );
    assert_eq!(before, model.borrow().claims);
}

#[test]
fn simultaneous_different_kinds_cannot_both_commit() {
    let now = served().borrow().now();
    for first in [0, 1] {
        for early_commits_first in [true, false] {
            let mut rows = [None, None];
            insert(&mut rows, first, now);
            let mut early = rows.clone();
            take(&mut early, first, "early", now, false).unwrap();
            insert(&mut rows, 1 - first, now);
            let mut later = rows.clone();
            take(&mut later, 1 - first, "later", now, false).unwrap();

            // DSQL treats each existing row read FOR UPDATE as a write,
            // even if the winner changed only its own expiry and fence.
            let mut locked = [false; 2];
            let mut commit = |index: usize, snapshot: &Rows| {
                if snapshot
                    .iter()
                    .zip(locked)
                    .any(|(row, written)| row.is_some() && written)
                {
                    return false;
                }
                locked = snapshot.each_ref().map(Option::is_some);
                rows[index] = snapshot[index].clone();
                true
            };
            let mut attempts = [(first, early), (1 - first, later)];
            if !early_commits_first {
                attempts.reverse();
            }
            let [(winner, won), (loser, lost)] = attempts;
            assert!(commit(winner, &won));
            assert!(!commit(loser, &lost));
            assert!(matches!(
                take(&mut rows, loser, "retry", now, false),
                Err(ControlLeaseError::Busy { owner_id, .. })
                    if Some(&owner_id) == rows[winner].as_ref().unwrap().owner.as_ref()
            ));
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: online-upgrades, Property 1: No statement of 0.9.1 takes a marked lease or a marked claim
    #[test]
    fn old_claim_statements_cannot_change_a_mark(steps in prop::collection::vec((0usize..2, 0u8..8, 0i64..100), 1..96)) {
        let mut now = served().borrow().now();
        let mut rows = decide_marks(&[None, None], None, now).unwrap().map(Some);
        let mut guards = [None, None];
        for (index, action, seconds) in steps {
            now += DbDuration::seconds(seconds);
            let before = rows.clone();
            match action {
                0 => insert(&mut rows, index, now),
                1 => { prop_assert!(take(&mut rows, index, "previous", now, true).is_err()); }
                2 | 3 => {
                    let row = rows[index].as_mut().unwrap();
                    let old = OwnershipClaim { name: NAMES[index].into(), owner: "previous".into(), fence: row.fence };
                    finish_hold(row, &old, now, action == 3, true);
                }
                4 | 5 => if let Ok((_, proof)) = take(&mut rows, index, "current", now, false) {
                    guards[index] = Some(proof);
                }
                _ => if let Some(proof) = &guards[index] {
                    finish_hold(rows[index].as_mut().unwrap(), proof, now, action == 7, false);
                }
            }
            if action < 4 { prop_assert_eq!(&rows, &before); }
            for i in [0,1] {
                let row = rows[i].as_ref().unwrap();
                prop_assert_eq!(row.expires_at, FAR_EXPIRY);
                prop_assert_eq!(row.version, before[i].as_ref().unwrap().version);
                if row.expiry() == FREE_SINCE && rows[1-i].as_ref().unwrap().expiry() <= now {
                    prop_assert!(decide_take(&rows, NAMES[i], &cluster(i), None, now).is_ok());
                }
            }
        }
    }
}

/// Any claim `index` that the store can have, at a time around `now`.
fn any_row(index: usize, now: OffsetDateTime) -> impl Strategy<Value = Option<Row>> {
    let near = move || (-400i64..400).prop_map(move |seconds| now + DbDuration::seconds(seconds));
    let row = (
        (any::<bool>(), 0i64..3),
        prop::option::of(Just("holder".to_owned())),
        near(),
        prop::option::of(prop_oneof![near(), Just(FREE_SINCE)]),
        prop::option::of(0..=version_number() + 1),
    );
    prop::option::of(row.prop_map(
        move |((foreign, fence), owner, expires_at, held_until, version)| Row {
            cluster: cluster(if foreign { 1 - index } else { index }),
            owner,
            holder_release: None,
            fence,
            expires_at,
            held_until,
            version,
        },
    ))
}

proptest! {
    // A look never says anything else than a take in its place would find.
    #[test]
    fn a_look_and_a_take_agree(
        rows in {
            let now = served().borrow().now();
            [any_row(0, now), any_row(1, now)]
        },
        index in 0usize..2,
        unanswered in prop::option::of((0usize..2, 0i64..3)),
    ) {
        let now = served().borrow().now();
        let unanswered = unanswered.map(|(name, fence)| UnansweredTake {
            first: OwnershipClaim { name: NAMES[name].into(), owner: "holder".into(), fence },
            outcome: Outcome::Clean,
        });
        let _ = looked(&rows, index, unanswered.as_ref(), now);
    }
}

struct CountWarnings(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> Layer<S> for CountWarnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if *event.metadata().level() == tracing::Level::WARN {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[test]
fn ten_simultaneous_offers_record_and_warn_once() {
    let model = served();
    finish(process(model.clone())).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::registry().with(CountWarnings(count.clone())),
    );
    let upgrade = LeaseUpgrade::default();
    let mut offers: Vec<_> = (0..10)
        .map(|_| {
            let mut db = model.clone();
            Box::pin(upgrade.prepare(async move {
                let result = MigrationRunner::embedded()
                    .record_with(&mut db, None)
                    .await?;
                assert!(result.added > 0);
                Ok(())
            }))
        })
        .collect();
    for offer in &mut offers {
        assert!(poll(offer.as_mut()).is_pending());
    }
    for offer in offers {
        finish(offer).unwrap();
    }
    assert_eq!(model.borrow().publications, 1);
    assert_eq!(count.load(Ordering::Relaxed), 1);
}

async fn start(mut model: Model, kind: usize, who: String, release: bool) {
    let old = kind < 2;
    let index = kind % 2;
    if old {
        step().await;
        if !matches!(old_decision(&model), SchemaDecision::Compatible { .. }) {
            return;
        }
    } else if process(model.clone()).await.is_err() {
        return;
    }
    let mut guard = None;
    if kind < 4 {
        step().await;
        let now = model.borrow().now();
        insert(&mut model.borrow_mut().claims, index, now);
        step().await;
        let base = model.borrow().claims.clone();
        let mut tx = base.clone();
        let now = model.borrow().now();
        if !old {
            step().await;
        }
        let Ok((outcome, proof)) = take(&mut tx, index, &who, now, old) else {
            return;
        };
        step().await;
        step().await;
        let mut db = model.borrow_mut();
        if (old && db.claims[index] != base[index]) || (!old && db.claims != base) {
            return;
        }
        assert!(!old || db.publications == 0);
        db.claims[index] = tx[index].clone();
        guard = Some(proof);
        if outcome == Outcome::ExpiredTakeover {
            return;
        }
    }
    if !old {
        let result = MigrationRunner::embedded()
            .record_with(&mut model, guard.as_ref())
            .await;
        step().await;
        let mut db = model.borrow_mut();
        let current = db.observed.applied_migrations.last().unwrap().version;
        if check_prefix(
            current,
            MigrationRunner::compatibility_contract().target_version,
        )
        .is_ok()
            && result.is_ok()
        {
            db.marked_lease = true;
        }
    }
    if let Some(proof) = guard {
        for releasing in [false, release] {
            step().await;
            let mut db = model.borrow_mut();
            let now = db.now();
            finish_hold(
                db.claims[index].as_mut().unwrap(),
                &proof,
                now,
                releasing,
                old,
            );
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    // Feature: online-upgrades, Property 3: The ledger is complete before the first mark
    #[test]
    fn recording_and_marks_are_one_commit(schedule in prop::collection::vec((0usize..6, 0u8..64, 1u64..390), 120..260)) {
        let model = served();
        let target = MigrationRunner::compatibility_contract().target_version;
        // Vary how much preparation is left so schedules also spend time
        // racing recorders against waiters already past the old check.
        if schedule[0].1 % 2 == 0 {
            finish(process(model.clone())).unwrap();
        }
        let mut jobs: Vec<_> = (0..6).map(|i| Box::pin(start(model.clone(), i, format!("first-{i}"), true))).collect();
        let mut published = false;
        for (n, (index, choice, jump)) in schedule.into_iter().enumerate() {
            match choice {
                0..=2 => model.borrow_mut().clock += jump,
                3 => jobs[index] = Box::pin(start(model.clone(), index, format!("restart-{n}"), false)),
                _ => if poll(jobs[index].as_mut()).is_ready() {
                    jobs[index] = Box::pin(start(model.clone(), index, format!("next-{n}"), choice % 2 == 0));
                }
            }
            let db = model.borrow();
            let current = db.observed.applied_migrations.last().unwrap().version;
            let complete = db.publications == 1;
            prop_assert!(db.publications <= 1);
            prop_assert_eq!(current, if complete { target } else { MINIMUM_SERVED_VERSION });
            prop_assert_eq!(db.observed.compatibility.as_ref().unwrap().schema_version, current);
            for row in &db.claims {
                prop_assert_eq!(row.as_ref().is_some_and(|r| r.version.is_some() && r.expires_at == FAR_EXPIRY), complete);
            }
            prop_assert!(!db.marked_lease || complete);
            prop_assert_eq!(check_prefix(current, target).is_ok(), complete);
            if n == 0 || published != complete {
                assert_eq!(matches!(old_decision(&model), SchemaDecision::Compatible { .. }), !complete);
                published = complete;
            }
        }
        drop(jobs);
        model.borrow_mut().clock += 600;
        finish(start(model.clone(), 4, "last".into(), false));
        prop_assert!(model.borrow().marked_lease);
        prop_assert_eq!(model.borrow().publications, 1);
        assert!(matches!(old_decision(&model), SchemaDecision::Reject(_)));
    }
}
