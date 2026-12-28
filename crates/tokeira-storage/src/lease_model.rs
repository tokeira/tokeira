//! Independent model of the two writers of a shard lease. Keep both timestamps
//! and the nullable version so comparisons with SQL catch partial marks.

use std::sync::{Arc, Mutex};

use proptest::prelude::*;
use time::{Duration, OffsetDateTime, macros::datetime};
use tokeira_clock::Clock;
use tokeira_types::{
    ShardEpoch, ShardId,
    data_version::{DATA_VERSION, DataVersion},
};

use crate::{
    BundleLease, InMemoryStore, LeaseOutcome, LeaseRepository,
    lease::{AUTOSCALER_LEASE_BUNDLE, FAR_EXPIRY, FREE_SINCE, RELEASED_OWNER},
};

const BASE: OffsetDateTime = datetime!(2026-01-01 0:00 UTC);
pub(crate) const TERM: Duration = Duration::seconds(30);
const OLD: [&str; 3] = ["old-a", "old-b", "old-c"];
const NEW: [&str; 3] = ["new-a", "new-b", "new-c"];
const HOME: ShardId = ShardId(3);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Insert,
    Refresh,
    Take,
    Renew,
    Release,
}

pub(crate) const OPS: [Op; 5] = [Op::Insert, Op::Refresh, Op::Take, Op::Renew, Op::Release];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Row {
    pub owner: Option<String>,
    pub epoch: i64,
    pub expiry: OffsetDateTime,
    pub held: Option<OffsetDateTime>,
    pub version: Option<i32>,
    pub endpoint: Option<String>,
}

impl Row {
    fn lease(&self) -> BundleLease {
        BundleLease {
            bundle_id: HOME,
            owner_node_id: self.owner.clone(),
            epoch: ShardEpoch(self.epoch.try_into().unwrap()),
            lease_until: self.held.unwrap_or(self.expiry),
            data_version: DataVersion(self.version.unwrap_or_default().try_into().unwrap()),
            node_endpoint: self.endpoint.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Step {
    pub op: Op,
    pub old: bool,
    pub owner: &'static str,
    pub now: OffsetDateTime,
    pub epoch: i64,
}

impl Step {
    pub(crate) fn at_base(op: Op, old: bool) -> Self {
        Self {
            op,
            old,
            owner: if old { OLD[0] } else { NEW[0] },
            now: BASE,
            epoch: 4,
        }
    }

    pub(crate) fn endpoint(self) -> String {
        format!("{}-{}", self.owner, self.now.unix_timestamp())
    }

    fn acquire(self, epoch: i64) -> Row {
        let until = self.now + TERM;
        Row {
            owner: Some(self.owner.into()),
            epoch,
            expiry: if self.old { until } else { FAR_EXPIRY },
            held: (!self.old).then_some(until),
            version: (!self.old).then_some(i32::try_from(DATA_VERSION.0).unwrap()),
            endpoint: Some(self.endpoint()),
        }
    }

    // Each statement returns its replacement row, or None for zero affected rows.
    // In particular an old update leaves both unknown columns untouched.
    pub(crate) fn write(self, input: &Option<Row>) -> Option<Row> {
        if self.op == Op::Insert {
            return input.is_none().then(|| self.acquire(1));
        }
        let mut row = input.clone()?;
        let mine = row.owner.as_deref() == Some(self.owner);
        let fenced = mine && row.epoch == self.epoch;
        let readable = self.old || row.lease().data_version <= DATA_VERSION;
        let until = if self.old {
            row.expiry
        } else {
            row.held.unwrap_or(row.expiry)
        };
        match self.op {
            Op::Refresh if readable && mine && until > self.now => {}
            Op::Take if readable && (row.owner.is_none() || until <= self.now) => {
                row.epoch += 1;
                row.owner = Some(self.owner.into());
            }
            Op::Renew if fenced => {}
            Op::Release if fenced => {
                row.epoch += 1;
                row.endpoint = None;
                row.owner = (!self.old).then(|| RELEASED_OWNER.into());
                if !self.old {
                    row.expiry = FAR_EXPIRY;
                    row.held = Some(FREE_SINCE);
                    row.version = Some(
                        row.version
                            .unwrap_or_default()
                            .max(i32::try_from(DATA_VERSION.0).unwrap()),
                    );
                }
                return Some(row);
            }
            _ => return None,
        }
        row.endpoint = Some(self.endpoint());
        if self.old {
            row.expiry = self.now + TERM;
        } else {
            row.held = Some(self.now + TERM);
            if self.op != Op::Renew {
                row.expiry = FAR_EXPIRY;
                row.version = Some(i32::try_from(DATA_VERSION.0).unwrap());
            }
        }
        Some(row)
    }
}

pub(crate) fn initial_rows() -> Vec<Option<Row>> {
    let mut rows = vec![None];
    for old in [true, false] {
        let mut row = Step::at_base(Op::Insert, old).acquire(4);
        row.endpoint = Some("original".into());
        rows.push(Some(row.clone()));
        rows.push(Step::at_base(Op::Release, old).write(&Some(row.clone())));
        if old {
            row.expiry = BASE - TERM;
        } else {
            row.held = Some(BASE - TERM);
        }
        rows.push(Some(row.clone()));
        if !old {
            row.version = Some(i32::try_from(DATA_VERSION.0 + 1).unwrap());
            rows.push(Some(row));
        }
    }
    rows
}

#[derive(Debug)]
pub(crate) struct Scenario {
    pub initial: Option<Row>,
    pub steps: Vec<Step>,
}

pub(crate) fn scenarios() -> impl Strategy<Value = Scenario> {
    let skew = 3652 * 86400i64;
    (
        prop::sample::select(initial_rows()),
        prop::array::uniform6(-skew..=skew),
        prop::collection::vec(
            (prop::sample::select(&OPS), 0..6usize, any::<bool>()),
            1..40,
        ),
    )
        .prop_map(|(initial, clocks, choices)| {
            let mut row = initial.clone();
            let steps = choices
                .into_iter()
                .enumerate()
                .map(|(n, (op, process, current))| {
                    let old = process < 3;
                    let step = Step {
                        op,
                        old,
                        owner: if old { OLD[process] } else { NEW[process - 3] },
                        now: BASE + Duration::seconds(clocks[process] + i64::try_from(n).unwrap()),
                        epoch: row.as_ref().map_or(1, |r| r.epoch) + i64::from(!current),
                    };
                    if let Some(next) = step.write(&row) {
                        row = Some(next);
                    }
                    step
                })
                .collect();
            Scenario { initial, steps }
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: online-upgrades, Property 1: No statement of 0.9.1 takes a marked lease or a marked claim
    #[test]
    fn old_processes_cannot_change_a_mark_under_their_own_names(case in scenarios()) {
        let mut row = case.initial;
        for step in case.steps {
            let next = step.write(&row);
            if let Some(before) = &row {
                if step.old && before.version.is_some() {
                    prop_assert!(next.is_none());
                }
                if let Some(after) = &next {
                    prop_assert!(after.version >= before.version);
                    prop_assert_eq!(after.epoch, before.epoch + i64::from(matches!(step.op, Op::Take | Op::Release)));
                }
            }
            if next.is_some() { row = next; }
            if let Some(mark) = &row && mark.version.is_some() {
                prop_assert!(mark.owner.is_some());
                prop_assert_eq!(mark.expiry.unix_timestamp(), 7_258_118_400);
                if mark.held == Some(FREE_SINCE) {
                    prop_assert_eq!(mark.owner.as_deref(), Some(RELEASED_OWNER));
                    let slow = Step { now: BASE - Duration::days(3652), ..Step::at_base(Op::Take, false) };
                    prop_assert_eq!(slow.write(&row).is_some(), mark.lease().data_version <= DATA_VERSION);
                }
            }
        }
    }

    // The memory repository must agree with the same three-statement acquire and fenced updates.
    #[test]
    fn memory_matches_both_lease_forms(case in scenarios()) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(memory_case(case));
    }
}

#[derive(Debug)]
struct TestClock(Mutex<OffsetDateTime>);
impl Clock for TestClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().unwrap()
    }
}

async fn memory_case(case: Scenario) {
    let clock = Arc::new(TestClock(Mutex::new(BASE)));
    let store = InMemoryStore::default()
        .with_lease_duration(TERM)
        .with_clock(clock.clone());
    let mut row = case.initial;
    if let Some(initial) = &row {
        store.seed_lease(initial.lease()).await;
    }
    for step in case.steps {
        *clock.0.lock().unwrap() = step.now;
        if step.old {
            if let Some(next) = step.write(&row) {
                store.seed_lease(next.lease()).await;
                row = Some(next);
            }
        } else {
            let epoch = ShardEpoch(step.epoch.try_into().unwrap());
            let (next, answer) = match step.op {
                Op::Insert | Op::Refresh | Op::Take => (
                    [Op::Insert, Op::Refresh, Op::Take]
                        .into_iter()
                        .find_map(|op| Step { op, ..step }.write(&row)),
                    store
                        .try_acquire_bundle(HOME, step.owner.into(), step.endpoint())
                        .await
                        .unwrap(),
                ),
                Op::Renew => (
                    step.write(&row),
                    store
                        .renew_bundle(HOME, step.owner.into(), epoch, step.endpoint(), None)
                        .await
                        .unwrap(),
                ),
                Op::Release => (
                    step.write(&row),
                    store
                        .relinquish_bundle(HOME, step.owner.into(), epoch)
                        .await
                        .unwrap(),
                ),
            };
            if let Some(next) = next {
                let epoch = next.lease().epoch;
                assert_eq!(
                    answer,
                    if step.op == Op::Renew {
                        LeaseOutcome::Renewed { epoch }
                    } else {
                        LeaseOutcome::Acquired { epoch }
                    }
                );
                row = Some(next);
            } else {
                assert_eq!(
                    answer,
                    LeaseOutcome::Rejected {
                        current_owner: row
                            .as_ref()
                            .and_then(|r| r.owner.clone())
                            .unwrap_or_default(),
                        current_epoch: row.as_ref().map_or(ShardEpoch::ZERO, |r| r.lease().epoch),
                    }
                );
            }
        }
        assert_eq!(
            store.list_bundle_leases().await.unwrap().pop(),
            row.as_ref().map(Row::lease)
        );
    }
}

#[test]
fn a_standalone_process_can_release_using_the_name_it_read() {
    let row = Step::at_base(Op::Insert, false).acquire(4);
    let old = Step::at_base(Op::Release, true);
    assert!(old.write(&Some(row.clone())).is_none());
    let impersonated = Step {
        owner: NEW[0],
        ..old
    };
    // Before ownership is fenced, 0.9.1 can undo the visible mark. It
    // leaves both unknown columns intact: after its take, the old real
    // expiry would let another node take a shard it is still writing.
    let released = impersonated.write(&Some(row.clone())).unwrap();
    assert!(released.owner.is_none());
    let taken = Step {
        now: BASE + Duration::SECOND,
        ..Step::at_base(Op::Take, true)
    }
    .write(&Some(released))
    .unwrap();
    assert_eq!((taken.version, taken.held), (row.version, row.held));
    assert_ne!(taken.expiry, FAR_EXPIRY);
    let next = Step {
        now: row.held.unwrap(),
        ..Step::at_base(Op::Take, false)
    };
    assert!(next.now < taken.expiry);
    assert!(next.write(&Some(taken)).is_some());
}

#[tokio::test]
async fn retiring_an_unmarked_holder_blocks_its_refresh_and_allows_an_immediate_take() {
    let store = InMemoryStore::default()
        .with_clock(Arc::new(TestClock(Mutex::new(BASE))))
        .with_lease_duration(TERM);
    let initial = Step::at_base(Op::Insert, true).acquire(4);
    store.seed_lease(initial.lease()).await;
    let release = Step {
        owner: OLD[0],
        ..Step::at_base(Op::Release, false)
    };
    let released = release.write(&Some(initial));
    store
        .relinquish_bundle(HOME, OLD[0].into(), ShardEpoch(4))
        .await
        .unwrap();
    assert_eq!(
        store.list_bundle_leases().await.unwrap().pop(),
        released.as_ref().map(Row::lease)
    );
    assert!(Step::at_base(Op::Refresh, true).write(&released).is_none());
    assert_eq!(
        store
            .try_acquire_bundle(HOME, NEW[0].into(), "endpoint".into())
            .await
            .unwrap(),
        LeaseOutcome::Acquired {
            epoch: ShardEpoch(6)
        }
    );
}

#[tokio::test]
async fn a_future_version_survives_release_and_refuses_acquisition() {
    let store = InMemoryStore::default().with_clock(Arc::new(TestClock(Mutex::new(BASE))));
    let mut row = Step::at_base(Op::Insert, false).acquire(4).lease();
    row.data_version = DataVersion(DATA_VERSION.0 + 1);
    store.seed_lease(row.clone()).await;
    assert!(matches!(
        store
            .try_acquire_bundle(HOME, NEW[0].into(), "ep".into())
            .await
            .unwrap(),
        LeaseOutcome::Rejected { .. }
    ));
    store
        .relinquish_bundle(HOME, NEW[0].into(), row.epoch)
        .await
        .unwrap();
    assert!(matches!(
        store
            .try_acquire_bundle(HOME, NEW[1].into(), "ep".into())
            .await
            .unwrap(),
        LeaseOutcome::Rejected { .. }
    ));
    let released = store.list_bundle_leases().await.unwrap().pop().unwrap();
    assert!(released.is_free());
    assert_eq!(released.data_version, row.data_version);
}

#[tokio::test]
async fn autoscaler_can_release_and_reacquire_without_a_mark() {
    let store = InMemoryStore::default().with_lease_duration(TERM);
    let id = AUTOSCALER_LEASE_BUNDLE;
    store
        .try_acquire_bundle(id, "first".into(), "ep".into())
        .await
        .unwrap();
    store
        .renew_bundle(id, "first".into(), ShardEpoch(1), "ep".into(), None)
        .await
        .unwrap();
    assert!(!store.list_bundle_leases().await.unwrap()[0].is_marked());
    store
        .relinquish_bundle(id, "first".into(), ShardEpoch(1))
        .await
        .unwrap();
    let released = store.list_bundle_leases().await.unwrap().pop().unwrap();
    assert!(!released.is_marked() && released.owner_node_id.is_none());
    assert_eq!(
        store
            .try_acquire_bundle(id, "second".into(), "ep".into())
            .await
            .unwrap(),
        LeaseOutcome::Acquired {
            epoch: ShardEpoch(3)
        }
    );
}
