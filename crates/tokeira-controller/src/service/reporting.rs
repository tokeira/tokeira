//! Exercise reporting at the snapshot boundary, including repeated reads and
//! store time that stands still while this controller's clock advances.

use ::metrics::with_local_recorder;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use time::OffsetDateTime;
use tokeira_storage::{LastTake, SightingRow, TakeFailure};
use tokeira_types::{MetricType, data_version::DATA_VERSION};
use tokio::time::advance;
use tracing::{
    Event, Level, Metadata, Subscriber,
    span::{Attributes, Id, Record},
};
use uuid::Uuid;

use super::*;
use crate::placement::lease_for_test;

#[derive(Clone, Default)]
pub(crate) struct Lines(Arc<Mutex<Vec<String>>>);

impl Subscriber for Lines {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut line = event.metadata().level().to_string();
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                line.push_str(&format!(" {field}={value:?}"));
            },
        );
        self.0.lock().unwrap().push(line);
    }
}

impl Lines {
    pub(crate) fn count(&self, level: Level, words: &str, n: usize) {
        let lines = self.0.lock().unwrap();
        assert_eq!(
            lines
                .iter()
                .filter(|s| s.starts_with(level.as_str()) && s.contains(words))
                .count(),
            n,
            "{words} in {lines:#?}"
        );
    }
}

fn id(n: u128) -> IncarnationId {
    IncarnationId(Uuid::from_u128(n))
}

struct Move {
    state: PlacementControllerState,
    local: LiveMembership,
    rows: UpgradeRows,
}

impl Move {
    fn new() -> Self {
        let now = OffsetDateTime::UNIX_EPOCH;
        let mut leases = vec![];
        for s in 0..4 {
            let mut lease = lease_for_test(ShardId(s), id(1 + u128::from(s)), "node:1");
            lease.lease_until = now + time::Duration::DAY;
            leases.push(lease);
        }
        Self {
            state: super::tests::state(),
            local: LiveMembership::default(),
            rows: UpgradeRows {
                now,
                leases,
                prepared: true,
                recorded: false,
                finished: false,
                sightings: vec![],
                failures: vec![],
                claim: None,
            },
        }
    }

    fn hear(&mut self, n: u128, current: bool) {
        let data_version = if current {
            DATA_VERSION
        } else {
            Default::default()
        };
        self.rows.sightings.push(SightingRow {
            stream_open: true,
            node_id: id(n),
            data_version,
            stream: u64::from(current),
            places_free: 10,
            offers: vec![],
            last_take: LastTake::Served,
            heard_at: self.rows.now,
            heard_since: self.rows.now,
            endpoint: "node:1".into(),
        });
    }

    fn mark(&mut self, n: usize) {
        for lease in &mut self.rows.leases[..n] {
            lease.owner_node_id = Some(id(10).to_string());
            lease.data_version = DATA_VERSION;
        }
    }

    fn fail(&mut self) {
        self.rows.failures.push(TakeFailure {
            shard: ShardId(0),
            node_id: id(10),
            failed_at: self.rows.now,
            error: "disk full".into(),
        });
    }

    fn pass(&mut self) {
        self.state
            .plan(&mut self.local, &self.rows, Pass::Tick)
            .unwrap();
    }

    fn stages(&mut self, mut check: impl FnMut(MoveStage, u32)) {
        for (stage, moved) in [
            (MoveStage::Waiting, 0),
            (
                MoveStage::Settling {
                    since: self.rows.now,
                },
                0,
            ),
            (MoveStage::Recording, 0),
            (MoveStage::Moving, 0),
            (MoveStage::Moving, 2),
            (MoveStage::AllMoved, 4),
            (MoveStage::Finished, 4),
        ] {
            match stage {
                MoveStage::Settling { .. } => {
                    for n in 10..14 {
                        self.hear(n, true);
                    }
                }
                MoveStage::Recording => self.rows.now += time::Duration::seconds(30),
                MoveStage::Moving => self.rows.recorded = true,
                MoveStage::Finished => self.rows.finished = true,
                _ => {}
            }
            self.mark(moved as usize);
            for _ in 0..2 {
                self.pass();
                assert_eq!(self.state.stage(), stage);
                check(stage, moved);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn each_change_is_logged_once() {
    let lines = Lines::default();
    let _guard = tracing::subscriber::set_default(lines.clone());
    Move::new().stages(|_, _| {});
    for phrase in [
        "migrations are recorded",
        "move has begun",
        "upgrade is finished",
    ] {
        lines.count(Level::INFO, phrase, 1);
    }
    lines.count(Level::INFO, "upgrade stage changed", 5);
    for field in [
        "from=Waiting",
        "to=Recording",
        "old_nodes=4",
        "new_nodes=4",
        "moved=4",
        "shards=4",
    ] {
        assert!(
            lines.0.lock().unwrap().iter().any(|s| s.contains(field)),
            "{field}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_move_names_the_shards_and_who_hears_their_node() {
    let lines = Lines::default();
    let _guard = tracing::subscriber::set_default(lines.clone());
    let mut m = Move::new();
    m.rows.recorded = true;
    m.mark(1);
    m.hear(2, false);
    m.hear(3, false);
    m.local.register_node(
        RuntimeRegistration {
            node_id: id(2),
            data_version: Default::default(),
            stream: 0,
            host: "node".into(),
            port: 1,
            zone: None,
            version: String::new(),
            build_id: String::new(),
        },
        Instant::now(),
        None,
    );
    m.pass();
    advance(Duration::from_secs(59)).await;
    m.pass();
    lines.count(Level::WARN, "stalled", 0);
    advance(Duration::from_secs(2)).await;
    m.local.update_heartbeat(
        id(2),
        RuntimeHeartbeat::empty(),
        MoveStage::Moving,
        &Default::default(),
    );
    m.pass();
    m.pass();
    lines.count(Level::WARN, "stalled", 1);
    for (s, who) in [
        (1, "this controller hears"),
        (2, "another controller hears"),
        (3, "no controller of this release hears"),
    ] {
        lines.count(
            Level::WARN,
            &format!("shard {s} stays on node {}, which {who}", id(s + 1)),
            1,
        );
    }
    m.hear(4, false);
    m.pass();
    lines.count(Level::WARN, "stalled", 2);
    m.mark(2);
    m.pass();
    lines.count(Level::WARN, "stalled", 2);
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_answers_nothing_is_named() {
    let lines = Lines::default();
    let _guard = tracing::subscriber::set_default(lines.clone());
    let mut m = Move::new();
    m.rows.recorded = true;
    m.mark(3);
    m.rows.leases.pop();
    m.fail();
    m.pass();
    advance(Duration::from_secs(59)).await;
    m.pass();
    lines.count(Level::WARN, "answers nothing", 0);
    advance(Duration::from_secs(2)).await;
    m.pass();
    m.pass();
    lines.count(
        Level::WARN,
        &format!(
            "shard 0 answers nothing: node {} failed to take it: disk full",
            id(10)
        ),
        1,
    );
    lines.count(
        Level::WARN,
        "shard 3 answers nothing: no take of it has failed",
        1,
    );
    m.rows.failures[0].error = "connection lost".into();
    m.pass();
    m.pass();
    lines.count(Level::WARN, "connection lost", 1);
    m.rows.finished = true;
    m.rows.failures.clear();
    m.pass();
    lines.count(Level::WARN, "answers nothing", 3);
}

#[tokio::test(start_paused = true)]
async fn no_line_says_that_all_has_moved_while_a_shard_is_failing() {
    let lines = Lines::default();
    let _guard = tracing::subscriber::set_default(lines.clone());
    let mut m = Move::new();
    m.rows.recorded = true;
    m.mark(4);
    m.fail();
    m.pass();
    lines.count(Level::INFO, "no shard can go back to an older node", 0);
    m.rows.failures.clear();
    m.pass();
    advance(Duration::from_secs(9)).await;
    m.pass();
    lines.count(Level::INFO, "no shard can go back to an older node", 0);
    advance(Duration::from_secs(1)).await;
    m.pass();
    m.pass();
    lines.count(Level::INFO, "the older nodes can be removed", 1);
}

#[tokio::test(start_paused = true)]
async fn upgrade_gauges_follow_each_stage() {
    let recorder = DebuggingRecorder::new();
    with_local_recorder(&recorder, || {
        Move::new().stages(|stage, moved| {
            let snapshot = recorder.snapshotter().snapshot().into_vec();
            for (name, value) in [
                ("tokeira_store_upgrade_shard_count", 4.0),
                ("tokeira_store_upgrade_moved_shard_count", f64::from(moved)),
                (
                    "tokeira_store_upgrade_is_finished",
                    f64::from(stage == MoveStage::Finished),
                ),
            ] {
                let (_, _, _, v) = snapshot
                    .iter()
                    .find(|(k, _, _, _)| k.key().name() == name)
                    .expect("upgrade gauge on every pass");
                assert_eq!(*v, DebugValue::Gauge(value.into()));
                assert!(metrics::METRIC_NAMES.contains(&(name, MetricType::Gauge)));
            }
        })
    });
}

#[tokio::test(start_paused = true)]
async fn a_minute_of_recovery_names_the_shard_and_its_owner() {
    let lines = Lines::default();
    let _guard = tracing::subscriber::set_default(lines.clone());
    let mut movement = Move::new();
    movement.mark(4);
    movement.hear(10, true);
    movement.rows.sightings[0].offers.push(ShardId(2));
    movement.pass();
    advance(Duration::from_secs(54)).await;
    movement.rows.sightings[0].offers.clear();
    movement.pass();
    advance(Duration::from_secs(5)).await;
    movement.pass();
    movement.rows.sightings[0].offers.push(ShardId(2));
    movement.pass();
    let message = format!("shard 2 answers nothing: node {} is recovering it", id(10));
    lines.count(Level::WARN, &message, 0);
    advance(Duration::from_secs(1)).await;
    movement.pass();
    movement.pass();
    lines.count(Level::INFO, "no shard can go back to an older node", 0);
    lines.count(Level::WARN, &message, 1);
    movement.rows.sightings[0].offers.clear();
    movement.pass();
    advance(Duration::from_secs(10)).await;
    movement.pass();
    lines.count(Level::INFO, "no shard can go back to an older node", 1);
}

#[tokio::test(start_paused = true)]
async fn the_reason_to_wait_is_logged_when_it_changes() {
    let lines = Lines::default();
    let _guard = tracing::subscriber::set_default(lines.clone());
    let mut m = Move::new();
    let store = Arc::new(tokeira_storage::InMemoryStore::default());
    store.make_previous_store().await;
    store.prepare_to_take().await.unwrap();
    m.state.control = store;
    m.mark(4);
    m.hear(20, false);
    m.pass();
    advance(Duration::from_secs(180)).await;
    for age in [0, 5, 10] {
        m.rows.now = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(age);
        m.pass();
        m.state.finish(&UpgradeView::new(&m.rows, 4), &m.rows).await;
    }
    let unconfirmed = "controller has not confirmed its departure, last heard";
    lines.count(Level::INFO, "two minutes, last heard", 1);
    lines.count(Level::INFO, "two minutes, last heard 0 s ago", 1);
    lines.count(Level::INFO, unconfirmed, 0);
    m.rows.claim = Some(tokeira_storage::ClaimHolder {
        claim_name: "standalone",
        owner_id: "solo".into(),
        expires_at: m.rows.now,
        wait_until: m.rows.now + time::Duration::minutes(5),
    });
    for _ in 0..2 {
        m.pass();
        m.state.finish(&UpgradeView::new(&m.rows, 4), &m.rows).await;
    }
    lines.count(Level::INFO, "solo", 1);
    m.rows.claim = None;
    m.state.finish(&UpgradeView::new(&m.rows, 4), &m.rows).await;
    lines.count(Level::INFO, "two minutes, last heard 10 s ago", 1);
    lines.count(Level::INFO, unconfirmed, 0);
    for age in [30, 31, 36] {
        m.rows.now = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(age);
        m.pass();
        m.state.finish(&UpgradeView::new(&m.rows, 4), &m.rows).await;
    }
    lines.count(Level::INFO, unconfirmed, 1);
    lines.count(Level::INFO, &format!("{unconfirmed} 31 s ago"), 1);
    m.rows.sightings[0].stream_open = false;
    m.pass();
    m.state.finish(&UpgradeView::new(&m.rows, 4), &m.rows).await;
    lines.count(Level::INFO, "two minutes, last heard 36 s ago", 1);
    m.rows.now = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(120);
    for _ in 0..2 {
        m.pass();
        m.state.finish(&UpgradeView::new(&m.rows, 4), &m.rows).await;
    }
    lines.count(Level::INFO, "recorded the end of the upgrade", 1);
}
