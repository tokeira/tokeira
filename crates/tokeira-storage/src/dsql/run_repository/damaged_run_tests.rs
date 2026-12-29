//! A run whose stored rows are damaged, read by the statements of the store's own
//! calls from a server that holds those rows.
//!
//! Such a run may cost only its own work. The other runs of its shard and of its
//! queue are found, and a caller that names the run learns that its data can't be
//! read. A read that fails says nothing of the run, so it reaches the caller.

use std::{
    fmt::Debug,
    num::NonZeroU32,
    sync::{Arc, Mutex},
};

use tokeira_kernel::{
    LoadedRun, OperationKey, OperationKind, WorkflowState,
    state::{VersioningBehavior, WorkerDeploymentVersionRef, WorkflowVersioningInfo},
};
use tokeira_types::{
    NamespaceId, QueueKey, RunKey, ShardEpoch, ShardId, TaskKind, TaskQueueName, TransitionSeq,
    WorkflowId,
};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt},
};
use uuid::Uuid;

use super::{
    DsqlRunRepository, FENCE_READ,
    control_permit_tests::{
        Answer, BOOL, BYTEA, Fault, HOME_EPOCH, HOME_OWNER, INT2, INT4, INT8, StoredRow as Row,
        TEXT, TIMESTAMPTZ, UUID, scripted_store,
    },
    outbound_upgrade_parts::StatePointer,
    tests::sample_transition,
};
use crate::{
    BuildId, DeploymentName, ExecutionHomeFence, IntentDescriptor, IntentKey, IntentKind,
    OUTBOUND_PAGE_LIMIT, OperationRow, OutboundPage, PreparationToken, RunRepository, ScanBound,
    WorkerDeploymentVersionKey, WorkflowDiscoveryRange, WorkflowDispatchRouting, WriteFence,
    activity_dispatch_key,
    codec::{self, is_undecodable, skip_unreadable_run},
    dsql::{DsqlStore, ledger::tests::Warnings},
    previous_release::{
        self as then,
        tests::values::{run_key, state_then, upgraded},
    },
    value_parts::{PART_BYTES, split},
};

const PAGES: &str = "FROM outbound_upgrade_state_part";
const PARTS: &str = "FROM run_value_part";

const RUNS: &[(&str, i32)] = &[
    ("run_key", UUID),
    ("state_data", BYTEA),
    ("state_parts", INT4),
];
const NUMBERED: &[(&str, i32)] = &[("part_no", INT4), ("data", BYTEA)];

type Numbered = Vec<(i32, Vec<u8>)>;
/// The name and the result of each repair.
type Repairs = [(&'static str, anyhow::Result<()>); 3];
/// What is wrong, and what makes it so.
type Damage<T> = (&'static str, fn(&mut T));

/// What the store holds for the state of one run.
#[derive(Clone, Default)]
struct Stored {
    /// The state's own column, and its count.
    first: Vec<u8>,
    count: Option<i32>,
    /// What an earlier release's upgrade cut the state into.
    pages: Numbered,
    /// What a commit cut it into, after the first part.
    parts: Numbered,
    /// The table whose reads fail.
    failing: Option<&'static str>,
}

/// What each reader answered.
#[derive(Debug)]
struct Read {
    recovered: anyhow::Result<Vec<RunKey>>,
    republished: anyhow::Result<Vec<RunKey>>,
    loaded: anyhow::Result<()>,
}

impl Read {
    /// Only the stored run's own work is missing, and its caller is told that the
    /// run can't be read.
    fn passed_over(&self, other: RunKey) -> bool {
        self.recovered.as_ref().is_ok_and(|runs| *runs == [other])
            && self.republished.as_ref().is_ok_and(|runs| *runs == [other])
            && self.loaded.as_ref().is_err_and(is_undecodable)
    }

    /// Nobody took the failure for damage.
    fn failed(&self) -> bool {
        let plain = |error: &anyhow::Error| !is_undecodable(error);
        self.recovered.as_ref().is_err_and(plain)
            && self.republished.as_ref().is_err_and(plain)
            && self.loaded.as_ref().is_err_and(plain)
    }
}

fn sound_state() -> WorkflowState {
    let mut state = sample_transition(RunKey::new()).next_state;
    state.run_key = RunKey::derive(state.namespace_id, &state.workflow_id, state.run_id);
    state
}

fn numbered(parts: &Numbered) -> Vec<Row> {
    let row = |(number, data): &(i32, Vec<u8>)| {
        vec![Some(number.to_be_bytes().to_vec()), Some(data.clone())]
    };
    parts.iter().map(row).collect()
}

/// A store with the stored run and, after it, the run of `other`.
async fn store_with(stored: &Stored, other: &WorkflowState) -> DsqlStore {
    let first = Some(stored.first.clone());
    let count = stored.count.map(|count| count.to_be_bytes().to_vec());
    let runs = vec![
        vec![
            Some(run_key().0.as_bytes().to_vec()),
            first.clone(),
            count.clone(),
        ],
        vec![
            Some(other.run_key.0.as_bytes().to_vec()),
            Some(codec::encode_workflow_state(other).unwrap()),
            None,
        ],
    ];
    let rows_of = |table: &'static str, parts: &Numbered| {
        (stored.failing != Some(table)).then(|| numbered(parts))
    };
    let answers = vec![
        Answer {
            statement: "recovery_needed = true",
            columns: RUNS,
            rows: Some(runs.clone()),
        },
        Answer {
            statement: "WHERE namespace_id = $1",
            columns: RUNS,
            rows: Some(runs),
        },
        Answer {
            statement: "SELECT state_data, history_size_bytes, state_parts",
            columns: &[
                ("state_data", BYTEA),
                ("history_size_bytes", INT8),
                ("state_parts", INT4),
            ],
            rows: Some(vec![vec![first.clone(), None, count.clone()]]),
        },
        Answer {
            statement: "SELECT state_data, state_parts FROM workflow_hot",
            columns: &[("state_data", BYTEA), ("state_parts", INT4)],
            rows: Some(vec![vec![first, count]]),
        },
        Answer {
            statement: PAGES,
            columns: NUMBERED,
            rows: rows_of(PAGES, &stored.pages),
        },
        Answer {
            statement: PARTS,
            columns: NUMBERED,
            rows: rows_of(PARTS, &stored.parts),
        },
    ];
    scripted_store(Fault::Answers(answers)).await.0
}

async fn read(stored: &Stored, other: &WorkflowState) -> Read {
    let store = store_with(stored, other).await;
    let repo = store.run_repository();
    let queue = QueueKey {
        namespace_id: other.namespace_id,
        task_queue: other.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    let recovered = repo
        .list_recovery_candidates_for_shard(ShardId(0), None, 10)
        .await;
    let republished = repo.list_dispatchable_workflow_tasks(&queue, 10).await;
    Read {
        recovered: recovered.map(|page| page.states.iter().map(|state| state.run_key).collect()),
        republished: republished.map(|tasks| tasks.iter().map(|task| task.run_key).collect()),
        loaded: repo.load_run(run_key()).await.map(drop),
    }
}

/// The cases of `damage` that a reader doesn't pass over.
async fn not_passed_over(sound: &Stored, damage: &[Damage<Stored>]) -> Vec<(&'static str, Read)> {
    let other = sound_state();
    let mut wrong = Vec::new();
    for (what, damage) in damage {
        let mut stored = sound.clone();
        damage(&mut stored);
        let read = read(&stored, &other).await;
        if !read.passed_over(other.run_key) {
            wrong.push((*what, read));
        }
    }
    wrong
}

/// A state over the part size, as 0.9.1 encodes it.
fn large_state_then() -> then::WorkflowState {
    let mut state = state_then(&[], &[]);
    state.used_worker_deployment_versions = Some(Vec::new());
    state.last_completion_result = Some(then::Payloads(vec![then::Payload {
        data: vec![7; PART_BYTES],
        metadata: Default::default(),
        external_payloads: Vec::new(),
    }]));
    state
}

/// The rows of a run that 0.9.1 converted and that nothing has written since: the
/// pages, numbered from 0, and in the run's own row the pointer to them
/// (`stage_outbound_upgrade` in
/// `crates/tokeira-storage/src/dsql/run_repository/outbound_upgrade.rs @ v0.9.1`).
fn converted(state: &then::WorkflowState) -> Stored {
    let bytes = then::encode_workflow_state(state).unwrap();
    Stored {
        first: StatePointer::new(&bytes).unwrap().encode().unwrap(),
        pages: (0..)
            .zip(bytes.chunks(PART_BYTES).map(<[u8]>::to_vec))
            .collect(),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_converted_run_is_read_whole_from_its_pages() {
    let state = large_state_then();
    let stored = converted(&state);
    assert_eq!(stored.pages.len(), 2);
    let other = sound_state();
    let found = read(&stored, &other).await.recovered.unwrap();
    assert_eq!(found, [run_key(), other.run_key]);
    let store = store_with(&stored, &other).await;
    let loaded = store.run_repository().load_run(run_key()).await.unwrap();
    assert_eq!(loaded, LoadedRun::Existing(upgraded(&state)));
}

#[tokio::test]
async fn a_converted_run_whose_pages_do_not_fit_costs_only_its_own_work() {
    let wrong = not_passed_over(
        &converted(&large_state_then()),
        &[
            ("no page", |stored| stored.pages.clear()),
            ("no first page", |stored| drop(stored.pages.remove(0))),
            ("no last page", |stored| drop(stored.pages.pop())),
            ("a page too many", |stored| stored.pages.push((2, vec![1]))),
            ("another number", |stored| stored.pages[1].0 = 2),
            ("a short first page", |stored| {
                stored.pages[0].1.truncate(PART_BYTES - 1);
            }),
            ("a short last page", |stored| stored.pages[1].1.truncate(1)),
            ("another byte", |stored| stored.pages[1].1[0] ^= 1),
            ("a count beside the pointer", |stored| {
                stored.count = Some(2);
            }),
        ],
    )
    .await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[tokio::test]
async fn a_run_whose_parts_do_not_fit_costs_only_its_own_work() {
    let bytes = codec::encode_workflow_state(&upgraded(&large_state_then())).unwrap();
    let cut = split(&bytes);
    let sound = Stored {
        first: cut.first.to_vec(),
        count: cut.count,
        parts: cut
            .numbered()
            .map(|(number, data)| (number, data.to_vec()))
            .collect(),
        ..Default::default()
    };
    let other = sound_state();
    let found = read(&sound, &other).await.recovered.unwrap();
    assert_eq!(found, [run_key(), other.run_key]);
    let wrong = not_passed_over(
        &sound,
        &[
            ("no part", |stored| stored.parts.clear()),
            ("a part too many", |stored| stored.parts.push((2, vec![1]))),
            ("another number", |stored| stored.parts[0].0 = 2),
            ("a short first part", |stored| {
                stored.first.truncate(PART_BYTES - 1);
            }),
            ("an impossible count", |stored| stored.count = Some(0)),
        ],
    )
    .await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Its caller would answer for the other run, and write that run's rows.
#[tokio::test]
async fn a_state_that_names_another_run_costs_only_its_own_work() {
    let another: Damage<Stored> = ("the state of another run", |stored| {
        stored.first = codec::encode_workflow_state(&sound_state()).unwrap();
    });
    let wrong = not_passed_over(&Stored::default(), &[another]).await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[tokio::test]
async fn a_failed_read_of_a_state_is_not_taken_for_damage() {
    let state = large_state_then();
    let mut converted = converted(&state);
    converted.failing = Some(PAGES);
    let bytes = codec::encode_workflow_state(&upgraded(&state)).unwrap();
    let cut = Stored {
        first: bytes[..PART_BYTES].to_vec(),
        count: Some(2),
        failing: Some(PARTS),
        ..Default::default()
    };
    let other = sound_state();
    for stored in [converted, cut] {
        let read = read(&stored, &other).await;
        assert!(read.failed(), "{:?}: {read:#?}", stored.failing);
    }
}

/// Its state could name the version, and only its state could say that it is closed.
#[tokio::test]
async fn a_version_is_not_drained_while_a_run_cannot_be_read() {
    let version = WorkerDeploymentVersionKey {
        deployment_name: DeploymentName("deployment".into()),
        build_id: BuildId("build".into()),
    };
    let state = large_state_then();
    let sound = converted(&state);
    let mut other = sound_state();
    other.namespace_id = NamespaceId(state.namespace_id.0);
    let check = async |stored: &Stored, other: &WorkflowState| {
        let store = store_with(stored, other).await;
        let repo = store.run_repository();
        repo.has_open_pinned_workflows(other.namespace_id, &version)
            .await
    };
    assert!(!check(&sound, &other).await.unwrap());
    let damage: [Damage<Stored>; 5] = [
        ("no last page", |stored| drop(stored.pages.pop())),
        ("nothing", |stored| stored.first.clear()),
        ("a later pointer", |stored| {
            stored.first = b"TKUP\x02".to_vec();
        }),
        ("a missing part", |stored| {
            stored.first.clear();
            stored.count = Some(2);
        }),
        ("a state of another namespace", |stored| {
            let mut state = large_state_then();
            state.namespace_id.0 = Uuid::max();
            *stored = converted(&state);
        }),
    ];
    for (what, damage) in damage {
        let mut stored = sound.clone();
        damage(&mut stored);
        let pinned = check(&stored, &other).await;
        assert!(
            pinned.as_ref().is_ok_and(|pinned| *pinned),
            "{what}: {pinned:?}"
        );
    }
    let mut failing = sound.clone();
    failing.failing = Some(PAGES);
    let error = check(&failing, &other).await.unwrap_err();
    assert!(!is_undecodable(&error), "{error:?}");
    other.versioning_info = Some(WorkflowVersioningInfo {
        behavior: VersioningBehavior::Pinned,
        deployment_version: Some(WorkerDeploymentVersionRef {
            deployment_name: "deployment".into(),
            build_id: "build".into(),
        }),
        ..Default::default()
    });
    assert!(check(&sound, &other).await.unwrap());
}

fn int2(value: i16) -> Option<Vec<u8>> {
    Some(value.to_be_bytes().to_vec())
}

fn int4(value: i32) -> Option<Vec<u8>> {
    Some(value.to_be_bytes().to_vec())
}

fn int8(value: i64) -> Option<Vec<u8>> {
    Some(value.to_be_bytes().to_vec())
}

fn text(value: &str) -> Option<Vec<u8>> {
    Some(value.as_bytes().to_vec())
}

fn uuid(value: Uuid) -> Option<Vec<u8>> {
    Some(value.as_bytes().to_vec())
}

/// A run's rows as a repair reads them.
#[derive(Clone)]
struct HotRow {
    /// Whether the run was deleted. Only the optional rows are left then.
    deleted: bool,
    /// Its shard, as it is stored.
    shard: Uuid,
    sequence: i64,
    state: WorkflowState,
    /// Its row in `run_operation`, if it has one.
    operation: Option<Row>,
    /// The shard in its row in `workflow_dispatch`, if it has one.
    task: Option<Uuid>,
    /// Its row in `activity_dispatch`, if it has one.
    activity: Option<Row>,
}

const OPERATION_COLUMNS: &[(&str, i32)] = &[
    ("source_run_key", UUID),
    ("kind", INT2),
    ("initiating_event_id", INT8),
    ("source_home", UUID),
    ("requested_event_id", INT8),
    ("attempt", INT8),
    ("due_at", TIMESTAMPTZ),
    ("target_namespace", UUID),
    ("target_workflow_id", TEXT),
];

/// The kind of [`operation_row`].
pub(super) const SIGNAL: OperationKind = OperationKind::ExternalSignal;

/// The columns of an operation's row that the tests damage.
const KIND: usize = 1;
const ATTEMPT: usize = 5;
const TARGET_WORKFLOW: usize = 8;

fn operation_row(run: RunKey, event: i64, shard: Uuid) -> Row {
    vec![
        uuid(run.0),
        int2(SIGNAL as i16),
        int8(event),
        uuid(shard),
        int8(event),
        int8(1),
        int8(0),
        None,
        None,
    ]
}

const ACTIVITY_COLUMNS: &[(&str, i32)] = &[
    ("key", UUID),
    ("run_key", UUID),
    ("activity_id", TEXT),
    ("shard_id", UUID),
    ("schedule_event_id", INT8),
    ("attempt", INT4),
    ("stamp", INT8),
];

/// The row of an activity called "a" under `key`.
fn activity_row(key: Uuid, run: RunKey, shard: Uuid) -> Row {
    vec![
        uuid(key),
        uuid(run.0),
        text("a"),
        uuid(shard),
        int8(5),
        int4(1),
        int8(0),
    ]
}

fn home_of(state: &WorkflowState) -> ShardId {
    tokeira_types::execution_home_bundle(
        state.namespace_id.0.as_bytes(),
        state.workflow_id.0.as_bytes(),
        crate::dsql::DsqlPoolConfig::default().shard_count,
    )
}

/// A shard in its stored form that isn't the one of the row's workflow.
fn another_shard(row: &HotRow) -> Uuid {
    DsqlRunRepository::shard_id_to_uuid(ShardId(home_of(&row.state).0 ^ 1))
}

/// The row of a run that nothing is wrong with, and that has no other rows.
fn sound_row() -> HotRow {
    let state = sound_state();
    HotRow {
        deleted: false,
        shard: DsqlRunRepository::shard_id_to_uuid(home_of(&state)),
        sequence: i64::try_from(state.transition_seq.0).unwrap(),
        state,
        operation: None,
        task: None,
        activity: None,
    }
}

/// The fence of the node that owns `home`.
fn owner_of(home: ShardId) -> WriteFence {
    WriteFence::Lease(ExecutionHomeFence {
        home,
        owner: HOME_OWNER.to_owned(),
        epoch: ShardEpoch(HOME_EPOCH.unsigned_abs()),
    })
}

async fn store_of(row: &HotRow) -> DsqlStore {
    let bytes = Some(codec::encode_workflow_state(&row.state).unwrap());
    let unless_deleted = |hot: Row| Some((!row.deleted).then_some(hot).into_iter().collect());
    let operation = row.operation.iter();
    let its_key = |operation: &Row| vec![operation[1].clone(), operation[2].clone()];
    let answers = vec![
        Answer {
            statement: FENCE_READ,
            columns: &[("owner", TEXT), ("epoch", INT8)],
            rows: Some(vec![vec![
                Some(HOME_OWNER.as_bytes().to_vec()),
                Some(HOME_EPOCH.to_be_bytes().to_vec()),
            ]]),
        },
        Answer {
            statement: "SELECT shard_id, transition_seq, state_data, state_parts",
            columns: &[
                ("shard_id", UUID),
                ("transition_seq", INT8),
                ("state_data", BYTEA),
                ("state_parts", INT4),
                ("derived_kinds", INT2),
                ("derived_kinds_seq", INT8),
            ],
            rows: unless_deleted(vec![
                uuid(row.shard),
                int8(row.sequence),
                bytes.clone(),
                None,
                None,
                None,
            ]),
        },
        Answer {
            statement: "SELECT shard_id, state_data, state_parts",
            columns: &[
                ("shard_id", UUID),
                ("state_data", BYTEA),
                ("state_parts", INT4),
            ],
            rows: unless_deleted(vec![uuid(row.shard), bytes.clone(), None]),
        },
        Answer {
            statement: "SELECT state_data, state_parts FROM workflow_hot",
            columns: &[("state_data", BYTEA), ("state_parts", INT4)],
            rows: unless_deleted(vec![bytes, None]),
        },
        Answer {
            statement: "SELECT shard_id FROM workflow_dispatch",
            columns: &[("shard_id", UUID)],
            rows: Some(row.task.iter().map(|shard| vec![uuid(*shard)]).collect()),
        },
        Answer {
            statement: "SELECT kind,initiating_event_id FROM run_operation",
            columns: &[("kind", INT2), ("initiating_event_id", INT8)],
            rows: Some(operation.clone().map(its_key).collect()),
        },
        Answer {
            statement: "FROM run_operation WHERE source_run_key=$1",
            columns: OPERATION_COLUMNS,
            rows: Some(operation.cloned().collect()),
        },
        Answer {
            statement: "dispatch_at, queue_key FROM activity_dispatch",
            columns: ACTIVITY_COLUMNS,
            rows: Some(row.activity.iter().cloned().collect()),
        },
    ];
    scripted_store(Fault::Answers(answers)).await.0
}

/// The result of each repair that a take of `home` makes of `run`.
async fn repair(row: &HotRow, home: ShardId, run: RunKey) -> Repairs {
    let store = store_of(row).await;
    let repo = store.run_repository();
    let fence = owner_of(home);
    let workflow = repo
        .reconcile_workflow_dispatch_run(home, run, fence.clone())
        .await;
    let outbound = repo.reconcile_outbound_run(home, run, fence.clone()).await;
    let mut after = None;
    let activities = loop {
        let page = repo.reconcile_activity_dispatch_page(home, run, after, fence.clone());
        match page.await {
            Ok(page) if page.continuation.is_none() => break Ok(()),
            Ok(page) => after = page.continuation,
            Err(error) => break Err(error),
        }
    };
    [
        ("workflow task", workflow),
        ("outbound", outbound),
        ("activities", activities),
    ]
}

/// The cases of `damage` that would end a take, or that no repair notices.
async fn would_end_a_take<D: Fn(&mut HotRow)>(
    damage: impl IntoIterator<Item = (&'static str, D)>,
) -> Vec<(&'static str, Repairs)> {
    let sound = sound_row();
    let (run, home, shard) = (sound.state.run_key, home_of(&sound.state), sound.shard);
    let left_behind = HotRow {
        deleted: true,
        operation: Some(operation_row(run, 5, shard)),
        task: Some(shard),
        activity: Some(activity_row(activity_dispatch_key(run, "a"), run, shard)),
        ..sound.clone()
    };
    for row in [&sound, &left_behind] {
        for (repair, result) in repair(row, home, run).await {
            assert!(result.is_ok(), "{repair}: {result:?}");
        }
    }
    let mut wrong = Vec::new();
    for (what, damage) in damage {
        let mut row = sound.clone();
        damage(&mut row);
        let repairs = repair(&row, home, run).await;
        let passed_over = |error| skip_unreadable_run(run, "test", error);
        let failures: Vec<_> = repairs
            .iter()
            .filter_map(|(_, r)| r.as_ref().err())
            .collect();
        if failures.is_empty() || !failures.into_iter().all(passed_over) {
            wrong.push((what, repairs));
        }
    }
    wrong
}

#[tokio::test]
async fn a_state_that_contradicts_its_row_does_not_end_a_take() {
    let damage: [Damage<HotRow>; 5] = [
        ("the row of another shard", |row| {
            row.shard = another_shard(row)
        }),
        ("the row of no shard", |row| row.shard = Uuid::nil()),
        ("the state of another workflow", |row| {
            let home = home_of(&row.state);
            row.state.workflow_id = (0..)
                .map(|n| WorkflowId(format!("other-{n}")))
                .find(|id| {
                    let mut state = row.state.clone();
                    state.workflow_id = id.clone();
                    home_of(&state) != home
                })
                .unwrap();
        }),
        ("the state of another run", |row| {
            row.state.run_key = RunKey::new();
        }),
        ("the state of another transition", |row| row.sequence += 1),
    ];
    let wrong = would_end_a_take(damage).await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The check of a repeated start marks such a run, as the repairs of a take do.
#[tokio::test]
async fn a_repeated_start_of_an_activity_finds_a_run_in_another_shard_damaged() {
    let sound = sound_row();
    let (state, home) = (&sound.state, home_of(&sound.state));
    for (shard, damaged) in [
        (sound.shard, false),
        (another_shard(&sound), true),
        (Uuid::nil(), true),
    ] {
        let store = store_of(&HotRow {
            shard,
            ..sound.clone()
        })
        .await;
        let repo = store.run_repository();
        let checked = repo
            .validate_activity_start_observation(state, "a", home, owner_of(home))
            .await;
        let marked = |error| skip_unreadable_run(state.run_key, "test", error);
        assert_eq!(checked.is_err(), damaged, "{checked:?}");
        assert_eq!(checked.as_ref().is_err_and(marked), damaged, "{checked:?}");
    }
}

#[tokio::test]
async fn an_operation_row_that_cannot_be_read_does_not_end_a_take() {
    let with = |deleted: bool, column: usize, value: Option<Vec<u8>>| {
        move |row: &mut HotRow| {
            let mut operation = operation_row(row.state.run_key, 5, row.shard);
            operation[column] = value.clone();
            row.operation = Some(operation);
            row.deleted = deleted;
        }
    };
    let wrong = would_end_a_take([
        ("a later kind", with(false, KIND, int2(7))),
        ("no kind", with(false, KIND, int2(0))),
        (
            "half a target",
            with(false, TARGET_WORKFLOW, text("target")),
        ),
        ("a negative attempt", with(false, ATTEMPT, int8(-1))),
        ("a later kind without a run", with(true, KIND, int2(7))),
        ("no kind without a run", with(true, KIND, int2(0))),
    ])
    .await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[tokio::test]
async fn a_task_row_that_contradicts_its_run_does_not_end_a_take() {
    fn activity(row: &HotRow, key: Uuid, shard: Uuid) -> Option<Row> {
        Some(activity_row(key, row.state.run_key, shard))
    }
    let damage: [Damage<HotRow>; 6] = [
        ("an activity under another key", |row| {
            row.activity = activity(row, Uuid::nil(), row.shard);
        }),
        ("the same without a run", |row| {
            row.deleted = true;
            row.activity = activity(row, Uuid::nil(), row.shard);
        }),
        ("an activity without a run in another shard", |row| {
            row.deleted = true;
            let key = activity_dispatch_key(row.state.run_key, "a");
            row.activity = activity(row, key, another_shard(row));
        }),
        ("the same in no shard", |row| {
            row.deleted = true;
            let key = activity_dispatch_key(row.state.run_key, "a");
            row.activity = activity(row, key, Uuid::nil());
        }),
        ("a workflow task without a run in another shard", |row| {
            row.deleted = true;
            row.task = Some(another_shard(row));
        }),
        ("the same in no shard", |row| {
            row.deleted = true;
            row.task = Some(Uuid::nil());
        }),
    ];
    let wrong = would_end_a_take(damage).await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The arrangements of damaged rows (`true`) among sound ones that a scan meets: each
/// one of up to three rows, then such rows before and after the edge of a page, and more
/// of them together than the largest page holds.
fn arrangements() -> Vec<Vec<bool>> {
    let mut all = vec![
        vec![false, true, false, false],
        vec![false, false, true, true, false],
    ];
    for length in 0..=3_u32 {
        all.extend((0..1_u32 << length).map(|damaged| {
            let is_damaged = |at: u32| damaged & (1_u32 << at) != 0;
            (0..length).map(is_damaged).collect()
        }));
    }
    let mut many = vec![true; 2 * OUTBOUND_PAGE_LIMIT + 1];
    many.push(false);
    all.push(many);
    all
}

/// Go through a scan as the driver does, in pages of `limit`, and return the key of every
/// row found. The driver takes an empty page for the end, and starts over.
pub(super) async fn scan<K: Copy + Debug + Ord, V>(
    limit: usize,
    read: impl AsyncFn(ScanBound<K>, Option<K>, usize) -> anyhow::Result<OutboundPage<K, V>>,
    key: fn(&V) -> K,
) -> anyhow::Result<Vec<K>> {
    let mut found = Vec::new();
    let mut bound = ScanBound::Capture;
    loop {
        let page = read(bound, found.last().copied(), limit).await?;
        assert!(page.rows.len() <= limit);
        if page.rows.is_empty() {
            return Ok(found);
        }
        bound = ScanBound::Through(page.through.expect("a page with rows has a bound"));
        found.extend(page.rows.iter().map(key));
        assert!(found.is_sorted_by(|a, b| a < b), "{found:?}");
    }
}

/// The answers to a scan of one arrangement, the last of them the page's, and the keys of
/// its sound rows.
pub(super) type Scanned<K> = (Vec<Answer>, Vec<K>);

async fn finds_the_sound_rows<K: Copy + Debug + Ord, V>(
    stored: fn(&[bool]) -> Scanned<K>,
    read: impl AsyncFn(
        &DsqlRunRepository,
        ScanBound<K>,
        Option<K>,
        usize,
    ) -> anyhow::Result<OutboundPage<K, V>>,
    key: fn(&V) -> K,
) {
    for damaged in arrangements() {
        let (answers, sound) = stored(&damaged);
        let (store, _) = scripted_store(Fault::Answers(answers)).await;
        let read = async |bound, after, limit| {
            let repo = store.run_repository();
            read(repo, bound, after, limit).await
        };
        for limit in 1..=3 {
            let found = scan(limit, &read, key).await;
            let found = found.unwrap_or_else(|error| panic!("{limit} of {damaged:?}: {error:?}"));
            assert_eq!(found, sound, "{limit} of {damaged:?}");
        }
    }
    // A read that fails says nothing of the rows, and ends no scan.
    let (mut answers, _) = stored(&[false]);
    answers.last_mut().unwrap().rows = None;
    let (store, _) = scripted_store(Fault::Answers(answers)).await;
    let read = read(store.run_repository(), ScanBound::Capture, None, 1).await;
    assert!(read.is_err_and(|error| !is_undecodable(&error)));
}

/// The home whose rows a scan reads.
pub(super) const HOME: ShardId = ShardId(3);

/// The run of a scan's row: two rows of each. Their numbers start again in every run.
fn run_at(at: usize) -> RunKey {
    RunKey(Uuid::from_u128(1 + at as u128 / 2))
}

pub(super) fn stored_operations(damaged: &[bool]) -> Scanned<OperationKey> {
    let mut sound = Vec::new();
    let mut rows = Vec::new();
    for (at, damaged) in damaged.iter().enumerate() {
        let key = OperationKey {
            source_run: run_at(at),
            kind: SIGNAL,
            initiating_event: i64::try_from(1 + at % 2).unwrap(),
        };
        let shard = DsqlRunRepository::shard_id_to_uuid(HOME);
        let mut row = operation_row(key.source_run, key.initiating_event, shard);
        match (damaged, at % 2) {
            (false, _) => sound.push(key),
            (true, 0) => row[TARGET_WORKFLOW] = text("target"),
            (true, _) => row[ATTEMPT] = int8(-1),
        }
        rows.push(row);
    }
    let last = rows.last().map(|row| vec![row[0].clone(), row[2].clone()]);
    let bound = Answer {
        statement: "initiating_event_id DESC",
        columns: &[("source_run_key", UUID), ("initiating_event_id", INT8)],
        rows: Some(last.into_iter().collect()),
    };
    let page = Answer {
        statement: "FROM run_operation",
        columns: OPERATION_COLUMNS,
        rows: Some(rows),
    };
    (vec![bound, page], sound)
}

pub(super) async fn read_operations(
    repo: &DsqlRunRepository,
    bound: ScanBound<OperationKey>,
    after: Option<OperationKey>,
    limit: usize,
) -> anyhow::Result<OutboundPage<OperationKey, OperationRow>> {
    repo.read_operation_page(HOME, SIGNAL, bound, after, limit)
        .await
}

#[tokio::test]
async fn an_outbound_scan_finds_the_operations_between_damaged_rows() {
    let key = |row: &OperationRow| row.incarnation.key;
    finds_the_sound_rows(stored_operations, read_operations, key).await;
}

pub(super) fn stored_intents(damaged: &[bool]) -> Scanned<IntentKey> {
    const COLUMNS: &[(&str, i32)] = &[
        ("source_run_key", UUID),
        ("intent_id", TEXT),
        ("source_home", UUID),
        ("close_seq", INT8),
        ("kind", INT2),
        ("created_at", TIMESTAMPTZ),
    ];
    let mut sound = Vec::new();
    let mut rows = Vec::new();
    for (at, damaged) in damaged.iter().enumerate() {
        let key = IntentKey {
            source_run: run_at(at),
            close_seq: TransitionSeq(7),
            kind: IntentKind::ChildResult,
            ordinal: u32::try_from(1 + at % 2).unwrap(),
        };
        // No kind, a later release's kind, and another transition than its key says.
        let (kind, close_seq) = match (damaged, at % 3) {
            (false, _) => {
                sound.push(key);
                (2, 7)
            }
            (true, 0) => (0, 7),
            (true, 1) => (9, 7),
            (true, _) => (2, 8),
        };
        rows.push(vec![
            uuid(key.source_run.0),
            text(&key.storage_id()),
            uuid(DsqlRunRepository::shard_id_to_uuid(HOME)),
            int8(close_seq),
            int2(kind),
            int8(0),
        ]);
    }
    let bound = Answer {
        statement: "intent_id DESC",
        columns: COLUMNS,
        rows: Some(rows.last().cloned().into_iter().collect()),
    };
    let page = Answer {
        statement: "FROM run_intent",
        columns: COLUMNS,
        rows: Some(rows),
    };
    (vec![bound, page], sound)
}

pub(super) async fn read_intents(
    repo: &DsqlRunRepository,
    bound: ScanBound<IntentKey>,
    after: Option<IntentKey>,
    limit: usize,
) -> anyhow::Result<OutboundPage<IntentKey, IntentDescriptor>> {
    repo.read_intent_page(HOME, bound, after, limit).await
}

#[tokio::test]
async fn an_outbound_scan_finds_the_close_intents_between_damaged_rows() {
    let key = |row: &IntentDescriptor| row.key;
    finds_the_sound_rows(stored_intents, read_intents, key).await;
}

/// The places before and at each of the two rows of a run, for the runs of eight rows and
/// for one before and one behind them.
fn places<K>(key: impl Fn(RunKey, u8) -> K) -> Vec<K> {
    let runs = (0..=5).map(|run| RunKey(Uuid::from_u128(run)));
    runs.flat_map(|run| (0..=2).map(move |number| (run, number)))
        .map(|(run, number)| key(run, number))
        .collect()
}

/// Read a page after every place, up to every other and with every limit, and compare it
/// with the sorted keys. The second of the four runs is of another shard.
async fn finds_what_is_between_two_places<K: Copy + Debug + Ord, V>(
    (mut answers, mut keys): Scanned<K>,
    home_column: usize,
    places: Vec<K>,
    read: impl AsyncFn(
        &DsqlRunRepository,
        ScanBound<K>,
        Option<K>,
        usize,
    ) -> anyhow::Result<OutboundPage<K, V>>,
    key: fn(&V) -> K,
) {
    let rows = answers.last_mut().unwrap().rows.as_mut().unwrap();
    for row in &mut rows[2..4] {
        row[home_column] = uuid(DsqlRunRepository::shard_id_to_uuid(ShardId(4)));
    }
    keys.drain(2..4);
    let (store, _) = scripted_store(Fault::Answers(answers)).await;
    for place in std::iter::once(None).chain(places.iter().copied().map(Some)) {
        for end in &places {
            for limit in 1..=keys.len() + 1 {
                let bound = ScanBound::Through(*end);
                let page = read(store.run_repository(), bound, place, limit).await;
                let found: Vec<_> = page.unwrap().rows.iter().map(key).collect();
                let between = |key: &K| place.is_none_or(|place| *key > place) && key <= end;
                let expected = keys.iter().copied().filter(between).take(limit);
                let expected: Vec<_> = expected.collect();
                assert_eq!(found, expected, "{limit} after {place:?} up to {end:?}");
            }
        }
    }
}

#[tokio::test]
async fn a_page_of_operations_has_those_between_its_place_and_the_end() {
    let (mut answers, keys) = stored_operations(&[false; 8]);
    // The scan is of one kind, and the runs have others too.
    let rows = answers.last_mut().unwrap().rows.as_mut().unwrap();
    let mut others = rows.clone();
    for row in &mut others {
        row[KIND] = int2(OperationKind::ChildStart as i16);
    }
    rows.extend(others);
    let places = places(|source_run, number| OperationKey {
        source_run,
        kind: SIGNAL,
        initiating_event: number.into(),
    });
    let key = |row: &OperationRow| row.incarnation.key;
    finds_what_is_between_two_places((answers, keys), 3, places, read_operations, key).await;
}

#[tokio::test]
async fn a_page_of_close_intents_has_those_between_its_place_and_the_end() {
    let places = places(|source_run, number| IntentKey {
        source_run,
        close_seq: TransitionSeq(7),
        kind: IntentKind::ChildResult,
        ordinal: number.into(),
    });
    let key = |row: &IntentDescriptor| row.key;
    let stored = stored_intents(&[false; 8]);
    finds_what_is_between_two_places(stored, 2, places, read_intents, key).await;
}

pub(super) fn stored_publications(damaged: &[bool]) -> Scanned<Uuid> {
    let mut sound = Vec::new();
    let mut rows = Vec::new();
    for (at, damaged) in damaged.iter().enumerate() {
        let id = Uuid::from_u128(1 + at as u128);
        let clock = postcard::to_allocvec(&time::OffsetDateTime::UNIX_EPOCH).unwrap();
        let (clock, digest) = match (damaged, at % 2) {
            (false, _) => {
                sound.push(id);
                (clock, vec![0; 32])
            }
            (true, 0) => (Vec::new(), vec![0; 32]),
            (true, _) => (clock, vec![0; 31]),
        };
        rows.push(vec![
            uuid(id),
            uuid(Uuid::nil()),
            uuid(run_at(at).0),
            uuid(Uuid::nil()),
            Some(clock),
            uuid(DsqlRunRepository::shard_id_to_uuid(HOME)),
            Some(digest),
        ]);
    }
    let bound = Answer {
        statement: "preparation_id DESC",
        columns: &[("preparation_id", UUID)],
        rows: Some(
            rows.last()
                .map(|row| row[..1].to_vec())
                .into_iter()
                .collect(),
        ),
    };
    let page = Answer {
        statement: "FROM run_preparation",
        columns: &[
            ("preparation_id", UUID),
            ("generation", UUID),
            ("target_run_key", UUID),
            ("run_id", UUID),
            ("started_at_data", BYTEA),
            ("source_home", UUID),
            ("manifest_digest", BYTEA),
        ],
        rows: Some(rows),
    };
    (vec![bound, page], sound)
}

#[tokio::test]
async fn an_outbound_scan_finds_the_published_runs_between_damaged_rows() {
    let read = async |repo: &DsqlRunRepository, bound, after, limit| {
        repo.read_published_preparations(HOME, bound, after, limit)
            .await
    };
    let key = |token: &PreparationToken| token.id;
    finds_the_sound_rows(stored_publications, read, key).await;
}

/// The driver scans on and on, so the operator is told of a run once.
#[tokio::test]
async fn a_scan_reports_an_unreadable_run_once() {
    let warnings = Warnings::default();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
    // The second row is one that needs a newer release.
    let (answers, sound) = stored_intents(&[false, true]);
    let (store, _) = scripted_store(Fault::Answers(answers)).await;
    let read = async |bound, after, limit| {
        let repo = store.run_repository();
        repo.read_intent_page(HOME, bound, after, limit).await
    };
    for _ in 0..3 {
        let found = scan(1, &read, |row: &IntentDescriptor| row.key).await;
        assert_eq!(found.unwrap(), sound);
    }
    assert_eq!(
        warnings.messages(),
        ["skipping a run that needs a newer release"]
    );
}

/// What each report of a damaged run names as damaged.
#[derive(Clone, Default)]
struct Named(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> Layer<S> for Named {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        event.record(&mut |field: &tracing::field::Field, value: &dyn Debug| {
            if field.name() == "damaged" {
                self.0.lock().unwrap().push(format!("{value:?}"));
            }
        });
    }
}

/// A run has rows in several tables, and an operator has to know which one to repair. The
/// pages of a shard's recovery are read again too, by the sampler of worker compute.
#[tokio::test]
async fn the_log_names_what_is_damaged_once() {
    let named = Named::default();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(named.clone()));
    let (operations, _) = stored_operations(&[false, true]);
    let (operations, _) = scripted_store(Fault::Answers(operations)).await;
    let states = store_with(&Stored::default(), &sound_state()).await;
    for _ in 0..3 {
        let page = operations.run_repository().read_operation_page(
            HOME,
            SIGNAL,
            ScanBound::Capture,
            None,
            2,
        );
        assert_eq!(page.await.unwrap().rows.len(), 1);
        let page = states
            .run_repository()
            .list_recovery_candidates_for_shard(ShardId(0), None, 10);
        assert_eq!(page.await.unwrap().states.len(), 1);
    }
    let named = named.0.lock().unwrap();
    let damaged = ["run_operation row", "workflow_hot.state_data"];
    assert_eq!(*named, damaged.map(|what| format!("{what:?}")));
}

/// The rows of a queue's page of workflow tasks, or of a shard's page of sticky ones.
fn task_rows(sticky: bool, sequences: &[i64]) -> Vec<Row> {
    let row = |(at, sequence): (usize, &i64)| {
        vec![
            uuid(run_at(2 * at).0),
            uuid(DsqlRunRepository::shard_id_to_uuid(HOME)),
            uuid(Uuid::nil()),
            text("queue"),
            text("queue"),
            Some(vec![u8::from(sticky)]),
            int2(0),
            None,
            None,
            int8(*sequence),
            int8(0),
            int2(3),
            None,
            sticky.then(|| b"worker".to_vec()),
            sticky.then(|| 0_i64.to_be_bytes().to_vec()),
        ]
    };
    sequences.iter().enumerate().map(row).collect()
}

/// Its workers go on to the tasks behind it, and the queue's backlog is counted.
#[tokio::test]
async fn a_workflow_task_that_cannot_be_read_costs_only_its_own_work() {
    // The tasks' sequences, of which zero belongs to no task, the places of those that
    // can be read, and whether the page is the last.
    const PAGES: [(&[i64], &[usize], bool); 5] = [
        (&[1, 0], &[0], false),
        (&[0, 1], &[1], false),
        (&[0, 0], &[], false),
        (&[0], &[], true),
        (&[], &[], true),
    ];
    let limit = NonZeroU32::new(2).unwrap();
    let range = WorkflowDiscoveryRange {
        namespace_id: NamespaceId(Uuid::nil()),
        queue_name: TaskQueueName("queue".into()),
        routing: WorkflowDispatchRouting::Live,
    };
    for (sequences, readable, exhausted) in PAGES {
        let store = async |sticky| {
            let answers = vec![Answer {
                statement: "SELECT intent.* FROM candidates",
                columns: &[
                    ("run_key", UUID),
                    ("shard_id", UUID),
                    ("queue_namespace", UUID),
                    ("queue_name", TEXT),
                    ("normal_queue_name", TEXT),
                    ("sticky", BOOL),
                    ("routing_mode", INT2),
                    ("deployment", TEXT),
                    ("build_id", TEXT),
                    ("logical_seq", INT8),
                    ("scheduled_at", TIMESTAMPTZ),
                    ("priority_key", INT2),
                    ("priority_data", BYTEA),
                    ("sticky_worker", TEXT),
                    ("schedule_to_start_deadline", TIMESTAMPTZ),
                ],
                rows: Some(task_rows(sticky, sequences)),
            }];
            scripted_store(Fault::Answers(answers)).await.0
        };
        let readable: Vec<_> = readable.iter().map(|at| run_at(2 * at)).collect();
        let last = sequences.len().checked_sub(1).map(|at| run_at(2 * at));

        let queue = store(false).await;
        let queue = queue.run_repository();
        let page = queue.list_workflow_dispatch_page(&range, None, limit).await;
        let page = page.unwrap();
        let found = page.candidates.iter().map(|row| row.incarnation.run_key);
        assert!(found.eq(readable.iter().copied()), "{sequences:?}");
        assert_eq!(page.last_examined.map(|place| place.run_key), last);
        assert_eq!(page.exhausted, exhausted);

        let shard = store(true).await;
        let shard = shard.run_repository();
        let page = shard.list_sticky_workflow_dispatch(HOME, None, limit).await;
        let page = page.unwrap();
        let found = page.candidates.iter().map(|row| row.incarnation.run_key);
        assert!(found.eq(readable), "{sequences:?}");
        assert_eq!((page.last_examined, page.exhausted), (last, exhausted));
    }
}
