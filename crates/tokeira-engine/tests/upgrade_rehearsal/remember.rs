//! Saves what a store says before an upgrade, through the release that wrote
//! it, so that [`crate::compare`] can ask the next release the same questions.
//!
//! Histories are kept as the bytes that came over the wire. A client that
//! decodes and encodes them again drops what it doesn't know, and would find
//! two different answers equal.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use prost::Message;
use serde_json::json;
use tokeira_proto::public::temporal::api::{
    common::v1::{Payload, WorkflowExecution},
    enums::v1::WorkflowExecutionStatus,
    history::v1::{HistoryEvent, history_event::Attributes as Event},
    workflow::v1::WorkflowExecutionInfo,
    workflowservice::v1::{
        CountWorkflowExecutionsRequest, DescribeWorkflowExecutionRequest,
        ListWorkflowExecutionsRequest,
    },
};
use tokio::{sync::Semaphore, task::JoinSet};

use crate::{
    fill::{IDS, Id, KEYWORD, NUMBER, TEXT, status},
    front::{Front, Rpc},
    record::Recorder,
};

/// What was remembered.
pub(crate) const REMEMBERED: &str = "remembered.bin";
/// How many runs are read side by side.
pub(crate) const AT_ONCE: usize = 32;

/// Finds runs by each kind of value. All of them find runs of the fill only,
/// whose values never change, so an upgrade may neither add nor lose one.
const QUERIES: [(&str, &str); 5] = [
    ("keyword", "= 'waiting-3'"),
    ("keyword", "STARTS_WITH 'rich-'"),
    ("text", "= '7'"),
    ("text", "= 'rehearsal' AND <number> BETWEEN 10 AND 30"),
    ("number", "= 12"),
];

/// A request for a history whose events stay bytes. On the wire a message
/// inside another one is its bytes, so this answer reads the same call.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct RawHistoryRequest {
    #[prost(string, tag = "1")]
    namespace: String,
    #[prost(message, optional, tag = "2")]
    execution: Option<WorkflowExecution>,
    #[prost(bytes = "vec", tag = "4")]
    next_page_token: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct RawHistoryResponse {
    #[prost(message, optional, tag = "1")]
    history: Option<RawHistory>,
    #[prost(bytes = "vec", tag = "3")]
    next_page_token: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct RawHistory {
    #[prost(bytes = "vec", repeated, tag = "1")]
    events: Vec<Vec<u8>>,
}

impl Rpc for RawHistoryRequest {
    type Answer = RawHistoryResponse;
    const NAME: &'static str = "GetWorkflowExecutionHistory";
    const PATH: &'static str =
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory";
}

/// One run as it was.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct SavedRun {
    #[prost(string, tag = "1")]
    pub(crate) namespace: String,
    #[prost(string, tag = "2")]
    pub(crate) workflow_id: String,
    #[prost(string, tag = "3")]
    pub(crate) run_id: String,
    #[prost(string, tag = "4")]
    pub(crate) kind: String,
    #[prost(bytes = "vec", repeated, tag = "5")]
    pub(crate) events: Vec<Vec<u8>>,
    #[prost(message, optional, tag = "6")]
    pub(crate) info: Option<WorkflowExecutionInfo>,
}

impl SavedRun {
    pub(crate) fn closed(&self) -> bool {
        self.info
            .as_ref()
            .is_some_and(|info| info.status() != WorkflowExecutionStatus::Running)
    }
}

/// How many runs of a namespace had a status.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct SavedCount {
    #[prost(string, tag = "1")]
    pub(crate) namespace: String,
    #[prost(string, tag = "2")]
    pub(crate) status: String,
    #[prost(int64, tag = "3")]
    pub(crate) count: i64,
}

/// The runs that a query found, each as its workflow's and its own ID.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct SavedList {
    #[prost(string, tag = "1")]
    pub(crate) namespace: String,
    #[prost(string, tag = "2")]
    pub(crate) query: String,
    #[prost(string, repeated, tag = "3")]
    pub(crate) runs: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct Remembered {
    #[prost(message, repeated, tag = "1")]
    pub(crate) runs: Vec<SavedRun>,
    #[prost(message, repeated, tag = "2")]
    pub(crate) counts: Vec<SavedCount>,
    #[prost(message, repeated, tag = "3")]
    pub(crate) lists: Vec<SavedList>,
}

impl Remembered {
    pub(crate) fn read(folder: &Path) -> Result<Self> {
        let path = folder.join(REMEMBERED);
        let bytes = fs::read(&path)
            .with_context(|| format!("{}: run the stage remember first", path.display()))?;
        Self::decode(bytes.as_slice()).with_context(|| format!("read {}", path.display()))
    }
}

/// The IDs that a fill wrote down.
pub(crate) fn read_ids(folder: &Path) -> Result<Vec<Id>> {
    let path = folder.join(IDS);
    let text = fs::read_to_string(&path)
        .with_context(|| format!("{}: run the stage fill first", path.display()))?;
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| {
            let parts: Vec<_> = line.split('\t').collect();
            let [kind, namespace, id, shard] = parts.as_slice() else {
                anyhow::bail!("{}: {line:?} has no four parts", path.display());
            };
            Ok(Id {
                kind: (*kind).to_owned(),
                namespace: (*namespace).to_owned(),
                id: (*id).to_owned(),
                shard: shard.parse().ok(),
            })
        })
        .collect()
}

/// Every kind of thing in the file of IDs that is a run, with the type under
/// which its runs stand and how many runs one ID has.
pub(crate) const RUNS: [(&str, i64); 8] = [
    ("closed", 1),
    ("waiting", 1),
    // It continues as new twice.
    ("rich-closed", 3),
    ("rich-open", 1),
    ("child", 1),
    ("nexus-caller", 1),
    ("nexus-handler", 1),
    ("versioned", 1),
];

/// Chooses at most `most` runs, the same number of each kind while a kind has
/// enough, and spread over all of a kind's IDs: the first ones of a sorted
/// list all lie in one namespace.
fn choose(ids: &[Id], most: usize) -> Vec<Id> {
    let mut kinds = BTreeMap::<&str, Vec<&Id>>::new();
    for id in ids {
        if RUNS.iter().any(|(kind, _)| *kind == id.kind) {
            kinds.entry(&id.kind).or_default().push(id);
        }
    }
    let mut quota: BTreeMap<_, _> = kinds.keys().map(|kind| (*kind, 0_usize)).collect();
    let mut left = most;
    while left > 0 {
        let before = left;
        for (kind, quota) in &mut quota {
            if left > 0 && *quota < kinds[kind].len() {
                *quota += 1;
                left -= 1;
            }
        }
        if left == before {
            break;
        }
    }
    kinds
        .iter()
        .flat_map(|(kind, ids)| {
            let quota = quota[kind];
            (0..quota).map(move |place| ids[place * ids.len() / quota].clone())
        })
        .collect()
}

/// The events of one run as the server sent them.
pub(crate) async fn raw_history(
    front: &Front,
    namespace: &str,
    workflow_id: &str,
    run_id: &str,
) -> Result<Vec<Vec<u8>>> {
    let mut events = Vec::new();
    let mut next_page_token = Vec::new();
    loop {
        let page = front
            .call(RawHistoryRequest {
                namespace: namespace.to_owned(),
                execution: Some(WorkflowExecution {
                    workflow_id: workflow_id.to_owned(),
                    run_id: run_id.to_owned(),
                }),
                next_page_token,
            })
            .await?;
        events.extend(page.history.unwrap_or_default().events);
        next_page_token = page.next_page_token;
        if next_page_token.is_empty() {
            return Ok(events);
        }
    }
}

/// Saves a run, and the runs that it continues, the last one first.
async fn save(front: &Front, id: &Id) -> Result<Vec<SavedRun>> {
    let mut saved = Vec::new();
    let mut run_id = String::new();
    loop {
        // Its history can be read without the run's ID too, but then the two
        // answers could be about two runs.
        let answer = front
            .call(DescribeWorkflowExecutionRequest {
                namespace: id.namespace.clone(),
                execution: Some(WorkflowExecution {
                    workflow_id: id.id.clone(),
                    run_id: run_id.clone(),
                }),
            })
            .await?;
        ensure!(
            status(&answer) != WorkflowExecutionStatus::Unspecified,
            "{} has no status",
            id.id
        );
        let info = answer.workflow_execution_info.unwrap_or_default();
        run_id = info.execution.clone().unwrap_or_default().run_id;
        let events = raw_history(front, &id.namespace, &id.id, &run_id).await?;
        let first = events.first().context("an empty history")?;
        let before = match HistoryEvent::decode(first.as_slice())?.attributes {
            Some(Event::WorkflowExecutionStartedEventAttributes(start)) => {
                start.continued_execution_run_id
            }
            _ => String::new(),
        };
        saved.push(SavedRun {
            namespace: id.namespace.clone(),
            workflow_id: id.id.clone(),
            run_id,
            kind: id.kind.clone(),
            events,
            info: Some(info),
        });
        if before.is_empty() {
            return Ok(saved);
        }
        run_id = before;
    }
}

/// Counts the runs of a namespace by status. The runs that a schedule starts
/// are left out: they come and go while nobody asks for them.
pub(crate) async fn count_by_status(front: &Front, namespace: &str) -> Result<Vec<SavedCount>> {
    let answer = front
        .call(CountWorkflowExecutionsRequest {
            namespace: namespace.to_owned(),
            query: "WorkflowType != 'scheduled' GROUP BY ExecutionStatus".to_owned(),
        })
        .await?;
    let mut counts: Vec<_> = answer
        .groups
        .into_iter()
        .map(|group| SavedCount {
            namespace: namespace.to_owned(),
            status: said(group.group_values.first()),
            count: group.count,
        })
        .collect();
    counts.sort_by(|one, other| one.status.cmp(&other.status));
    Ok(counts)
}

/// A payload of a JSON text, as the text.
fn said(payload: Option<&Payload>) -> String {
    let data = payload.map(|payload| payload.data.as_slice());
    data.and_then(|data| serde_json::from_slice(data).ok())
        .unwrap_or_else(|| "?".to_owned())
}

/// The runs that a query finds, all pages of them.
pub(crate) async fn list(front: &Front, namespace: &str, query: &str) -> Result<BTreeSet<String>> {
    let mut found = BTreeSet::new();
    let mut next_page_token = Vec::new();
    loop {
        let page = front
            .call(ListWorkflowExecutionsRequest {
                namespace: namespace.to_owned(),
                page_size: 1_000,
                next_page_token,
                query: query.to_owned(),
            })
            .await?;
        for run in page.executions {
            let WorkflowExecution {
                workflow_id,
                run_id,
            } = run.execution.unwrap_or_default();
            let new = found.insert(format!("{workflow_id}/{run_id}"));
            ensure!(new, "{query}: {workflow_id} is listed twice");
        }
        next_page_token = page.next_page_token;
        if next_page_token.is_empty() {
            return Ok(found);
        }
    }
}

/// The queries with the names of the kit's own attributes.
fn queries() -> impl Iterator<Item = String> {
    QUERIES.iter().map(|(by, condition)| {
        let name = match *by {
            "keyword" => KEYWORD,
            "text" => TEXT,
            _ => NUMBER,
        };
        format!("{name} {}", condition.replace("<number>", NUMBER))
    })
}

/// Remembers up to `most` runs with their histories, and what the lists and
/// the counts of each namespace say.
pub(crate) async fn remember(
    front: &Arc<Front>,
    recorder: &Recorder,
    namespaces: &[String],
    folder: &Path,
    most: usize,
) -> Result<Remembered> {
    let mut remembered = Remembered::default();
    let places = Arc::new(Semaphore::new(AT_ONCE));
    let mut saving = JoinSet::new();
    for id in choose(&read_ids(folder)?, most) {
        let (front, places) = (Arc::clone(front), Arc::clone(&places));
        saving.spawn(async move {
            let _place = places.acquire_owned().await?;
            save(&front, &id)
                .await
                .with_context(|| format!("remember {} in {}", id.id, id.namespace))
        });
    }
    while let Some(saved) = saving.join_next().await {
        remembered
            .runs
            .extend(saved.context("the reader of a run panicked")??);
    }
    remembered.runs.sort_by(|one, other| {
        let key = |run: &SavedRun| (run.namespace.clone(), run.workflow_id.clone());
        key(one).cmp(&key(other))
    });
    for namespace in namespaces {
        remembered
            .counts
            .extend(count_by_status(front, namespace).await?);
        for query in queries() {
            let runs = list(front, namespace, &query).await?;
            remembered.lists.push(SavedList {
                namespace: namespace.clone(),
                query,
                runs: runs.into_iter().collect(),
            });
        }
    }
    crate::record::replace_bytes(&folder.join(REMEMBERED), &remembered.encode_to_vec())?;
    let events: usize = remembered.runs.iter().map(|run| run.events.len()).sum();
    recorder.note(
        "remembered",
        json!({
            "runs": remembered.runs.len(),
            "events": events,
            "listed": remembered.lists.iter().map(|list| list.runs.len()).sum::<usize>(),
            "calls": front.report(),
        }),
    );
    Ok(remembered)
}

#[test]
fn runs_of_every_kind_are_chosen() {
    let id = |kind: &str, index: usize| Id {
        kind: kind.to_owned(),
        namespace: format!("rehearsal-{}", index / 50),
        id: format!("{kind}-{index:03}"),
        shard: Some(0),
    };
    let mut ids: Vec<_> = (0..200).map(|index| id("closed", index)).collect();
    ids.extend((0..3).map(|index| id("rich-open", index)));
    // No run, and never chosen.
    ids.push(id("schedule", 0));
    let chosen = choose(&ids, 11);
    let of = |kind: &str| chosen.iter().filter(|id| id.kind == kind).count();
    assert_eq!(
        (chosen.len(), of("closed"), of("rich-open")),
        (11, 8, 3),
        "{chosen:?}"
    );
    let spaces: BTreeSet<_> = chosen.iter().map(|id| &id.namespace).collect();
    assert_eq!(spaces.len(), 4, "the closed ones are from every namespace");
    assert_eq!(choose(&ids, 1_000).len(), 203);
}
