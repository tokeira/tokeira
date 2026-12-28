//! Ends what an upgrade left open, and compares the store with what was
//! remembered before it.
//!
//! The comparison looks for four things: a history that changed, a signal that
//! was lost or taken twice, a run that didn't go on, and a list or a count
//! that says something else. It never stops at the first difference. One
//! cause often shows in many runs, and which runs they are is what tells it.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{Display, Write as _},
    fs,
    path::Path,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, anyhow};
use prost::Message;
use serde::Deserialize as _;
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokeira_proto::public::temporal::api::{
    common::v1::{Memo, SearchAttributes},
    enums::v1::{ActivityExecutionStatus, PendingWorkflowTaskState, WorkflowExecutionStatus},
    history::v1::{HistoryEvent, history_event::Attributes as Event},
    workflow::v1::WorkflowExecutionInfo,
    workflowservice::v1::{
        CountWorkflowExecutionsRequest, DescribeActivityExecutionRequest,
        DescribeWorkflowExecutionRequest, RespondActivityTaskCompletedByIdRequest,
        SignalWorkflowExecutionRequest,
    },
};
use tokio::{sync::Semaphore, task::JoinSet};
use tonic::Code;
use uuid::Uuid;

use crate::{
    between::time_of,
    fields::differing,
    fill::{DAMAGED, GIVEN_UP, Id, KEYWORD, status},
    front::{Failed, Front},
    record::{ANSWERS, Recorder, replace},
    remember::{
        AT_ONCE, RUNS, Remembered, SavedCount, SavedList, SavedRun, count_by_status, list,
        raw_history, read_ids,
    },
    settings::Dsql,
    store::{self, Healing, Published},
    summary::{self, names},
    wait::until,
    work::{FINISH, HELD, HELD_FOR, execution, payloads},
};

/// Every difference of the last comparison, one a line.
pub(crate) const DIFFERENCES: &str = "differences.txt";
/// How often the last comparison met each thing that differs and may, one kind
/// a line. A judge that lets something pass has to say what and how often.
pub(crate) const ACCEPTED: &str = "accepted.txt";
/// The event that says that everything open was told to end. A comparison
/// before it can't ask that a run is over.
const FINISHED: &str = "finished";
/// The event with what the store said of the damaged run before it ended.
const HEALING: &str = "healing";
const LOOK: Duration = Duration::from_millis(500);

/// The kinds that wait for [`FINISH`] in some of their runs.
const WAITING: [&str; 5] = [
    "waiting",
    "rich-open",
    "child",
    "nexus-handler",
    "versioned",
];

/// Takes an answer that says that the thing is over for success.
fn over_or<T>(result: Result<T, Failed>) -> Result<()> {
    match result {
        Err(failed) if failed.status.code() != Code::NotFound => Err(failed.into()),
        _ => Ok(()),
    }
}

/// Tells every run that waits to end, gives each activity that is running its
/// result, and waits up to `limit` until all runs of the fill are over. Its
/// workers have to be running. A run that can't be told, or isn't over by
/// then, is no failure here: the comparison names it.
pub(crate) async fn finish(
    front: &Arc<Front>,
    recorder: &Recorder,
    folder: &Path,
    limit: Duration,
    store: Option<&Dsql>,
) -> Result<()> {
    let ids = read_ids(folder)?;
    // Before the damaged run ends: its last change writes all its values, and
    // afterward nothing could tell whether the upgrade had healed it.
    if let Some((run, looked)) = damaged_run(store, &summary::events(folder)?).await {
        let (healing, error) = match looked {
            Ok(healing) => (Some(healing), None),
            Err(error) => (None, Some(format!("{error:#}"))),
        };
        recorder.note(
            HEALING,
            json!({ "run": run, "found": healing, "error": error }),
        );
    }
    let places = Arc::new(Semaphore::new(AT_ONCE));
    let mut ending = JoinSet::new();
    for id in ids.clone() {
        let (front, places) = (Arc::clone(front), Arc::clone(&places));
        ending.spawn(async move {
            let _place = places.acquire_owned().await?;
            end(&front, &id)
                .await
                .with_context(|| format!("end {} in {}", id.id, id.namespace))
        });
    }
    let mut untold = Vec::new();
    while let Some(ended) = ending.join_next().await {
        if let Err(error) = ended.context("the end of a run panicked")? {
            untold.push(format!("{error:#}"));
        }
    }
    let spaces: BTreeSet<_> = ids.iter().map(|id| id.namespace.clone()).collect();
    let over = until(limit, LOOK, "the runs of the fill to end", || async {
        let mut open = 0;
        for space in &spaces {
            open += count(front, space, &format!("{} AND {OPEN}", of_the_fill())).await?;
        }
        Ok(if open == 0 {
            Ok(())
        } else {
            Err(format!("{open} runs are open"))
        })
    })
    .await;
    recorder.note(
        FINISHED,
        json!({
            "late": over.as_ref().err().map(|error| format!("{error:#}")),
            "untold": untold,
            "calls": front.report(),
        }),
    );
    Ok(())
}

/// Looks what became of the run whose Text value the fill deleted, and names
/// it. `None` if the fill deleted none.
async fn damaged_run(store: Option<&Dsql>, events: &[Value]) -> Option<(String, Result<Healing>)> {
    let damaged = events.iter().rfind(|event| event["event"] == DAMAGED)?;
    let part = |name: &str| damaged[name].as_str().unwrap_or("?").to_owned();
    let look = async {
        let store = store.context("only the database can tell, and none was named")?;
        let published = Published::deserialize(&damaged["published"])
            .context("read which version was damaged")?;
        store::healing(store, &published).await
    };
    let run = format!("{} {}", part("namespace"), part("workflow_id"));
    Some((run, look.await))
}

/// What is wrong with the damaged run, if anything is. That it couldn't be
/// healed is no difference as long as the store says so: an operator then
/// finds it and can repair it.
pub(crate) fn unhealed(found: &Healing) -> Option<&'static str> {
    if found.rows > 0 || found.unresolved.is_some() {
        None
    } else if found.same_version {
        Some("its deleted Text value isn't back, and it isn't listed as unresolved either")
    } else {
        Some("it changed before anybody looked whether its deleted Text value was back")
    }
}

const OPEN: &str = "ExecutionStatus = 'Running'";

/// The runs that a fill made, by the types that only it uses.
fn of_the_fill() -> String {
    let types: Vec<_> = RUNS.iter().map(|(kind, _)| format!("'{kind}'")).collect();
    format!("WorkflowType IN ({})", types.join(", "))
}

async fn end(front: &Front, id: &Id) -> Result<()> {
    if id.kind == "rich-open" || (id.kind == "activity" && id.id.ends_with(HELD)) {
        // The first attempt was taken before the upgrade and is still
        // running. Its result has to count now, or else the server has given
        // up on it and tries again, which a worker answers.
        let (workflow_id, activity_id) = match id.kind.as_str() {
            "activity" => (String::new(), id.id.clone()),
            _ => (id.id.clone(), HELD.to_owned()),
        };
        over_or(
            front
                .call(RespondActivityTaskCompletedByIdRequest {
                    namespace: id.namespace.clone(),
                    workflow_id,
                    activity_id,
                    result: Some(payloads(&"after the upgrade")),
                    ..Default::default()
                })
                .await,
        )?;
    }
    if WAITING.contains(&id.kind.as_str()) {
        // Some of these kinds have runs that didn't wait. The refusal of a
        // signal to one that is over would stand among the failed calls.
        let run = front
            .call(DescribeWorkflowExecutionRequest {
                namespace: id.namespace.clone(),
                execution: execution(&id.id),
            })
            .await?;
        if status(&run) != WorkflowExecutionStatus::Running {
            return Ok(());
        }
        let signal = SignalWorkflowExecutionRequest {
            namespace: id.namespace.clone(),
            workflow_execution: execution(&id.id),
            signal_name: FINISH.to_owned(),
            request_id: Uuid::new_v4().to_string(),
            ..Default::default()
        };
        over_or(front.call(signal).await)?;
    }
    Ok(())
}

async fn count(front: &Front, namespace: &str, query: &str) -> Result<i64> {
    let request = CountWorkflowExecutionsRequest {
        namespace: namespace.to_owned(),
        query: query.to_owned(),
    };
    Ok(front.call(request).await?.count)
}

/// What a look at a run finds.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Found {
    pub(crate) wrong: Vec<String>,
    /// What differs and may, and how often.
    pub(crate) accepted: BTreeMap<String, usize>,
}

impl Found {
    fn accept(&mut self, what: String) {
        *self.accepted.entry(what).or_default() += 1;
    }

    fn add(&mut self, other: Self) {
        self.wrong.extend(other.wrong);
        for (what, times) in other.accepted {
            *self.accepted.entry(what).or_default() += times;
        }
    }
}

const MEMO: &str = "empty memo";
const ATTRIBUTES: &str = "empty search attributes";
const NO_TIMEOUT: &str = "run timeout of 0 s";

/// Takes a memo that has no field out.
fn take_memo(memo: &mut Option<Memo>) -> Option<&'static str> {
    let taken = memo.take_if(|memo| memo.fields.is_empty());
    taken.map(|_| MEMO)
}

fn take_attributes(attributes: &mut Option<SearchAttributes>) -> Option<&'static str> {
    let taken = attributes.take_if(|attributes| attributes.indexed_fields.is_empty());
    taken.map(|_| ATTRIBUTES)
}

/// Takes out of an event what says as much as its absence, and names it.
///
/// These three are all that the releases may write differently. A client reads
/// either form as "none", so a run goes on the same with both. Every other
/// field has to stay as it was.
fn take_nothings(event: &mut HistoryEvent) -> BTreeSet<&'static str> {
    let (memo, attributes, timeout) = match &mut event.attributes {
        Some(Event::WorkflowExecutionStartedEventAttributes(start)) => (
            Some(&mut start.memo),
            &mut start.search_attributes,
            Some(&mut start.workflow_run_timeout),
        ),
        Some(Event::WorkflowExecutionContinuedAsNewEventAttributes(next)) => (
            Some(&mut next.memo),
            &mut next.search_attributes,
            Some(&mut next.workflow_run_timeout),
        ),
        Some(Event::StartChildWorkflowExecutionInitiatedEventAttributes(child)) => (
            Some(&mut child.memo),
            &mut child.search_attributes,
            Some(&mut child.workflow_run_timeout),
        ),
        Some(Event::UpsertWorkflowSearchAttributesEventAttributes(upsert)) => {
            (None, &mut upsert.search_attributes, None)
        }
        _ => return BTreeSet::new(),
    };
    let no_timeout = timeout
        .and_then(|timeout| timeout.take_if(|timeout| timeout.seconds == 0 && timeout.nanos == 0));
    memo.and_then(take_memo)
        .into_iter()
        .chain(take_attributes(attributes))
        .chain(no_timeout.map(|_| NO_TIMEOUT))
        .collect()
}

/// Names what one side wrote and the other left out.
fn written_or_not(was: &BTreeSet<&str>, is: &BTreeSet<&str>) -> Vec<String> {
    let gone = was
        .difference(is)
        .map(|nothing| format!("{nothing}, absent now"));
    let new = is
        .difference(was)
        .map(|nothing| format!("{nothing}, absent before"));
    gone.chain(new).collect()
}

/// The ID of the Nexus operation that an event scheduled, from what was
/// remembered of the operation's later events. `None` if it had none yet.
fn operation_id(saved: &SavedRun, scheduled: i64) -> Option<String> {
    let later = saved.events.iter().filter_map(|event| {
        match HistoryEvent::decode(event.as_slice()).ok()?.attributes? {
            Event::NexusOperationStartedEventAttributes(event) => {
                Some((event.scheduled_event_id, event.request_id))
            }
            Event::NexusOperationCompletedEventAttributes(event) => {
                Some((event.scheduled_event_id, event.request_id))
            }
            Event::NexusOperationFailedEventAttributes(event) => {
                Some((event.scheduled_event_id, event.request_id))
            }
            Event::NexusOperationCanceledEventAttributes(event) => {
                Some((event.scheduled_event_id, event.request_id))
            }
            Event::NexusOperationTimedOutEventAttributes(event) => {
                Some((event.scheduled_event_id, event.request_id))
            }
            _ => None,
        }
    });
    let mut ids = later.filter(|(event, id)| *event == scheduled && !id.is_empty());
    ids.next().map(|(_, id)| id)
}

/// Gives a scheduled operation the request ID that 0.9.1 left out, if the new
/// answer has it right.
///
/// Temporal writes the ID of the operation there
/// (`components/nexusoperations/workflow/commands.go @ v1.32.0`), and 0.9.1
/// stored it but didn't send it. What tells the right one is what 0.9.1 said of
/// the operation later, and not the new answer.
fn take_request_id(saved: &SavedRun, was: &mut HistoryEvent, is: &HistoryEvent) -> bool {
    let scheduled = was.event_id;
    let (
        Some(Event::NexusOperationScheduledEventAttributes(was)),
        Some(Event::NexusOperationScheduledEventAttributes(is)),
    ) = (&mut was.attributes, &is.attributes)
    else {
        return false;
    };
    let right = was.request_id.is_empty()
        && operation_id(saved, scheduled).as_ref() == Some(&is.request_id);
    if right {
        was.request_id.clone_from(&is.request_id);
    }
    right
}

/// What is wrong with a remembered run, given its history as it is now.
///
/// What was remembered has to stand at the beginning, byte for byte but for
/// what [`take_nothings`] names. New events may follow it, unless the run was
/// over.
pub(crate) fn changed_events(saved: &SavedRun, now: &[Vec<u8>]) -> Found {
    let mut found = Found::default();
    for (place, before) in saved.events.iter().enumerate() {
        let number = place + 1;
        let Some(after) = now.get(place) else {
            found.wrong.push(format!(
                "the history ends before event {number}, and had {}",
                saved.events.len()
            ));
            break;
        };
        if before == after {
            continue;
        }
        let (Ok(mut was), Ok(mut is)) = (
            HistoryEvent::decode(before.as_slice()),
            HistoryEvent::decode(after.as_slice()),
        ) else {
            found.wrong.push(format!("event {number} can't be read"));
            continue;
        };
        let kind = was.event_type();
        if kind != is.event_type() {
            found.wrong.push(format!(
                "event {number} was {kind:?} and is {:?}",
                is.event_type()
            ));
            continue;
        }
        // A field that this kit doesn't know is lost when it decodes. The
        // length tells, and doesn't depend on the order of a map as the bytes do.
        let known = was.encoded_len() == before.len() && is.encoded_len() == after.len();
        let mut may = written_or_not(&take_nothings(&mut was), &take_nothings(&mut is));
        if take_request_id(saved, &mut was, &is) {
            may.push("request ID, absent before and the operation's now".to_owned());
        }
        if was != is {
            let differ: Vec<_> = differing(&was, &is)
                .into_iter()
                .map(|differs| differs.text)
                .collect();
            found.wrong.push(format!(
                "event {number}, {kind:?}, says something else: {}",
                differ.join("; ")
            ));
        } else if known && !may.is_empty() {
            found.accept(format!("{kind:?}: {}", may.join("; ")));
        } else {
            found.wrong.push(format!(
                "event {number}, {kind:?}, says the same in other bytes"
            ));
        }
    }
    if saved.closed() && now.len() > saved.events.len() {
        found.wrong.push(format!(
            "the run was over with {} events and has {} now",
            saved.events.len(),
            now.len()
        ));
    }
    found
}

/// The fields of a description that stay as they were when the run was over,
/// and what a difference calls them.
const LASTING: [(&str, &str); 10] = [
    ("first_run_id", "first run"),
    ("type", "type"),
    ("start_time", "start"),
    ("close_time", "end"),
    ("status", "status"),
    ("history_length", "length"),
    ("task_queue", "task queue"),
    ("memo", "memo"),
    ("search_attributes", "attributes"),
    ("parent_execution", "parent"),
];

/// Where a run stands in the chain of its retries, crons and continuations.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Place {
    first: String,
    /// 1 for the first run.
    number: usize,
}

/// The place of each remembered run in its chain, by its ID, from the starts
/// that were remembered alone. A run has none if its chain wasn't remembered
/// as a whole, or if a reset made it: its start is a copy of another run's.
fn places(runs: &[SavedRun]) -> BTreeMap<String, Place> {
    let continues: BTreeMap<_, _> = runs
        .iter()
        .filter_map(|run| {
            let first = HistoryEvent::decode(run.events.first()?.as_slice()).ok()?;
            let Some(Event::WorkflowExecutionStartedEventAttributes(start)) = first.attributes
            else {
                return None;
            };
            let original = start.original_execution_run_id;
            (original.is_empty() || original == run.run_id)
                .then_some((run.run_id.as_str(), start.continued_execution_run_id))
        })
        .collect();
    let place = |run: &str| {
        let mut first = run;
        // No chain is longer than all runs. One that is goes round in a circle.
        for number in 1..=continues.len() {
            match continues.get(first)?.as_str() {
                "" => {
                    return Some(Place {
                        first: first.to_owned(),
                        number,
                    });
                }
                before => first = before,
            }
        }
        None
    };
    continues
        .keys()
        .filter_map(|run| Some(((*run).to_owned(), place(run)?)))
        .collect()
}

/// What is different in the description of a run that was over. An open run's
/// description changes with it, so only a closed one can be held to it.
///
/// The other fields are what a release worked out about a run, such as the
/// size of its history. They aren't held to what they were, but how many
/// changed is told.
fn changed_description(
    kind: &str,
    place: Option<&Place>,
    mut before: WorkflowExecutionInfo,
    mut now: WorkflowExecutionInfo,
) -> Found {
    let mut found = Found::default();
    let take = |info: &mut WorkflowExecutionInfo| -> BTreeSet<_> {
        take_memo(&mut info.memo)
            .into_iter()
            .chain(take_attributes(&mut info.search_attributes))
            .collect()
    };
    let (was, is) = (take(&mut before), take(&mut now));
    if was != is {
        let nothings = written_or_not(&was, &is).join("; ");
        found.accept(format!("description: {nothings}"));
    }
    // 0.9.1 didn't know the first run of a child. For Temporal it is the child
    // itself, as for every run that continues no other one
    // (`service/history/workflow/mutable_state_impl.go:2896-2906 @ v1.32.0`).
    if before.first_run_id.is_empty()
        && let Some(place) = place
        && now.first_run_id == place.first
    {
        before.first_run_id.clone_from(&now.first_run_id);
        found.accept(format!(
            "description of a {kind}, run {} of its chain: first run, absent before and its \
             chain's first now",
            place.number
        ));
    }
    let mut others = BTreeSet::new();
    for differs in differing(&before, &now) {
        let field = differs.field.split(['.', '[']).next().unwrap_or_default();
        match LASTING.iter().find(|(lasting, _)| *lasting == field) {
            Some((_, what)) => found
                .wrong
                .push(format!("its {what} changed: {}", differs.text)),
            None => {
                others.insert(field.to_owned());
            }
        }
    }
    for field in others {
        found.accept(format!("description, not judged: {field}"));
    }
    found
}

/// Signals with a number: which ones, and how often each.
type Numbers = BTreeMap<(String, u64), usize>;

/// What is wrong with the signals of a run: each number that a server said it
/// had taken has to stand in the history once, and no number twice.
pub(crate) fn wrong_signals(answered: &Numbers, events: &[HistoryEvent]) -> Vec<String> {
    let names: BTreeSet<_> = answered.keys().map(|(name, _)| name).collect();
    let mut taken = Numbers::new();
    for event in events {
        let Some(Event::WorkflowExecutionSignaledEventAttributes(signal)) = &event.attributes
        else {
            continue;
        };
        let input = signal
            .input
            .as_ref()
            .and_then(|input| input.payloads.first());
        let number = input.and_then(|input| serde_json::from_slice::<u64>(&input.data).ok());
        if let Some(number) = number.filter(|_| names.contains(&signal.signal_name)) {
            *taken
                .entry((signal.signal_name.clone(), number))
                .or_default() += 1;
        }
    }
    let mut wrong = Vec::new();
    for (signal, times) in &taken {
        let (name, number) = signal;
        if *times > 1 {
            wrong.push(format!("signal {name} {number} stands {times} times"));
        }
    }
    for (name, number) in answered.keys() {
        if !taken.contains_key(&(name.clone(), *number)) {
            wrong.push(format!("signal {name} {number} was answered and is lost"));
        }
    }
    wrong
}

/// What a history says twice that can only happen once: the end of a timer,
/// of an activity, of an operation or of an update, and the start and the end
/// of a child.
fn twice(events: &[HistoryEvent]) -> Vec<String> {
    let mut ends = BTreeMap::<(&str, i64), usize>::new();
    for event in events {
        let end = match &event.attributes {
            Some(Event::TimerFiredEventAttributes(end)) => ("timer", end.started_event_id),
            Some(Event::TimerCanceledEventAttributes(end)) => ("timer", end.started_event_id),
            Some(Event::ActivityTaskCompletedEventAttributes(end)) => {
                ("activity", end.scheduled_event_id)
            }
            Some(Event::ActivityTaskFailedEventAttributes(end)) => {
                ("activity", end.scheduled_event_id)
            }
            Some(Event::ActivityTaskTimedOutEventAttributes(end)) => {
                ("activity", end.scheduled_event_id)
            }
            Some(Event::ActivityTaskCanceledEventAttributes(end)) => {
                ("activity", end.scheduled_event_id)
            }
            Some(Event::ChildWorkflowExecutionStartedEventAttributes(start)) => {
                ("child's start", start.initiated_event_id)
            }
            Some(Event::ChildWorkflowExecutionCompletedEventAttributes(end)) => {
                ("child", end.initiated_event_id)
            }
            Some(Event::NexusOperationCompletedEventAttributes(end)) => {
                ("operation", end.scheduled_event_id)
            }
            Some(Event::NexusOperationFailedEventAttributes(end)) => {
                ("operation", end.scheduled_event_id)
            }
            Some(Event::WorkflowExecutionUpdateCompletedEventAttributes(end)) => {
                ("update", end.accepted_event_id)
            }
            _ => continue,
        };
        *ends.entry(end).or_default() += 1;
    }
    ends.into_iter()
        .filter(|(_, times)| *times > 1)
        .map(|((what, event), times)| format!("the {what} of event {event} came {times} times"))
        .collect()
}

/// The answered signals of each run, by its namespace and ID.
fn read_answers(text: &str) -> Result<BTreeMap<(String, String), Numbers>> {
    let mut answers = BTreeMap::<_, Numbers>::new();
    for line in text.lines() {
        let parts: Vec<_> = line.split('\t').collect();
        let [namespace, workflow_id, signal, number] = parts.as_slice() else {
            anyhow::bail!("{line:?} isn't an answered signal");
        };
        let number = number.parse().with_context(|| format!("read {line:?}"))?;
        *answers
            .entry(((*namespace).to_owned(), (*workflow_id).to_owned()))
            .or_default()
            .entry(((*signal).to_owned(), number))
            .or_default() += 1;
    }
    Ok(answers)
}

/// A comparison of a store with its past.
#[derive(Clone, Debug)]
pub(crate) struct Compare {
    pub(crate) front: Arc<Front>,
    pub(crate) recorder: Arc<Recorder>,
    pub(crate) store: Option<Dsql>,
}

/// A run that a fill gave up.
#[derive(Clone, Debug, PartialEq, Eq)]
struct GivenUp {
    namespace: String,
    /// Its workflow's and its own ID, as a list has them.
    run: String,
    kind: String,
}

/// When a fill was told that this run is over, if that was before the store
/// was remembered. A run that ended later, or of which nobody said so then, may
/// have been ended by the upgrade.
fn recorded_over(events: &[Value], run_id: &str) -> Option<OffsetDateTime> {
    let remembered = events
        .iter()
        .rposition(|event| event["event"] == "remembered")?;
    let told = events[..remembered].iter().find(|event| {
        event["event"] == "stage_ended"
            && event["stage"] == "fill"
            && event["error"].as_str().is_some_and(|error| {
                error.contains("Workflow execution already finished") && error.contains(run_id)
            })
    })?;
    OffsetDateTime::parse(told["at"].as_str()?, &Rfc3339).ok()
}

/// The kind of a run whose history says that a fill gave it up by then.
fn given_up_kind(history: &[HistoryEvent], by: OffsetDateTime) -> Option<String> {
    let (first, last) = (history.first()?, history.last()?);
    let Some(Event::WorkflowExecutionTerminatedEventAttributes(end)) = &last.attributes else {
        return None;
    };
    let Some(Event::WorkflowExecutionStartedEventAttributes(start)) = &first.attributes else {
        return None;
    };
    (end.reason == GIVEN_UP && time_of(last) <= by)
        .then(|| start.workflow_type.clone().unwrap_or_default().name)
}

/// The difference that stands for a question without an answer. What an upgrade
/// may break is that a stored form can be read at all, and one such run must
/// not hide what is wrong with the others.
fn unread(what: impl Display, error: &anyhow::Error) -> String {
    format!("{what}: can't be read: {error:#}")
}

impl Compare {
    /// Compares, writes every difference down, and returns them.
    pub(crate) async fn run(&self, folder: &Path) -> Result<Vec<String>> {
        // The differences of a comparison before this one would else stay, and
        // pass for this one's if it ends early.
        for name in [DIFFERENCES, ACCEPTED] {
            replace(
                &folder.join(name),
                "the comparison hasn't come to its end\n",
            )?;
        }
        let remembered = Remembered::read(folder)?;
        let ids = read_ids(folder)?;
        let events = summary::events(folder)?;
        let answers = match fs::read_to_string(folder.join(ANSWERS)) {
            Ok(text) => read_answers(&text)?,
            // A run without traffic has none.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(error) => return Err(error.into()),
        };
        let (runs, answered) = (remembered.runs.len(), answers.len());

        let places = Arc::new(Semaphore::new(AT_ONCE));
        let mut looking = JoinSet::<Result<Found>>::new();
        let mut chains = self::places(&remembered.runs);
        for saved in remembered.runs {
            let (compare, places) = (self.clone(), Arc::clone(&places));
            let chain = chains.remove(&saved.run_id);
            looking.spawn(async move {
                let _place = places.acquire_owned().await?;
                Ok(compare.remembered(&saved, chain.as_ref()).await)
            });
        }
        for ((namespace, workflow_id), numbers) in answers {
            let (compare, places) = (self.clone(), Arc::clone(&places));
            looking.spawn(async move {
                let _place = places.acquire_owned().await?;
                Ok(Found {
                    wrong: compare.answered(&namespace, &workflow_id, &numbers).await,
                    ..Found::default()
                })
            });
        }
        let mut found = Found::default();
        while let Some(run) = looking.join_next().await {
            found.add(run.context("a look at a run panicked")??);
        }
        let given_up = self.given_up(&ids, &events, &mut found).await;
        let Found {
            wrong: mut differences,
            accepted,
        } = found;
        differences.extend(self.lists(&remembered.lists).await);
        differences.extend(self.healed(&events).await);
        let counts = self.counts(&remembered.counts, &ids, &given_up, &events);
        differences.extend(counts.await);
        if events.iter().any(|event| event["event"] == FINISHED) {
            differences.extend(self.still_open(&ids, &given_up).await);
        } else {
            differences.push(
                "nobody checked that the runs of the fill completed: `finish` didn't end"
                    .to_owned(),
            );
        }
        differences.sort();
        let mut text = String::new();
        for difference in &differences {
            writeln!(text, "{difference}")?;
            self.recorder
                .note("difference", json!({ "is": difference }));
        }
        replace(&folder.join(DIFFERENCES), &text)?;
        let mut text = String::new();
        for (what, times) in &accepted {
            writeln!(text, "{times}\t{what}")?;
        }
        replace(&folder.join(ACCEPTED), &text)?;
        self.recorder.note(
            "compared",
            json!({
                "runs": runs,
                "answers": answered,
                "differences": differences.len(),
                "accepted": accepted,
                "calls": self.front.report(),
            }),
        );
        Ok(differences)
    }

    async fn remembered(&self, saved: &SavedRun, place: Option<&Place>) -> Found {
        let now = raw_history(
            &self.front,
            &saved.namespace,
            &saved.workflow_id,
            &saved.run_id,
        )
        .await;
        let mut found = Found::default();
        match now {
            Ok(now) => {
                found.add(changed_events(saved, &now));
                match events(&now) {
                    Ok(events) => found.wrong.extend(twice(&events)),
                    Err(error) => found.wrong.push(unread("its history", &error)),
                }
            }
            Err(error) if lost(&error) => {
                found.wrong.push(at(saved, "the run is gone"));
                return found;
            }
            Err(error) => found.wrong.push(unread("its history", &error)),
        }
        if saved.closed() {
            let mut run = execution(&saved.workflow_id).unwrap_or_default();
            run.run_id.clone_from(&saved.run_id);
            let answer = self
                .front
                .call(DescribeWorkflowExecutionRequest {
                    namespace: saved.namespace.clone(),
                    execution: Some(run),
                })
                .await;
            match answer {
                Ok(answer) => found.add(changed_description(
                    &saved.kind,
                    place,
                    saved.info.clone().unwrap_or_default(),
                    answer.workflow_execution_info.unwrap_or_default(),
                )),
                Err(failed) => found.wrong.push(unread("its description", &failed.into())),
            }
        }
        for wrong in &mut found.wrong {
            *wrong = at(saved, wrong);
        }
        found
    }

    async fn answered(&self, namespace: &str, workflow_id: &str, numbers: &Numbers) -> Vec<String> {
        let named = |wrong: String| format!("{namespace} {workflow_id}: {wrong}");
        // A signal in the buffer isn't in the history yet. The server writes
        // it down when the task in front of it ends.
        let limit = HELD_FOR + Duration::from_secs(30);
        let settled = until(limit, LOOK, "the signals in its buffer", || async {
            let request = DescribeWorkflowExecutionRequest {
                namespace: namespace.to_owned(),
                execution: execution(workflow_id),
            };
            let run = match self.front.call(request).await {
                Err(failed) if failed.status.code() == Code::NotFound => return Ok(Ok(false)),
                run => run?,
            };
            // Only a task that a worker has holds signals back. One that
            // waits for a worker doesn't, and may wait for ever.
            let held = PendingWorkflowTaskState::Started as i32;
            Ok(match run.pending_workflow_task {
                Some(task) if task.state == held => Err(format!("a workflow task: {task:?}")),
                _ => Ok(true),
            })
        })
        .await;
        match settled {
            Ok(true) => {}
            Ok(false) => return vec![named("the run is gone".to_owned())],
            Err(error) => return vec![named(format!("{error:#}"))],
        }
        let now = raw_history(&self.front, namespace, workflow_id, "").await;
        match now.and_then(|now| events(&now)) {
            Ok(events) => wrong_signals(numbers, &events)
                .into_iter()
                .chain(twice(&events))
                .map(named)
                .collect(),
            Err(error) => vec![named(unread("its history", &error))],
        }
    }

    /// Asks the remembered queries again. They find the damaged run too, before
    /// the upgrade and after it: the words of its text were never deleted.
    async fn lists(&self, lists: &[SavedList]) -> Vec<String> {
        let mut wrong = Vec::new();
        for SavedList {
            namespace,
            query,
            runs,
        } in lists
        {
            let now = match list(&self.front, namespace, query).await {
                Ok(now) => now,
                Err(error) => {
                    wrong.push(unread(format!("{namespace}: the list of {query}"), &error));
                    continue;
                }
            };
            let before: BTreeSet<_> = runs.iter().cloned().collect();
            for run in before.difference(&now) {
                wrong.push(format!("{namespace} {run}: no longer found by {query}"));
            }
            for run in now.difference(&before) {
                wrong.push(format!("{namespace} {run}: newly found by {query}"));
            }
        }
        wrong
    }

    /// Whether the damaged run has its Text value again, or stands in the
    /// store's list of runs that couldn't be healed. What `finish` saw counts,
    /// because it ended the run.
    async fn healed(&self, events: &[Value]) -> Option<String> {
        let seen = events.iter().rfind(|event| event["event"] == HEALING);
        let (run, looked) = match seen {
            Some(seen) => {
                let looked = match seen["error"].as_str() {
                    Some(error) => Err(anyhow!("{error}")),
                    None => Healing::deserialize(&seen["found"]).context("read what was found"),
                };
                (seen["run"].as_str().unwrap_or("?").to_owned(), looked)
            }
            None => damaged_run(self.store.as_ref(), events).await?,
        };
        match looked {
            Ok(found) => unhealed(&found).map(|wrong| format!("{run}: {wrong}")),
            Err(error) => Some(unread(format!("{run}: its deleted Text value"), &error)),
        }
    }

    /// The runs that a fill gave up and ended before the store was remembered.
    /// `ids.tsv` has the run that took such a one's place.
    async fn given_up(&self, ids: &[Id], events: &[Value], found: &mut Found) -> Vec<GivenUp> {
        let mut given_up = Vec::new();
        let spaces: BTreeSet<_> = ids.iter().map(|id| id.namespace.as_str()).collect();
        for space in spaces {
            let query = format!("{} AND ExecutionStatus = 'Terminated'", of_the_fill());
            let runs = match list(&self.front, space, &query).await {
                Ok(runs) => runs,
                Err(error) => {
                    let what = format!("{space}: the terminated runs");
                    found.wrong.push(unread(what, &error));
                    continue;
                }
            };
            for run in runs {
                // A run without such a record is no longer looked at here, and
                // stays among those that didn't complete.
                let Some((workflow_id, run_id)) = run.rsplit_once('/') else {
                    continue;
                };
                let Some(over) = recorded_over(events, run_id) else {
                    continue;
                };
                let history = raw_history(&self.front, space, workflow_id, run_id).await;
                match history.and_then(|history| self::events(&history)) {
                    Ok(history) => {
                        let Some(kind) = given_up_kind(&history, over) else {
                            continue;
                        };
                        found.accept(format!(
                            "{space} {run}: a fill gave it up and ended it before the upgrade"
                        ));
                        given_up.push(GivenUp {
                            namespace: space.to_owned(),
                            run,
                            kind,
                        });
                    }
                    Err(error) => found
                        .wrong
                        .push(unread(format!("{space} {run}: its history"), &error)),
                }
            }
        }
        given_up
    }

    /// Compares the counts with those from before, and with what the stages
    /// say they made.
    async fn counts(
        &self,
        before: &[SavedCount],
        ids: &[Id],
        given_up: &[GivenUp],
        events: &[Value],
    ) -> Vec<String> {
        let mut wrong = Vec::new();
        let spaces: BTreeSet<_> = ids.iter().map(|id| id.namespace.as_str()).collect();
        for space in &spaces {
            match count_by_status(&self.front, space).await {
                Ok(now) => {
                    for saved in before.iter().filter(|saved| saved.namespace == *space) {
                        let count = now
                            .iter()
                            .find(|now| now.status == saved.status)
                            .map_or(0, |now| now.count);
                        // Open runs end. No other status is ever left.
                        if saved.status != "Running" && count < saved.count {
                            wrong.push(format!(
                                "{space}: {} runs were {}, and {count} are",
                                saved.count, saved.status
                            ));
                        }
                    }
                }
                Err(error) => wrong.push(unread(format!("{space}: the counts"), &error)),
            }
            for (kind, runs) in RUNS {
                let of_kind = |id: &&Id| id.kind == kind && id.namespace == *space;
                let made: i64 = ids.iter().filter(of_kind).map(|_| runs).sum();
                let more = given_up
                    .iter()
                    .filter(|run| run.kind == kind && run.namespace == *space);
                let made = made + more.map(|_| 1).sum::<i64>();
                match count(&self.front, space, &format!("WorkflowType = '{kind}'")).await {
                    Ok(count) if count == made => {}
                    Ok(count) => wrong.push(format!(
                        "{space}: {made} runs {kind} were made, and {count} are"
                    )),
                    Err(error) => {
                        wrong.push(unread(format!("{space}: the count of {kind}"), &error));
                    }
                }
            }
        }
        // A count over all namespaces, or the difference that stands for it.
        let everywhere = async |query: String| {
            let mut runs = 0;
            for space in &spaces {
                let count = count(&self.front, space, &query).await;
                runs += count
                    .map_err(|error| unread(format!("{space}: the count of {query}"), &error))?;
            }
            Ok::<_, String>(runs)
        };
        for name in names(events, "load").difference(&names(events, "loaded")) {
            wrong.push(format!(
                "{name}: the load broke off, so nobody knows how many runs it started"
            ));
        }
        for load in events.iter().filter(|event| event["event"] == "loaded") {
            let name = load["name"].as_str().unwrap_or_default();
            let number = |part: &str| load[part].as_i64().unwrap_or_default();
            let (started, failed) = (number("started"), number("failed"));
            match everywhere(format!("{KEYWORD} = '{name}'")).await {
                // A start whose answer never came may have been taken.
                Ok(count) if (started..=started + failed).contains(&count) => {}
                Ok(count) => wrong.push(format!(
                    "{name}: {started} runs were started, {failed} failed, and {count} are there"
                )),
                Err(error) => wrong.push(error),
            }
            // The load itself gives up on them after a while. A run whose
            // signal failed is among them, for it waits for that signal.
            let open = format!("{KEYWORD} = '{name}' AND ExecutionStatus != 'Completed'");
            match everywhere(open).await {
                Ok(0) => {}
                Ok(count) => wrong.push(format!(
                    "{name}: {count} runs didn't complete, and the start or the signal of \
                     {failed} failed"
                )),
                Err(error) => wrong.push(error),
            }
        }
        let shards = |event: &Value| event["shards"].as_i64();
        let of = |name: &'static str| events.iter().filter(move |event| event["event"] == name);
        let most: i64 = of("probe_started").filter_map(shards).sum();
        // A probe that broke off, or a shard that never answered, leaves open
        // whether the run was started. One that took a signal was.
        let least: i64 = of("probed")
            .filter(|shard| shard["taken"].as_u64() > Some(0))
            .map(|_| 1)
            .sum();
        match everywhere("WorkflowType = 'probe'".to_owned()).await {
            Ok(count) if (least..=most).contains(&count) => {}
            Ok(count) => wrong.push(format!(
                "{least} to {most} runs were probed, and {count} are there"
            )),
            Err(error) => wrong.push(error),
        }
        wrong
    }

    /// The runs and activities of the fill that should be over and aren't.
    async fn still_open(&self, ids: &[Id], given_up: &[GivenUp]) -> Vec<String> {
        let mut wrong = Vec::new();
        let spaces: BTreeSet<_> = ids.iter().map(|id| id.namespace.as_str()).collect();
        for space in spaces {
            // 0.9.1 doesn't read NOT IN.
            let query = format!(
                "{} AND ExecutionStatus != 'Completed' AND ExecutionStatus != 'ContinuedAsNew'",
                of_the_fill()
            );
            match list(&self.front, space, &query).await {
                Ok(open) => wrong.extend(
                    open.iter()
                        .filter(|run| {
                            let known = |it: &GivenUp| it.namespace == space && it.run == **run;
                            !given_up.iter().any(known)
                        })
                        .map(|run| format!("{space} {run}: the run didn't complete")),
                ),
                Err(error) => wrong.push(unread(format!("{space}: the open runs"), &error)),
            }
        }
        for id in ids.iter().filter(|id| id.kind == "activity") {
            let name = format!("{} {}", id.namespace, id.id);
            let answer = self
                .front
                .call(DescribeActivityExecutionRequest {
                    namespace: id.namespace.clone(),
                    activity_id: id.id.clone(),
                    ..Default::default()
                })
                .await;
            match answer.map(|answer| answer.info.unwrap_or_default().status()) {
                Ok(ActivityExecutionStatus::Completed) => {}
                Ok(status) => wrong.push(format!("{name}: the activity is {status:?}")),
                Err(failed) => wrong.push(unread(name, &failed.into())),
            }
        }
        wrong
    }
}

fn events(history: &[Vec<u8>]) -> Result<Vec<HistoryEvent>> {
    Ok(history
        .iter()
        .map(|event| HistoryEvent::decode(event.as_slice()))
        .collect::<Result<_, _>>()?)
}

fn at(run: &SavedRun, wrong: &str) -> String {
    let SavedRun {
        namespace,
        workflow_id,
        run_id,
        ..
    } = run;
    format!("{namespace} {workflow_id}/{run_id}: {wrong}")
}

/// Whether an error says that a run isn't there.
fn lost(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<Failed>()
        .is_some_and(|failed| failed.status.code() == Code::NotFound)
}

#[cfg(test)]
mod tests {
    use tokeira_proto::public::temporal::api::{
        enums::v1::EventType,
        history::v1::{
            NexusOperationScheduledEventAttributes, NexusOperationStartedEventAttributes,
            TimerFiredEventAttributes, WorkflowExecutionSignaledEventAttributes,
            WorkflowExecutionStartedEventAttributes, WorkflowExecutionTerminatedEventAttributes,
        },
    };

    use super::*;

    fn signal(event_id: i64, name: &str, number: u64) -> HistoryEvent {
        HistoryEvent {
            event_id,
            event_type: EventType::WorkflowExecutionSignaled as i32,
            attributes: Some(Event::WorkflowExecutionSignaledEventAttributes(
                WorkflowExecutionSignaledEventAttributes {
                    signal_name: name.to_owned(),
                    input: Some(payloads(&number)),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    #[test]
    fn compare_finds_a_lost_and_a_doubled_signal() -> Result<()> {
        let answers = read_answers("n\tw\tgo\t1\nn\tw\tgo\t2\nn\tw\tgo\t3\nn\tw\tgo\t4\n")?;
        let answered = &answers[&("n".to_owned(), "w".to_owned())];
        let mut events: Vec<_> = (1..=4)
            .map(|number| signal(number, "go", number as u64))
            .collect();
        // A signal of someone else, with a number that would look doubled.
        events.push(signal(5, "batch", 2));
        assert_eq!(wrong_signals(answered, &events), [] as [String; 0]);

        // 3 is lost, 2 stands twice. 9 was taken and its answer never came.
        events[2] = signal(3, "go", 2);
        events.push(signal(6, "go", 9));
        assert_eq!(
            wrong_signals(answered, &events),
            [
                "signal go 2 stands 2 times",
                "signal go 3 was answered and is lost",
            ]
        );
        Ok(())
    }

    #[test]
    fn a_damaged_run_is_judged_by_its_row() {
        let judge = |same_version, rows, listed: bool| {
            unhealed(&Healing {
                same_version,
                rows,
                unresolved: listed.then(serde_json::Map::new),
            })
        };
        assert_eq!(judge(true, 1, false), None);
        assert_eq!(judge(true, 0, true), None);
        let lost = judge(true, 0, false).expect("the row is lost");
        assert!(lost.contains("isn't back"), "{lost}");
        // A later version has all values, whoever wrote them.
        let unproven = judge(false, 0, false).expect("nothing is proven");
        assert!(unproven.contains("changed before"), "{unproven}");
    }

    #[test]
    fn compare_finds_a_changed_event() {
        let events: Vec<_> = (1..=3)
            .map(|number| signal(number, "go", number as u64).encode_to_vec())
            .collect();
        let mut saved = SavedRun {
            workflow_id: "w".to_owned(),
            events: events.clone(),
            info: Some(WorkflowExecutionInfo {
                status: WorkflowExecutionStatus::Running as i32,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut now = events.clone();
        now.push(signal(4, "go", 4).encode_to_vec());
        assert_eq!(changed_events(&saved, &now), Found::default());

        // The last byte of the second event is the last digit of its number.
        let mut changed = now.clone();
        *changed[1].last_mut().expect("the event has bytes") = b'7';
        assert_eq!(
            changed_events(&saved, &changed).wrong,
            ["event 2, WorkflowExecutionSignaled, says something else: \
                 attributes.input.payloads[0].data was \"2\" and is \"7\""]
        );
        // A field that nobody knows: only the bytes tell.
        let mut added = now.clone();
        added[1].extend([0xf8, 0x7f, 0x01]);
        assert_eq!(
            changed_events(&saved, &added).wrong,
            ["event 2, WorkflowExecutionSignaled, says the same in other bytes"]
        );
        assert_eq!(
            changed_events(&saved, &now[..1]).wrong,
            ["the history ends before event 2, and had 3"]
        );
        saved
            .info
            .as_mut()
            .expect("set above")
            .set_status(WorkflowExecutionStatus::Completed);
        assert_eq!(
            changed_events(&saved, &now).wrong,
            ["the run was over with 3 events and has 4 now"]
        );
    }

    #[test]
    fn only_what_says_nothing_may_be_left_out() {
        let nothing = WorkflowExecutionStartedEventAttributes {
            identity: "i".to_owned(),
            memo: Some(Memo::default()),
            search_attributes: Some(SearchAttributes::default()),
            workflow_run_timeout: Some(Default::default()),
            ..Default::default()
        };
        let absent = WorkflowExecutionStartedEventAttributes {
            identity: "i".to_owned(),
            ..Default::default()
        };
        let compared = |was: &WorkflowExecutionStartedEventAttributes,
                        is: &WorkflowExecutionStartedEventAttributes,
                        behind: &[u8]| {
            let [was, mut is] = [was, is].map(|start| {
                HistoryEvent {
                    event_type: EventType::WorkflowExecutionStarted as i32,
                    attributes: Some(Event::WorkflowExecutionStartedEventAttributes(
                        start.clone(),
                    )),
                    ..Default::default()
                }
                .encode_to_vec()
            });
            is.extend(behind);
            let saved = SavedRun {
                events: vec![was],
                ..Default::default()
            };
            let found = changed_events(&saved, &[is]);
            assert_eq!(
                found.wrong.len() + found.accepted.values().sum::<usize>(),
                1,
                "{found:?}"
            );
            let accepted = found
                .accepted
                .into_keys()
                .map(|what| format!("may: {what}"));
            found.wrong.into_iter().chain(accepted).collect::<String>()
        };
        assert_eq!(
            compared(&nothing, &absent, &[]),
            "may: WorkflowExecutionStarted: empty memo, absent now; empty search attributes, \
             absent now; run timeout of 0 s, absent now"
        );
        let memo = WorkflowExecutionStartedEventAttributes {
            memo: Some(Memo::default()),
            ..absent.clone()
        };
        assert_eq!(
            compared(&absent, &memo, &[]),
            "may: WorkflowExecutionStarted: empty memo, absent before"
        );

        // Beside what may differ stands what may not, and each has to be told.
        let start = "event 1, WorkflowExecutionStarted, says";
        let mut other = absent.clone();
        other.identity = "j".to_owned();
        assert_eq!(
            compared(&nothing, &other, &[]),
            format!("{start} something else: attributes.identity was \"i\" and is \"j\"")
        );
        assert_eq!(
            compared(&nothing, &absent, &[0xf8, 0x7f, 0x01]),
            format!("{start} the same in other bytes")
        );
        // A timeout and a memo that say something may not go.
        let mut full = nothing.clone();
        full.workflow_run_timeout
            .as_mut()
            .expect("set above")
            .seconds = 5;
        full.memo
            .as_mut()
            .expect("set above")
            .fields
            .insert("k".to_owned(), Default::default());
        let found = compared(&full, &absent, &[]);
        assert!(found.starts_with(start), "{found}");
        assert!(
            found.contains("workflow_run_timeout.seconds was 5 and is absent"),
            "{found}"
        );
        assert!(found.contains("memo.fields[\"k\"]"), "{found}");
    }

    #[test]
    fn a_description_is_held_to_what_lasts() {
        let before = WorkflowExecutionInfo {
            memo: Some(Memo::default()),
            history_length: 5,
            history_size_bytes: 100,
            ..Default::default()
        };
        let mut now = WorkflowExecutionInfo {
            memo: None,
            history_size_bytes: 90,
            ..before.clone()
        };
        let accepted = [
            "description, not judged: history_size_bytes",
            "description: empty memo, absent now",
        ];
        let found = changed_description("child", None, before.clone(), now.clone());
        assert_eq!(found.wrong, [] as [String; 0]);
        assert_eq!(found.accepted.keys().collect::<Vec<_>>(), accepted);
        now.history_length = 4;
        assert_eq!(
            changed_description("child", None, before, now).wrong,
            ["its length changed: history_length was 5 and is 4"]
        );
    }

    fn started(run_id: &str, continues: &str, original: &str) -> SavedRun {
        let start = HistoryEvent {
            attributes: Some(Event::WorkflowExecutionStartedEventAttributes(
                WorkflowExecutionStartedEventAttributes {
                    continued_execution_run_id: continues.to_owned(),
                    original_execution_run_id: original.to_owned(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        SavedRun {
            run_id: run_id.to_owned(),
            events: vec![start.encode_to_vec()],
            ..Default::default()
        }
    }

    #[test]
    fn a_first_run_is_told_by_what_was_remembered() {
        let runs = [
            started("c", "b", "c"),
            started("b", "a", "b"),
            started("a", "", ""),
            // The run before it wasn't remembered.
            started("e", "d", "e"),
            // A reset of `a`, which starts with a copy of its start.
            started("f", "", "a"),
            // Two that name each other.
            started("g", "h", "g"),
            started("h", "g", "h"),
        ];
        let places = places(&runs);
        let of = |run: &str| {
            places
                .get(run)
                .map(|place| (place.first.as_str(), place.number))
        };
        assert_eq!(
            ["a", "b", "c", "e", "f", "g"].map(of),
            [
                Some(("a", 1)),
                Some(("a", 2)),
                Some(("a", 3)),
                None,
                None,
                None
            ]
        );

        let info = |first: &str| WorkflowExecutionInfo {
            first_run_id: first.to_owned(),
            ..Default::default()
        };
        let compared = |was: &str, is: &str| {
            changed_description("child", places.get("b"), info(was), info(is))
        };
        let found = compared("", "a");
        assert_eq!(found.wrong, [] as [String; 0]);
        assert_eq!(
            found.accepted.into_keys().collect::<Vec<_>>(),
            [
                "description of a child, run 2 of its chain: first run, absent before and its \
              chain's first now"
            ]
        );
        for (was, is) in [("", "b"), ("a", "b"), ("a", "")] {
            let found = compared(was, is);
            assert_eq!(found.accepted, BTreeMap::new());
            assert_eq!(
                found.wrong,
                [format!(
                    "its first run changed: first_run_id was {was:?} and is {is:?}"
                )]
            );
        }
        // Without its place in a chain nobody knows whether the new one is right.
        let found = changed_description("child", None, info(""), info("a"));
        assert_eq!(found.wrong.len(), 1, "{found:?}");
    }

    #[test]
    fn a_request_id_has_to_be_the_operations() {
        let scheduled = |request_id: &str, operation: &str| HistoryEvent {
            event_id: 1,
            event_type: EventType::NexusOperationScheduled as i32,
            attributes: Some(Event::NexusOperationScheduledEventAttributes(
                NexusOperationScheduledEventAttributes {
                    request_id: request_id.to_owned(),
                    operation: operation.to_owned(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let operation = HistoryEvent {
            event_id: 2,
            event_type: EventType::NexusOperationStarted as i32,
            attributes: Some(Event::NexusOperationStartedEventAttributes(
                NexusOperationStartedEventAttributes {
                    scheduled_event_id: 1,
                    request_id: "x".to_owned(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
        .encode_to_vec();
        let compared = |was: &HistoryEvent, is: &HistoryEvent, later: &[Vec<u8>]| {
            let with = |event: &HistoryEvent| {
                let mut events = vec![event.encode_to_vec()];
                events.extend_from_slice(later);
                events
            };
            let saved = SavedRun {
                events: with(was),
                ..Default::default()
            };
            changed_events(&saved, &with(is))
        };
        let later = [operation];
        let before = scheduled("", "o");
        let found = compared(&before, &scheduled("x", "o"), &later);
        assert_eq!(found.wrong, [] as [String; 0]);
        assert_eq!(
            found.accepted.into_keys().collect::<Vec<_>>(),
            ["NexusOperationScheduled: request ID, absent before and the operation's now"]
        );

        let start = "event 1, NexusOperationScheduled, says something else: attributes.";
        let wrong = [
            (
                compared(&before, &scheduled("y", "o"), &later),
                "request_id was \"\" and is \"y\"",
            ),
            // An ID that was there may not change, not even to the right one.
            (
                compared(&scheduled("y", "o"), &scheduled("x", "o"), &later),
                "request_id was \"y\" and is \"x\"",
            ),
            // Nothing that was remembered tells the ID.
            (
                compared(&before, &scheduled("x", "o"), &[]),
                "request_id was \"\" and is \"x\"",
            ),
            (
                compared(&before, &scheduled("x", "p"), &later),
                "operation was \"o\" and is \"p\"",
            ),
        ];
        for (found, expected) in wrong {
            assert_eq!(found.accepted, BTreeMap::new());
            assert_eq!(found.wrong, [format!("{start}{expected}")]);
        }
    }

    #[test]
    fn a_run_is_given_up_only_by_a_fill_from_before() {
        let told = |stage: &str, error: &str| {
            json!({
                "at": "2026-01-01T00:00:10Z", "event": "stage_ended", "stage": stage, "error": error,
            })
        };
        let over = "Workflow execution already finished. WorkflowId: w, RunId: r. More";
        let remembered = json!({ "event": "remembered" });
        let by = recorded_over(&[told("fill", over), remembered.clone()], "r. ");
        let by = by.expect("it was over");
        let after = [remembered.clone(), told("fill", over)];
        assert_eq!(recorded_over(&after, "r. "), None);
        assert_eq!(recorded_over(&[told("fill", over)], "r. "), None);
        let others = [told("load", over), told("fill", "RunId: r. "), remembered];
        assert_eq!(recorded_over(&others, "r. "), None);

        let history = |reason: &str, second: i64| {
            let mut start = HistoryEvent {
                attributes: Some(Event::WorkflowExecutionStartedEventAttributes(
                    WorkflowExecutionStartedEventAttributes::default(),
                )),
                ..Default::default()
            };
            if let Some(Event::WorkflowExecutionStartedEventAttributes(start)) =
                &mut start.attributes
            {
                start.workflow_type.get_or_insert_default().name = "nexus-caller".to_owned();
            }
            let end = HistoryEvent {
                event_time: Some(prost_types::Timestamp {
                    seconds: by.unix_timestamp() + second,
                    nanos: 0,
                }),
                attributes: Some(Event::WorkflowExecutionTerminatedEventAttributes(
                    WorkflowExecutionTerminatedEventAttributes {
                        reason: reason.to_owned(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            };
            [start, end]
        };
        let kind = |reason, second| given_up_kind(&history(reason, second), by);
        assert_eq!(kind(GIVEN_UP, -1).as_deref(), Some("nexus-caller"));
        assert_eq!(kind(GIVEN_UP, 1), None);
        assert_eq!(kind("another", -1), None);
        assert_eq!(given_up_kind(&history(GIVEN_UP, -1)[..1], by), None);
    }

    #[test]
    fn an_end_that_came_twice_is_found() {
        let fired = |event_id, started_event_id| HistoryEvent {
            event_id,
            attributes: Some(Event::TimerFiredEventAttributes(
                TimerFiredEventAttributes {
                    started_event_id,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        assert_eq!(twice(&[fired(8, 5), fired(9, 6)]), [] as [String; 0]);
        assert_eq!(
            twice(&[fired(8, 5), fired(9, 5)]),
            ["the timer of event 5 came 2 times"]
        );
    }
}
