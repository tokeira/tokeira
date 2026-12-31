//! What a server owes, and what of it is late.
//!
//! What clients and workers have sent says what has to come of it, together with the history of
//! each run. What the fast path has noted as its own duties is never asked. If it forgot to note
//! one, nobody would miss it then.

use std::collections::{BTreeMap, HashMap, HashSet};

use time::OffsetDateTime;
use tokeira_kernel::{CallbackState, HistoryEventKind as Kind, ParentClosePolicy};
use tokeira_types::{ExecutionStatus, RunKey};

use super::{answers::Answers, history::ends};
use crate::{
    callback::Progress,
    testing::truth::{
        Truth, Workflow,
        causes::{cancel_of, child_of, signal_of},
    },
    workflow::Taken,
};

/// What clients and workers have sent, as far as others have to hear of it.
#[derive(Debug, Default)]
pub(super) struct Sent {
    /// Who wants to hear of the end of a workflow: the address, by the ID of the request that
    /// starts it.
    pub(super) to_hear: HashMap<String, String>,
    pub(super) answers: Answers,
}

/// A call that has reached somebody who wants to hear of the end of a workflow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Heard {
    /// In Unix nanoseconds.
    pub(super) at: i64,
    /// The number of the server that has called.
    pub(super) by: u64,
    /// The run that has ended.
    pub(super) run: RunKey,
    /// How many attempts of that run the store had when this one came.
    pub(super) after: usize,
}

/// The state of a callback that has the number `code` in the store. These numbers never change.
pub(super) fn callback_state(code: u32) -> CallbackState {
    match code {
        0 => CallbackState::Standby,
        1 => CallbackState::Scheduled,
        2 => CallbackState::BackingOff,
        3 => CallbackState::Failed,
        4 => CallbackState::Succeeded,
        5 => CallbackState::Blocked,
        _ => panic!("a callback has the state {code}"),
    }
}

impl Sent {
    /// The address that wants to hear of the end of `it`. The client that has started the first
    /// run of its chain has named it, and all later runs take it over.
    pub(super) fn address(&self, truth: &Truth, it: &Workflow) -> Option<&str> {
        let first = it.state().first_run();
        let mut runs = truth.all_of(&it.name());
        let first = runs.find(|run| run.state().run_id == first)?;
        self.to_hear
            .get(&first.start_request_id)
            .map(String::as_str)
    }
}

/// How often `url` has to be called until it takes what it hears. If it has an odd number, nobody
/// has time at the first call.
pub(super) fn calls_for(url: &str) -> usize {
    1 + usize::from(url.ends_with(['1', '3', '5', '7', '9']))
}

/// What a callback says of a workflow that has ended with `status`
/// (`mutable_state_impl.go:872-969` @ v1.32.0).
pub(super) fn outcome(status: ExecutionStatus) -> &'static str {
    match status {
        ExecutionStatus::Completed => "succeeded",
        ExecutionStatus::Cancelled => "canceled",
        _ => "failed",
    }
}

/// What was due before `now` and isn't done, for a run that is open.
pub(super) fn late_while_open(truth: &Truth, it: &Workflow, now: OffsetDateTime) -> Vec<String> {
    let state = it.state();
    let mut late = Vec::new();
    let mut due = |what: String, at: Option<OffsetDateTime>| {
        if at.is_some_and(|at| at < now) {
            late.push(format!("{what} was due at {at:?}"));
        }
    };
    for timer in state.timers.values() {
        due(format!("timer {}", timer.timer_id), Some(timer.fire_at));
    }
    // The first task of a run that tries again comes after a pause, and the time that the run has
    // begins with it (`mutable_state_impl.go:3070-3077`, `task_generator.go:384-403` @ v1.32.0).
    let begins = state.started_at + state.workflow_start_delay.unwrap_or_default();
    let runs_until = state.workflow_run_timeout;
    let runs_until = runs_until.filter(|limit| !limit.is_zero());
    due("the run".into(), runs_until.map(|it| begins + it));
    let task = state.pending_workflow_task.as_ref();
    // If there is a task for an update when the pause ends, that is all that comes. History never
    // hears of it if the worker refuses the update (`executeWorkflowBackoffTimerTask`,
    // `timer_queue_active_task_executor.go:517-521` @ v1.32.0).
    let had_a_task = it.versions.iter().any(|version| {
        let mut timers = version.state.timers.values();
        let pauses = timers.any(|timer| timer.started_event_id == 0);
        version.state.pending_workflow_task.is_some() && !pauses
    });
    if !had_a_task {
        due("its first task".into(), Some(begins));
    }
    let started = task.and_then(|task| task.started_at);
    // The fourth attempt has five seconds more, and each one after it twice as much more as the one
    // before. What counts is the attempt that was scheduled, also if its start has made a first
    // one of it (`workflow_task_state_machine.go:571-590,1465-1488` @ v1.32.0).
    let tasks = it.versions.iter().rev();
    let tasks = tasks.map_while(|version| version.state.pending_workflow_task.as_ref());
    let same = tasks.take_while(|it| task.is_some_and(|task| task.logical_seq == it.logical_seq));
    let more = match same.last().map_or(1, |task| task.attempt) {
        ..4 => 0,
        attempt => 5 * 2_i64.pow(attempt.min(20) - 4),
    };
    let limit = state.workflow_task_timeout + time::Duration::seconds(more.min(600));
    due("the task".into(), started.map(|at| at + limit));
    for activity in state.activities.values() {
        let limit = activity.start_to_close_timeout;
        let until = activity.started_at.zip(limit).map(|(at, it)| at + it);
        due(format!("activity {}", activity.activity_id), until);
    }

    // Whoever is called is never silent for longer than a moment. A child has its own time.
    for (asked, kind) in open_calls(it) {
        if child_of(kind).is_none() {
            late.push(format!("an answer to event {asked}, {kind:?}"));
            continue;
        }
        let Some(mut runs) = truth.child(it, asked) else {
            late.push(format!("the start of the child of event {asked}"));
            continue;
        };
        let last = runs.next();
        if last.is_none_or(|it| it.ends_for_good() && it.state().closed_at < Some(now)) {
            late.push(format!("the end of the child of event {asked}"));
        }
    }
    late
}

/// The events with which `it` has asked for something of another workflow and hasn't heard how that
/// has ended.
fn open_calls(it: &Workflow) -> BTreeMap<i64, &Kind> {
    let mut open = BTreeMap::new();
    for event in &it.history {
        let is_call = child_of(&event.kind).is_some()
            || matches!(
                event.kind,
                Kind::SignalExternalWorkflowExecutionInitiated { .. }
                    | Kind::RequestCancelExternalWorkflowExecutionInitiated { .. }
                    | Kind::RequestCancelExternalWorkflowExecutionInitiatedWithReason { .. }
            );
        if is_call {
            open.insert(event.event_id, &event.kind);
        }
    }
    let buffered = it.state().buffered_events.iter().map(|event| &event.kind);
    let written = it.history.iter().map(|event| &event.kind);
    for asked in written.chain(buffered).filter_map(ends) {
        open.remove(&asked);
    }
    open
}

/// The calls of the closed run `run` that have arrived, although it never says so, and when each
/// did. v1.32.0 keeps the lock of the caller until history says how a call went, so only a crash can
/// come in between (`transfer_queue_active_task_executor.go:511-1177` @ v1.32.0).
pub(super) fn unsaid_calls(
    truth: &Truth,
    run: RunKey,
    it: &Workflow,
) -> Vec<(String, OffsetDateTime)> {
    let arrived = |asked: i64, kind: &Kind| {
        if let Some((target, name)) = signal_of(kind) {
            let mut events = truth.all_of(&target).flat_map(|target| &target.history);
            let signal = events.find(|event| {
                matches!(&event.kind, Kind::WorkflowExecutionSignaled { signal_name, .. }
                    if signal_name == name)
            });
            return signal.map(|event| event.happened_at);
        }
        let Some(child) = child_of(kind) else {
            // It can be somewhere in the chain that its target has gone on in.
            let mut events = truth.workflows().flat_map(|(_, target)| &target.history);
            let own = Some((it.state().run_id, asked));
            let cancel = events.find(|event| cancel_of(&event.kind) == own);
            return cancel.map(|event| event.happened_at);
        };
        if truth.child(it, asked).is_some() {
            return None;
        }
        let mut children = truth.all_of(&child).map(Workflow::state);
        let child = children.find(|child| {
            child.parent_run_key == Some(run) && child.parent_initiated_event_id == asked
        });
        child.map(|child| child.started_at)
    };
    let calls = open_calls(it).into_iter();
    let unsaid =
        calls.filter_map(|(asked, kind)| Some((format!("{kind:?}"), arrived(asked, kind)?)));
    unsaid.collect()
}

/// What the server should have done for a run that has closed. `heard` has the calls to each
/// address.
pub(super) fn late_after_close(
    truth: &Truth,
    sent: &Sent,
    heard: &BTreeMap<String, Vec<Heard>>,
    run: RunKey,
    it: &Workflow,
) -> Vec<String> {
    let mut late = Vec::new();
    for (asked, kind) in open_calls(it) {
        let Some(name) = child_of(kind) else {
            continue;
        };
        // What counts is what the worker has asked for, and not what became of it.
        let Some(policy) = sent.answers.policy(it, asked) else {
            late.push(format!("a worker that has asked for event {asked}"));
            continue;
        };
        // One that has begun without its parent's knowledge is its child all the same.
        let is_own = |child: &&Workflow| {
            let state = child.state();
            state.parent_run_key == Some(run) && state.parent_initiated_event_id == asked
        };
        let mut children = truth.all_of(&name).filter(is_own);
        let is_done = match policy {
            // One that hasn't begun by then never does
            // (`transfer_queue_active_task_executor.go:868-887` @ v1.32.0). One that has needs its
            // first task, like any run that is open.
            ParentClosePolicy::Abandon => true,
            // The request goes once, to the run that the child has at that moment, and stays with
            // that run (`transfer_queue_active_task_executor.go:1967-1994`,
            // `requestcancelworkflow/api.go:31-95`, `mutable_state_impl.go:5010` @ v1.32.0). A
            // worker may continue it as a new run all the same, and nobody asks the new one. If a
            // client has asked the child before, the request changes nothing else, and only the
            // child's note says that it came.
            ParentClosePolicy::RequestCancel => {
                let is_open = |child: &Workflow| child.state().is_open();
                let note = Taken::new(run, asked);
                !children.clone().any(is_open)
                    || children.any(|child| {
                        let mut versions = child.versions.iter();
                        versions.any(|version| {
                            version.taken.contains(&note) && version.state.cancel_requested
                        })
                    })
            }
            ParentClosePolicy::Terminate => !children.any(|child| child.state().is_open()),
        };
        if !is_done {
            late.push(format!("{policy:?} for {name:?}"));
        }
    }
    if let Some(url) = sent.address(truth, it).filter(|_| it.ends_for_good()) {
        let calls = heard.get(url).map_or(&[][..], Vec::as_slice);
        if calls.len() < calls_for(url) {
            late.push(format!("the callback {url}"));
        }
        let records = truth.deliveries_of(it).iter().map(|it| &it.callbacks[0]);
        let records: Vec<_> = records.collect();
        if !are_whole(&records, url, calls) {
            late.push(format!("the records of the callback {url}, {records:?}"));
        }
    }
    late
}

/// Whether the `calls` for a run are the attempts that were `recorded` at these times, each made
/// once. Only a server that was replaced before it could record an attempt leaves it to the next
/// one, which makes it again. So no server makes the same attempt twice, and the last call of each
/// is the one that is recorded.
pub(super) fn are_recorded(calls: &[Heard], recorded: &[i64]) -> bool {
    let attempts = calls.chunk_by(|call, next| call.after == next.after);
    let attempts: Vec<_> = attempts.collect();
    let mut each = attempts.iter().zip(recorded).enumerate();
    attempts.len() == recorded.len()
        && each.all(|(nth, (calls, at))| {
            let servers: HashSet<_> = calls.iter().map(|call| call.by).collect();
            let last = calls.last().map(|call| (call.after, call.at));
            servers.len() == calls.len() && last == Some((nth, *at))
        })
}

/// Whether `records` say how the callback to `url` went, whose far side has heard `calls`: one
/// attempt after the other, each when it was made. Nobody had time for the ones before the last,
/// and the last one was taken. A client whose request was sent again can have started a second
/// workflow with it. That one has the same address, and nobody is busy there any more.
fn are_whole(records: &[&Progress], url: &str, calls: &[Heard]) -> bool {
    let Some((last, earlier)) = records.split_last() else {
        return false;
    };
    let was_made = |it: &Progress| calls.iter().any(|call| it.attempted_at == Some(call.at));
    let mut numbers = records.iter().map(|it| it.attempts).zip(1..);
    numbers.all(|(attempts, nth)| attempts == nth)
        && records.iter().all(|it| was_made(it))
        && earlier.len() < calls_for(url)
        && earlier.iter().all(|it| {
            callback_state(it.state) == CallbackState::BackingOff
                && it.failure.is_some()
                && it.next_attempt_at > it.attempted_at
        })
        && callback_state(last.state) == CallbackState::Succeeded
        && last.failure.is_none()
        && last.next_attempt_at.is_none()
}
