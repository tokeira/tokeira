//! Work that goes from one run to another while the shards move.
//!
//! A server does such work in two steps. It changes the run that is meant, and
//! then writes into the sender's history that it did. The two runs are mostly
//! on two shards, so in a move they can be at servers of different releases.
//! When the answer to the first step is lost, or the sender's shard moves in
//! between, its next owner finds in the history only that the work is under
//! way, and does the first step again. That must not count twice.
//!
//! Nothing here loses an answer on purpose. It keeps so much work under way
//! that some of it is between its two steps when a shard moves, and it notes
//! each piece that was applied long before the sender knew of it. A script lays
//! those beside the moves of the shards.

use std::{collections::BTreeMap, fmt, future::Future, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use serde_json::json;
use time::OffsetDateTime;
use tokeira_proto::public::temporal::api::{
    common::v1::WorkflowExecution,
    enums::v1::WorkflowExecutionStatus,
    history::v1::{HistoryEvent, history_event::Attributes as Event},
    workflowservice::v1::{
        DescribeWorkflowExecutionRequest, SignalWorkflowExecutionRequest,
        StartWorkflowExecutionRequest,
    },
};
use tokio::{
    sync::Semaphore,
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval},
};
use uuid::Uuid;

use crate::{
    fill::{Namespace, names, search_attributes, status},
    front::Front,
    load::drained,
    record::{Recorder, stamp},
    work::{FINISH, PASSED_ON, Plan, child_of, execution, history, receiver_of},
};

/// How many children a unit starts, and how many runs it signals and cancels.
const EACH: usize = 8;
/// The most units that may be starting at once.
const MOST_STARTING: usize = 500;
/// How many units are read side by side at the end.
const AT_ONCE: usize = 32;
/// From one look at a sender to the next.
const LOOK: Duration = Duration::from_secs(1);
/// The two steps are some hundredths of a second apart. Something came in
/// between when it was this long.
const LATE: Duration = Duration::from_millis(300);
/// How long the histories may take to be read, beyond the waits for the runs.
pub(crate) const READING: Duration = Duration::from_secs(120);

/// Units of work between runs, at a steady rate.
#[derive(Clone, Debug)]
pub(crate) struct Between {
    pub(crate) front: Arc<Front>,
    pub(crate) recorder: Arc<Recorder>,
    pub(crate) namespaces: Vec<Namespace>,
    pub(crate) shards: u32,
    /// Units a second.
    pub(crate) rate: f64,
    /// The first part of every ID, and the keyword that finds the runs.
    pub(crate) name: String,
    /// How long the runs may take to complete, first the senders and then the
    /// receivers.
    pub(crate) completing: Duration,
}

/// What the units came to.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Ended {
    pub(crate) units: usize,
    /// Units without a sender, because one of their starts failed for good.
    pub(crate) unstarted: usize,
    /// The starts, signals, cancellations and results that were looked at.
    pub(crate) pieces: usize,
    pub(crate) late: usize,
    /// Receivers that didn't complete.
    pub(crate) open: u64,
    pub(crate) wrong: Vec<String>,
}

/// One sender and its receivers. The name is the sender's ID.
#[derive(Clone, Debug)]
struct Unit {
    name: String,
    namespace: Namespace,
    /// The receivers that were started.
    receivers: Vec<usize>,
    started: bool,
}

impl Between {
    /// Starts units until `stop` is ready, and then looks what became of each.
    /// The workers have to be running.
    pub(crate) async fn run(&self, stop: impl Future<Output = ()>) -> Result<Ended> {
        ensure!(self.rate > 0.0, "the units need a rate above 0");
        let mut tick = interval(Duration::from_secs_f64(1.0 / self.rate));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut starting = JoinSet::new();
        let mut units = Vec::new();
        let mut number = 0;
        tokio::pin!(stop);
        loop {
            tokio::select! {
                () = &mut stop => break,
                _ = tick.tick(), if starting.len() < MOST_STARTING => {
                    starting.spawn(self.clone().start(number));
                    number += 1;
                }
                Some(unit) = starting.join_next() => {
                    units.push(unit.context("the start of a unit panicked")?);
                }
            }
        }
        while let Some(unit) = starting.join_next().await {
            units.push(unit.context("the start of a unit panicked")?);
        }
        units.sort_by(|one, other| one.name.cmp(&other.name));

        let mut ended = Ended {
            units: units.len(),
            unstarted: units.iter().filter(|unit| !unit.started).count(),
            ..Default::default()
        };
        // All senders first. An attempt that a server gave up long ago can
        // still be on its way to a receiver, and would come after a look that
        // followed each sender's end at once.
        let until = Instant::now() + self.completing;
        let whole: Vec<_> = units.iter().filter(|unit| unit.started).cloned().collect();
        let completed = side_by_side(whole.clone(), |unit| self.clone().completed(unit, until));
        for (unit, completed) in whole.iter().zip(completed.await?) {
            if !completed {
                ended
                    .wrong
                    .push(format!("{}: the sender didn't complete", unit.name));
            }
        }
        for found in side_by_side(whole, |unit| self.clone().look(unit)).await? {
            ended.pieces += found.pieces;
            ended.late += found.late;
            ended.wrong.extend(found.wrong);
        }
        side_by_side(units, |unit| self.clone().finish(unit)).await?;
        let namespaces = names(&self.namespaces);
        ended.open = drained(&self.front, &namespaces, &self.name, self.completing).await?;
        for wrong in &ended.wrong {
            self.recorder
                .note("between_wrong", json!({ "name": self.name, "text": wrong }));
        }
        self.recorder.note(
            "between_ended",
            json!({
                "name": self.name,
                "rate": self.rate,
                "units": ended.units,
                "unstarted": ended.unstarted,
                "pieces": ended.pieces,
                "wrong": ended.wrong.len(),
                "late": ended.late,
                "open": ended.open,
                "calls": self.front.report(),
            }),
        );
        Ok(ended)
    }

    /// Starts the receivers and then the sender: a signal to a run that isn't
    /// there would fail for good.
    async fn start(self, number: usize) -> Unit {
        let namespace = self.namespaces[number % self.namespaces.len()].clone();
        let name = format!("{}-{number:06}", self.name);
        let mut starting = JoinSet::new();
        for index in 0..EACH {
            let start = self.start_of(
                &Plan::Receiver,
                &namespace,
                &receiver_of(&name, index),
                "receiver",
            );
            let front = Arc::clone(&self.front);
            starting.spawn(async move { front.call(start).await.is_ok().then_some(index) });
        }
        let receivers: Vec<_> = starting.join_all().await.into_iter().flatten().collect();
        let sender = Plan::Sender {
            unit: name.clone(),
            each: EACH,
        };
        let start = self.start_of(&sender, &namespace, &name, "sender");
        // The front records a call that fails.
        let started = receivers.len() == EACH && self.front.call(start).await.is_ok();
        Unit {
            name,
            namespace,
            receivers,
            started,
        }
    }

    fn start_of(
        &self,
        plan: &Plan,
        namespace: &Namespace,
        id: &str,
        kind: &str,
    ) -> StartWorkflowExecutionRequest {
        let mut start = plan.start(&namespace.name, id, kind);
        start.search_attributes = Some(search_attributes(&self.name, None));
        start
    }

    /// Whether the sender completed, which it does once it has an answer to
    /// every piece.
    async fn completed(self, unit: Unit, until: Instant) -> Result<bool> {
        let mut tick = interval(LOOK);
        loop {
            tick.tick().await;
            let request = DescribeWorkflowExecutionRequest {
                namespace: unit.namespace.name.clone(),
                execution: execution(&unit.name),
            };
            let run = self.front.call(request).await?;
            if status(&run) == WorkflowExecutionStatus::Completed {
                return Ok(true);
            }
            if Instant::now() > until {
                return Ok(false);
            }
        }
    }

    /// Reads the histories of a unit and judges them.
    async fn look(self, unit: Unit) -> Result<Found> {
        let namespace = &unit.namespace.name;
        let sender = history(&self.front, namespace, execution(&unit.name)).await?;
        let mut others = BTreeMap::new();
        for index in 0..EACH {
            for id in [receiver_of(&unit.name, index), child_of(&unit.name, index)] {
                // A child that was never started has no history. The front
                // records the call that failed, and the judgement misses it.
                if let Ok(events) = history(&self.front, namespace, execution(&id)).await {
                    others.insert(id, events);
                }
            }
        }
        let Judged { wrong, late } = judge(&unit.name, &sender, &others);
        for late in &late {
            self.recorder.note(
                "late",
                json!({
                    "name": self.name,
                    "sender": unit.name,
                    "shard": unit.namespace.shard(&unit.name, self.shards),
                    "kind": late.kind.to_string(),
                    "to": late.to,
                    "to_shard": unit.namespace.shard(&late.to, self.shards),
                    "applied_at": stamp(late.applied),
                    "recorded_at": stamp(late.recorded),
                    "gap_ms": u64::try_from((late.recorded - late.applied).whole_milliseconds())
                        .expect("a late piece was recorded after it was applied"),
                }),
            );
        }
        Ok(Found {
            pieces: EACH * Kind::ALL.len(),
            late: late.len(),
            wrong,
        })
    }

    async fn finish(self, unit: Unit) -> Result<()> {
        for index in unit.receivers {
            let signal = SignalWorkflowExecutionRequest {
                namespace: unit.namespace.name.clone(),
                workflow_execution: execution(&receiver_of(&unit.name, index)),
                signal_name: FINISH.to_owned(),
                request_id: Uuid::new_v4().to_string(),
                ..Default::default()
            };
            // The front records a call that fails, and its run stays open,
            // which is counted next.
            let _ = self.front.call(signal).await;
        }
        Ok(())
    }
}

/// Does the same with every unit, some at a time, and keeps their order.
async fn side_by_side<T, F>(units: Vec<Unit>, work: impl Fn(Unit) -> F) -> Result<Vec<T>>
where
    T: Send + 'static,
    F: Future<Output = Result<T>> + Send + 'static,
{
    let places = Arc::new(Semaphore::new(AT_ONCE));
    let mut working = JoinSet::new();
    for (number, unit) in units.into_iter().enumerate() {
        let place = Arc::clone(&places);
        let work = work(unit);
        working.spawn(async move {
            let _place = place.acquire_owned().await?;
            Ok::<_, anyhow::Error>((number, work.await?))
        });
    }
    let mut results = BTreeMap::new();
    while let Some(done) = working.join_next().await {
        let (number, result) = done.context("the work on a unit panicked")??;
        results.insert(number, result);
    }
    Ok(results.into_values().collect())
}

#[derive(Debug)]
struct Found {
    pieces: usize,
    late: usize,
    wrong: Vec<String>,
}

/// What goes from one run to another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Start,
    Result,
    Signal,
    Cancel,
}

impl Kind {
    const ALL: [Self; 4] = [Self::Start, Self::Result, Self::Signal, Self::Cancel];
}

impl fmt::Display for Kind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Start => "child start",
            Self::Result => "child result",
            Self::Signal => "signal",
            Self::Cancel => "cancel",
        })
    }
}

/// A piece of work that the sender learned of long after it was applied. For a
/// result it is the other way round: the child had completed long before.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Late {
    kind: Kind,
    to: String,
    applied: OffsetDateTime,
    recorded: OffsetDateTime,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Judged {
    wrong: Vec<String>,
    late: Vec<Late>,
}

/// The pieces of work that a sender's history has an answer to, and the event
/// of any answer that isn't good.
fn answer(event: &HistoryEvent) -> Option<Result<(Kind, &WorkflowExecution), String>> {
    let (kind, run) = match event.attributes.as_ref()? {
        Event::ChildWorkflowExecutionStartedEventAttributes(it) => {
            (Kind::Start, &it.workflow_execution)
        }
        Event::ChildWorkflowExecutionCompletedEventAttributes(it) => {
            (Kind::Result, &it.workflow_execution)
        }
        Event::ExternalWorkflowExecutionSignaledEventAttributes(it) => {
            (Kind::Signal, &it.workflow_execution)
        }
        Event::ExternalWorkflowExecutionCancelRequestedEventAttributes(it) => {
            (Kind::Cancel, &it.workflow_execution)
        }
        Event::StartChildWorkflowExecutionFailedEventAttributes(_)
        | Event::ChildWorkflowExecutionFailedEventAttributes(_)
        | Event::ChildWorkflowExecutionCanceledEventAttributes(_)
        | Event::ChildWorkflowExecutionTimedOutEventAttributes(_)
        | Event::ChildWorkflowExecutionTerminatedEventAttributes(_)
        | Event::SignalExternalWorkflowExecutionFailedEventAttributes(_)
        | Event::RequestCancelExternalWorkflowExecutionFailedEventAttributes(_) => {
            return Some(Err(format!(
                "event {} is {:?}",
                event.event_id,
                event.event_type()
            )));
        }
        _ => return None,
    };
    Some(run.as_ref().map(|run| (kind, run)).ok_or_else(|| {
        format!(
            "event {}, {:?}, names no run",
            event.event_id,
            event.event_type()
        )
    }))
}

/// Compares what a sender knows of its pieces with what the other runs say.
/// Each piece has to stand once on either side.
fn judge(
    unit: &str,
    sender: &[HistoryEvent],
    others: &BTreeMap<String, Vec<HistoryEvent>>,
) -> Judged {
    let mut judged = Judged::default();
    let mut answers = BTreeMap::<(Kind, &str), Vec<(&HistoryEvent, &str)>>::new();
    for event in sender {
        match answer(event) {
            Some(Ok((kind, run))) => answers
                .entry((kind, &run.workflow_id))
                .or_default()
                .push((event, &run.run_id)),
            Some(Err(why)) => judged.wrong.push(format!("{unit}: {why}")),
            None => {}
        }
    }
    for index in 0..EACH {
        for kind in Kind::ALL {
            let to = match kind {
                Kind::Start | Kind::Result => child_of(unit, index),
                Kind::Signal | Kind::Cancel => receiver_of(unit, index),
            };
            let applied: Vec<_> = others
                .get(&to)
                .into_iter()
                .flatten()
                .filter(|event| applies(kind, event))
                .collect();
            let answers = answers
                .get(&(kind, to.as_str()))
                .map_or(&[][..], Vec::as_slice);
            let ([applied], [(recorded, run)]) = (applied.as_slice(), answers) else {
                judged.wrong.push(format!(
                    "{unit}: the {kind} of {to} stands {} times there, and {} times at the sender",
                    applied.len(),
                    answers.len()
                ));
                continue;
            };
            // A start that counted twice would leave another run than the one
            // that the sender knows.
            if let Some(Event::WorkflowExecutionStartedEventAttributes(started)) =
                &applied.attributes
                && started.original_execution_run_id != *run
            {
                judged.wrong.push(format!(
                    "{unit}: {to} is the run {}, and the sender knows {run}",
                    started.original_execution_run_id
                ));
            }
            let (applied, recorded) = (time_of(applied), time_of(recorded));
            if recorded - applied >= LATE {
                judged.late.push(Late {
                    kind,
                    to,
                    applied,
                    recorded,
                });
            }
        }
    }
    judged
}

/// Whether this event of the other run is the piece's effect, or for a result
/// its cause.
fn applies(kind: Kind, event: &HistoryEvent) -> bool {
    match (kind, &event.attributes) {
        (Kind::Start, Some(Event::WorkflowExecutionStartedEventAttributes(_)))
        | (Kind::Result, Some(Event::WorkflowExecutionCompletedEventAttributes(_)))
        | (Kind::Cancel, Some(Event::WorkflowExecutionCancelRequestedEventAttributes(_))) => true,
        (Kind::Signal, Some(Event::WorkflowExecutionSignaledEventAttributes(signal))) => {
            signal.signal_name == PASSED_ON
        }
        _ => false,
    }
}

pub(crate) fn time_of(event: &HistoryEvent) -> OffsetDateTime {
    let at = event.event_time.unwrap_or_default();
    OffsetDateTime::from_unix_timestamp(at.seconds).unwrap_or(OffsetDateTime::UNIX_EPOCH)
        + Duration::from_nanos(u64::try_from(at.nanos).unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use tokeira_proto::public::temporal::api::history::v1::{
        ChildWorkflowExecutionCompletedEventAttributes,
        ChildWorkflowExecutionStartedEventAttributes,
        ExternalWorkflowExecutionCancelRequestedEventAttributes,
        ExternalWorkflowExecutionSignaledEventAttributes,
        SignalExternalWorkflowExecutionFailedEventAttributes,
        WorkflowExecutionCancelRequestedEventAttributes, WorkflowExecutionCompletedEventAttributes,
        WorkflowExecutionSignaledEventAttributes, WorkflowExecutionStartedEventAttributes,
    };

    use super::*;

    fn event(millis: i64, attributes: Event) -> HistoryEvent {
        HistoryEvent {
            event_time: Some(prost_types::Timestamp {
                seconds: millis / 1_000,
                nanos: i32::try_from(millis % 1_000 * 1_000_000).expect("below a second"),
            }),
            attributes: Some(attributes),
            ..Default::default()
        }
    }

    fn run(id: &str) -> Option<WorkflowExecution> {
        Some(WorkflowExecution {
            workflow_id: id.to_owned(),
            run_id: format!("run of {id}"),
        })
    }

    fn signalled() -> Event {
        Event::WorkflowExecutionSignaledEventAttributes(WorkflowExecutionSignaledEventAttributes {
            signal_name: PASSED_ON.to_owned(),
            ..Default::default()
        })
    }

    /// The histories of a unit in which each piece took 10 ms.
    fn histories() -> (Vec<HistoryEvent>, BTreeMap<String, Vec<HistoryEvent>>) {
        let mut sender = Vec::new();
        let mut others = BTreeMap::new();
        for index in 0..EACH {
            let (child, receiver) = (child_of("u", index), receiver_of("u", index));
            sender.extend([
                event(
                    20,
                    Event::ChildWorkflowExecutionStartedEventAttributes(
                        ChildWorkflowExecutionStartedEventAttributes {
                            workflow_execution: run(&child),
                            ..Default::default()
                        },
                    ),
                ),
                event(
                    40,
                    Event::ChildWorkflowExecutionCompletedEventAttributes(
                        ChildWorkflowExecutionCompletedEventAttributes {
                            workflow_execution: run(&child),
                            ..Default::default()
                        },
                    ),
                ),
                event(
                    20,
                    Event::ExternalWorkflowExecutionSignaledEventAttributes(
                        ExternalWorkflowExecutionSignaledEventAttributes {
                            workflow_execution: run(&receiver),
                            ..Default::default()
                        },
                    ),
                ),
                event(
                    20,
                    Event::ExternalWorkflowExecutionCancelRequestedEventAttributes(
                        ExternalWorkflowExecutionCancelRequestedEventAttributes {
                            workflow_execution: run(&receiver),
                            ..Default::default()
                        },
                    ),
                ),
            ]);
            let started = WorkflowExecutionStartedEventAttributes {
                original_execution_run_id: format!("run of {child}"),
                ..Default::default()
            };
            others.insert(
                child,
                vec![
                    event(10, Event::WorkflowExecutionStartedEventAttributes(started)),
                    event(
                        30,
                        Event::WorkflowExecutionCompletedEventAttributes(
                            WorkflowExecutionCompletedEventAttributes::default(),
                        ),
                    ),
                ],
            );
            others.insert(
                receiver,
                vec![
                    event(10, signalled()),
                    event(
                        10,
                        Event::WorkflowExecutionCancelRequestedEventAttributes(
                            WorkflowExecutionCancelRequestedEventAttributes::default(),
                        ),
                    ),
                ],
            );
        }
        (sender, others)
    }

    #[test]
    fn a_piece_counts_once_on_either_side() {
        let (sender, others) = histories();
        assert_eq!(judge("u", &sender, &others), Judged::default());

        let mut twice = others.clone();
        let receiver = twice.get_mut("u-receiver-3").expect("it was made above");
        receiver.push(event(900, signalled()));
        assert_eq!(
            judge("u", &sender, &twice).wrong,
            ["u: the signal of u-receiver-3 stands 2 times there, and 1 times at the sender"]
        );

        let mut lost = others.clone();
        lost.remove("u-child-0");
        assert_eq!(
            judge("u", &sender, &lost).wrong,
            [
                "u: the child start of u-child-0 stands 0 times there, and 1 times at the sender",
                "u: the child result of u-child-0 stands 0 times there, and 1 times at the sender",
            ]
        );

        let mut another = others.clone();
        for event in another.get_mut("u-child-1").expect("it was made above") {
            if let Some(Event::WorkflowExecutionStartedEventAttributes(started)) =
                &mut event.attributes
            {
                started.original_execution_run_id = "another".to_owned();
            }
        }
        assert_eq!(
            judge("u", &sender, &another).wrong,
            ["u: u-child-1 is the run another, and the sender knows run of u-child-1"]
        );

        let mut refused = sender;
        refused.push(event(
            50,
            Event::SignalExternalWorkflowExecutionFailedEventAttributes(
                SignalExternalWorkflowExecutionFailedEventAttributes::default(),
            ),
        ));
        assert_eq!(judge("u", &refused, &others).wrong.len(), 1);
    }

    #[test]
    fn a_piece_that_was_known_late_is_named() {
        let (mut sender, others) = histories();
        // The start of the first child, which came at 10 ms.
        for (at, late) in [(309, 0), (310, 1)] {
            let moved = event(at, sender[0].attributes.clone().expect("it was made above"));
            sender[0] = moved;
            let judged = judge("u", &sender, &others);
            assert_eq!((judged.wrong.len(), judged.late.len()), (0, late));
            for found in judged.late {
                assert_eq!((found.kind, found.to.as_str()), (Kind::Start, "u-child-0"));
                assert_eq!(found.recorded - found.applied, LATE);
            }
        }
    }
}
