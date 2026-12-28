//! Measures how long each shard took no writes.
//!
//! A read says too little: a node that believes it owns a shard answers one
//! from the store, whether or not it may still write. So there is one open run
//! on each shard, and the probe signals it all the time and notes when a signal
//! was taken. It asks the servers and never the store: the store says who
//! should own a shard, and a client feels who answers.

use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use serde_json::json;
use time::OffsetDateTime;
use tokeira_proto::public::temporal::api::workflowservice::v1::{
    SignalWorkflowExecutionRequest, TerminateWorkflowExecutionRequest,
};
use tokio::{
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval, sleep},
};
use tokio_util::sync::CancellationToken;
use tonic::Status;
use uuid::Uuid;

use crate::{
    fill::Namespace,
    front::{Front, Node, millis, verdict, worth_another_try},
    record::{Answers, Recorder, stamp},
    work::{Plan, execution, payloads, queue},
};

/// The time from one signal to the next.
const EVERY: Duration = Duration::from_millis(250);
/// The pause after all nodes refused.
const AGAIN: Duration = Duration::from_millis(50);
/// Longer than this between two signals that were taken is a gap.
pub(crate) const GAP: Duration = Duration::from_millis(400);
/// How long one node may take to answer. A node that hangs costs this once,
/// and then the others are asked.
const ANSWER: Duration = Duration::from_secs(2);
/// A server refuses the 10,001st signal of a run (`history.maximumSignals
/// PerExecution`, `common/dynamicconfig/constants.go @ v1.31.0`), which four a
/// second reach after 41 minutes. A probe that runs longer would report its
/// own limit as a silence.
pub(crate) const LONGEST: Duration = Duration::from_secs(30 * 60);
const SIGNAL: &str = "probe";
/// Nobody polls this queue: a worker would add a workflow task to each signal.
const IDLE_QUEUE: &str = "rehearsal-probe";

/// Two signals of one shard that were taken more than [`GAP`] apart.
#[derive(Clone, Debug)]
pub(crate) struct Gap {
    pub(crate) shard: u32,
    pub(crate) silent: Duration,
    /// From the first refusal to the next signal that was taken. The silence
    /// is longer than what the servers caused, by up to the time between two
    /// signals; this is shorter, and is zero when a signal was only slow.
    pub(crate) refused: Duration,
    /// Whether a signal was taken after it. A shard that is still silent when
    /// the probe ends has a gap without an end.
    pub(crate) ended: bool,
}

/// What a probe found on one shard.
#[derive(Clone, Debug)]
pub(crate) struct Shard {
    pub(crate) shard: u32,
    pub(crate) workflow_id: String,
    pub(crate) taken: u64,
    /// The longest time between two signals that were taken.
    pub(crate) longest: Duration,
    pub(crate) gaps: Vec<Gap>,
}

/// A probe of all shards.
#[derive(Clone, Debug)]
pub(crate) struct Probe {
    pub(crate) front: Arc<Front>,
    pub(crate) recorder: Arc<Recorder>,
    pub(crate) answers: Arc<Answers>,
    pub(crate) namespace: Namespace,
    pub(crate) shards: u32,
    /// The first part of the runs' IDs. Each stage has its own, so that no run
    /// takes the signals of two.
    pub(crate) name: String,
}

/// The moment a signal was taken, and by whom.
#[derive(Clone, Debug)]
struct Taken {
    at: Instant,
    wall: OffsetDateTime,
    node: Arc<Node>,
    /// When the first node refused this signal, if one did.
    refused: Option<Instant>,
    refusals: u64,
    last_refusal: Option<String>,
}

impl Probe {
    /// One ID for each shard, found by trying names until all are covered.
    fn runs(&self) -> BTreeMap<u32, String> {
        let mut runs = BTreeMap::new();
        for index in 0_u64.. {
            if runs.len() == self.shards as usize {
                break;
            }
            let id = format!("{}-{index}", self.name);
            let shard = self.namespace.shard(&id, self.shards);
            runs.entry(shard).or_insert(id);
        }
        runs
    }

    /// Probes until `stop` is ready, and then ends the runs it made.
    pub(crate) async fn run(&self, stop: impl Future<Output = ()>) -> Result<Vec<Shard>> {
        let runs = self.runs();
        self.recorder.note(
            "probe_started",
            json!({ "name": self.name, "shards": runs.len() }),
        );
        let stopping = CancellationToken::new();
        let mut probing = JoinSet::new();
        for (shard, id) in runs {
            probing.spawn(self.clone().shard(shard, id, stopping.clone()));
        }
        tokio::pin!(stop);
        let mut shards = Vec::new();
        loop {
            tokio::select! {
                () = &mut stop, if !stopping.is_cancelled() => stopping.cancel(),
                done = probing.join_next() => match done {
                    Some(shard) => shards.push(shard.context("a shard's probe panicked")??),
                    None => break,
                },
            }
        }
        shards.sort_by_key(|shard: &Shard| shard.shard);
        for shard in &shards {
            self.recorder.note(
                "probed",
                json!({
                    "name": self.name,
                    "shard": shard.shard,
                    "workflow_id": shard.workflow_id,
                    "taken": shard.taken,
                    "longest_ms": millis(shard.longest),
                    "gaps": shard.gaps.len(),
                }),
            );
        }
        // After all results are written: with servers that don't answer, the
        // time of the stage can end in this loop.
        for shard in &shards {
            let end = TerminateWorkflowExecutionRequest {
                namespace: self.namespace.name.clone(),
                workflow_execution: execution(&shard.workflow_id),
                reason: "the probe ended".to_owned(),
                ..Default::default()
            };
            // A run that stays open does no harm, and the front has recorded
            // the failure.
            let _ = self.front.call(end).await;
        }
        self.recorder.note(
            "probe_ended",
            json!({ "name": self.name, "calls": self.front.report() }),
        );
        Ok(shards)
    }

    /// Starts the run of one shard and signals it until the end. Each shard
    /// does so by itself: one whose start takes long keeps no other waiting,
    /// and the calls of the stage show how long it took.
    async fn shard(
        self,
        shard: u32,
        workflow_id: String,
        stopping: CancellationToken,
    ) -> Result<Shard> {
        let plan = Plan::Waiting { timer: false };
        let mut start = plan.start(&self.namespace.name, &workflow_id, "probe");
        start.task_queue = queue(IDLE_QUEUE);
        let mut found = Shard {
            shard,
            workflow_id,
            taken: 0,
            longest: Duration::ZERO,
            gaps: Vec::new(),
        };
        let begun = Instant::now();
        let started = tokio::select! {
            started = self.front.call(start) => started.is_ok(),
            () = stopping.cancelled() => false,
        };
        if !started {
            // A finding of this shard alone. The others are still measured,
            // and the front has recorded a call that failed.
            self.left_open(&mut found, None, begun);
            return Ok(found);
        }
        let mut tick = interval(EVERY);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut last: Option<Taken> = None;
        let mut number = 0;
        loop {
            tokio::select! {
                () = stopping.cancelled() => return Ok(found),
                _ = tick.tick() => {}
            }
            number += 1;
            let owner = last.as_ref().map(|taken| Arc::clone(&taken.node));
            let sent = Instant::now();
            let taken = tokio::select! {
                taken = self.deliver(&found.workflow_id, number, owner) => taken?,
                // The signal under way is given up at the end, and with it the
                // silence is left open.
                () = stopping.cancelled() => {
                    self.left_open(&mut found, last.as_ref(), sent);
                    return Ok(found);
                }
            };
            self.answers
                .note(&self.namespace.name, &found.workflow_id, SIGNAL, number);
            found.taken += 1;
            let silent = taken.at - since(last.as_ref(), sent);
            found.longest = found.longest.max(silent);
            if silent > GAP {
                let gap = Gap {
                    shard,
                    silent,
                    refused: taken.refused.map_or(Duration::ZERO, |at| taken.at - at),
                    ended: true,
                };
                self.recorder.note(
                    "gap",
                    json!({
                        "name": self.name,
                        "shard": shard,
                        "last": last.as_ref().map(|last| stamp(last.wall)),
                        "first": stamp(taken.wall),
                        "silent_ms": millis(gap.silent),
                        "refused_ms": millis(gap.refused),
                        "refusals": taken.refusals,
                        "refusal": taken.last_refusal,
                        "from": last.as_ref().map(|last| &last.node.address),
                        "to": taken.node.address,
                    }),
                );
                found.gaps.push(gap);
            }
            last = Some(taken);
        }
    }

    fn left_open(&self, found: &mut Shard, last: Option<&Taken>, sent: Instant) {
        let silent = since(last, sent).elapsed();
        found.longest = found.longest.max(silent);
        if silent <= GAP {
            return;
        }
        self.recorder.note(
            "gap",
            json!({
                "name": self.name,
                "shard": found.shard,
                "last": last.map(|last| stamp(last.wall)),
                "first": null,
                "silent_ms": millis(silent),
                "from": last.map(|last| &last.node.address),
            }),
        );
        found.gaps.push(Gap {
            shard: found.shard,
            silent,
            refused: sent.elapsed(),
            ended: false,
        });
    }

    /// Sends one signal until a node takes it. All attempts carry one request
    /// ID, so a signal that was taken without an answer isn't taken twice.
    ///
    /// It asks again after every status, for the measure of a silence needs
    /// the next answer whatever the last one was. A status that ends the call
    /// of a real client is recorded at once: a quick repetition would hide it,
    /// and no gap would show it.
    async fn deliver(
        &self,
        workflow_id: &str,
        number: u64,
        owner: Option<Arc<Node>>,
    ) -> Result<Taken> {
        let signal = SignalWorkflowExecutionRequest {
            namespace: self.namespace.name.clone(),
            workflow_execution: execution(workflow_id),
            signal_name: SIGNAL.to_owned(),
            input: Some(payloads(&number)),
            request_id: Uuid::new_v4().to_string(),
            ..Default::default()
        };
        let mut refused = None;
        let mut refusals = 0;
        let mut last_refusal = None;
        let taken = |node, refused, refusals, last_refusal| Taken {
            at: Instant::now(),
            wall: OffsetDateTime::now_utc(),
            node,
            refused,
            refusals,
            last_refusal,
        };
        loop {
            // Read again each time: nodes join and leave while a shard moves.
            let nodes = self.front.nodes();
            let owner = owner
                .as_ref()
                .filter(|owner| nodes.iter().any(|node| node.address == owner.address));
            if let Some(owner) = owner {
                match owner.ask(signal.clone(), ANSWER).await {
                    Ok(_) => {
                        return Ok(taken(Arc::clone(owner), refused, refusals, last_refusal));
                    }
                    Err(status) => {
                        self.note_failure(workflow_id, owner, &status);
                        refused.get_or_insert_with(Instant::now);
                        refusals += 1;
                        last_refusal = Some(says(&status));
                    }
                }
            }
            let mut asking = JoinSet::new();
            for node in nodes {
                if owner.is_some_and(|owner| owner.address == node.address) {
                    continue;
                }
                let signal = signal.clone();
                asking.spawn(async move {
                    let answer = node.ask(signal, ANSWER).await;
                    (node, answer)
                });
            }
            while let Some(asked) = asking.join_next().await {
                match asked.context("a question to a node panicked")? {
                    (node, Ok(_)) => return Ok(taken(node, refused, refusals, last_refusal)),
                    (node, Err(status)) => {
                        self.note_failure(workflow_id, &node, &status);
                        refused.get_or_insert_with(Instant::now);
                        refusals += 1;
                        last_refusal = Some(says(&status));
                    }
                }
            }
            // The pace of the measurement: the end of a silence is found to
            // within this pause.
            sleep(AGAIN).await;
        }
    }

    fn note_failure(&self, workflow_id: &str, node: &Node, status: &Status) {
        if worth_another_try(status) {
            return;
        }
        self.recorder.note(
            "probe_failed",
            json!({
                "name": self.name,
                "workflow_id": workflow_id,
                "node": node.address,
                "status": verdict(status),
                "message": status.message(),
            }),
        );
    }
}

/// When the silence before a signal began: with the signal that was taken
/// before it, or, for the first one, when it was sent. Without the second a
/// shard that never answers its first signal would show no silence at all.
fn since(last: Option<&Taken>, sent: Instant) -> Instant {
    last.map_or(sent, |last| last.at)
}

fn says(status: &Status) -> String {
    format!("{:?}: {}", status.code(), status.message())
}
