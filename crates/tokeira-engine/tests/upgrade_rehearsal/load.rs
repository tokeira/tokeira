//! Steady traffic: new runs at a rate, each with an activity and a signal.
//!
//! The rate is kept whatever the servers do. A load that waits for its answers
//! sends less exactly when the servers are slow, and hides what an upgrade
//! does to its clients.

use std::{future::Future, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use serde_json::json;
use tokeira_proto::public::temporal::api::workflowservice::v1::{
    CountWorkflowExecutionsRequest, SignalWorkflowExecutionRequest,
};
use tokio::{
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval},
};
use uuid::Uuid;

use crate::{
    fill::{KEYWORD, search_attributes},
    front::Front,
    record::{Answers, Recorder},
    work::{GO, Plan, execution, payloads},
};

/// The most runs that may wait for an answer at once. It is far above what a
/// silence of a minute piles up, and there so that a run that finds no server
/// at all doesn't fill the memory.
const MOST_WAITING: usize = 20_000;

/// A steady stream of runs.
#[derive(Clone, Debug)]
pub(crate) struct Load {
    pub(crate) front: Arc<Front>,
    pub(crate) recorder: Arc<Recorder>,
    pub(crate) answers: Arc<Answers>,
    pub(crate) namespaces: Vec<String>,
    /// Runs a second.
    pub(crate) rate: f64,
    /// The first part of every ID, and the keyword that finds these runs.
    pub(crate) name: String,
    /// How long the runs may take to complete after the last one was started.
    pub(crate) completing: Duration,
}

/// What a load came to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Loaded {
    pub(crate) started: u64,
    pub(crate) signalled: u64,
    /// Runs whose start or signal failed for good.
    pub(crate) failed: u64,
    /// Runs that weren't sent, because too many waited already.
    pub(crate) unsent: u64,
    /// Runs that were still open when the time after the last start was over.
    pub(crate) open: u64,
}

#[derive(Debug)]
enum Sent {
    Both,
    StartOnly,
    Nothing,
}

impl Load {
    /// Sends runs until `stop` is ready, then waits for the last answers and
    /// for the runs to complete. Its workers have to be running.
    pub(crate) async fn run(&self, stop: impl Future<Output = ()>) -> Result<Loaded> {
        ensure!(self.rate > 0.0, "a load needs a rate above 0");
        let mut tick = interval(Duration::from_secs_f64(1.0 / self.rate));
        // A tick that came late is made up for, so the rate holds.
        tick.set_missed_tick_behavior(MissedTickBehavior::Burst);
        let mut report = interval(Duration::from_secs(10));
        let mut sending = JoinSet::new();
        let mut loaded = Loaded::default();
        let mut number = 0_u64;
        tokio::pin!(stop);
        loop {
            tokio::select! {
                () = &mut stop => break,
                _ = tick.tick() => {
                    if sending.len() >= MOST_WAITING {
                        loaded.unsent += 1;
                        continue;
                    }
                    number += 1;
                    sending.spawn(self.clone().send(number));
                }
                Some(sent) = sending.join_next() => loaded.add(sent.context("a sender panicked")?),
                _ = report.tick() => self.note("load", loaded, sending.len()),
            }
        }
        // Each call ends by itself: the client gives up after a while.
        while let Some(sent) = sending.join_next().await {
            loaded.add(sent.context("a sender panicked")?);
        }
        loaded.open = self.drain().await?;
        self.note("loaded", loaded, 0);
        Ok(loaded)
    }

    async fn send(self, number: u64) -> Sent {
        let index = usize::try_from(number).unwrap_or(0) % self.namespaces.len();
        let namespace = &self.namespaces[index];
        let id = format!("{}-{number:08}", self.name);
        let mut start = Plan::Load.start(namespace, &id, "load");
        start.search_attributes = Some(search_attributes(&self.name, None));
        // The front records a call that fails, so here it only counts.
        if self.front.call(start).await.is_err() {
            return Sent::Nothing;
        }
        let signal = SignalWorkflowExecutionRequest {
            namespace: namespace.clone(),
            workflow_execution: execution(&id),
            signal_name: GO.to_owned(),
            input: Some(payloads(&number)),
            request_id: Uuid::new_v4().to_string(),
            ..Default::default()
        };
        if self.front.call(signal).await.is_err() {
            return Sent::StartOnly;
        }
        self.answers.note(namespace, &id, GO, number);
        Sent::Both
    }

    /// How many runs of this load are still open after `completing`. Those are
    /// a finding of the run and no failure of the stage: the comparison looks
    /// for them again, and names the load.
    async fn drain(&self) -> Result<u64> {
        drained(&self.front, &self.namespaces, &self.name, self.completing).await
    }

    fn note(&self, event: &str, loaded: Loaded, waiting: usize) {
        self.recorder.note(
            event,
            json!({
                "name": self.name,
                "rate": self.rate,
                "started": loaded.started,
                "signalled": loaded.signalled,
                "failed": loaded.failed,
                "unsent": loaded.unsent,
                "open": loaded.open,
                "waiting": waiting,
                "calls": self.front.report(),
            }),
        );
    }
}

/// Waits until no run with this keyword is open, for `limit` at most, and
/// returns how many still are.
pub(crate) async fn drained(
    front: &Front,
    namespaces: &[String],
    keyword: &str,
    limit: Duration,
) -> Result<u64> {
    let begun = Instant::now();
    let mut tick = interval(Duration::from_secs(1));
    loop {
        tick.tick().await;
        let mut open = 0;
        for namespace in namespaces {
            let request = CountWorkflowExecutionsRequest {
                namespace: namespace.clone(),
                query: format!("{KEYWORD} = '{keyword}' AND ExecutionStatus = 'Running'"),
            };
            let count = front.call(request).await?.count;
            open += u64::try_from(count).context("a count below 0")?;
        }
        if open == 0 || begun.elapsed() > limit {
            return Ok(open);
        }
    }
}

impl Loaded {
    fn add(&mut self, sent: Sent) {
        match sent {
            Sent::Both => {
                self.started += 1;
                self.signalled += 1;
            }
            Sent::StartOnly => {
                self.started += 1;
                self.failed += 1;
            }
            Sent::Nothing => self.failed += 1,
        }
    }
}
