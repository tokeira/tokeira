//! Nexus operations that wait through an upgrade, and the endpoints they need.
//!
//! A node of 0.9.1 keeps its endpoints in memory. They go with it, and the
//! operator makes them again at the new release. The stage `nexus` has three
//! parts, for three moments of an upgrade:
//!
//! - `begin`, at the old nodes: operations that nobody takes, so that each is
//!   still to be started when its caller's shard moves.
//! - `make`, at new nodes that aren't ready yet: the endpoints again, before the
//!   first shard moves. The operations that wait then find them at once.
//! - `end`, after the last old node has gone: workers for the operations. One
//!   endpoint is made only then, to show that it was gone and can be made again.
//!
//! A release that waits for a missing endpoint can be asked for one more
//! operation, whose endpoint is that last one. It has to be shown as blocked,
//! without another attempt, until the endpoint is there, and then to go on. A
//! release that doesn't wait fails it for good, so nobody asks there.

use std::{
    collections::BTreeMap,
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde_json::json;
use tokeira_proto::public::temporal::api::{
    enums::v1::{PendingNexusOperationState, WorkflowExecutionStatus},
    history::v1::history_event::Attributes as Event,
    operatorservice::v1::ListNexusEndpointsRequest,
    workflow::v1::PendingNexusOperationInfo,
    workflowservice::v1::{DescribeWorkflowExecutionRequest, DescribeWorkflowExecutionResponse},
};
use tokio::time::{MissedTickBehavior, interval};

use crate::{
    fill::{exists_or, nexus_endpoint, nexus_endpoints, status},
    front::{Front, Node},
    record::Recorder,
    wait::until,
    work::{Plan, Workers, execution, history},
};

/// The endpoint of the operations that wait, and the queue behind both. Only
/// `end` has workers that ask for the queue's tasks.
const LATE: &str = "rehearsal-late";
/// The endpoint that nobody makes again before `end`.
const LEFT: &str = "rehearsal-left";
/// The operations that wait. There are several, so that more than one shard
/// and more than one node have to carry them over.
const WAITING: usize = 8;
/// The types of the runs. The comparison counts the runs of the fill by their
/// types, so these must be none of them.
const CALLER: &str = "late-caller";
const HANDLER: &str = "late-handler";
/// The caller whose operation waits for the endpoint that nobody makes in time.
const BLOCKED: &str = "late-caller-blocked";
/// What a description says about such an operation.
const REASON: &str = "endpoint not registered";
/// How long it is watched. A node looks for a missing endpoint every 30
/// seconds, so two looks fall into this.
const WATCHED: Duration = Duration::from_secs(65);
/// How long it may take to go on. The judge of the recording is stricter; this
/// only ends the wait.
const GOES_ON: Duration = Duration::from_secs(180);
/// How long a caller may take to have its operation.
const SCHEDULED: Duration = Duration::from_secs(60);
const LOOK: Duration = Duration::from_secs(1);
/// How long one node may take to answer.
const ANSWER: Duration = Duration::from_secs(10);
/// How long a node may take to list its endpoints at all.
const LISTED: Duration = Duration::from_secs(60);

/// The part of the stage that a script asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Part {
    Begin,
    Make,
    End,
}

impl FromStr for Part {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        Ok(match text {
            "begin" => Self::Begin,
            "make" => Self::Make,
            "end" => Self::End,
            _ => bail!("the parts are begin, make and end"),
        })
    }
}

/// The operations of one run, all in one namespace.
#[derive(Clone, Debug)]
pub(crate) struct Operations {
    pub(crate) front: Arc<Front>,
    pub(crate) recorder: Arc<Recorder>,
    pub(crate) namespace: String,
}

impl Operations {
    /// Makes both endpoints and starts the callers. It ends once each of them
    /// has an operation that waits.
    pub(crate) async fn begin(&self, blocked: bool) -> Result<()> {
        let nodes = self.front.up().await?;
        for name in [LATE, LEFT] {
            nexus_endpoint(&nodes, name, &self.namespace, LATE).await?;
        }
        let mut callers = callers();
        for id in &callers {
            self.call(id, LATE).await?;
        }
        if blocked {
            self.call(BLOCKED, LEFT).await?;
            callers.push(BLOCKED.to_owned());
        }
        for id in &callers {
            until(
                SCHEDULED,
                LOOK,
                format!("{id} to have its operation"),
                || async {
                    let run = self.describe(id).await?;
                    let operations = run.pending_nexus_operations.len();
                    Ok(if operations == 1 {
                        Ok(())
                    } else {
                        Err(format!("{operations} operations, {:?}", status(&run)))
                    })
                },
            )
            .await?;
        }
        self.recorder
            .note("operations_wait", json!({ "waiting": callers.len() }));
        Ok(())
    }

    /// Makes the endpoints again at each node of the list, and notes which it
    /// had before.
    pub(crate) async fn make(&self) -> Result<()> {
        let nodes = self.front.up().await?;
        self.list(&nodes, "before").await?;
        let mut made = nexus_endpoints(&nodes).await?;
        nexus_endpoint(&nodes, LATE, &self.namespace, LATE).await?;
        made.push(LATE.to_owned());
        for (node, names) in self.list(&nodes, "after").await? {
            let missing: Vec<_> = made.iter().filter(|name| !names.contains(name)).collect();
            ensure!(missing.is_empty(), "{node} doesn't list {missing:?}");
        }
        Ok(())
    }

    /// Notes which endpoints the nodes have now that no old one is left.
    pub(crate) async fn list_what_is_left(&self) -> Result<()> {
        let nodes = self.front.up().await?;
        self.list(&nodes, "end").await.map(drop)
    }

    /// Takes the operations that waited. It then makes the endpoint that was
    /// left out so far, and starts one more operation through it. It fails when
    /// one of them doesn't complete.
    pub(crate) async fn end(
        &self,
        mut workers: Workers,
        blocked: bool,
        limit: Duration,
    ) -> Result<()> {
        let began = Instant::now();
        // From here on nothing but the endpoint is missing.
        workers.also_take(&self.front, &self.recorder, &self.namespace, LATE, HANDLER);
        let nodes = self.front.up().await?;
        let mut callers = callers();
        if blocked {
            self.let_go_on(&nodes, limit).await?;
            callers.push(BLOCKED.to_owned());
        } else {
            nexus_endpoint(&nodes, LEFT, &self.namespace, LATE).await?;
        }
        let last = format!("{CALLER}-left");
        self.call(&last, LEFT).await?;
        callers.push(last);
        let limit = limit.saturating_sub(began.elapsed()).max(GOES_ON);
        let failed = until(limit, LOOK, "the operations to end", || async {
            let (mut open, mut failed) = (Vec::new(), Vec::new());
            for id in &callers {
                match self.ended(id).await? {
                    Some(Ok(())) => {}
                    Some(Err(why)) => failed.push(format!("{id}: {why}")),
                    None => open.push(id),
                }
            }
            Ok(if open.is_empty() {
                Ok(failed)
            } else {
                Err(format!("{open:?} are open, and failed are {failed:?}"))
            })
        })
        .await?;
        self.recorder.note(
            "operations_ended",
            json!({ "of": callers.len(), "completed": callers.len() - failed.len(), "failed": failed }),
        );
        ensure!(failed.is_empty(), "operations failed: {failed:?}");
        Ok(())
    }

    /// Sees that the operation without an endpoint is held back, makes the
    /// endpoint, and notes how long the operation then takes to go on.
    async fn let_go_on(&self, nodes: &[Arc<Node>], limit: Duration) -> Result<()> {
        // The last attempt was an old node's, and a description shows that one
        // until the next is due. After an hour of tries that takes minutes.
        let what = format!("the operation of {BLOCKED} to be shown as blocked");
        let attempt = until(limit, LOOK, what, || async {
            let operation = self.pending(BLOCKED).await?;
            Ok(if is_blocked(&operation) {
                Ok(operation.attempt)
            } else {
                Err(seen(&operation))
            })
        })
        .await?;
        let from = Instant::now();
        let mut tick = interval(LOOK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        while from.elapsed() < WATCHED {
            tick.tick().await;
            let operation = self.pending(BLOCKED).await?;
            ensure!(
                is_blocked(&operation) && operation.attempt == attempt,
                "the operation of {BLOCKED} was blocked at attempt {attempt}, and is now {}",
                seen(&operation)
            );
        }
        nexus_endpoint(nodes, LEFT, &self.namespace, LATE).await?;
        let made = Instant::now();
        let what = format!("the operation of {BLOCKED} to go on");
        until(GOES_ON, LOOK, what, || async {
            let run = self.describe(BLOCKED).await?;
            // One that has completed isn't pending any more.
            let held = run
                .pending_nexus_operations
                .iter()
                .find(|operation| is_blocked(operation));
            Ok(held.map_or(Ok(()), |operation| Err(seen(operation))))
        })
        .await?;
        self.recorder.note(
            "operation_went_on",
            json!({
                "attempt": attempt,
                "watched_s": WATCHED.as_secs(),
                "after_ms": u64::try_from(made.elapsed().as_millis())?,
            }),
        );
        Ok(())
    }

    /// The operation that a caller waits for. Without one it has ended.
    async fn pending(&self, id: &str) -> Result<PendingNexusOperationInfo> {
        let run = self.describe(id).await?;
        let ended = if run.pending_nexus_operations.is_empty() {
            self.ended(id).await?
        } else {
            None
        };
        run.pending_nexus_operations
            .into_iter()
            .next()
            .with_context(|| {
                format!(
                    "{id} has no operation that waits, though its endpoint is missing: {ended:?}"
                )
            })
    }

    /// The names of each node's endpoints.
    async fn list(&self, nodes: &[Arc<Node>], when: &str) -> Result<BTreeMap<String, Vec<String>>> {
        let mut lists = BTreeMap::new();
        for node in nodes {
            let what = format!("{} to list its Nexus endpoints", node.address);
            let mut names = until(LISTED, LOOK, what, || async {
                // The kit has six, so one page has them all.
                let request = ListNexusEndpointsRequest {
                    page_size: 100,
                    ..Default::default()
                };
                Ok(match node.ask(request, ANSWER).await {
                    Ok(answer) => Ok(answer
                        .endpoints
                        .into_iter()
                        .filter_map(|endpoint| endpoint.spec)
                        .map(|spec| spec.name)
                        .collect::<Vec<_>>()),
                    Err(status) => Err(status.to_string()),
                })
            })
            .await?;
            names.sort();
            self.recorder.note(
                "endpoints",
                json!({ "node": node.address, "when": when, "names": names }),
            );
            lists.insert(node.address.clone(), names);
        }
        Ok(lists)
    }

    /// Starts a caller. One that exists stays as it is, so each part of the
    /// stage can be repeated.
    async fn call(&self, id: &str, endpoint: &str) -> Result<()> {
        let plan = Plan::NexusCaller {
            endpoint: endpoint.to_owned(),
            handler: format!("{id}-handler"),
            waits: false,
        };
        let start = plan.start(&self.namespace, id, CALLER);
        exists_or(self.front.call(start).await)
            .with_context(|| format!("start {id}"))
            .map(drop)
    }

    async fn describe(&self, id: &str) -> Result<DescribeWorkflowExecutionResponse> {
        let request = DescribeWorkflowExecutionRequest {
            namespace: self.namespace.clone(),
            execution: execution(id),
        };
        Ok(self.front.call(request).await?)
    }

    /// How a caller's operation ended, or `None` while it hasn't. The caller of
    /// one that failed stays open, so only its history tells.
    async fn ended(&self, id: &str) -> Result<Option<Result<(), String>>> {
        let run = self.describe(id).await?;
        if status(&run) == WorkflowExecutionStatus::Completed {
            return Ok(Some(Ok(())));
        }
        if !run.pending_nexus_operations.is_empty() {
            return Ok(None);
        }
        let events = history(&self.front, &self.namespace, execution(id)).await?;
        Ok(events.into_iter().find_map(|event| match event.attributes {
            Some(Event::NexusOperationFailedEventAttributes(end)) => {
                Some(Err(format!("{:?}", end.failure)))
            }
            Some(Event::NexusOperationTimedOutEventAttributes(end)) => {
                Some(Err(format!("{:?}", end.failure)))
            }
            _ => None,
        }))
    }
}

fn callers() -> Vec<String> {
    (0..WAITING)
        .map(|index| format!("{CALLER}-{index}"))
        .collect()
}

fn is_blocked(operation: &PendingNexusOperationInfo) -> bool {
    operation.state() == PendingNexusOperationState::Blocked && operation.blocked_reason == REASON
}

fn seen(operation: &PendingNexusOperationInfo) -> String {
    format!(
        "{:?} at attempt {}, {:?}",
        operation.state(),
        operation.attempt,
        operation.blocked_reason
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_missing_endpoint_counts_as_blocked() {
        let operation = |state: PendingNexusOperationState, reason: &str| {
            let mut operation = PendingNexusOperationInfo {
                attempt: 4,
                blocked_reason: reason.to_owned(),
                ..Default::default()
            };
            operation.set_state(state);
            operation
        };
        let blocked = operation(PendingNexusOperationState::Blocked, REASON);
        assert!(is_blocked(&blocked));
        assert_eq!(
            seen(&blocked),
            "Blocked at attempt 4, \"endpoint not registered\""
        );
        // Calls to a destination that is down are blocked too.
        let breaker = "The circuit breaker is open.";
        assert!(!is_blocked(&operation(
            PendingNexusOperationState::Blocked,
            breaker
        )));
        assert!(!is_blocked(&operation(
            PendingNexusOperationState::BackingOff,
            ""
        )));
    }
}
