//! Everything that anybody can ask of a run that has ended.
//!
//! None of it changes anything, so it can be asked again and again. No answer may say where the
//! server has found the run: in memory, only in the store, or in the store after another start.

use std::{collections::BTreeMap, fmt::Debug, pin::Pin, sync::Arc, time::Duration};

use anyhow::Result;
use tokeira_kernel::{
    NexusCancellationAttemptOutcome, NexusResolution, WorkflowIdReusePolicy,
    WorkflowTaskFailedCause,
};
use tokeira_proto::enums::QueryRejectCondition;
use tokeira_runtime::{
    ActivityFailure, CompletionDeployment, NewRunRefusals, QueryAnswers, UpdateWaitPolicy,
};
use tokeira_storage::fast_path::LOGS;
use tokeira_types::{
    ActivityTaskToken, LogicalTaskSeq, RunId, RunKey, ShardEpoch, Uuid, WorkflowTaskToken,
};
use tokio::task::JoinSet;

use super::{
    history::updates_of,
    world::{World, namespace_id},
};
use crate::{
    backend::{Attempt, FastPath},
    callback::delivery_key,
    nodes::place,
    record::log_for,
    residents::{Pinned, id_hash},
    testing::{
        SHORT, visibility_is_written,
        workflows::{
            boom, completion_of, payloads, request, signal_request, start_request, worker,
        },
    },
    workflow::workflow_archetype,
};

/// How long a client waits for the answers that a worker or an update has to bring.
const PATIENCE: Duration = Duration::from_secs(5);
/// More changes than it takes until the rows of all runs of a workload are where they belong.
const ENOUGH: usize = 50;

/// What is asked, and what is answered.
type Question = (String, Pin<Box<dyn Future<Output = String> + Send>>);
/// What each question was answered.
type Answers = BTreeMap<String, String>;

/// `call` asks what `what` says.
fn question<T: Debug>(
    what: impl Into<String>,
    call: impl Future<Output = Result<T>> + Send + 'static,
) -> Question {
    let answer = async move {
        match call.await {
            Ok(answer) => format!("{answer:?}"),
            Err(error) => {
                let status = error.downcast_ref::<tonic::Status>();
                format!("{:?}: {error:#}", status.map(tonic::Status::code))
            }
        }
    };
    (what.into(), Box::pin(answer))
}

impl World {
    /// All questions about `run`, which has ended, for the server `fast`.
    fn questions(&self, fast: &Arc<FastPath>, run: RunKey) -> Vec<Question> {
        let (state, first_request, updates) = {
            let truth = self.truth();
            let it = truth.workflow(run).expect("it is there");
            let first_request = it.start_request_id.clone();
            (it.state().clone(), first_request, updates_of(it))
        };
        let mut all = Vec::new();
        // What a client or an operator wants to know.
        let its = fast.clone();
        all.push(question("the run", async move { its.load_run(run).await }));
        let half = state.last_event_id / 2;
        for (after, limit) in [(0, usize::MAX), (half, usize::MAX), (half, 2)] {
            let (its, what) = (fast.clone(), format!("{limit} events after {after}"));
            let events = async move { its.history(run, after, limit).await };
            all.push(question(what, events));
        }
        for run_id in [Some(state.run_id), None] {
            let (its, id) = (fast.clone(), state.workflow_id.clone());
            let (what, of) = (format!("the run of the ID {run_id:?}"), state.namespace_id);
            let resolved = async move { its.resolve(of, &id, run_id).await };
            all.push(question(what, resolved));
        }

        // What nobody can do to it any more.
        let (its, signal) = (fast.clone(), signal_request("late", self.now()));
        let signalled = async move { its.signal(run, signal).await };
        all.push(question("a signal", signalled));
        let (its, cancel) = (fast.clone(), self.cancel_of("late"));
        let cancelled = async move { its.request_cancel(run, cancel).await };
        all.push(question("a request to cancel", cancelled));
        let (its, terminate) = (fast.clone(), self.terminate_of("late"));
        let terminated = async move { its.terminate(run, terminate).await };
        all.push(question("a termination", terminated));
        let its = fast.clone();
        let reset = async move { its.reset_sticky_task_queue(run).await };
        all.push(question("a reset of its sticky queue", reset));
        for condition in [QueryRejectCondition::NotOpen, QueryRejectCondition::None] {
            let (its, what) = (fast.clone(), format!("a query, {condition:?}"));
            let args = payloads("args");
            let query = async move {
                let asked = its.query(run, "state".into(), args, condition, PATIENCE);
                asked.await
            };
            all.push(question(what, query));
        }

        // Updates. It still knows those that a worker has taken on.
        for id in updates.iter().map(String::as_str).chain(["late"]) {
            for policy in [UpdateWaitPolicy::Accepted, UpdateWaitPolicy::Completed] {
                let (its, what) = (fast.clone(), format!("the update {id}, {policy:?}"));
                let call = self.update_of(id, policy.clone());
                let updated = async move { its.update(run, call).await };
                all.push(question(what, updated));
                let (its, id) = (fast.clone(), id.to_owned());
                let what = format!("how far the update {id} is, {policy:?}");
                let waits = async move { its.wait_for_update(run, &id, policy, PATIENCE).await };
                all.push(question(what, waits));
            }
            let (its, id) = (fast.clone(), id.to_owned());
            let what = format!("what the update {id} has asked for");
            all.push(question(what, async move { Ok(its.update_info(run, &id)) }));
        }

        // Another start of the workflow, by the client that has started this run and by another
        // one. No other run may begin with the workflow ID.
        for request_id in [&*first_request, "late"] {
            let mut start = start_request(&state.workflow_id.0, 0, self.now());
            start.namespace_id = state.namespace_id;
            start.run_id = RunId(Uuid::from_u128(self.makes().into()));
            start.request = request(request_id, self.now());
            start.reuse_policy = WorkflowIdReusePolicy::RejectDuplicate;
            let (its, sent) = (fast.clone(), start.clone());
            let started = async move { its.start(sent, None, None).await };
            all.push(question(format!("the start {request_id}"), started));
            let (its, id) = (fast.clone(), "late");
            let call = self.update_of(id, UpdateWaitPolicy::Completed);
            let both = async move {
                let refusals = NewRunRefusals::default();
                its.start_and_update(start, call, refusals).await
            };
            let what = format!("the start {request_id} with an update");
            all.push(question(what, both));
        }
        all.extend(self.late_work(fast, run));
        all
    }

    /// What workers and other services say of `run`, all of it too late.
    fn late_work(&self, fast: &Arc<FastPath>, run: RunKey) -> Vec<Question> {
        let mut all = Vec::new();
        let token = WorkflowTaskToken {
            run_key: run,
            logical_seq: LogicalTaskSeq(1),
            started_event_id: 3,
            attempt: 1,
            shard_epoch: ShardEpoch::ZERO,
        };
        let done = completion_of(token.clone(), Vec::new(), self.now());
        let none = CompletionDeployment::None;
        let (its, sent) = (fast.clone(), done.clone());
        let checked = async move { its.preflight_workflow_task_completion(&sent, none).await };
        all.push(question("the check of a completed task", checked));
        let (its, sent) = (fast.clone(), done.clone());
        let refused = async move {
            let none = CompletionDeployment::None;
            Err::<(), _>(its.reject_paginated_workflow_task(sent, "fast", none).await)
        };
        all.push(question("a completed task that is too large", refused));
        let its = fast.clone();
        let completed = async move {
            let (none, answers) = (CompletionDeployment::None, QueryAnswers::new());
            let completed = its.complete_workflow_task(done, none, None, answers).await;
            completed.map(|completed| completed.state)
        };
        all.push(question("a completed task", completed));
        let (its, of) = (fast.clone(), token.clone());
        let updates = async move { its.updates_of_task(&of).await };
        all.push(question("the updates of a task", updates));
        let (its, sent) = (fast.clone(), request("late", self.now()));
        let failed = async move {
            let cause = WorkflowTaskFailedCause::GrpcMessageTooLarge;
            its.fail_workflow_task(token, cause, None, worker(), sent)
                .await
        };
        all.push(question("a failed task", failed));

        let token = ActivityTaskToken {
            run_key: run,
            activity_id: "a1".into(),
            schedule_event_id: 5,
            attempt: 1,
            shard_epoch: ShardEpoch::ZERO,
        };
        let current = Attempt::Current {
            run_key: run,
            activity_id: "a1".into(),
        };
        for attempt in [Attempt::Token(token), current] {
            let kind = match attempt {
                Attempt::Token(_) => "with a token",
                Attempt::Current { .. } => "by its ID",
            };
            let (sent, by) = (request("late", self.now()), || Some(worker()));
            let (its, of, late, who) = (fast.clone(), attempt.clone(), sent.clone(), by());
            let completed = async move {
                let result = payloads("result");
                its.complete_activity(of, result, who, late).await
            };
            all.push(question(format!("a completed activity {kind}"), completed));
            let (its, of, late, who) = (fast.clone(), attempt.clone(), sent.clone(), by());
            let cancelled = async move { its.cancel_activity(of, None, who, late).await };
            all.push(question(format!("a cancelled activity {kind}"), cancelled));
            let (its, of, late, who) = (fast.clone(), attempt.clone(), sent, by());
            let failed = async move {
                let failure = ActivityFailure::Other;
                its.fail_activity(of, boom(), failure, None, who, late)
                    .await
            };
            all.push(question(format!("a failed activity {kind}"), failed));
            let (its, of, who) = (fast.clone(), attempt, by());
            let reported = async move { its.record_heartbeat(of, None, who).await };
            all.push(question(format!("a heartbeat {kind}"), reported));
        }

        let its = fast.clone();
        let resolved = async move {
            let (result, links) = (payloads("result"), Vec::new());
            let resolution = NexusResolution::Completed { result, links };
            its.resolve_nexus_operation(run, "o1".into(), 5, None, resolution)
                .await
        };
        all.push(question("the end of a Nexus operation", resolved));
        let its = fast.clone();
        let cancelled = async move {
            let outcome = NexusCancellationAttemptOutcome::Succeeded;
            its.record_nexus_cancellation_attempt(run, "o1".into(), 5, 6, 1, outcome)
                .await
        };
        all.push(question("the cancellation of a Nexus operation", cancelled));
        all
    }

    /// Ask the server at hand everything about `run`, one thing after the other.
    async fn asks_one_by_one(&self, run: RunKey) -> Answers {
        let mut answers = Answers::new();
        for (what, answer) in self.questions(&self.server().fast, run) {
            answers.insert(what, answer.await);
        }
        answers
    }

    /// Ask the server at hand everything about `run`, all at once.
    async fn asks_at_once(&self, run: RunKey) -> Answers {
        let mut asked = JoinSet::new();
        for (what, answer) in self.questions(&self.server().fast, run) {
            asked.spawn(async move { (what, answer.await) });
        }
        asked.join_all().await.into_iter().collect()
    }

    /// Bring `run` into memory, together with what memory knows of its workflow ID if it is the
    /// last one, and keep it there.
    async fn keeps(&self, run: RunKey) -> Vec<Pinned> {
        let state = self.truth().workflow(run).unwrap().state().clone();
        let namespace = state.namespace_id.0.to_string();
        let id = id_hash(&namespace, workflow_archetype(), &state.workflow_id.0);
        let log = log_for(&namespace, &state.workflow_id.0);
        let server = self.server();
        let logs = server.fast.logs();
        let guard = logs.lock(log, &[id]).await.unwrap();
        let (_, last) = logs.last_run(log, id, Some(&guard)).await.unwrap().unwrap();
        let (_, this) = logs.find(Some(log), run).await.unwrap().unwrap();
        // Its callbacks belong to it.
        server.fast.load_run(run).await.unwrap().unwrap();
        vec![last, this]
    }

    fn has_in_memory(&self, run: RunKey) -> bool {
        let server = self.server();
        let tables = server.fast.logs().residents();
        (0..LOGS).any(|log| tables.table(log).get(run).is_some())
    }

    /// Let `run`, which has ended, leave memory, so that only the store has it.
    async fn forgets(&self, run: RunKey) {
        let server = self.server();
        for _ in 0..ENOUGH {
            visibility_is_written(server.fast.logs()).await;
            if !self.has_in_memory(run) {
                return;
            }
            // A row gets among those of the finished runs only together with a change.
            for log in 0..LOGS {
                self.has_another(&server.fast, log).await;
            }
        }
        panic!("{run:?} never leaves");
    }

    /// Another workflow begins and ends in `log`.
    async fn has_another(&self, fast: &Arc<FastPath>, log: u8) {
        let namespace_id = namespace_id(0);
        let namespace = namespace_id.0.to_string();
        let mut ids = std::iter::repeat_with(|| format!("another-{}", self.makes()));
        let id = ids.find(|id| log_for(&namespace, id) == log);
        let mut start = start_request(&id.expect("they never end"), 1, self.now());
        start.namespace_id = namespace_id;
        fast.start(start.clone(), None, None).await.unwrap();
        let run = fast.resolve(namespace_id, &start.workflow_id, None);
        let run = run.await.unwrap().expect("it has just begun");
        let terminate = self.terminate_of("another");
        fast.terminate(run, terminate).await.unwrap();
    }

    /// Everything has ended, and memory has had all of it until now. Ask all of it about each run,
    /// first there, and then wherever the next servers can find the run: in memory, in the store
    /// alone, and there after another start.
    pub(crate) async fn asks_everything(self: &Arc<Self>) {
        let runs: Vec<_> = self.truth().workflows().map(|(run, _)| run).collect();
        assert!(runs.iter().all(|run| self.has_in_memory(*run)));
        let mut expected = BTreeMap::new();
        for run in &runs {
            expected.insert(*run, self.asks_one_by_one(*run).await);
        }
        self.next_servers_have(SHORT);
        self.rests().await;
        for run in &runs {
            let _in_memory = self.keeps(*run).await;
            let calls = self.calls();
            let answers = self.asks_at_once(*run).await;
            assert_eq!(self.calls(), calls, "the store is asked for what is there");
            is_same(*run, "in memory", &answers, &expected[run]);
        }
        for run in runs.iter().copied() {
            self.forgets(run).await;
            self.takes_reads();
            // Somebody else keeps it until all have their answers. So nobody comes too late for the
            // one read, although memory has no room for a run that nobody uses.
            let fast = self.server().fast.clone();
            let keeps = tokio::spawn(async move { fast.logs().find(None, run).await });
            let answers = self.asks_at_once(run).await;
            is_same(run, "in the store", &answers, &expected[&run]);
            drop(keeps.await);
            let reads = self.takes_reads();
            assert_eq!(reads.get(&run), Some(&1), "it is read once for all");
            let callbacks = delivery_key(self.truth().workflow(run).unwrap().state());
            let (_, callbacks) = place(&callbacks).unwrap();
            let reads = reads.get(&callbacks);
            assert!(
                reads <= Some(&1),
                "so are its callbacks, not {reads:?} times"
            );
        }
        self.has_another_server().await;
        for run in &runs {
            let answers = self.asks_one_by_one(*run).await;
            is_same(*run, "after a start", &answers, &expected[run]);
        }
    }
}

/// `run` answers as `expected` while it is where `place` says.
fn is_same(run: RunKey, place: &str, answers: &Answers, expected: &Answers) {
    for (what, expected) in expected {
        let answer = &answers[what];
        assert_eq!(answer, expected, "{what} of {run:?}, {place}");
    }
}
