//! Worker replies over the public wire after the run's home moved: a reply
//! reaches the home's owner from any node, and no node calls a running task
//! gone while the home is between two owners.

use tokeira_proto::{
    common::{Payload as WirePayload, Payloads as WirePayloads, WorkflowExecution},
    failure::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    workflowservice::{
        RecordActivityTaskHeartbeatByIdRequest, RecordActivityTaskHeartbeatRequest,
        RespondActivityTaskCanceledByIdRequest, RespondActivityTaskCanceledRequest,
        RespondActivityTaskCompletedByIdRequest, RespondActivityTaskCompletedRequest,
        RespondActivityTaskFailedByIdRequest, RespondActivityTaskFailedRequest,
        RespondWorkflowTaskCompletedRequest, RespondWorkflowTaskFailedRequest,
    },
};
use tonic::Status;

use super::*;

/// The nodes of every cluster here: `OWNER` holds the run's home at first,
/// `INGRESS` only the activity's queue, and `NEXT` takes the home over.
const OWNER: usize = 0;
const INGRESS: usize = 1;
const NEXT: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Reply {
    Heartbeat,
    Completed,
    Failed,
    Canceled,
}

fn wire_payloads(data: &str) -> Option<WirePayloads> {
    Some(WirePayloads {
        payloads: vec![WirePayload {
            data: data.as_bytes().to_vec(),
            ..Default::default()
        }],
    })
}

/// A worker's request, or the same one as another node passed it on.
fn from_worker<T>(message: T, passed_on: bool) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        "Bearer integration-worker".parse().unwrap(),
    );
    if passed_on {
        request
            .metadata_mut()
            .insert("x-tokeira-workflow-reply-forwarded", "1".parse().unwrap());
    }
    request
}

impl Cluster {
    async fn worker(&self, node: usize) -> WorkflowServiceClient<tonic::transport::Channel> {
        WorkflowServiceClient::connect(format!("http://{}", self.nodes[node].address))
            .await
            .expect("connect a worker")
    }

    /// Send `reply` to `node`, by the task's token or by the activity's ID.
    async fn reply(
        &self,
        node: usize,
        reply: Reply,
        token: Option<&[u8]>,
        passed_on: bool,
    ) -> Result<(), Status> {
        let mut worker = self.worker(node).await;
        let failure = Some(Failure {
            message: "failure".into(),
            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo::default(),
            )),
            ..Default::default()
        });
        macro_rules! send {
            ($by_token:ident, $by_id:ident, $token:ident, $id:ident $(, $name:ident: $value:expr)*) => {
                match token {
                    Some(token) => worker
                        .$by_token(from_worker($token {
                            namespace: "default".into(),
                            task_token: token.to_vec(),
                            $($name: $value,)*
                            ..Default::default()
                        }, passed_on))
                        .await
                        .map(|_| ()),
                    None => worker
                        .$by_id(from_worker($id {
                            namespace: "default".into(),
                            workflow_id: self.request.workflow_id.0.clone(),
                            run_id: self.request.run_id.0.to_string(),
                            activity_id: "activity".into(),
                            $($name: $value,)*
                            ..Default::default()
                        }, passed_on))
                        .await
                        .map(|_| ()),
                }
            };
        }
        match reply {
            Reply::Heartbeat => send!(
                record_activity_task_heartbeat,
                record_activity_task_heartbeat_by_id,
                RecordActivityTaskHeartbeatRequest,
                RecordActivityTaskHeartbeatByIdRequest,
                details: wire_payloads("progress")
            ),
            Reply::Completed => send!(
                respond_activity_task_completed,
                respond_activity_task_completed_by_id,
                RespondActivityTaskCompletedRequest,
                RespondActivityTaskCompletedByIdRequest,
                result: wire_payloads("result")
            ),
            Reply::Failed => send!(
                respond_activity_task_failed,
                respond_activity_task_failed_by_id,
                RespondActivityTaskFailedRequest,
                RespondActivityTaskFailedByIdRequest,
                failure: failure
            ),
            Reply::Canceled => send!(
                respond_activity_task_canceled,
                respond_activity_task_canceled_by_id,
                RespondActivityTaskCanceledRequest,
                RespondActivityTaskCanceledByIdRequest,
                details: wire_payloads("canceled")
            ),
        }
    }

    /// Ask for the running activity's cancellation, as its workflow does.
    async fn request_cancel(&self) {
        let owner = &self.nodes[OWNER].runtime;
        let now = self.clock.now();
        owner
            .submit(
                self.request.run_key,
                Command::Signal(SignalRequest {
                    signal_name: "cancel".into(),
                    input: Payloads::default(),
                    header: None,
                    links: Vec::new(),
                    request: fresh_request(now),
                    now,
                }),
            )
            .await
            .expect("signal the workflow");
        let task = owner
            .poll_workflow_task(
                normal_queue(&self.request),
                WorkerIdentity("workflow-worker".into()),
                BOUND,
            )
            .await
            .expect("poll the signaled workflow")
            .expect("the signaled workflow's task");
        let scheduled_event_id = self.state().await.activities["activity"].schedule_event_id;
        owner
            .complete_workflow_task(completion(
                task,
                vec![WorkflowCommand::RequestCancelActivity { scheduled_event_id }],
                now,
            ))
            .await
            .expect("request the cancellation");
    }

    /// Take the home from `OWNER`, which leaves it with no node. The placement
    /// that every node routes by still names `OWNER`.
    async fn release_home(&self) {
        let home = execution(&self.request);
        self.store
            .relinquish_bundle(home, "activity-node-0".into(), self.epochs[0])
            .await
            .expect("release the home's lease");
        self.nodes[OWNER].runtime.relinquish_shard(home).await;
    }

    async fn give_home_to_next(&mut self) {
        self.epochs[0] = self.nodes[NEXT]
            .runtime
            .acquire_shard(execution(&self.request))
            .await
            .expect("acquire the home");
        self.routes(NEXT, INGRESS);
    }
}

fn assert_sent_again(answer: Result<(), Status>, case: &str) {
    let status = answer.expect_err(case);
    assert_eq!(status.code(), Code::Unavailable, "{case}: {status:?}");
}

fn assert_gone(answer: Result<(), Status>, message: Option<&str>, case: &str) {
    let status = answer.expect_err(case);
    assert_eq!(status.code(), Code::NotFound, "{case}: {status:?}");
    if let Some(message) = message {
        assert_eq!(status.message(), message, "{case}");
    }
}

/// An activity reply sent to a node that doesn't own the run reaches the home's
/// new owner, by token and by ID. Until there is an owner, and past one hop, it
/// is one to send again.
#[tokio::test]
async fn an_activity_reply_reaches_the_new_owner_from_any_node() {
    for (index, by_id) in [(1, false), (2, true)] {
        for reply in [
            Reply::Heartbeat,
            Reply::Completed,
            Reply::Failed,
            Reply::Canceled,
        ] {
            let case = format!("{reply:?}, by ID {by_id}");
            let mut c = Cluster::new(index, 3).await;
            for (index, node) in c.nodes.iter().enumerate() {
                node.route_replies(index);
            }
            c.schedule(true).await;
            c.admitted(OWNER).await;
            let task = poll(c.nodes[INGRESS].address, &c.queue).await;
            if reply == Reply::Canceled {
                c.request_cancel().await;
            }
            let token = (!by_id).then_some(task.task_token.as_slice());
            let before = c.state().await;

            c.release_home().await;
            for node in [INGRESS, OWNER] {
                let case = format!("{case}, without an owner, to node {node}");
                assert_sent_again(c.reply(node, reply, token, false).await, &case);
            }
            c.give_home_to_next().await;
            let case_hop = format!("{case}, passed on twice");
            assert_sent_again(c.reply(INGRESS, reply, token, true).await, &case_hop);
            assert_eq!(c.state().await, before, "{case}");

            c.reply(INGRESS, reply, token, false)
                .await
                .unwrap_or_else(|status| panic!("{case}: {status:?}"));
            let state = c.state().await;
            match reply {
                Reply::Heartbeat => {
                    assert_eq!(
                        state.activities["activity"].heartbeat_details,
                        Some(Payloads(vec![Payload::new(b"progress".to_vec())])),
                        "{case}"
                    );
                    c.reply(INGRESS, Reply::Completed, token, false)
                        .await
                        .unwrap_or_else(|status| panic!("{case}: {status:?}"));
                }
                Reply::Failed => assert_eq!(state.activities["activity"].attempt, 2, "{case}"),
                Reply::Completed | Reply::Canceled => {
                    assert!(state.activities.is_empty(), "{case}")
                }
            }
            let after = c.state().await;
            for node in [INGRESS, NEXT] {
                let case = format!("{case}, again to node {node}");
                assert_gone(
                    c.reply(node, reply, token, false).await,
                    token.map(|_| {
                        "invalid activityID or activity already timed out or invoking workflow is completed"
                    }),
                    &case,
                );
            }
            assert_eq!(c.state().await, after, "{case}");
            c.stop().await;
        }
    }
}

/// A workflow-task reply follows its run in the same way.
#[tokio::test]
async fn a_workflow_task_reply_reaches_the_new_owner_from_any_node() {
    for failed in [false, true] {
        let case = format!("failed {failed}");
        let mut c = Cluster::new(3, 3).await;
        for (index, node) in c.nodes.iter().enumerate() {
            node.route_replies(index);
        }
        c.nodes[OWNER]
            .runtime
            .start_workflow(c.request.clone())
            .await
            .expect("start the workflow");
        let task = c.nodes[OWNER].poll(&normal_queue(&c.request), None).await;
        assert_eq!(
            task.workflow_execution,
            Some(WorkflowExecution {
                workflow_id: c.request.workflow_id.0.clone(),
                run_id: c.request.run_id.0.to_string(),
            })
        );
        let send = async |c: &Cluster, node: usize| {
            let mut worker = c.worker(node).await;
            if failed {
                worker
                    .respond_workflow_task_failed(from_worker(
                        RespondWorkflowTaskFailedRequest {
                            namespace: "default".into(),
                            task_token: task.task_token.clone(),
                            ..Default::default()
                        },
                        false,
                    ))
                    .await
                    .map(|_| ())
            } else {
                worker
                    .respond_workflow_task_completed(from_worker(
                        RespondWorkflowTaskCompletedRequest {
                            namespace: "default".into(),
                            task_token: task.task_token.clone(),
                            ..Default::default()
                        },
                        false,
                    ))
                    .await
                    .map(|_| ())
            }
        };
        let before = c.state().await;
        c.release_home().await;
        for node in [INGRESS, OWNER] {
            assert_sent_again(send(&c, node).await, &format!("{case}, to node {node}"));
        }
        c.give_home_to_next().await;
        assert_eq!(c.state().await, before, "{case}");
        send(&c, INGRESS)
            .await
            .unwrap_or_else(|status| panic!("{case}: {status:?}"));
        let after = c.state().await;
        let pending = after.pending_workflow_task.as_ref();
        assert_eq!(
            pending.map(|task| task.attempt),
            failed.then_some(2),
            "{case}"
        );
        for node in [INGRESS, NEXT] {
            assert_gone(
                send(&c, node).await,
                Some("Workflow task not found."),
                &format!("{case}, again to node {node}"),
            );
        }
        assert_eq!(c.state().await, after, "{case}");
        c.stop().await;
    }
}
