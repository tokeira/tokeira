//! A callback that a node of 0.9.1 would alter or refuse for good waits for the upgrade.
//!
//! One node serves every shard but the caller's. The recorder stands for the
//! callback's address, behind which an older node could answer.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::{AtomicBool, Ordering},
    time::Duration as Wait,
};

use tokeira_kernel::{CallbackSpec, CallbackState, CallbackTrigger, CompletionCallback, Link};
use tokeira_storage::InMemoryStore;
use tokeira_types::{Payload, WorkflowId};

use super::{completion_inline_tests::completion, discovery_tests::stop, repair_tests::Repo, *};
use crate::{
    circuit_breaker::Destination,
    nexus::{
        CompletionDeliveryOutcome, NexusCompletion, NexusCompletionClient, NexusCompletionToken,
        SYSTEM_CALLBACK_URL, TEMPORAL_CALLBACK_TOKEN_HEADER,
    },
    test_clock::TestClock,
};

const SHARDS: u32 = 8;
const CALLER: ShardId = ShardId(1);
const PUBLIC_URL: &str = "https://callbacks.example/nexus/callback";

#[derive(Default)]
struct Recorder {
    sent: Mutex<Vec<(String, NexusCompletion)>>,
    arrived: tokio::sync::Notify,
    /// Answer the next completion with an error that says to try again.
    refuses: AtomicBool,
}

#[async_trait::async_trait]
impl NexusCompletionClient for Recorder {
    async fn complete_operation(
        &self,
        _url: &str,
        token: &str,
        _operation_token: &str,
        completion: NexusCompletion,
        _links: &[Link],
    ) -> Result<CompletionDeliveryOutcome> {
        if self.refuses.swap(false, Ordering::SeqCst) {
            return Ok(CompletionDeliveryOutcome::RetryableError {
                detail: "refused".into(),
            });
        }
        self.sent
            .lock()
            .unwrap()
            .push((token.to_owned(), completion));
        self.arrived.notify_one();
        Ok(CompletionDeliveryOutcome::Delivered)
    }
}

/// Knows the one namespace of this cluster. While it fails, it can't say of
/// another one whether that is here too. The delivery itself asks for the
/// handler's namespace, which must not be what stops it.
struct Namespaces {
    ours: NamespaceId,
    fails: AtomicBool,
}

#[async_trait::async_trait]
impl NexusNamespaceResolver for Namespaces {
    async fn name_for_id(&self, namespace: NamespaceId) -> Result<Option<String>> {
        if namespace == self.ours {
            return Ok(Some("ours".to_owned()));
        }
        anyhow::ensure!(!self.fails.load(Ordering::SeqCst), "no answer");
        Ok(None)
    }
}

struct Cluster {
    repo: Arc<Repo>,
    node: TokeiraRuntime<Repo>,
    address: Arc<Recorder>,
    namespaces: Arc<Namespaces>,
}

fn coded() -> Payload {
    Payload {
        data: b"sealed".to_vec(),
        metadata: [("nonce".to_owned(), vec![0xff, 0x00, 0x80])].into(),
        external_payloads: Vec::new(),
    }
}

fn text() -> Payload {
    Payload {
        metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
        ..coded()
    }
}

fn succeeds(result: Payload) -> WorkflowCommand {
    WorkflowCommand::CompleteWorkflow {
        result: Payloads(vec![result]),
    }
}

fn failure(message: &str) -> Payload {
    tokeira_proto::conversions::common::failure_to_payload(&tokeira_proto::failure::Failure {
        message: message.to_owned(),
        ..Default::default()
    })
}

/// It fits into a body in the form of v1.32.0, but not in that of 0.9.1.
fn large_failure() -> Payload {
    failure(&"x".repeat(600_000))
}

fn shards(shards: impl IntoIterator<Item = u32>) -> Option<BTreeSet<ShardId>> {
    Some(shards.into_iter().map(ShardId).collect())
}

/// The first of some names whose home passes.
fn named(prefix: &str, home: impl Fn(&str) -> ShardId, wanted: impl Fn(ShardId) -> bool) -> String {
    (0..)
        .map(|i| format!("{prefix}-{i}"))
        .find(|name| wanted(home(name)))
        .unwrap()
}

impl Cluster {
    async fn new() -> Self {
        let ours = NamespaceId(uuid::Uuid::from_u128(1));
        let repo = Arc::new(Repo::with_inner(InMemoryStore::with_shard_count(SHARDS)));
        let address = Arc::new(Recorder::default());
        let namespaces = Arc::new(Namespaces {
            ours,
            fails: AtomicBool::new(false),
        });
        let node = TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
            ActivityTimeoutScannerConfig::default(),
            NexusTimeoutScannerConfig::default(),
            NexusEndpointRegistry::default(),
            Arc::new(NoopNexusHttpClient),
            NexusCompletionDeps {
                client: address.clone(),
                ..Default::default()
            },
            SHARDS,
            "callback-upgrade-test".into(),
            "127.0.0.1:0".into(),
            false,
            Some(namespaces.clone()),
            Arc::new(TestClock::new()),
        );
        {
            let mut owner = node.shard_owner.write().unwrap();
            for shard in (0..SHARDS).map(ShardId).filter(|shard| *shard != CALLER) {
                owner.record_acquired(shard, ShardEpoch::ZERO);
                owner.mark_active(shard);
            }
        }
        node.unmoved_shards().set(shards(0..SHARDS));
        Self {
            repo,
            node,
            address,
            namespaces,
        }
    }

    fn home(&self, workflow: &str) -> ShardId {
        execution_home_bundle(
            self.namespaces.ours.0.as_bytes(),
            workflow.as_bytes(),
            SHARDS,
        )
    }

    fn start(&self, prefix: &str) -> StartRequest {
        let namespace = self.namespaces.ours;
        let queue_home = |queue: &str| {
            let partition = tokeira_types::workflow_queue_partition(namespace, queue, SHARDS);
            tokeira_types::bundle_for_partition(partition, SHARDS)
        };
        let mut start = tests::sample_start_request(None, None);
        start.namespace_id = namespace;
        start.workflow_id =
            WorkflowId(named(prefix, |name| self.home(name), |home| home != CALLER));
        start.task_queue = TaskQueueName(named(prefix, queue_home, |home| home != CALLER));
        start.run_key = RunKey::derive(namespace, &start.workflow_id, start.run_id);
        start
    }

    /// The token that this release gives a caller on the shard that this node
    /// doesn't serve.
    fn token(&self) -> NexusCompletionToken {
        let workflow = named("caller", |name| self.home(name), |home| home == CALLER);
        NexusCompletionToken {
            namespace_id: Some(self.namespaces.ours),
            workflow_id: Some(WorkflowId(workflow)),
            originator_run_key: RunKey::new(),
            operation_id: "operation".into(),
            scheduled_event_id: 5,
            request_id: "request".into(),
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
        }
    }

    /// Run a workflow with this callback until `command` closes it.
    async fn close(&self, url: &str, token: &str, command: WorkflowCommand) -> RunKey {
        let mut start = self.start("handler");
        // Workers send the name of the header in lower case.
        let header = TEMPORAL_CALLBACK_TOKEN_HEADER.to_ascii_lowercase();
        start.completion_callbacks.push(CompletionCallback {
            spec: CallbackSpec::Nexus {
                url: url.to_owned(),
                header: BTreeMap::from([(header, token.to_owned())]),
            },
            links: vec![],
            trigger: CallbackTrigger::WorkflowClosed,
            registration_time: None,
            state: CallbackState::Standby,
            attempt: 0,
            last_attempt_failure: None,
            last_attempt_complete_time: None,
            next_attempt_at: None,
        });
        let queue = QueueKey {
            namespace_id: start.namespace_id,
            task_queue: start.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        self.node.start_workflow(start).await.unwrap();
        let task = self
            .node
            .poll_workflow_task(queue, WorkerIdentity("worker".into()), Wait::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        let mut complete = completion(&task, false);
        complete.commands = vec![command];
        self.node
            .complete_workflow_task_with_result(complete)
            .await
            .unwrap();
        task.run_key
    }

    fn waits(&self, run: RunKey) -> bool {
        self.node
            .completion_callback_tracking()
            .waits_for_upgrade(run, 0)
    }

    async fn held(&self, run: RunKey) {
        until(|| self.waits(run)).await;
        assert!(self.address.sent.lock().unwrap().is_empty());
    }

    async fn callback(&self, run: RunKey) -> CompletionCallback {
        let LoadedRun::Existing(state) = self.repo.load_run(run).await.unwrap() else {
            panic!("a closed run")
        };
        state.completion_callbacks[0].clone()
    }

    fn reads(&self) -> [usize; 2] {
        [&self.repo.loads, &self.repo.history_reads].map(|reads| reads.load(Ordering::SeqCst))
    }

    /// The one completion that arrives, also after a further minute.
    async fn arrives(&self, run: RunKey) -> (String, NexusCompletion) {
        tokio::time::timeout(Wait::from_secs(5), self.address.arrived.notified())
            .await
            .expect("the callback goes out by itself");
        passes(60).await;
        assert!(!self.waits(run));
        assert_eq!(self.callback(run).await.state, CallbackState::Succeeded);
        let sent = self.address.sent.lock().unwrap().clone();
        let [sent] = <[_; 1]>::try_from(sent).expect("sent once");
        sent
    }
}

async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

async fn until(mut met: impl FnMut() -> bool) {
    for _ in 0..100 {
        if met() {
            return;
        }
        settle().await;
    }
    panic!("the condition isn't met");
}

/// As many full passes of the scanner, which makes one in each second.
async fn passes(count: usize) {
    for _ in 0..count {
        tokio::time::advance(Wait::from_secs(1)).await;
        settle().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_binary_result_waits_for_the_callers_shard() {
    for url in [SYSTEM_CALLBACK_URL, PUBLIC_URL] {
        let cluster = Cluster::new().await;
        let token = cluster.token().encode().unwrap();
        let run = cluster.close(url, &token, succeeds(coded())).await;
        cluster.held(run).await;

        // Two minutes of waiting read nothing and count as nothing.
        let reads = cluster.reads();
        passes(120).await;
        assert_eq!(cluster.reads(), reads, "{url}");
        cluster.held(run).await;
        let callback = cluster.callback(run).await;
        assert_eq!(callback.state, CallbackState::Scheduled);
        assert_eq!(callback.attempt, 0);
        assert_eq!(callback.last_attempt_failure, None);
        let destination = Destination::callback(cluster.namespaces.ours, url);
        let publisher = &cluster.node.outbound_publisher;
        assert!(!publisher.nexus_broker.breakers.blocked(&destination));

        // The other shards don't matter, and nothing but the set changes.
        cluster.node.unmoved_shards().set(shards([CALLER.0]));
        passes(3).await;
        cluster.held(run).await;
        cluster.node.unmoved_shards().set(shards([0, 2]));
        assert!(!cluster.waits(run));
        let expected = NexusCompletion::Succeeded(Payloads(vec![coded()]));
        assert_eq!(cluster.arrives(run).await, (token, expected), "{url}");
        stop(&cluster.node).await;
    }
}

/// The next owner of the handler's shard finds the callback in the store alone.
#[tokio::test(start_paused = true)]
async fn a_recovered_callback_waits_too() {
    let cluster = Cluster::new().await;
    let token = cluster.token().encode().unwrap();
    let run = cluster
        .close(SYSTEM_CALLBACK_URL, &token, succeeds(coded()))
        .await;
    cluster.held(run).await;

    let LoadedRun::Existing(state) = cluster.repo.load_run(run).await.unwrap() else {
        panic!("a closed run")
    };
    let home = cluster.home(&state.workflow_id.0);
    let attempt =
        crate::outbound::driver::Attempt::capture(&cluster.node.shard_owner, home).unwrap();
    cluster
        .node
        .outbound_publisher
        .track_published_outbound(&state, &attempt);
    assert!(!cluster.waits(run), "a new entry knows of no wait");
    cluster.held(run).await;
    let reads = cluster.reads();
    passes(10).await;
    assert_eq!(cluster.reads(), reads);

    cluster.node.unmoved_shards().set(shards([0]));
    let expected = NexusCompletion::Succeeded(Payloads(vec![coded()]));
    assert_eq!(cluster.arrives(run).await, (token, expected));
    stop(&cluster.node).await;
}

/// Its time to try again passes while it waits, which must not wake the scanner.
#[tokio::test(start_paused = true)]
async fn a_callback_that_failed_before_waits_too() {
    let cluster = Cluster::new().await;
    cluster.node.unmoved_shards().set(None);
    cluster.address.refuses.store(true, Ordering::SeqCst);
    let token = cluster.token().encode().unwrap();
    let run = cluster
        .close(SYSTEM_CALLBACK_URL, &token, succeeds(coded()))
        .await;
    until(|| !cluster.address.refuses.load(Ordering::SeqCst)).await;
    settle().await;
    let failed = cluster.callback(run).await;
    assert_eq!(
        (failed.state, failed.attempt),
        (CallbackState::BackingOff, 1)
    );

    cluster.node.unmoved_shards().set(shards([CALLER.0]));
    passes(5).await;
    cluster.held(run).await;
    let reads = cluster.reads();
    passes(120).await;
    assert_eq!(cluster.reads(), reads);
    assert_eq!(cluster.callback(run).await.attempt, 1);

    cluster.node.unmoved_shards().set(shards([0]));
    let expected = NexusCompletion::Succeeded(Payloads(vec![coded()]));
    assert_eq!(cluster.arrives(run).await, (token, expected));
    stop(&cluster.node).await;
}

/// A token of 0.9.1 doesn't say which workflow called.
#[tokio::test(start_paused = true)]
async fn a_token_of_the_older_release_waits_for_the_end() {
    let cluster = Cluster::new().await;
    let caller = cluster.start("caller");
    let token = NexusCompletionToken {
        namespace_id: None,
        workflow_id: None,
        originator_run_key: caller.run_key,
        ..cluster.token()
    };
    cluster.node.start_workflow(caller).await.unwrap();
    let token = token.encode().unwrap();
    let run = cluster.close(PUBLIC_URL, &token, succeeds(coded())).await;
    cluster.held(run).await;

    cluster.node.unmoved_shards().set(shards([]));
    passes(3).await;
    cluster.held(run).await;
    cluster.node.unmoved_shards().set(None);
    let expected = NexusCompletion::Succeeded(Payloads(vec![coded()]));
    assert_eq!(cluster.arrives(run).await, (token, expected));
    stop(&cluster.node).await;
}

/// What 0.9.1 keeps as it is goes at once, also while no shard has moved.
#[tokio::test(start_paused = true)]
async fn text_a_failure_and_a_cancellation_do_not_wait() {
    let commands = [
        succeeds(text()),
        WorkflowCommand::FailWorkflow { failure: coded() },
        WorkflowCommand::CancelWorkflow {
            details: Some(Payloads(vec![coded()])),
        },
    ];
    for command in commands {
        let cluster = Cluster::new().await;
        let token = cluster.token().encode().unwrap();
        let run = cluster
            .close(SYSTEM_CALLBACK_URL, &token, command.clone())
            .await;
        let (_, sent) = cluster.arrives(run).await;
        match command {
            WorkflowCommand::CompleteWorkflow { result } => {
                assert_eq!(sent, NexusCompletion::Succeeded(result));
            }
            WorkflowCommand::FailWorkflow { .. } => {
                assert!(matches!(sent, NexusCompletion::Failed(_)), "{sent:?}");
            }
            _ => assert!(matches!(sent, NexusCompletion::Canceled(_)), "{sent:?}"),
        }
        stop(&cluster.node).await;
    }
}

/// Behind any address of this cluster an older node may still answer until the upgrade is
/// over, not only until the caller's shard has moved.
#[tokio::test(start_paused = true)]
async fn a_failure_goes_out_for_0_9_1_too_until_the_upgrade_is_over() {
    for url in [SYSTEM_CALLBACK_URL, PUBLIC_URL] {
        for (unmoved, unfinished) in [(shards(0..SHARDS), true), (shards([]), true), (None, false)]
        {
            let cluster = Cluster::new().await;
            cluster.node.unmoved_shards().set(unmoved);
            let token = cluster.token().encode().unwrap();
            let failure = failure("no stock");
            let command = WorkflowCommand::FailWorkflow {
                failure: failure.clone(),
            };
            let run = cluster.close(url, &token, command).await;
            let body =
                crate::completion_failure_body("operation failed", &failure, url, unfinished);
            let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(json.get("failure").is_some(), unfinished);
            let expected = NexusCompletion::Failed(body);
            assert_eq!(cluster.arrives(run).await, (token, expected), "{url}");
            stop(&cluster.node).await;
        }
    }
}

/// Any older node behind the address refuses it for good, so the move of the caller's shard
/// doesn't help.
#[tokio::test(start_paused = true)]
async fn a_failure_that_only_this_release_takes_waits_for_the_end() {
    let details = Payload {
        data: vec![b'x'; 600_000],
        ..text()
    };
    let commands = [
        WorkflowCommand::FailWorkflow {
            failure: large_failure(),
        },
        WorkflowCommand::CancelWorkflow {
            details: Some(Payloads(vec![details])),
        },
    ];
    for url in [SYSTEM_CALLBACK_URL, PUBLIC_URL] {
        for command in commands.clone() {
            let cluster = Cluster::new().await;
            let token = cluster.token().encode().unwrap();
            let run = cluster.close(url, &token, command.clone()).await;
            cluster.held(run).await;
            cluster.node.unmoved_shards().set(shards([]));
            passes(3).await;
            cluster.held(run).await;
            assert_eq!(cluster.callback(run).await.attempt, 0);

            cluster.node.unmoved_shards().set(None);
            let (NexusCompletion::Failed(body) | NexusCompletion::Canceled(body)) =
                cluster.arrives(run).await.1
            else {
                panic!("{command:?} is no success")
            };
            assert!(crate::nexus_http::only_this_release_takes(&body), "{url}");
            stop(&cluster.node).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_foreign_failure_does_not_wait() {
    let cluster = Cluster::new().await;
    let token = NexusCompletionToken {
        namespace_id: Some(NamespaceId(uuid::Uuid::from_u128(2))),
        ..cluster.token()
    };
    let token = token.encode().unwrap();
    let failure = large_failure();
    let command = WorkflowCommand::FailWorkflow {
        failure: failure.clone(),
    };
    let run = cluster.close(PUBLIC_URL, &token, command).await;
    let body = crate::completion_failure_body("operation failed", &failure, PUBLIC_URL, true);
    let expected = NexusCompletion::Failed(body);
    assert_eq!(cluster.arrives(run).await, (token, expected));
    stop(&cluster.node).await;
}

#[tokio::test(start_paused = true)]
async fn a_foreign_callback_does_not_wait() {
    for foreign in ["namespace", "run", "token", "none"] {
        let cluster = Cluster::new().await;
        let token = match foreign {
            "namespace" => NexusCompletionToken {
                namespace_id: Some(NamespaceId(uuid::Uuid::from_u128(2))),
                ..cluster.token()
            }
            .encode()
            .unwrap(),
            // As 0.9.1 of another cluster gives it.
            "run" => NexusCompletionToken {
                namespace_id: None,
                workflow_id: None,
                ..cluster.token()
            }
            .encode()
            .unwrap(),
            "token" => "of another product".to_owned(),
            _ => String::new(),
        };
        let run = cluster.close(PUBLIC_URL, &token, succeeds(coded())).await;
        let expected = NexusCompletion::Succeeded(Payloads(vec![coded()]));
        assert_eq!(cluster.arrives(run).await, (token, expected), "{foreign}");
        stop(&cluster.node).await;
    }
}

#[tokio::test(start_paused = true)]
async fn nothing_waits_once_the_callers_shard_has_moved() {
    for unmoved in [shards([0, 2]), shards([]), None] {
        let cluster = Cluster::new().await;
        cluster.node.unmoved_shards().set(unmoved.clone());
        let token = cluster.token().encode().unwrap();
        let run = cluster
            .close(SYSTEM_CALLBACK_URL, &token, succeeds(coded()))
            .await;
        let expected = NexusCompletion::Succeeded(Payloads(vec![coded()]));
        assert_eq!(cluster.arrives(run).await, (token, expected), "{unmoved:?}");
        stop(&cluster.node).await;
    }
}

/// Sent on a guess, the result could be altered for good.
#[tokio::test(start_paused = true)]
async fn a_callback_is_not_sent_before_it_is_known_whose_it_is() {
    let cluster = Cluster::new().await;
    cluster.namespaces.fails.store(true, Ordering::SeqCst);
    let token = NexusCompletionToken {
        namespace_id: Some(NamespaceId(uuid::Uuid::from_u128(2))),
        ..cluster.token()
    };
    let token = token.encode().unwrap();
    let run = cluster.close(PUBLIC_URL, &token, succeeds(coded())).await;
    passes(5).await;
    assert!(cluster.address.sent.lock().unwrap().is_empty());
    assert_eq!(cluster.callback(run).await.attempt, 0);

    cluster.namespaces.fails.store(false, Ordering::SeqCst);
    let expected = NexusCompletion::Succeeded(Payloads(vec![coded()]));
    assert_eq!(cluster.arrives(run).await, (token, expected));
    stop(&cluster.node).await;
}
