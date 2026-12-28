//! How long a call waits for an activity's outcome or its next state, and what it
//! answers when there is none.

use super::*;
use std::{sync::Mutex, time::Duration};
use tokeira_storage::test_hooks::{
    StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
    repository::HookedRepository,
};
use tokio::time::{Instant, sleep, timeout};
use workflowservice::{
    DescribeActivityExecutionRequest, DescribeActivityExecutionResponse,
    PollActivityExecutionRequest, PollActivityExecutionResponse,
};

const ID: &str = "awaited";
const RUN: &str = "00000000-0000-4000-8000-000000000076";

fn key(h: &Harness) -> ExecutionKey {
    ExecutionKey::new(&h.namespace, ID, RUN)
}

/// A request whose caller gives up after `patience`, if it ever does.
fn asked<T>(message: T, patience: Option<&str>) -> Request<T> {
    match patience {
        Some(patience) => with_grpc_timeout(message, patience),
        None => Request::new(message),
    }
}

async fn poll(
    h: &Harness,
    patience: Option<&str>,
) -> Result<PollActivityExecutionResponse, Status> {
    let request = PollActivityExecutionRequest {
        namespace: "default".into(),
        activity_id: ID.into(),
        run_id: RUN.into(),
    };
    let answer = h
        .grpc
        .poll_activity_execution(asked(request, patience))
        .await;
    answer.map(Response::into_inner)
}

async fn outcome(h: &Harness, patience: Option<&str>) -> PollActivityExecutionResponse {
    poll(h, patience).await.unwrap()
}

async fn describe(
    h: &Harness,
    token: &[u8],
    patience: Option<&str>,
) -> Result<DescribeActivityExecutionResponse, Status> {
    let request = DescribeActivityExecutionRequest {
        namespace: "default".into(),
        activity_id: ID.into(),
        run_id: RUN.into(),
        long_poll_token: token.to_vec(),
        ..Default::default()
    };
    let answer = h
        .grpc
        .describe_activity_execution(asked(request, patience))
        .await;
    answer.map(Response::into_inner)
}

/// The next state after the one of `token`, or the present one without a token.
async fn state(
    h: &Harness,
    token: &[u8],
    patience: Option<&str>,
) -> DescribeActivityExecutionResponse {
    describe(h, token, patience).await.unwrap()
}

async fn started(h: &Harness) -> Vec<u8> {
    h.start(ID, RUN, &mut Trace::default()).await;
    state(h, &[], None).await.long_poll_token
}

async fn terminate(h: &Harness) {
    let terminated = h
        .bridge
        .terminate(key(h), "stop".into(), "stop".into(), "client".into());
    terminated.await.unwrap();
}

// v1.32.0 answers a second before its caller gives up, and after 29 seconds at the
// latest: its frontend passes each call on with a limit of 30. The answer is empty, the
// run ID included. A caller with no more than that second left gets it at once, also if
// the activity has closed or doesn't exist
// (`chasm/lib/activity/handler.go:209-244,267-293`; `client/history/client.go:34`;
// `common/contextutil/deadline.go:32-38 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_wait_ends_a_second_before_the_deadline_and_after_29_at_the_latest() {
    let h = Harness::new();
    assert_eq!(outcome(&h, Some("1S")).await, Default::default());
    let missing = poll(&h, Some("10S")).await.unwrap_err();
    assert_eq!(missing.code(), tonic::Code::NotFound);

    let token = started(&h).await;
    for (patience, waits) in [
        (None, 29),
        (Some("60S"), 29),
        (Some("30S"), 29),
        (Some("10S"), 9),
        (Some("1S"), 0),
        (Some("500m"), 0),
    ] {
        let waits = Duration::from_secs(waits);
        let began = Instant::now();
        assert_eq!(outcome(&h, patience).await, Default::default());
        assert_eq!(began.elapsed(), waits, "the outcome, {patience:?}");
        let began = Instant::now();
        assert_eq!(state(&h, &token, patience).await, Default::default());
        assert_eq!(began.elapsed(), waits, "the next state, {patience:?}");
    }

    terminate(&h).await;
    let began = Instant::now();
    assert_eq!(outcome(&h, Some("1S")).await, Default::default());
    assert_eq!(state(&h, &token, Some("1S")).await, Default::default());
    let closed = outcome(&h, Some("10S")).await;
    assert_eq!(closed.run_id, RUN);
    assert!(closed.outcome.is_some());
    assert!(state(&h, &token, Some("10S")).await.info.is_some());
    assert_eq!(began.elapsed(), Duration::ZERO);
}

// `chasm/lib/activity/frontend.go:126-128,155-157 @ v1.32.0`, before any deadline counts.
#[tokio::test(start_paused = true)]
async fn a_caller_in_a_hurry_hears_that_standalone_activities_are_disabled() {
    let h = Harness::with_config(ActivityConfig {
        enable_standalone: false,
        ..Default::default()
    });
    for patience in [None, Some("1S")] {
        for refused in [
            poll(&h, patience).await.map(drop),
            describe(&h, b"token", patience).await.map(drop),
        ] {
            let refused = refused.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Unimplemented);
            assert_eq!(refused.message(), "Standalone activity is disabled");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_change_that_is_no_outcome_leaves_the_rest_of_the_wait() {
    let h = Harness::new();
    started(&h).await;
    let began = Instant::now();
    let changes = async {
        sleep(Duration::from_secs(10)).await;
        let task_token = h.poll(&mut Trace::default(), "picked up").await;
        sleep(Duration::from_secs(10)).await;
        let heartbeat = workflowservice::RecordActivityTaskHeartbeatRequest {
            namespace: "default".into(),
            task_token,
            ..Default::default()
        };
        let recorded = h
            .grpc
            .record_activity_task_heartbeat(Request::new(heartbeat));
        recorded.await.unwrap();
    };
    let (answer, ()) = tokio::join!(outcome(&h, None), changes);
    assert_eq!(answer, Default::default());
    assert_eq!(began.elapsed(), Duration::from_secs(29));
}

/// Any node can close an activity, and only the polls of that node are woken.
#[tokio::test(start_paused = true)]
async fn a_wait_finds_what_another_node_wrote_within_ten_seconds() {
    let store = Arc::new(InMemoryChasmNodeStore::new());
    let node = || {
        Harness::with_runtime_store(
            ActivityConfig::default(),
            Arc::new(EmptyVisibilityApi),
            Arc::new(PollNoneRuntime),
            store.clone(),
        )
    };
    let (h, other) = (node(), node());
    let token = started(&h).await;
    let began = Instant::now();
    let close = async {
        sleep(Duration::from_secs(1)).await;
        terminate(&other).await;
    };
    let waits = async { tokio::join!(outcome(&h, None), state(&h, &token, None)) };
    let ((closed, changed), ()) = tokio::join!(waits, close);
    assert!(closed.outcome.is_some());
    assert!(changed.info.is_some());
    assert!(began.elapsed() <= Duration::from_secs(10));
}

/// What the store does with a read of an activity.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum Reads {
    #[default]
    Answered,
    Refused,
    Unanswered,
}

#[derive(Debug, Default)]
struct Trouble(Mutex<Reads>);

impl Trouble {
    fn begin(&self, reads: Reads) {
        *self.0.lock().unwrap() = reads;
    }
}

#[async_trait]
impl StoreHook for Trouble {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        let reads = *self.0.lock().unwrap();
        if call.method != "load_execution" {
            return StoreDecision::Apply;
        }
        match reads {
            Reads::Answered => StoreDecision::Apply,
            Reads::Refused => StoreDecision::Fault(StoreFault::TimeoutBeforeApply),
            Reads::Unanswered => std::future::pending().await,
        }
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

fn troubled() -> (Harness, Arc<Trouble>) {
    let trouble = Arc::new(Trouble::default());
    let store = HookedRepository::new(Arc::new(InMemoryChasmNodeStore::new()), trouble.clone());
    let h = Harness::with_runtime_store(
        ActivityConfig::default(),
        Arc::new(EmptyVisibilityApi),
        Arc::new(PollNoneRuntime),
        Arc::new(store),
    );
    (h, trouble)
}

// `chasm/lib/activity/handler.go:239-244,287-292 @ v1.32.0` answers any error empty
// once the time is up, a read that is still under way included.
#[tokio::test(start_paused = true)]
async fn a_silent_store_holds_no_call_beyond_its_wait() {
    let (h, trouble) = troubled();
    in_task(TaskKey::root("callers"), async {
        let token = started(&h).await;
        trouble.begin(Reads::Unanswered);
        let long = Duration::from_secs(60);
        let began = Instant::now();
        let polled = timeout(long, outcome(&h, Some("10S"))).await;
        assert_eq!(polled, Ok(Default::default()));
        assert_eq!(began.elapsed(), Duration::from_secs(9));
        let began = Instant::now();
        let described = timeout(long, state(&h, &token, Some("10S"))).await;
        assert_eq!(described, Ok(Default::default()));
        assert_eq!(began.elapsed(), Duration::from_secs(9));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_outage_of_the_store_ends_no_wait_that_has_begun() {
    let (h, trouble) = troubled();
    in_task(TaskKey::root("callers"), async {
        let token = started(&h).await;
        let began = Instant::now();
        let outage = async {
            sleep(Duration::from_secs(1)).await;
            trouble.begin(Reads::Refused);
        };
        let waits = async { tokio::join!(outcome(&h, None), state(&h, &token, None)) };
        let (answers, ()) = tokio::join!(waits, outage);
        assert_eq!(answers, Default::default());
        assert_eq!(began.elapsed(), Duration::from_secs(29));

        // A call that arrives during the outage hears of it.
        let refused = poll(&h, None).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused:?}");
    })
    .await;
}
