//! `DynamoDbLedgerStore` over a table whose answers are written here, as
//! DynamoDB gives them when it cancels a transaction or an update meets one.
//! Most of them come only from a race between nodes, which the contract suite
//! in `store_tests` can't provoke.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use aws_sdk_dynamodb::{
    Client,
    config::{BehaviorVersion, Credentials, Region},
};
use aws_smithy_runtime_api::client::{
    http::{HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn},
    orchestrator::{HttpRequest, HttpResponse},
};
use tokio::time::Instant;

use super::{
    item::{Effect, Update},
    policy::{
        count::{EntryUpdate, NodeEntry, NodeUse, Sweep, plan_allocate, plan_release, shard_of},
        rate::{NodeId, RateField},
    },
    store::{
        CALL_LIMIT, CONFLICT_ATTEMPTS, DynamoDbLedgerStore, LedgerStore, LedgerStoreError, Swept,
    },
};

const NODE: i64 = 7;
const EXPIRES: i64 = 1_800_000_000_000_000;

/// Gives its answers in turn, the last one again and again, and keeps the
/// bodies of the requests. Without any, it takes requests and never answers.
#[derive(Clone, Debug)]
struct Table {
    answers: Arc<Mutex<VecDeque<(u16, String)>>>,
    requests: Arc<Mutex<Vec<String>>>,
}

impl HttpConnector for Table {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let body = request.body().bytes().unwrap().to_vec();
        self.requests
            .lock()
            .unwrap()
            .push(String::from_utf8(body).unwrap());
        let mut answers = self.answers.lock().unwrap();
        let Some((status, body)) = answers.front().cloned() else {
            return HttpConnectorFuture::new(std::future::pending());
        };
        if answers.len() > 1 {
            answers.pop_front();
        }
        HttpConnectorFuture::ready(Ok(HttpResponse::new(
            status.try_into().unwrap(),
            body.into(),
        )))
    }
}

impl Table {
    fn answering(answers: impl IntoIterator<Item = (u16, String)>) -> Self {
        Self {
            answers: Arc::new(Mutex::new(answers.into_iter().collect())),
            requests: Arc::default(),
        }
    }

    fn store(&self) -> DynamoDbLedgerStore {
        let table = self.clone();
        let config = aws_sdk_dynamodb::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .http_client(http_client_fn(move |_, _| {
                SharedHttpConnector::new(table.clone())
            }))
            .build();
        DynamoDbLedgerStore::new(Client::from_conf(config), "table", "cluster.dsql.test")
    }

    fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }
}

fn applied() -> (u16, String) {
    (200, "{}".to_owned())
}

fn failure(error: &str, more: &str) -> (u16, String) {
    let name = format!("com.amazonaws.dynamodb.v20120810#{error}");
    (
        400,
        format!(r#"{{"__type":"{name}","Message":"refused"{more}}}"#),
    )
}

fn conflict() -> (u16, String) {
    failure("TransactionConflictException", "")
}

/// The reason of a failed condition on a shard item that holds one entry, of
/// the node `raw`.
fn failed_with_entry(raw: i64) -> String {
    let field = |name: &str, value: i64| format!(r#""{name}":{{"N":"{value}"}}"#);
    let entry = [
        field("a", 4),
        field("h", 4),
        field("u", 1),
        field("w", 0),
        field("p", 4),
        field("m", 100),
        field("x", EXPIRES),
    ]
    .join(",");
    format!(
        r#"{{"Code":"ConditionalCheckFailed","Item":{{"pk":{{"S":"shard"}},"n_{raw}":{{"M":{{{entry}}}}}}}}}"#
    )
}

fn a_sweep() -> Sweep {
    let node = NodeId::from_raw(NODE).unwrap();
    Sweep {
        shard: shard_of(node),
        remove: EntryUpdate::Remove {
            node,
            expires_us: EXPIRES - 1,
        },
        release: 4,
    }
}

#[tokio::test]
async fn a_cancelled_sweep_says_whether_it_can_still_apply() {
    let sweep = a_sweep();
    let none = r#"{"Code":"None"}"#;
    let raced = r#"{"Code":"TransactionConflict"}"#;
    let failed = r#"{"Code":"ConditionalCheckFailed"}"#;
    let (own, other) = (failed_with_entry(NODE), failed_with_entry(NODE + 1));
    for (entry, count, expected) in [
        (raced, none, Swept::Refused),
        (none, raced, Swept::Refused),
        // There is no count item.
        (none, failed, Swept::Refused),
        // There is no shard item, or it holds only another node's entry.
        (failed, none, Swept::Changed(None)),
        (other.as_str(), none, Swept::Changed(None)),
        (own.as_str(), none, Swept::Changed(Some(EXPIRES))),
        (own.as_str(), failed, Swept::Changed(Some(EXPIRES))),
    ] {
        let reasons = format!(r#","CancellationReasons":[{entry},{count}]"#);
        let table = Table::answering([failure("TransactionCanceledException", &reasons)]);
        let swept = table.store().sweep(&sweep).await.unwrap();
        assert_eq!(swept, expected, "{reasons}");

        // DynamoDB gives the stored item only to a request that asks for it.
        let requests = table.requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        let asks = r#""ReturnValuesOnConditionCheckFailure":"ALL_OLD""#;
        assert!(requests[0].contains(asks), "{requests:?}");
    }
}

fn renewal() -> EntryUpdate {
    EntryUpdate::Renew(NodeEntry {
        node: NodeId::from_raw(NODE).unwrap(),
        allocation: 4,
        usage: NodeUse::default(),
        expires_us: EXPIRES,
    })
}

#[tokio::test(start_paused = true)]
async fn an_update_that_meets_a_transaction_is_sent_again() {
    let table = Table::answering([
        conflict(),
        conflict(),
        applied(),
        conflict(),
        applied(),
        conflict(),
        applied(),
        conflict(),
        failure("ConditionalCheckFailedException", ""),
    ]);
    let store = table.store();
    let level = Update::new().effect(Effect::Set(RateField::Level, 1));
    assert!(store.update_rate(&level).await.unwrap().applied);
    assert!(store.update_count(&plan_release(4)).await.unwrap().applied);
    assert!(store.update_entry(renewal()).await.unwrap());
    assert!(!store.update_entry(renewal()).await.unwrap());
    assert_eq!(table.requests().len(), 9);
}

/// The client sends an update again when its answer is lost. If the first had
/// applied, the second may fail its condition, and the node hears only that.
#[tokio::test(start_paused = true)]
async fn an_allocation_whose_answer_is_lost_may_come_back_as_refused() {
    let (_, body) = failure("InternalServerError", "");
    let refused = failure("ConditionalCheckFailedException", "");
    let table = Table::answering([(500, body), refused]);
    let written = table.store().update_count(&plan_allocate(4)).await.unwrap();
    assert!(!written.applied);
    let requests = table.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
}

#[tokio::test(start_paused = true)]
async fn an_update_that_transactions_always_refuse_fails_within_a_second() {
    let table = Table::answering([conflict()]);
    let started = Instant::now();
    let refused = table.store().update_entry(renewal()).await.unwrap_err();
    assert!(
        refused.to_string().contains("TransactionConflict"),
        "{refused}"
    );
    assert_eq!(
        table.requests().len(),
        usize::try_from(CONFLICT_ATTEMPTS).unwrap()
    );
    let took = started.elapsed();
    assert!(took > Duration::ZERO, "it never paused");
    assert!(took < Duration::from_secs(1), "{took:?}");
}

async fn fails_at_the_limit<T: std::fmt::Debug>(
    call: impl Future<Output = Result<T, LedgerStoreError>>,
) {
    let started = Instant::now();
    let error = call.await.unwrap_err().to_string();
    assert!(error.contains("no answer within 3s"), "{error}");
    let took = started.elapsed();
    let limit = CALL_LIMIT..CALL_LIMIT + Duration::from_millis(10);
    assert!(limit.contains(&took), "{error}: {took:?}");
}

#[tokio::test(start_paused = true)]
async fn a_call_that_is_never_answered_fails_at_the_limit() {
    let table = Table::answering([]);
    let store = table.store();
    let level = Update::new().effect(Effect::Set(RateField::Level, 1));
    fails_at_the_limit(store.read()).await;
    fails_at_the_limit(store.read_rate()).await;
    fails_at_the_limit(store.update_rate(&level)).await;
    fails_at_the_limit(store.update_count(&plan_release(4))).await;
    fails_at_the_limit(store.update_entry(renewal())).await;
    fails_at_the_limit(store.sweep(&a_sweep())).await;
    assert_eq!(table.requests().len(), 6);
}
