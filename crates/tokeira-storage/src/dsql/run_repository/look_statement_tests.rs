//! What a background look asks the store, and what it may miss.
//!
//! The loops look at their rows many times a minute, and most looks find nothing, so
//! such a look is one statement. A look at a stream of outgoing work begins with the
//! stream's last row, which it reads before the transaction of its page. Rows can come
//! and go in between, and no row may be lost to the scan by that.

use std::{fmt::Debug, num::NonZeroU32, sync::Mutex};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use tokeira_kernel::OperationKey;
use tokeira_observability::{DSQL_OPERATION_ROUND_TRIPS, statement_accounting_layer};
use tokeira_types::{NamespaceId, ShardId, TaskQueueName};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt},
};
use uuid::Uuid;

use super::{
    DsqlRunRepository,
    control_permit_tests::{Answer, Fault, StoredRow, scripted_store},
    damaged_run_tests::{
        HOME, SIGNAL, Scanned, read_intents, read_operations, scan, stored_intents,
        stored_operations, stored_publications,
    },
};
use crate::{
    IntentDescriptor, IntentKey, OUTBOUND_PAGE_LIMIT, OperationRow, OutboundPage, PreparationToken,
    RunRepository, ScanBound, WorkflowDiscoveryRange, WorkflowDispatchRouting,
};

/// The keys of what the three streams of outgoing work return.
const OPERATION_KEY: fn(&OperationRow) -> OperationKey = |row| row.incarnation.key;
const INTENT_KEY: fn(&IntentDescriptor) -> IntentKey = |row| row.key;
const PUBLISHED_KEY: fn(&PreparationToken) -> Uuid = |token| token.id;

async fn read_published(
    repo: &DsqlRunRepository,
    bound: ScanBound<Uuid>,
    after: Option<Uuid>,
    limit: usize,
) -> anyhow::Result<OutboundPage<Uuid, PreparationToken>> {
    repo.read_published_preparations(HOME, bound, after, limit)
        .await
}

/// How a look's statements ended, and how many round trips they were. An entry of a
/// transaction also counts the statements before it, since the last one or the start, and
/// doesn't say which of them it held. Statements after the last transaction have an entry
/// of their own.
pub(super) type RoundTrips = Vec<(String, f64)>;

/// One statement outside a transaction.
pub(super) fn one_statement() -> RoundTrips {
    vec![("none".to_owned(), 1.0)]
}

/// The round trips of `look`, as the operator's metric counts them. It adds the `BEGIN`
/// that SQLx doesn't report.
async fn round_trips<T>(look: impl Future<Output = anyhow::Result<T>>) -> (T, RoundTrips) {
    let recorder = DebuggingRecorder::new();
    let answer = {
        let _recorder = ::metrics::set_default_local_recorder(&recorder);
        let subscriber = tracing_subscriber::registry().with(statement_accounting_layer());
        let _subscriber = tracing::subscriber::set_default(subscriber);
        look.await.unwrap()
    };
    let mut counted = Vec::new();
    for (key, _, _, value) in recorder.snapshotter().snapshot().into_vec() {
        let DebugValue::Histogram(values) = value else {
            continue;
        };
        if key.key().name() != DSQL_OPERATION_ROUND_TRIPS {
            continue;
        }
        let mut labels = key.key().labels();
        let ending = labels.find(|label| label.key() == "transaction").unwrap();
        counted.extend(
            values
                .iter()
                .map(|value| (ending.value().to_owned(), **value)),
        );
    }
    (answer, counted)
}

/// The round trips of each look at a home and a queue that have no rows.
pub(super) async fn empty_looks(
    repo: &DsqlRunRepository,
    home: ShardId,
) -> Vec<(&'static str, RoundTrips)> {
    const LIMIT: usize = OUTBOUND_PAGE_LIMIT;
    let (operations, asked_for_operations) =
        round_trips(repo.read_operation_page(home, SIGNAL, ScanBound::Capture, None, LIMIT)).await;
    assert!(operations.through.is_none() && operations.rows.is_empty());
    let (intents, asked_for_intents) =
        round_trips(repo.read_intent_page(home, ScanBound::Capture, None, LIMIT)).await;
    assert!(intents.through.is_none() && intents.rows.is_empty());
    let (published, asked_for_published) =
        round_trips(repo.read_published_preparations(home, ScanBound::Capture, None, LIMIT)).await;
    assert!(published.through.is_none() && published.rows.is_empty());
    let queue = WorkflowDiscoveryRange {
        namespace_id: NamespaceId(Uuid::new_v4()),
        queue_name: TaskQueueName("queue".to_owned()),
        routing: WorkflowDispatchRouting::Live,
    };
    let (tasks, asked_for_tasks) =
        round_trips(repo.list_workflow_dispatch_page(&queue, None, NonZeroU32::MIN)).await;
    assert!(tasks.exhausted && tasks.candidates.is_empty());
    vec![
        ("operations", asked_for_operations),
        ("close intents", asked_for_intents),
        ("published runs", asked_for_published),
        ("workflow tasks", asked_for_tasks),
    ]
}

#[tokio::test]
async fn a_look_that_finds_nothing_is_one_statement() {
    let (store, script) = scripted_store(Fault::Answers(Vec::new())).await;
    let looks = empty_looks(store.run_repository(), HOME).await;
    assert_eq!(script.count("BEGIN"), 0, "{looks:?}");
    for (look, round_trips) in looks {
        assert_eq!(round_trips, one_statement(), "{look}");
    }
}

/// The page is a transaction of its own, because it can take more than one statement. The
/// stream's last row is read before it.
#[tokio::test]
async fn a_look_that_finds_rows_reads_them_in_a_transaction() {
    async fn asks<K: Copy + Debug + Ord, V>(
        (answers, keys): Scanned<K>,
        read: impl AsyncFn(
            &DsqlRunRepository,
            ScanBound<K>,
            Option<K>,
            usize,
        ) -> anyhow::Result<OutboundPage<K, V>>,
        key: fn(&V) -> K,
    ) {
        let [last, page] = [&answers[0], &answers[1]].map(|answer| answer.statement);
        let (store, script) = scripted_store(Fault::Answers(answers)).await;
        let read = async |bound, after| {
            let page = round_trips(read(store.run_repository(), bound, after, 2));
            let (page, asked) = page.await;
            assert_eq!(page.through, Some(keys[2]));
            (page.rows.iter().map(key).collect::<Vec<_>>(), asked)
        };
        let (found, asked) = read(ScanBound::Capture, None).await;
        assert_eq!(found, keys[..2]);
        assert_eq!(asked, [("committed".to_owned(), 4.0)]);
        script.check(&[last, "BEGIN", page, "COMMIT"]);

        let (found, asked) = read(ScanBound::Through(keys[2]), Some(keys[1])).await;
        assert_eq!(found, keys[2..]);
        assert_eq!(asked, [("committed".to_owned(), 3.0)]);
        script.check(&[last, "BEGIN", page, "COMMIT", "BEGIN", page, "COMMIT"]);
    }
    let rows = [false; 3];
    asks(stored_operations(&rows), read_operations, OPERATION_KEY).await;
    asks(stored_intents(&rows), read_intents, INTENT_KEY).await;
    asks(stored_publications(&rows), read_published, PUBLISHED_KEY).await;
}

/// Runs a function when SQLx reports the first statement of a look. The look has that
/// statement's answer then, and hasn't asked anything else.
struct AfterFirstStatement(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl<S: tracing::Subscriber> Layer<S> for AfterFirstStatement {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if event.metadata().target() == "sqlx::query" {
            let change = self.0.lock().unwrap().take();
            if let Some(change) = change {
                change();
            }
        }
    }
}

/// The result of `look`, which is held after its first statement until `change` returns.
async fn held_after_its_first_statement<T>(
    look: impl Future<Output = T>,
    change: impl FnOnce() + Send + 'static,
) -> T {
    let hold = AfterFirstStatement(Mutex::new(Some(Box::new(change))));
    look.with_subscriber(tracing_subscriber::registry().with(hold))
        .await
}

/// Look at a home's close intents while they change. They are the first and the third of
/// `keys`, and `change` writes the other two and removes the third.
pub(super) async fn a_held_look_reads_what_is_there_by_its_page(
    repo: &DsqlRunRepository,
    home: ShardId,
    keys: [IntentKey; 4],
    change: impl FnOnce() + Send + 'static,
) {
    let look = async || {
        let look = repo.read_intent_page(home, ScanBound::Capture, None, OUTBOUND_PAGE_LIMIT);
        let page = look.await.unwrap();
        let found: Vec<_> = page.rows.iter().map(INTENT_KEY).collect();
        (page.through, found)
    };
    // The fourth is behind the end that the look had read, and the next look finds it.
    let held = held_after_its_first_statement(look(), change).await;
    assert_eq!(held, (Some(keys[2]), vec![keys[0], keys[1]]));
    assert_eq!(
        look().await,
        (Some(keys[3]), vec![keys[0], keys[1], keys[3]])
    );
}

#[tokio::test]
async fn a_look_reads_what_is_written_before_its_page() {
    let there = |at: &[usize]| only(stored_intents(&[false; 4]), |row| at.contains(&row));
    let (_, keys) = stored_intents(&[false; 4]);
    let (store, script) = scripted_store(Fault::Answers(there(&[0, 2]))).await;
    let after = there(&[0, 1, 3]);
    let change = move || script.commit_elsewhere(after);
    let keys = keys.try_into().unwrap();
    a_held_look_reads_what_is_there_by_its_page(store.run_repository(), HOME, keys, change).await;
}

/// The answers to a scan of those rows whose place `there` accepts.
fn only<K>((mut answers, _): Scanned<K>, there: impl Fn(usize) -> bool) -> Vec<Answer> {
    let [last, page] = answers.as_mut_slice() else {
        panic!("a scan has two statements");
    };
    let mut places = 0..;
    let rows = page.rows.as_mut().unwrap();
    rows.retain(|_| there(places.next().unwrap()));
    let column = |name| page.columns.iter().position(|column| column.0 == name);
    let last_of = |row: &StoredRow| {
        let columns = last.columns.iter();
        columns
            .map(|(name, _)| row[column(*name).unwrap()].clone())
            .collect()
    };
    last.rows = Some(rows.last().map(last_of).into_iter().collect());
    answers
}

/// When a row of a stream is there, as the scan's first look meets it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum There {
    Always,
    /// It is written after the stream's last row was read, and before the page.
    FromThePageOn,
    /// It is retired in the same moment.
    UntilThePage,
}

/// Scan a stream twice while its rows change, and expect the first scan to find what is
/// there from its page on, up to the last row that it knew of, and the next scan to find
/// all that is there.
async fn finds_what_came_after_its_first_statement<K: Copy + Debug + Ord, V>(
    rows: &[There],
    limit: usize,
    stored: fn(&[bool]) -> Scanned<K>,
    read: impl AsyncFn(
        &DsqlRunRepository,
        ScanBound<K>,
        Option<K>,
        usize,
    ) -> anyhow::Result<OutboundPage<K, V>>,
    key: fn(&V) -> K,
) {
    let all = || stored(&vec![false; rows.len()]);
    let known = only(all(), |at| rows[at] != There::FromThePageOn);
    let remaining = only(all(), |at| rows[at] != There::UntilThePage);
    let end = rows.iter().rposition(|row| *row != There::FromThePageOn);

    let (store, script) = scripted_store(Fault::Answers(known)).await;
    let read = async |bound, after, limit| {
        let repo = store.run_repository();
        read(repo, bound, after, limit).await
    };
    let change = move || script.commit_elsewhere(remaining);
    let first = held_after_its_first_statement(scan(limit, &read, key), change).await;
    let next = scan(limit, &read, key).await;

    let keys = all().1;
    let remaining = |end: usize| -> Vec<_> {
        (0..end)
            .filter(|at| rows[*at] != There::UntilThePage)
            .map(|at| keys[at])
            .collect()
    };
    assert_eq!(first.unwrap(), remaining(end.map_or(0, |end| end + 1)));
    assert_eq!(next.unwrap(), remaining(rows.len()));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Every row that is written while a scan begins is found by that scan or by the next.
    #[test]
    fn a_row_written_between_the_statements_of_a_look_is_not_lost(
        rows in prop::collection::vec(
            prop_oneof![
                Just(There::Always),
                Just(There::FromThePageOn),
                Just(There::UntilThePage),
            ],
            0..7,
        ),
        limit in 1_usize..4,
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            finds_what_came_after_its_first_statement(
                &rows,
                limit,
                stored_operations,
                read_operations,
                OPERATION_KEY,
            )
            .await;
            finds_what_came_after_its_first_statement(
                &rows,
                limit,
                stored_intents,
                read_intents,
                INTENT_KEY,
            )
            .await;
            finds_what_came_after_its_first_statement(
                &rows,
                limit,
                stored_publications,
                read_published,
                PUBLISHED_KEY,
            )
            .await;
        });
    }
}
