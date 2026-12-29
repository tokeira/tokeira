//! What a background look asks the store, and what it may miss.
//!
//! The loops look at their rows many times a minute, and most looks find nothing, so
//! such a look is one statement. A look at a stream of outgoing work begins with the
//! stream's last row, which it reads before the transaction of its page. Rows can come
//! and go in between, and no row may be lost to the scan by that.

use std::{fmt::Debug, num::NonZeroU32};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use proptest::prelude::*;
use tokeira_observability::{DSQL_OPERATION_ROUND_TRIPS, statement_accounting_layer};
use tokeira_types::{NamespaceId, ShardId, TaskQueueName};
use tracing_subscriber::layer::SubscriberExt;
use uuid::Uuid;

use super::{
    DsqlRunRepository,
    control_permit_tests::{Fault, scripted_store},
    damaged_run_tests::{
        HOME, SIGNAL, Scanned, read_intents, read_operations, scan, stored_intents,
        stored_operations, stored_publications,
    },
};
use crate::{
    IntentDescriptor, OUTBOUND_PAGE_LIMIT, OperationRow, OutboundPage, PreparationToken,
    RunRepository, ScanBound, WorkflowDiscoveryRange, WorkflowDispatchRouting,
};

/// How a look's statements ended, and how many round trips they were: one entry for each
/// transaction, and one for all statements outside of them.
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

/// The page is a transaction of its own, because it can take more than one statement.
#[tokio::test]
async fn a_look_that_finds_rows_reads_them_in_a_transaction() {
    let (answers, keys) = stored_intents(&[false; 3]);
    let (store, _) = scripted_store(Fault::Answers(answers)).await;
    let repo = store.run_repository();
    let (first, asked) =
        round_trips(repo.read_intent_page(HOME, ScanBound::Capture, None, 2)).await;
    let found: Vec<_> = first.rows.iter().map(|row| row.key).collect();
    assert_eq!(
        (found.as_slice(), first.through),
        (&keys[..2], Some(keys[2]))
    );
    // The last row, and then the page between its BEGIN and its COMMIT.
    assert_eq!(asked, [("committed".to_owned(), 4.0)]);
    let through = ScanBound::Through(keys[2]);
    let (rest, asked) = round_trips(repo.read_intent_page(HOME, through, Some(keys[1]), 2)).await;
    assert_eq!(rest.rows.len(), 1);
    assert_eq!(asked, [("committed".to_owned(), 3.0)]);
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

/// Scan a stream twice, and expect the first scan to find what its page can see up to
/// the last row that it knew of, and the next scan to find the rest.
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
    let remains = |at: usize| rows[at] != There::UntilThePage;
    let before = (0..rows.len()).rfind(|at| rows[*at] != There::FromThePageOn);
    let after = (0..rows.len()).rfind(|at| remains(*at));
    for last in [before, after] {
        let known = last.map_or(0, |last| last + 1);
        // The first answer has the last of the known rows, and the page's answer has all
        // that are there by then.
        let (mut answers, _) = stored(&vec![false; known]);
        let (mut page, keys) = stored(&vec![false; rows.len()]);
        let mut page = page.pop().unwrap();
        let all = page.rows.take().unwrap().into_iter().enumerate();
        page.rows = Some(
            all.filter(|(at, _)| remains(*at))
                .map(|(_, row)| row)
                .collect(),
        );
        *answers.last_mut().unwrap() = page;
        let (store, _) = scripted_store(Fault::Answers(answers)).await;
        let read = async |bound, after, limit| {
            let repo = store.run_repository();
            read(repo, bound, after, limit).await
        };
        let expected: Vec<_> = (0..known)
            .filter(|at| remains(*at))
            .map(|at| keys[at])
            .collect();
        assert_eq!(scan(limit, read, key).await.unwrap(), expected);
    }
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
                |row: &OperationRow| row.incarnation.key,
            )
            .await;
            finds_what_came_after_its_first_statement(
                &rows,
                limit,
                stored_intents,
                read_intents,
                |row: &IntentDescriptor| row.key,
            )
            .await;
            finds_what_came_after_its_first_statement(
                &rows,
                limit,
                stored_publications,
                async |repo: &DsqlRunRepository, bound, after, limit| {
                    repo.read_published_preparations(HOME, bound, after, limit)
                        .await
                },
                |token: &PreparationToken| token.id,
            )
            .await;
        });
    }
}
