//! The line each operation of a visibility store waits in, and what an apply holds while
//! it waits.
//!
//! An operation's class decides whom it waits behind. So the first tests start every
//! operation of both forms of the store on a node with no connection to give, and look at
//! the line it joined. The others follow the locks of an apply: a connection's server here
//! is the test itself, which answers a statement when the test says so.
//!
//! The tests poll the operations themselves, so an operation moves only when a test lets
//! it.

use std::{
    io::{ErrorKind, Read as _, Write as _},
    net::TcpStream,
    pin::{Pin, pin},
    task::{Context, Waker},
};

use sqlx::{
    Connection as _,
    postgres::{PgConnectOptions, PgSslMode},
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
};

use super::{tests::test_projection_context, *};
use crate::{
    CountActivityExecutionsRequest, CountWorkflowExecutionsRequest, ListActivityExecutionsRequest,
    ListWorkflowExecutionsRequest, VisibilityApi as _, VisibilityQueryService,
};

const CLASSES: [DbClass; 5] = [
    DbClass::Control,
    DbClass::Commit,
    DbClass::Read,
    DbClass::Projection,
    DbClass::Maintenance,
];

/// The custom search attribute that queries, starts and images here name.
const CUSTOMER: &str = "CustomerId";

/// Polls that take an operation as far as it goes by itself.
const POLLS: usize = 50;

/// Polls after which an operation that should have moved never will.
const TOO_MANY_POLLS: usize = 100_000;

type Work<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

fn work<'a, T>(operation: impl Future<Output = T> + Send + 'a) -> Work<'a> {
    Box::pin(async move {
        operation.await;
    })
}

/// Poll `operation` until `done`, or for `polls` polls. Answers whether it was done.
async fn poll_until<T>(
    operation: &mut Pin<&mut (impl Future<Output = T> + ?Sized)>,
    polls: usize,
    mut done: impl FnMut(Option<T>) -> bool,
) -> bool {
    for _ in 0..polls {
        let output = match operation
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            std::task::Poll::Ready(output) => Some(output),
            std::task::Poll::Pending => None,
        };
        let ended = output.is_some();
        if done(output) {
            return true;
        }
        assert!(!ended, "the operation ended early");
        // The sockets' answers arrive while this test yields.
        tokio::task::yield_now().await;
    }
    false
}

/// Take `operation` as far as it goes by itself.
async fn settle<T>(operation: &mut Pin<&mut (impl Future<Output = T> + ?Sized)>) {
    poll_until(operation, POLLS, |_| false).await;
}

/// Every operation that waits for a connection, by its line.
fn lines(director: &DsqlConnectionDirector) -> Vec<(DbClass, usize)> {
    CLASSES
        .into_iter()
        .map(|class| (class, director.waiting_for_tests(class)))
        .filter(|(_, waiting)| *waiting > 0)
        .collect()
}

fn namespace() -> NamespaceId {
    NamespaceId(Uuid::from_u128(1))
}

/// `N` runs whose counters are in one stripe.
fn runs_in_one_stripe<const N: usize>() -> [RunKey; N] {
    std::array::from_fn(|index| RunKey(Uuid::from_u128(ROLLUP_STRIPES * (index as u128 + 1))))
}

fn image(run_key: RunKey) -> ProjectionRecord {
    ProjectionRecord {
        partition_id: 0,
        fanout: 1,
        run_key,
        transition_seq: TransitionSeq(1),
        context: test_projection_context(ExecutionStatus::Running),
    }
}

fn tombstone(run_key: RunKey) -> ProjectionRecord {
    let mut record = image(run_key);
    record.context.lifecycle_state = VisibilityLifecycleState::Deleted;
    record
}

/// A standalone activity's row: not a workflow's archetype.
fn activity_image(run_key: RunKey) -> ProjectionRecord {
    let mut record = image(run_key);
    record.context.archetype_id = ArchetypeId(ArchetypeId::WORKFLOW.0 + 1);
    record
}

fn with_customer(mut record: ProjectionRecord) -> ProjectionRecord {
    record.context.search_attributes.0.insert(
        CUSTOMER.to_owned(),
        SearchAttrValue::Keyword("c-1".to_owned()),
    );
    record
}

/// Everything `store` reads for someone, each up to its first connection.
fn reads(store: &DsqlVisibilityStore) -> Vec<(&'static str, Work<'_>)> {
    let page = || PageBounds {
        limit: 10,
        after: None,
    };
    let namespace_text = namespace().0.to_string();
    let query = Some(format!("{CUSTOMER} = 'c-1'"));
    let service = Arc::new(VisibilityQueryService::new(store.clone()));
    let activities = ArchetypeId(ArchetypeId::WORKFLOW.0 + 1);
    vec![
        (
            "a list's rows",
            work(async move {
                let filter = CompiledFilter::default();
                store
                    .list_executions(namespace(), &filter, SortOrder::Default, &page())
                    .await
            }),
        ),
        (
            "a list of an embedder's components",
            work(async move {
                let filter = CompiledFilter::default();
                store
                    .list_component_executions(namespace(), &filter, SortOrder::Default, &page())
                    .await
            }),
        ),
        (
            "a count",
            work(async move {
                store
                    .count_executions(namespace(), &CompiledFilter::default(), None)
                    .await
            }),
        ),
        (
            "a count by a column",
            work(async move {
                let group = Some(GroupByField::System(SystemField::WorkflowId));
                store
                    .count_executions(namespace(), &CompiledFilter::default(), group)
                    .await
            }),
        ),
        (
            "a count by a custom search attribute",
            work(async move {
                let group = Some(GroupByField::Custom {
                    name: CUSTOMER.to_owned(),
                    attr_id: AttrId(1),
                    attr_type: SearchAttrType::Keyword,
                });
                store
                    .count_executions(namespace(), &CompiledFilter::default(), group)
                    .await
            }),
        ),
        (
            "a count from the counters",
            work(store.count_from_rollup(
                namespace(),
                ArchetypeId::WORKFLOW,
                RollupDimension::ExecutionStatus,
            )),
        ),
        (
            "whether a query may match Text in order",
            work(async move {
                let filter = CompiledFilter {
                    expr: Some(FilterExpr::Compare {
                        field: FieldRef::Custom {
                            name: "Notes".to_owned(),
                            attr_id: AttrId(2),
                            attr_type: SearchAttrType::Text,
                        },
                        op: CompareOp::Eq,
                        value: FilterValue::String("word".to_owned()),
                    }),
                    ..CompiledFilter::default()
                };
                store.count_executions(namespace(), &filter, None).await
            }),
        ),
        (
            "a namespace's registrations",
            work(store.registered_attrs(namespace())),
        ),
        ("a row", work(store.get_row(RunKey(Uuid::from_u128(1))))),
        (
            "the look-up of a query that lists workflows",
            work({
                let (service, namespace, query) =
                    (service.clone(), namespace_text.clone(), query.clone());
                async move {
                    service
                        .list_workflows(ListWorkflowExecutionsRequest {
                            namespace,
                            query,
                            page_size: 10,
                            next_page_token: None,
                        })
                        .await
                }
            }),
        ),
        (
            "the look-up of a query that counts workflows",
            work({
                let (service, namespace, query) =
                    (service.clone(), namespace_text.clone(), query.clone());
                async move {
                    service
                        .count_workflows(CountWorkflowExecutionsRequest { namespace, query })
                        .await
                }
            }),
        ),
        (
            "the look-up of a query that lists activities",
            work({
                let (service, namespace, query) =
                    (service.clone(), namespace_text.clone(), query.clone());
                async move {
                    let request = ListActivityExecutionsRequest {
                        namespace,
                        query,
                        page_size: 10,
                        next_page_token: None,
                    };
                    service.list_activities(activities, request).await
                }
            }),
        ),
        (
            "the look-up of a query that counts activities",
            work({
                let (service, namespace) = (service.clone(), namespace_text);
                async move {
                    let request = CountActivityExecutionsRequest { namespace, query };
                    service.count_activities(activities, request).await
                }
            }),
        ),
        (
            "the look-ups of a start or an upsert",
            work(async move {
                service
                    .search_attribute_types(namespace(), &[CUSTOMER.to_owned()])
                    .await
            }),
        ),
        (
            "the look-ups of an activity's row",
            work(async move {
                let record = with_customer(activity_image(RunKey(Uuid::from_u128(1))));
                store.apply(&record, 0).await
            }),
        ),
        (
            "the look-ups of a run's image",
            work(async move {
                let record = with_customer(image(RunKey(Uuid::from_u128(1))));
                store.apply(&record, 0).await
            }),
        ),
    ]
}

/// Everything `store` writes for someone, each up to its first connection.
fn writes(store: &DsqlVisibilityStore) -> Vec<(&'static str, Work<'_>)> {
    let run_key = RunKey(Uuid::from_u128(1));
    let row = ExecutionRow::from_projection_record(&image(run_key));
    let version = Version::of_row(&row);
    vec![
        (
            "a run's image",
            work(async move { store.apply(&image(run_key), 0).await }),
        ),
        (
            "an activity's row",
            work(async move { store.apply(&activity_image(run_key), 0).await }),
        ),
        (
            "a tombstone from the log",
            work(async move { store.apply(&tombstone(run_key), 0).await }),
        ),
        (
            "a deleted run's tombstone",
            work(async move { store.apply_deletion(&tombstone(run_key)).await }),
        ),
        (
            "a batch of a large image's cells",
            work({
                let row = row.clone();
                async move { store.write_cells(&row, version, &[]).await }
            }),
        ),
        (
            "the flip of a large image",
            work({
                let row = row.clone();
                async move {
                    let attributes = ImageAttributes::default();
                    store
                        .flip(&image(run_key), &row, &[], &attributes, version)
                        .await
                }
            }),
        ),
        (
            "the clean-up after an apply",
            work(store.cleanup_below(namespace(), run_key, version)),
        ),
        (
            "a registration",
            work(store.register_attr(namespace(), CUSTOMER.to_owned(), SearchAttrType::Keyword)),
        ),
        (
            "the removal of a registration",
            work(async move {
                store
                    .unregister_attrs(namespace(), &[CUSTOMER.to_owned()])
                    .await
            }),
        ),
        (
            "a row by itself",
            work(async move { store.upsert_execution(&row).await }),
        ),
        (
            "an attribute's index rows",
            work(async move {
                let value = SearchAttrValue::Keyword("c-1".to_owned());
                store
                    .upsert_search_attr_index(
                        run_key,
                        namespace(),
                        AttrId(1),
                        SearchAttrType::Keyword,
                        &value,
                    )
                    .await
            }),
        ),
        (
            "the removal of an attribute's index rows",
            work(store.remove_search_attr_index(
                run_key,
                namespace(),
                AttrId(1),
                SearchAttrType::Keyword,
            )),
        ),
        (
            "a counter",
            work(async move {
                let delta = RollupDelta {
                    namespace_id: namespace(),
                    archetype_id: ArchetypeId::WORKFLOW,
                    dimension: RollupDimension::TaskQueue,
                    value: "queue".to_owned(),
                    stripe: 0,
                    delta: 1,
                };
                store.accumulate_rollup(&[delta]).await
            }),
        ),
    ]
}

#[tokio::test]
async fn clients_wait_in_the_lines_of_reads_and_commits_and_the_writer_in_the_projections() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let clients = DsqlVisibilityStore::new(Arc::clone(&director));
    let writer = clients.writer();
    let expected = [
        (reads(&clients), DbClass::Read),
        (writes(&clients), DbClass::Commit),
        (reads(&writer), DbClass::Projection),
        (writes(&writer), DbClass::Projection),
    ];
    for (operations, class) in expected {
        for (name, mut operation) in operations {
            assert_eq!(lines(&director), [], "no one waits before {name}");
            settle(&mut operation.as_mut()).await;
            assert_eq!(lines(&director), [(class, 1)], "{name}");
        }
    }
}

/// A transaction that moves a run's counters: a whole apply, or the flip that ends a
/// large image's.
#[derive(Clone, Copy, Debug)]
enum Counting {
    Apply,
    Flip,
}

impl Counting {
    const ALL: [Self; 2] = [Self::Apply, Self::Flip];

    fn start(self, store: &DsqlVisibilityStore, run_key: RunKey) -> Work<'_> {
        let record = image(run_key);
        match self {
            Self::Apply => work(async move { store.apply(&record, 0).await }),
            Self::Flip => work(async move {
                let row = ExecutionRow::from_projection_record(&record);
                let attributes = ImageAttributes::default();
                store
                    .flip(&record, &row, &[], &attributes, Version::of_row(&row))
                    .await
            }),
        }
    }
}

/// The writer's transaction waits for its turn, and holds nothing that a client needs.
#[tokio::test]
async fn a_clients_delete_does_not_wait_out_the_writers_turn_in_its_stripe() {
    for counting in Counting::ALL {
        let director = DsqlConnectionDirector::unconnected_for_tests();
        let clients = DsqlVisibilityStore::new(Arc::clone(&director));
        let writer = clients.writer();
        let [applied, deleted] = runs_in_one_stripe();
        let deleted = tombstone(deleted);

        let mut writing = counting.start(&writer, applied);
        settle(&mut writing.as_mut()).await;
        let mut delete = pin!(clients.apply_deletion(&deleted));
        settle(&mut delete).await;
        assert_eq!(
            lines(&director),
            [(DbClass::Commit, 1), (DbClass::Projection, 1)],
            "{counting:?}"
        );

        // The first connection to come is the delete's, and the delete goes ahead with
        // it while the writer still waits.
        let (first, mut server) = connection().await;
        director.lend_for_tests(first);
        assert!(
            poll_until(&mut delete, TOO_MANY_POLLS, |_| server
                .asked()
                .contains("BEGIN"))
            .await,
            "{counting:?}: the delete opens its transaction"
        );
        assert_eq!(lines(&director), [(DbClass::Projection, 1)]);
    }
}

/// However many applies of one stripe a form is given, one of them waits for the connection
/// of its counting transaction. What an apply does outside that transaction is not in turn.
#[tokio::test]
async fn one_apply_of_a_stripe_at_a_time_asks_for_a_connection_to_count() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let clients = DsqlVisibilityStore::new(Arc::clone(&director));
    let [first, second] = runs_in_one_stripe();
    let elsewhere = RunKey(Uuid::from_u128(first.0.as_u128() + 1));
    let records = [first, second, elsewhere].map(image);

    let mut applies = records.each_ref().map(|record| clients.apply(record, 0));
    settle(&mut applies[0].as_mut()).await;
    settle(&mut applies[1].as_mut()).await;
    assert_eq!(lines(&director), [(DbClass::Commit, 1)]);
    // The clones of a form share its locks.
    let again = clients.clone();
    let record = image(second);
    let mut apply = again.apply(&record, 0);
    settle(&mut apply.as_mut()).await;
    assert_eq!(lines(&director), [(DbClass::Commit, 1)]);
    // Another stripe's apply has its own way.
    settle(&mut applies[2].as_mut()).await;
    assert_eq!(lines(&director), [(DbClass::Commit, 2)]);
}

/// The server's end of a connection.
struct Server(TcpStream);

impl Server {
    /// What was asked on the connection since the last look.
    fn asked(&mut self) -> String {
        let mut asked = Vec::new();
        let mut buffer = [0; 4096];
        loop {
            match self.0.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => asked.extend_from_slice(&buffer[..read]),
                Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                Err(error) => panic!("the connection broke: {error}"),
            }
        }
        String::from_utf8_lossy(&asked).into_owned()
    }

    /// Fail the statement in hand with SQLSTATE `code`.
    fn refuse(&mut self, code: &str) {
        let mut fields = Vec::new();
        for (field, value) in [(b'S', "ERROR"), (b'C', code), (b'M', "refused by the test")] {
            fields.push(field);
            fields.extend_from_slice(value.as_bytes());
            fields.push(0);
        }
        fields.push(0);
        let mut answer = vec![b'E'];
        answer.extend_from_slice(&u32::try_from(fields.len() + 4).unwrap().to_be_bytes());
        answer.extend_from_slice(&fields);
        // ReadyForQuery, outside a transaction.
        answer.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
        self.0.write_all(&answer).unwrap();
    }
}

/// An open connection, and its server's end.
async fn connection() -> (PgConnection, Server) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let options = PgConnectOptions::new()
        .host("127.0.0.1")
        .port(listener.local_addr().unwrap().port())
        .username("tokeira")
        .database("postgres")
        .ssl_mode(PgSslMode::Disable);
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let length = socket.read_i32().await.unwrap();
        let mut startup = vec![0; usize::try_from(length - 4).unwrap()];
        socket.read_exact(&mut startup).await.unwrap();
        // AuthenticationOk, then ReadyForQuery outside a transaction.
        let ready = [b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I'];
        socket.write_all(&ready).await.unwrap();
        // It answers nothing until the test does.
        Server(socket.into_std().unwrap())
    };
    let (connection, server) = tokio::join!(PgConnection::connect_with(&options), server);
    (connection.unwrap(), server)
}

/// A transaction opened while the other form's is open could read counters from before its
/// commit. So a second apply of a stripe takes its connection, and opens nothing yet.
#[tokio::test]
async fn one_transaction_at_a_time_is_open_in_a_stripe() {
    for counting in Counting::ALL {
        let director = DsqlConnectionDirector::unconnected_for_tests();
        let clients = DsqlVisibilityStore::new(Arc::clone(&director));
        let writer = clients.writer();
        let [applied, deleted] = runs_in_one_stripe();
        let deleted = tombstone(deleted);
        let (first, mut first_server) = connection().await;
        let (second, mut second_server) = connection().await;

        director.lend_for_tests(first);
        let mut writing = counting.start(&writer, applied);
        assert!(
            poll_until(&mut writing.as_mut(), TOO_MANY_POLLS, |_| first_server
                .asked()
                .contains("BEGIN"))
            .await,
            "{counting:?}: the writer opens its transaction"
        );

        director.lend_for_tests(second);
        let mut delete = pin!(clients.apply_deletion(&deleted));
        settle(&mut delete).await;
        assert_eq!(lines(&director), [], "the delete has its connection");
        assert_eq!(director.ready_connections(), 0);
        assert_eq!(
            second_server.asked(),
            "",
            "{counting:?}: the delete waits for the writer's transaction to end"
        );

        first_server.refuse("57000");
        assert!(
            poll_until(&mut writing.as_mut(), TOO_MANY_POLLS, |ended| ended
                .is_some())
            .await,
            "{counting:?}: the writer's work ends with its transaction"
        );
        assert!(
            poll_until(&mut delete, TOO_MANY_POLLS, |_| second_server
                .asked()
                .contains("BEGIN"))
            .await,
            "{counting:?}: then the delete opens its own"
        );
    }
}

/// An apply that lost a write conflict pauses before it tries again. A client's delete in
/// its stripe goes ahead meanwhile.
#[tokio::test]
async fn an_apply_gives_the_stripe_back_before_it_pauses() {
    let director = DsqlConnectionDirector::unconnected_for_tests();
    let clients = DsqlVisibilityStore::new(Arc::clone(&director));
    let writer = clients.writer();
    let [applied, deleted] = runs_in_one_stripe();
    let applied = image(applied);
    let deleted = tombstone(deleted);
    let (first, mut first_server) = connection().await;
    let (second, mut second_server) = connection().await;

    director.lend_for_tests(first);
    let mut apply = pin!(writer.apply(&applied, 0));
    assert!(
        poll_until(&mut apply, TOO_MANY_POLLS, |_| first_server
            .asked()
            .contains("BEGIN"))
        .await,
        "the writer's apply opens its transaction"
    );
    first_server.refuse("OC000");
    assert!(
        poll_until(&mut apply, TOO_MANY_POLLS, |_| clients.shared_stripes[0]
            .try_lock()
            .is_ok())
        .await,
        "the writer's apply lets other applies of the stripe pass"
    );
    assert!(
        writer.stripes[0].try_lock().is_err(),
        "it keeps its place among the writer's own applies"
    );

    // The writer's apply isn't polled from here on, so it pauses for as long as the
    // delete needs.
    director.lend_for_tests(second);
    let mut delete = pin!(clients.apply_deletion(&deleted));
    assert!(
        poll_until(&mut delete, TOO_MANY_POLLS, |_| second_server
            .asked()
            .contains("BEGIN"))
        .await,
        "the delete opens its transaction"
    );
}
