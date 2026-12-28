//! Nodes that share one store of endpoints, each with a registry of its own.

use std::{
    future::poll_fn,
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    task::Poll,
};

use async_trait::async_trait;
use proptest::prelude::*;
use tokeira_storage::{ControlRepository, NexusEndpointPage, tokio_store_clock};
use tokio::{sync::Semaphore, time::advance};

use super::*;

/// One store for all nodes of a test.
#[derive(Debug)]
struct Shared {
    rows: InMemoryStore,
    reads: AtomicUsize,
    /// No call gets an answer. A write takes effect all the same.
    silent: AtomicBool,
    /// The next read has its answer and waits for `let_go` before it returns it.
    hold_next: AtomicBool,
    /// The next update waits for `let_go` before it changes anything.
    hold_update: AtomicBool,
    let_go: Semaphore,
}

impl Shared {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            rows: InMemoryStore::default(),
            reads: AtomicUsize::new(0),
            silent: AtomicBool::new(false),
            hold_next: AtomicBool::new(false),
            hold_update: AtomicBool::new(false),
            let_go: Semaphore::new(0),
        })
    }

    fn node(self: &Arc<Self>) -> NexusEndpointRegistry {
        NexusEndpointRegistry::new(self.clone())
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }

    fn silence(&self, silent: bool) {
        self.silent.store(silent, Ordering::Relaxed);
    }

    fn hold_next_read(&self) {
        self.hold_next.store(true, Ordering::Relaxed);
    }

    fn answer<T>(
        &self,
        answer: Result<T, NexusEndpointStoreError>,
    ) -> Result<T, NexusEndpointStoreError> {
        if self.silent.load(Ordering::Relaxed) {
            return Err(anyhow!("the store is silent").into());
        }
        answer
    }

    async fn read<T>(
        &self,
        read: impl Future<Output = Result<T, NexusEndpointStoreError>>,
    ) -> Result<T, NexusEndpointStoreError> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let answer = self.answer(read.await);
        if self.hold_next.swap(false, Ordering::Relaxed) {
            self.let_go.acquire().await.unwrap().forget();
        }
        answer
    }
}

#[async_trait]
impl NexusEndpointStore for Shared {
    async fn create(
        &self,
        spec: NexusEndpointSpec,
        now: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        self.answer(self.rows.create(spec, now).await)
    }

    async fn get(&self, id: &str) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        self.read(self.rows.get(id)).await
    }

    async fn update(
        &self,
        id: &str,
        version: i64,
        spec: NexusEndpointSpec,
        now: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        if self.hold_update.swap(false, Ordering::Relaxed) {
            self.let_go.acquire().await.unwrap().forget();
        }
        self.answer(self.rows.update(id, version, spec, now).await)
    }

    async fn delete(&self, id: &str) -> Result<(), NexusEndpointStoreError> {
        self.answer(self.rows.delete(id).await)
    }

    async fn list(
        &self,
        after: Option<&str>,
        size: usize,
    ) -> Result<NexusEndpointPage, NexusEndpointStoreError> {
        self.read(self.rows.list(after, size)).await
    }

    async fn find_by_name(
        &self,
        name: &str,
    ) -> Result<Option<NexusEndpointRecord>, NexusEndpointStoreError> {
        self.read(self.rows.find_by_name(name)).await
    }

    async fn complete_since(&self) -> Result<Option<OffsetDateTime>, NexusEndpointStoreError> {
        self.read(self.rows.complete_since()).await
    }
}

const NAME: &str = "payments";
const JUST_BELOW: Duration = Duration::from_millis(1_999);

fn spec(address: &str) -> NexusEndpointSpec {
    NexusEndpointSpec {
        name: NAME.into(),
        description: Vec::new(),
        target: NexusEndpointSpecTarget::External {
            url: address.into(),
        },
    }
}

async fn address(node: &NexusEndpointRegistry) -> Result<Option<String>, NexusEndpointLookupError> {
    Ok(node.resolve(NAME).await?.map(|config| match config.target {
        EndpointTarget::External { address } => address,
        EndpointTarget::Worker { .. } => panic!("no test makes such a target"),
    }))
}

async fn uses(node: &NexusEndpointRegistry) -> Option<String> {
    address(node).await.expect("the store answers")
}

/// Polls the lookup once: it has begun its read, or it waits for one.
async fn begin<F: Future>(lookup: &mut Pin<Box<F>>) {
    poll_fn(|context| {
        assert!(lookup.as_mut().poll(context).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_endpoint_made_on_one_node_works_on_another_at_once() {
    let store = Shared::new();
    let (one, other) = (store.node(), store.node());
    assert_eq!(uses(&other).await, None);

    let made = one.create(spec("https://a"), 1).await.unwrap();

    assert_eq!(uses(&other).await.as_deref(), Some("https://a"));
    assert_eq!(*other.endpoint(&made.id).await.unwrap().unwrap(), made);
    let named = other.resolve(NAME).await.unwrap().unwrap();
    assert_eq!(named.id, made.id);
    assert_eq!(other.resolve_id(&made.id).await.unwrap(), Some(named));
    assert_eq!(other.resolve_id(NAME).await.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn a_restarted_node_still_has_the_endpoint() {
    let store = Shared::new();
    let before = store.node();
    before.create(spec("https://a"), 1).await.unwrap();
    drop(before);

    assert_eq!(uses(&store.node()).await.as_deref(), Some("https://a"));
}

#[tokio::test(start_paused = true)]
async fn a_change_is_used_here_at_once_and_elsewhere_after_two_seconds() {
    let store = Shared::new();
    let (here, elsewhere) = (store.node(), store.node());
    let made = here.create(spec("https://a"), 1).await.unwrap();
    assert_eq!(uses(&here).await.as_deref(), Some("https://a"));
    assert_eq!(uses(&elsewhere).await.as_deref(), Some("https://a"));

    let updated = here
        .update(&made.id, made.version, spec("https://b"), 2)
        .await
        .unwrap();
    assert_eq!(uses(&here).await.as_deref(), Some("https://b"));
    advance(JUST_BELOW).await;
    assert_eq!(uses(&elsewhere).await.as_deref(), Some("https://a"));
    advance(ENDPOINT_VIEW_AGE - JUST_BELOW).await;
    assert_eq!(uses(&elsewhere).await.as_deref(), Some("https://b"));

    here.delete(&updated.id).await.unwrap();
    assert_eq!(uses(&here).await, None);
    assert_eq!(here.endpoint(&updated.id).await.unwrap(), None);
    advance(ENDPOINT_VIEW_AGE).await;
    assert_eq!(uses(&elsewhere).await, None);
}

#[tokio::test(start_paused = true)]
async fn lookups_at_the_same_time_share_their_reads() {
    // A missing endpoint takes a second read, for those who came after the first
    // one had begun.
    for (exists, reads) in [(true, 1), (false, 2)] {
        let store = Shared::new();
        if exists {
            store.create(spec("https://a"), 1).await.unwrap();
        }
        let node = store.node();
        store.hold_next_read();
        let mut lookups: Vec<_> = (0..50).map(|_| Box::pin(uses(&node))).collect();
        for lookup in &mut lookups {
            begin(lookup).await;
        }
        assert_eq!(store.reads(), 1);

        store.let_go.add_permits(1);
        for lookup in lookups {
            assert_eq!(lookup.await.is_some(), exists);
        }
        assert_eq!(store.reads(), reads);
    }
}

#[tokio::test(start_paused = true)]
async fn a_busy_endpoint_costs_one_read_each_two_seconds() {
    let store = Shared::new();
    store.create(spec("https://a"), 1).await.unwrap();
    let node = store.node();
    for _ in 0..100 {
        assert!(uses(&node).await.is_some());
        advance(Duration::from_millis(100)).await;
    }
    assert_eq!(store.reads(), 5);
}

#[tokio::test(start_paused = true)]
async fn an_endpoint_made_while_an_earlier_read_runs_is_found() {
    let store = Shared::new();
    let node = store.node();
    store.hold_next_read();
    let mut earlier = Box::pin(uses(&node));
    begin(&mut earlier).await;

    store.create(spec("https://a"), 1).await.unwrap();
    let mut later = Box::pin(uses(&node));
    begin(&mut later).await;
    store.let_go.add_permits(1);

    assert_eq!(earlier.await, None);
    assert_eq!(later.await.as_deref(), Some("https://a"));
}

#[tokio::test(start_paused = true)]
async fn a_lookup_is_answered_though_the_one_that_reads_goes_away() {
    let store = Shared::new();
    store.create(spec("https://a"), 1).await.unwrap();
    let node = store.node();
    store.hold_next_read();
    let mut reads = Box::pin(uses(&node));
    begin(&mut reads).await;
    let mut waits = Box::pin(uses(&node));
    begin(&mut waits).await;

    drop(reads);

    assert_eq!(waits.await.as_deref(), Some("https://a"));
}

#[tokio::test(start_paused = true)]
async fn a_read_that_hangs_holds_up_only_those_who_wait_for_it() {
    let store = Shared::new();
    store.create(spec("https://a"), 1).await.unwrap();
    let node = store.node();
    store.hold_next_read();
    let mut hangs = Box::pin(uses(&node));
    begin(&mut hangs).await;

    advance(ENDPOINT_VIEW_AGE).await;

    assert_eq!(uses(&node).await.as_deref(), Some("https://a"));
}

#[tokio::test(start_paused = true)]
async fn a_failed_read_answers_those_who_wait_and_nobody_after_them() {
    let store = Shared::new();
    store.create(spec("https://a"), 1).await.unwrap();
    let node = store.node();
    store.silence(true);
    store.hold_next_read();
    let mut lookups: Vec<_> = (0..10).map(|_| Box::pin(address(&node))).collect();
    for lookup in &mut lookups {
        begin(lookup).await;
    }
    store.let_go.add_permits(1);
    for lookup in lookups {
        let error = lookup.await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "Nexus endpoint lookup failed: the store is silent"
        );
    }
    assert_eq!(store.reads(), 1);

    store.silence(false);
    assert_eq!(uses(&node).await.as_deref(), Some("https://a"));
}

#[tokio::test(start_paused = true)]
async fn an_entry_ends_after_two_seconds_though_the_store_is_silent() {
    let store = Shared::new();
    store.create(spec("https://a"), 1).await.unwrap();
    let node = store.node();
    assert!(uses(&node).await.is_some());
    store.silence(true);

    advance(JUST_BELOW).await;
    assert_eq!(uses(&node).await.as_deref(), Some("https://a"));
    advance(ENDPOINT_VIEW_AGE - JUST_BELOW).await;
    address(&node).await.unwrap_err();
}

#[tokio::test(start_paused = true)]
async fn an_answer_from_before_a_change_is_not_used_after_it() {
    let store = Shared::new();
    let node = store.node();
    let made = node.create(spec("https://a"), 1).await.unwrap();
    store.hold_next_read();
    let mut earlier = Box::pin(uses(&node));
    begin(&mut earlier).await;

    node.update(&made.id, made.version, spec("https://b"), 2)
        .await
        .unwrap();
    store.let_go.add_permits(1);
    assert_eq!(earlier.await.as_deref(), Some("https://a"));

    assert_eq!(uses(&node).await.as_deref(), Some("https://b"));
}

#[tokio::test(start_paused = true)]
async fn an_answer_that_was_read_during_a_change_is_not_used_after_it() {
    let store = Shared::new();
    let node = store.node();
    let made = node.create(spec("https://a"), 1).await.unwrap();
    store.hold_update.store(true, Ordering::Relaxed);
    let mut change = Box::pin(node.update(&made.id, made.version, spec("https://b"), 2));
    begin(&mut change).await;
    assert_eq!(uses(&node).await.as_deref(), Some("https://a"));

    store.let_go.add_permits(1);
    change.await.unwrap();
    assert_eq!(uses(&node).await.as_deref(), Some("https://b"));
}

#[tokio::test(start_paused = true)]
async fn a_change_without_an_answer_is_looked_up_again() {
    let store = Shared::new();
    let node = store.node();
    let made = node.create(spec("https://a"), 1).await.unwrap();
    assert_eq!(uses(&node).await.as_deref(), Some("https://a"));

    store.silence(true);
    node.update(&made.id, made.version, spec("https://b"), 2)
        .await
        .unwrap_err();
    store.silence(false);

    assert_eq!(uses(&node).await.as_deref(), Some("https://b"));
}

#[tokio::test(start_paused = true)]
async fn names_that_nobody_asks_for_again_are_forgotten() {
    let store = Shared::new();
    let node = store.node();
    for index in 0..100 {
        let name = format!("missing-{index}");
        assert!(node.resolve(&name).await.unwrap().is_none());
    }
    advance(ENDPOINT_VIEW_AGE).await;
    assert!(node.resolve(NAME).await.unwrap().is_none());
    assert_eq!(node.view().reads.len(), 1);
}

#[tokio::test]
async fn a_target_that_names_no_namespace_counts_as_missing() {
    let node = NexusEndpointRegistry::default();
    let mut unusable = spec("");
    unusable.target = NexusEndpointSpecTarget::Worker {
        namespace_name: "handlers".into(),
        namespace_id: "handlers".into(),
        task_queue: "queue".into(),
    };
    node.create(unusable, 1).await.unwrap();
    assert!(node.resolve(NAME).await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn an_operation_waits_for_its_endpoint_only_if_it_is_older_than_the_upgrades_end() {
    let clock = tokio_store_clock();
    let store = Arc::new(Shared {
        rows: InMemoryStore::default().with_clock(clock.clone()),
        ..Arc::into_inner(Shared::new()).unwrap()
    });
    store.rows.make_previous_store().await;
    let node = store.node();
    let earlier = clock.now();
    advance(Duration::from_secs(5)).await;
    assert!(!node.known_to_wait(earlier));

    // A silent store says nothing about the endpoint, and nothing is kept of it.
    store.silence(true);
    let silent = node.waits_if_missing(earlier, clock.now()).await;
    silent.unwrap_err();
    assert!(!node.known_to_wait(earlier));
    store.silence(false);

    // One read is enough for every operation from before it.
    let asked = store.reads();
    for _ in 0..3 {
        assert!(node.waits_if_missing(earlier, clock.now()).await.unwrap());
    }
    assert!(node.known_to_wait(earlier));
    assert!(node.known_to_wait(clock.now()));
    assert_eq!(store.reads(), asked + 1);

    advance(Duration::from_secs(5)).await;
    let last = clock.now();
    assert!(!node.known_to_wait(last));
    advance(Duration::from_secs(1)).await;
    store.rows.record_upgrade_finished().await.unwrap();
    let end = clock.now();
    advance(Duration::from_secs(1)).await;
    assert!(node.waits_if_missing(last, clock.now()).await.unwrap());
    assert!(!node.waits_if_missing(end, clock.now()).await.unwrap());
    assert!(node.known_to_wait(earlier));
    assert!(!node.known_to_wait(end));
    // The end never changes, so nobody asks for it again.
    assert_eq!(store.reads(), asked + 2);
}

// Describe shows what the node knows, so an earlier look that ends last must not make it
// forget.
#[tokio::test(start_paused = true)]
async fn a_late_answer_about_the_upgrades_end_replaces_no_newer_one() {
    let clock = tokio_store_clock();
    let store = Arc::new(Shared {
        rows: InMemoryStore::default().with_clock(clock.clone()),
        ..Arc::into_inner(Shared::new()).unwrap()
    });
    store.rows.make_previous_store().await;
    let look = async |node: &NexusEndpointRegistry| {
        let now = clock.now();
        node.waits_if_missing(now, now).await.unwrap()
    };
    for finished in [false, true] {
        let node = store.node();
        store.hold_next_read();
        let mut late = Box::pin(look(&node));
        begin(&mut late).await;
        advance(Duration::from_secs(5)).await;
        let between = clock.now();
        advance(Duration::from_secs(1)).await;
        if finished {
            store.rows.record_upgrade_finished().await.unwrap();
            advance(Duration::from_secs(1)).await;
        }
        assert_eq!(look(&node).await, !finished);
        assert!(node.known_to_wait(between));

        store.let_go.add_permits(1);
        assert!(late.await);
        assert!(node.known_to_wait(between));
    }
}

#[tokio::test]
async fn no_operation_waits_in_a_store_that_this_release_created() {
    let store = Shared::new();
    let node = store.node();
    let now = OffsetDateTime::now_utc();
    for _ in 0..3 {
        assert!(!node.waits_if_missing(now, now).await.unwrap());
        assert!(!node.known_to_wait(now));
    }
    assert_eq!(store.reads(), 1);
}

#[derive(Clone, Debug)]
enum Step {
    /// The node creates the endpoint, or changes its address.
    Set(usize),
    Delete(usize),
    Look(usize),
    Wait(Duration),
    Silent(bool),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        2 => (0..2_usize).prop_map(Step::Set),
        1 => (0..2_usize).prop_map(Step::Delete),
        6 => (0..2_usize).prop_map(Step::Look),
        3 => (0..2_500_u64).prop_map(|millis| Step::Wait(Duration::from_millis(millis))),
        1 => any::<bool>().prop_map(Step::Silent),
    ]
}

proptest! {
    // Feature: v132-nexus, Property 22: What a node uses of an endpoint is at most two seconds old
    #[test]
    fn a_node_uses_nothing_older_than_two_seconds(
        steps in proptest::collection::vec(step(), 1..60),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let store = Shared::new();
            let nodes = [store.node(), store.node()];
            let mut record: Option<NexusEndpointRecord> = None;
            // Each state of the store with the moment at which it began.
            let mut states = vec![(Instant::now(), None::<String>)];
            // The state that each node's own last change left behind.
            let mut own = [0; 2];
            for (index, step) in steps.into_iter().enumerate() {
                match step {
                    Step::Wait(time) => advance(time).await,
                    Step::Silent(silent) => store.silence(silent),
                    Step::Set(by) => {
                        let address = format!("https://{index}");
                        let answer = match &record {
                            None => nodes[by].create(spec(&address), 1).await,
                            Some(old) => {
                                nodes[by].update(&old.id, old.version, spec(&address), 1).await
                            }
                        };
                        prop_assert_eq!(answer.is_err(), store.silent.load(Ordering::Relaxed));
                        record = store.rows.find_by_name(NAME).await.unwrap();
                        own[by] = states.len();
                        states.push((Instant::now(), Some(address)));
                    }
                    Step::Delete(by) => {
                        if let Some(old) = record.take() {
                            let answer = nodes[by].delete(&old.id).await;
                            prop_assert_eq!(answer.is_err(), store.silent.load(Ordering::Relaxed));
                            own[by] = states.len();
                            states.push((Instant::now(), None));
                        }
                    }
                    Step::Look(by) => {
                        let now = Instant::now();
                        match address(&nodes[by]).await {
                            Err(_) => prop_assert!(store.silent.load(Ordering::Relaxed)),
                            Ok(None) => prop_assert_eq!(&states.last().unwrap().1, &None),
                            Ok(used) => {
                                let state = states.iter().position(|(_, state)| *state == used);
                                let state = state.expect("an address that was stored");
                                prop_assert!(state >= own[by]);
                                if let Some((ended, _)) = states.get(state + 1) {
                                    prop_assert!(now - *ended < ENDPOINT_VIEW_AGE);
                                }
                            }
                        }
                    }
                }
            }
            Ok(())
        })?;
    }
}
