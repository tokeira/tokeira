//! When the pass starts, stops and starts again, over the pass's own store in memory and
//! a paused clock.

use std::future::pending;

use tokeira_storage::{SharedForms, SharedFormsHandle};
use tokio::task::JoinHandle;

use super::*;
use crate::dsql_store::supervise_visibility_pass;

const HOUR: Duration = Duration::from_secs(3600);
const SECOND: Duration = Duration::from_secs(1);

/// A process that may hold shard 0, with its supervisor.
struct Node {
    shard_0: Arc<Mutex<Option<CancellationToken>>>,
    stop: CancellationToken,
    /// When each run of the pass began.
    starts: Arc<Mutex<Vec<Instant>>>,
    supervisor: JoinHandle<()>,
}

impl Node {
    fn start<R>(
        forms: &SharedFormsHandle,
        pass: impl Fn(CancellationToken, watch::Sender<u64>) -> R + Send + 'static,
    ) -> Self
    where
        R: Future<Output = VisibilityPassReport> + Send + 'static,
    {
        let shard_0 = Arc::new(Mutex::new(None::<CancellationToken>));
        let starts = Arc::new(Mutex::new(Vec::new()));
        let stop = CancellationToken::new();
        let forms = forms.clone();
        let supervisor = tokio::spawn(supervise_visibility_pass(
            async move { forms.wait_until_current().await },
            {
                let shard_0 = shard_0.clone();
                move || shard_0.lock().unwrap().clone()
            },
            {
                let starts = starts.clone();
                move |stop, pages| {
                    starts.lock().unwrap().push(Instant::now());
                    pass(stop, pages)
                }
            },
            stop.clone(),
        ));
        Self {
            shard_0,
            stop,
            starts,
            supervisor,
        }
    }

    /// A node whose passes walk over `cluster`.
    fn over(cluster: &'static Mutex<Cluster>, forms: &SharedFormsHandle) -> Self {
        Self::start(forms, move |stop, pages| async move {
            let process = Process {
                cluster,
                stop: stop.clone(),
            };
            run_pass(&process, &stop, &pages).await
        })
    }

    fn take_shard_0(&self) {
        *self.shard_0.lock().unwrap() = Some(CancellationToken::new());
    }

    fn lose_shard_0(&self) {
        let held = self.shard_0.lock().unwrap().take();
        held.expect("it holds the shard").cancel();
    }

    fn starts(&self) -> usize {
        self.starts.lock().unwrap().len()
    }

    /// Wait for the supervisor's own end.
    async fn end(self) {
        let ended = tokio::time::timeout(HOUR, self.supervisor).await;
        ended.expect("it ends by itself").unwrap();
    }
}

/// A store that outlives the tasks of the test.
fn shared(cluster: Cluster) -> &'static Mutex<Cluster> {
    Box::leak(Box::new(Mutex::new(cluster)))
}

fn finished() -> SharedFormsHandle {
    SharedFormsHandle::new(SharedForms::Current)
}

/// Every shard has moved, and an old node still serves requests for standalone
/// activities. What it publishes has no ordered words and may be anywhere in the order.
#[tokio::test(start_paused = true)]
async fn an_activity_published_by_an_old_node_after_the_last_mark_gets_its_words() {
    let (cluster, _) = workflows(3);
    let cluster = shared(cluster);
    let forms = SharedFormsHandle::new(SharedForms::Previous);
    let node = Node::over(cluster, &forms);
    node.take_shard_0();
    tokio::time::sleep(HOUR).await;
    assert_eq!((node.starts(), lock(cluster).calls), (0, 0));

    let late = lock(cluster).add(7, WITH_TEXT, ACTIVITY, notes(Some("東京")));
    assert!(forms.finish());
    tokio::time::sleep(SECOND).await;
    assert_eq!(node.starts(), 1);
    node.end().await;
    let cluster = lock(cluster);
    assert_eq!(cluster.runs[&late].looks, 1);
    assert!(cluster.marker.as_ref().unwrap().complete);
    cluster.assert_finished(None);
}

#[tokio::test(start_paused = true)]
async fn the_pass_starts_when_the_node_holds_shard_0() {
    let (cluster, _) = workflows(3);
    let cluster = shared(cluster);
    let node = Node::over(cluster, &finished());
    tokio::time::sleep(HOUR).await;
    assert_eq!((node.starts(), lock(cluster).calls), (0, 0));
    node.take_shard_0();
    tokio::time::sleep(SECOND).await;
    assert_eq!(node.starts(), 1);
    node.end().await;
    lock(cluster).assert_finished(None);
}

#[tokio::test(start_paused = true)]
async fn the_pass_follows_shard_0() {
    let (mut cluster, keys) = workflows(12);
    cluster.page = 4;
    cluster.call_takes = Duration::from_millis(10);
    let cluster = shared(cluster);
    let [old, new] = [(); 2].map(|()| Node::over(cluster, &finished()));
    old.take_shard_0();
    // Into the middle of the second page.
    while lock(cluster).runs[&keys[4]].looks == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    old.lose_shard_0();
    new.take_shard_0();
    tokio::time::sleep(SECOND).await;
    assert_eq!((old.starts(), new.starts()), (1, 1));
    new.end().await;
    {
        let cluster = lock(cluster);
        cluster.assert_finished(None);
        // The new owner went on from the first page's end.
        for key in &keys[..4] {
            assert_eq!(cluster.runs[key].looks, 1);
        }
    }
    old.stop.cancel();
    assert_eq!(old.starts(), 1);
    old.end().await;
}

/// Both between two looks, so that only the token tells the two acquisitions apart.
#[tokio::test(start_paused = true)]
async fn a_shard_that_is_lost_and_taken_again_starts_a_new_run() {
    let running = Arc::new(AtomicUsize::new(0));
    let node = Node::start(&finished(), {
        let running = running.clone();
        move |stop, _| {
            let running = running.clone();
            async move {
                running.fetch_add(1, Ordering::SeqCst);
                stop.cancelled().await;
                running.fetch_sub(1, Ordering::SeqCst);
                report(VisibilityPassOutcome::Cancelled)
            }
        }
    });
    node.take_shard_0();
    tokio::time::sleep(HOUR).await;
    assert_eq!((node.starts(), running.load(Ordering::SeqCst)), (1, 1));
    node.lose_shard_0();
    node.take_shard_0();
    tokio::time::sleep(SECOND * 2).await;
    assert_eq!((node.starts(), running.load(Ordering::SeqCst)), (2, 1));
    node.stop.cancel();
    node.end().await;
    assert_eq!(running.load(Ordering::SeqCst), 0);
}

fn report(outcome: VisibilityPassOutcome) -> VisibilityPassReport {
    VisibilityPassReport {
        outcome,
        counts: VisibilityPassCounts::default(),
    }
}

#[tokio::test(start_paused = true)]
async fn a_store_of_this_release_reads_its_marker_once() {
    let (mut cluster, _) = workflows(3);
    cluster.marker = Some(Marker {
        position: None,
        complete: true,
    });
    let cluster = shared(cluster);
    let node = Node::over(cluster, &finished());
    node.take_shard_0();
    tokio::time::sleep(HOUR).await;
    node.lose_shard_0();
    node.take_shard_0();
    tokio::time::sleep(HOUR).await;
    assert_eq!((node.starts(), lock(cluster).calls), (1, 1));
    node.end().await;
}

#[tokio::test(start_paused = true)]
async fn failures_wait_longer_each_time_and_warn_once() {
    /// The runs after this many finish a page before they fail.
    const FAILING: usize = 9;
    let warnings = Warnings::default();
    let _logged = tracing::subscriber::set_default(warnings.clone());
    let begun = Arc::new(AtomicUsize::new(0));
    let node = Node::start(&finished(), move |_, pages| {
        let run = begun.fetch_add(1, Ordering::SeqCst);
        async move {
            if run == FAILING {
                pages.send_modify(|pages| *pages += 1);
            }
            assert!(run > FAILING + 1, "the pass fails");
            report(VisibilityPassOutcome::Completed)
        }
    });
    node.take_shard_0();
    let starts = node.starts.clone();
    node.end().await;
    let starts = starts.lock().unwrap();
    let waits: Vec<_> = starts
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).as_secs())
        .collect();
    assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60, 60, 1, 2]);
    // Once when it began to fail, and once more after the page that worked.
    let warnings = warnings.0.lock().unwrap();
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    assert!(
        warnings
            .iter()
            .all(|fields| fields["message"].contains("failed and is started again"))
    );
}

#[tokio::test(start_paused = true)]
async fn a_pass_that_cannot_start_says_so_once_and_ends() {
    let (mut cluster, _) = workflows(3);
    cluster.copied = false;
    let cluster = shared(cluster);
    let warnings = Warnings::default();
    let _logged = tracing::subscriber::set_default(warnings.clone());
    let node = Node::over(cluster, &finished());
    node.take_shard_0();
    node.end().await;
    assert_eq!(warnings.0.lock().unwrap().len(), 1);
    assert_eq!(lock(cluster).writes, 0);
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_pass_between_two_calls() {
    let (mut cluster, keys) = workflows(12);
    cluster.call_takes = Duration::from_millis(10);
    let cluster = shared(cluster);
    let node = Node::over(cluster, &finished());
    node.take_shard_0();
    while lock(cluster).runs[&keys[0]].looks == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(!lock(cluster).busy.is_empty());
    let asked = Instant::now();
    node.stop.cancel();
    node.end().await;
    assert_eq!(asked.elapsed(), Duration::ZERO);
    // No call is in progress any more, so none holds a connection.
    assert!(lock(cluster).busy.is_empty());
    assert!(lock(cluster).marker.is_none());
}

/// A process that waits for the finish stops at once as well.
#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_wait_for_the_finish() {
    let forms = SharedFormsHandle::new(SharedForms::Previous);
    let node = Node::start(&forms, |_, _| pending());
    node.stop.cancel();
    node.end().await;
}
