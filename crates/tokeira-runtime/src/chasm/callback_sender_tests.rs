//! What the sender promises whoever hands callbacks over, without an engine.

use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

use tokeira_chasm::VersionedTransition;
use tokio::time::Instant;

use super::*;

const A: &str = "http://a.example/callback";
const B: &str = "http://b.example/callback";

struct Fixture {
    sender: CallbackSender,
    tasks: RuntimeShutdownHandle,
    scan: Arc<Notify>,
    clock: Arc<AtomicI64>,
    /// Attempts that may send. Each is counted when it gets its place.
    sending: Arc<AtomicUsize>,
    answer: CancellationToken,
}

impl Fixture {
    fn new() -> Self {
        let (tasks, scan) = (RuntimeShutdownHandle::new(), Arc::<Notify>::default());
        let clock = Arc::new(AtomicI64::new(0));
        let now = clock.clone();
        let now = Arc::new(move || now.load(Ordering::SeqCst));
        Self {
            sender: CallbackSender::new(tasks.clone(), scan.clone(), now),
            tasks,
            scan,
            clock,
            sending: Arc::default(),
            answer: CancellationToken::new(),
        }
    }

    /// Hand over a callback to `url` that holds its place until `answer` fires.
    fn send(&self, key: &ExecutionKey, offset: u32, url: &str) {
        self.send_until(key, offset, url, self.answer.clone());
    }

    fn send_until(&self, key: &ExecutionKey, offset: u32, url: &str, answer: CancellationToken) {
        let (sending, url) = (self.sending.clone(), url.to_owned());
        self.sender
            .hand_over(key, task(offset), |mut attempt| async move {
                if attempt.place(&url, || {}).await {
                    sending.fetch_add(1, Ordering::SeqCst);
                    answer.cancelled().await;
                    attempt.answered(false);
                }
            });
    }

    /// Send to `url` and have it answer at once. Tells whether the attempt could begin.
    async fn answered(&self, offset: u32, url: &'static str, down: bool) -> bool {
        let (began, begins) = tokio::sync::oneshot::channel();
        self.sender
            .hand_over(&key(0), task(offset), |mut attempt| async move {
                let begins = attempt.place(url, || {}).await;
                attempt.answered(down);
                drop(attempt);
                began.send(begins).unwrap();
            });
        begins.await.unwrap()
    }

    async fn sending(&self) -> usize {
        let_others_run().await;
        self.sending.load(Ordering::SeqCst)
    }

    async fn in_hand(&self) -> usize {
        let_others_run().await;
        self.sender.shared.line().all.in_hand
    }

    async fn asks_for_a_scan(&self) -> bool {
        let_others_run().await;
        tokio::time::timeout(Duration::ZERO, self.scan.notified())
            .await
            .is_ok()
    }

    /// The sender keeps nothing of what it is through with.
    async fn assert_empty(&self) {
        assert_eq!(self.in_hand().await, 0);
        assert_eq!(self.tasks.remaining_tasks(), 0);
        let line = self.sender.shared.line();
        assert!(line.executions.is_empty());
        assert!(line.namespaces.is_empty());
        assert!(line.addresses.is_empty());
        assert_eq!(line.all.places.available_permits(), ALL.at_once);
    }
}

fn key(index: usize) -> ExecutionKey {
    key_in(1, index)
}

fn key_in(namespace: usize, index: usize) -> ExecutionKey {
    let namespace = format!("00000000-0000-0000-0000-{namespace:012}");
    ExecutionKey::new(namespace, format!("activity-{index}"), "run")
}

fn task(offset: u32) -> TaskId {
    TaskId::new(VersionedTransition::default(), offset)
}

async fn let_others_run() {
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_callback_that_is_under_way_is_not_taken_again() {
    let fixture = Fixture::new();
    fixture.send(&key(0), 1, A);
    assert_eq!(fixture.sending().await, 1);
    fixture.send(&key(0), 1, A);
    assert_eq!(fixture.sending().await, 1);
    // Another one of the same execution isn't the same.
    fixture.send(&key(0), 2, A);
    assert_eq!(fixture.sending().await, 2);

    fixture.answer.cancel();
    fixture.assert_empty().await;
    fixture.send(&key(0), 1, A);
    fixture.assert_empty().await;
    assert_eq!(fixture.sending().await, 3);
}

#[tokio::test(start_paused = true)]
async fn an_address_that_is_busy_holds_up_no_other() {
    let fixture = Fixture::new();
    let (first, last) = (CancellationToken::new(), CancellationToken::new());
    for index in 0..ADDRESS.in_hand {
        let answer = match index {
            0 => &last,
            _ if index < ADDRESS.in_hand / 2 => &first,
            _ => &fixture.answer,
        };
        fixture.send_until(&key(index), 0, A, answer.clone());
    }
    assert_eq!(fixture.sending().await, ADDRESS.at_once);
    // One more to it stays in the store.
    fixture.send(&key(ADDRESS.in_hand), 0, A);
    assert_eq!(fixture.in_hand().await, ADDRESS.in_hand);
    fixture.send(&key(ADDRESS.in_hand), 0, B);
    assert_eq!(fixture.sending().await, ADDRESS.at_once + 1);

    // That one is asked for once half of its address's line is gone.
    first.cancel();
    assert_eq!(fixture.in_hand().await, ADDRESS.in_hand / 2 + 2);
    assert!(!fixture.asks_for_a_scan().await);
    last.cancel();
    assert!(fixture.asks_for_a_scan().await);
    fixture.answer.cancel();
    fixture.assert_empty().await;
    assert!(!fixture.asks_for_a_scan().await);
    assert_eq!(fixture.sending().await, ADDRESS.in_hand + 1);
}

#[tokio::test(start_paused = true)]
async fn a_namespace_that_is_busy_holds_up_no_other() {
    let fixture = Fixture::new();
    let fill = |namespace| {
        for index in 0..NAMESPACE.in_hand {
            let url = format!("http://{}.example", index % 3);
            fixture.send(&key_in(namespace, index), 0, &url);
        }
    };
    fill(1);
    assert_eq!(fixture.sending().await, NAMESPACE.at_once);
    fixture.send(&key(NAMESPACE.in_hand), 0, B);
    assert_eq!(fixture.in_hand().await, NAMESPACE.in_hand);
    // The same address of another namespace isn't the same.
    fixture.send(&key_in(2, 0), 0, "http://0.example");
    assert_eq!(fixture.sending().await, NAMESPACE.at_once + 1);

    // It takes more than one namespace to use everything.
    fill(2);
    assert_eq!(fixture.sending().await, ALL.at_once);
    fixture.send(&key_in(3, 0), 0, B);
    assert_eq!(fixture.in_hand().await, ALL.in_hand);
    fixture.answer.cancel();
    fixture.assert_empty().await;
    assert!(fixture.asks_for_a_scan().await);
    assert_eq!(fixture.sending().await, ALL.in_hand);
}

/// Six failures in a row stop an address for a minute
/// (`common/circuitbreaker/circuitbreaker.go:54-70 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_failing_address_is_left_to_the_scan_until_it_answers() {
    let fixture = Fixture::new();
    for offset in 0..6 {
        assert!(fixture.answered(offset, A, true).await);
    }
    assert!(!fixture.answered(6, A, false).await);
    assert!(fixture.answered(7, B, false).await);
    assert!(!fixture.asks_for_a_scan().await);

    let a_minute = 60 * 1_000_000_000;
    fixture.clock.store(a_minute, Ordering::SeqCst);
    assert!(!fixture.answered(8, A, false).await);
    fixture.clock.store(a_minute + 1, Ordering::SeqCst);
    assert!(fixture.answered(9, A, false).await);
    assert!(fixture.asks_for_a_scan().await);
    // Once is enough.
    assert!(fixture.answered(10, A, false).await);
    assert!(!fixture.asks_for_a_scan().await);
    fixture.assert_empty().await;
}

/// The callbacks that find no room would otherwise cost a scan every second for as
/// long as the address is down.
#[tokio::test(start_paused = true)]
async fn a_failing_address_with_a_full_line_asks_for_no_scan() {
    let fixture = Fixture::new();
    for index in 0..=ADDRESS.in_hand {
        let answer = fixture.answer.clone();
        fixture
            .sender
            .hand_over(&key(index), task(0), |mut attempt| async move {
                if attempt.place(A, || {}).await {
                    answer.cancelled().await;
                    attempt.answered(true);
                }
            });
    }
    assert_eq!(fixture.in_hand().await, ADDRESS.in_hand);
    fixture.answer.cancel();
    fixture.assert_empty().await;
    assert!(!fixture.asks_for_a_scan().await);
}

#[tokio::test(start_paused = true)]
async fn a_deletion_waits_until_its_callbacks_are_read_and_for_a_second_at_most() {
    let fixture = Fixture::new();
    let begun = Instant::now();
    fixture.sender.taken_up(&key(0)).await;
    fixture.send(&key(0), 0, A);
    fixture.sender.taken_up(&key(0)).await;
    assert_eq!(fixture.sending.load(Ordering::SeqCst), 1);

    // One that waits for a place doesn't count: that may take long.
    for index in 1..=ADDRESS.at_once {
        fixture.send(&key(index), 0, A);
    }
    fixture.sender.taken_up(&key(ADDRESS.at_once)).await;
    assert_eq!(begun.elapsed(), Duration::ZERO);

    // A store that doesn't answer.
    let answer = fixture.answer.clone();
    fixture
        .sender
        .hand_over(&key(0), task(1), |attempt| async move {
            attempt.read(answer.cancelled()).await;
        });
    fixture.sender.taken_up(&key(0)).await;
    assert_eq!(begun.elapsed(), TAKE_UP_WITHIN);
    fixture.tasks.begin_shutdown();
    fixture.sender.taken_up(&key(0)).await;
    assert_eq!(begun.elapsed(), TAKE_UP_WITHIN);
    fixture.answer.cancel();
    fixture.assert_empty().await;
}

#[tokio::test(start_paused = true)]
async fn the_callbacks_of_one_execution_commit_one_after_another() {
    let fixture = Fixture::new();
    let committed = Arc::new(AtomicUsize::new(0));
    for (execution, offset) in [(0, 0), (0, 1), (1, 0)] {
        let (committed, answer) = (committed.clone(), fixture.answer.clone());
        fixture
            .sender
            .hand_over(&key(execution), task(offset), |attempt| async move {
                let _turn = attempt.turn().await;
                committed.fetch_add(1, Ordering::SeqCst);
                answer.cancelled().await;
            });
    }
    let_others_run().await;
    assert_eq!(committed.load(Ordering::SeqCst), 2);
    fixture.answer.cancel();
    fixture.assert_empty().await;
    assert_eq!(committed.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn nothing_goes_out_before_the_node_answers_or_after_it_stops() {
    let mut fixture = Fixture::new();
    let answers = CancellationToken::new();
    fixture.sender = fixture.sender.clone().begin_with(answers.clone());
    fixture.send(&key(0), 0, A);
    assert_eq!(fixture.sending().await, 0);
    answers.cancel();
    assert_eq!(fixture.sending().await, 1);
    fixture.answer.cancel();
    fixture.assert_empty().await;

    let mut stopped = Fixture::new();
    stopped.sender = stopped.sender.clone().begin_with(CancellationToken::new());
    stopped.send(&key(0), 0, A);
    let_others_run().await;
    stopped.tasks.begin_shutdown();
    stopped.send(&key(1), 0, A);
    stopped.assert_empty().await;
    assert_eq!(stopped.sending().await, 0);
}
