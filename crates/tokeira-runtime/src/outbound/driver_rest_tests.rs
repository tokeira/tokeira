//! When the streams of outgoing work are read again: at rest, in trouble, and after a commit.

use tokeira_storage::{CallFault, LeaseCall, PlannedFault};
use tokeira_types::{RequestContext, RequestId};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};

use super::*;
use crate::{
    loop_counts::{at_rest, loop_counts},
    runtime::repair_tests::{OutgoingPage, Point},
};

/// The home that has the trouble.
const BUSY: ShardId = ShardId(0);
const SIGNAL: OutgoingStream = OutgoingStream::Operation(OperationKind::ExternalSignal);
const CANCEL: OutgoingStream = OutgoingStream::Operation(OperationKind::ExternalCancel);
const CALL: OutgoingStream = OutgoingStream::Operation(OperationKind::NexusStart);

/// Long after the start, when the rounds have few streams to read. With 32 homes the order is
/// then again where it was at the start.
const SETTLED: Duration = Duration::from_millis(204_800);

/// How long a stream of 32 homes waits for its turn at most. A home begins with another kind in
/// each circle, which can cost a tick more than the sixteen of a circle.
const TURN: Duration = Duration::from_millis(1_700);

type Named = (ShardId, OutgoingStream);

const EVERY_KIND: &[OperationKind] = &[
    OperationKind::ChildStart,
    OperationKind::ChildRelease,
    OperationKind::ExternalSignal,
    OperationKind::ExternalCancel,
    OperationKind::NexusStart,
    OperationKind::NexusCancel,
];

/// What becomes of the attempts for streams of a kind. Those that nobody speaks of are refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// None comes until the test says something else.
    Hangs,
    /// The attempt settles its row.
    Settles,
    /// The same, once the test lets go of the attempts that began when this one did.
    Held,
}
type Answers = BTreeMap<StreamKind, Answer>;

/// Takes note of every attempt, and answers it as the test wants.
struct Peer {
    kinds: &'static [OperationKind],
    attempts: mpsc::UnboundedSender<(Instant, Work)>,
    answers: watch::Receiver<Answers>,
    /// The held attempts that began up to this time are answered.
    let_go: watch::Receiver<Instant>,
    repo: Arc<Repo>,
    clock: Arc<dyn Clock>,
    announced: Arc<Announced>,
}

/// Commit that the run has sent this row, or that it has nothing to send any more.
async fn settle(repo: &Repo, clock: &dyn Clock, run: RunKey, row: Option<OperationKey>) {
    let is_left =
        |kind, event| row.is_some_and(|row| (row.kind, row.initiating_event) != (kind, event));
    change(repo, clock, run, format!("settles {row:?}"), |state| {
        let signals = &mut state.pending_external_signals;
        signals.retain(|&event, _| is_left(OperationKind::ExternalSignal, event));
        let cancels = &mut state.pending_external_cancels;
        cancels.retain(|&event, _| is_left(OperationKind::ExternalCancel, event));
        if row.is_none() {
            state.pending_nexus_operations.clear();
        }
    })
    .await;
}

/// Commit a change of what a run has to send.
async fn change(
    repo: &Repo,
    clock: &dyn Clock,
    run: RunKey,
    request_id: String,
    change: impl Fn(&mut tokeira_kernel::WorkflowState),
) {
    // Several rows of a run can settle at the same time.
    loop {
        let loaded = repo.inner.load_run(run).await.unwrap();
        let now = clock.now();
        let mut request = RequestContext::unattributed(now);
        request.request_id = RequestId(request_id.clone());
        let signal = tokeira_kernel::SignalRequest {
            signal_name: "changed".into(),
            input: Default::default(),
            header: None,
            links: Vec::new(),
            request,
            now,
        };
        let mut transition = BasicKernel.apply(loaded, Command::Signal(signal)).unwrap();
        change(&mut transition.next_state);
        let changed = repo.commit_transition(run, transition, WriteFence::Unfenced);
        match changed.await.unwrap() {
            CommitResult::Applied { .. } => break,
            CommitResult::Conflict { .. } => {}
            refused => panic!("{refused:?}"),
        }
    }
}

#[async_trait]
impl Executor for Peer {
    fn announced(&self) -> Option<&Arc<Announced>> {
        Some(&self.announced)
    }
    fn operation_kinds(&self) -> &'static [OperationKind] {
        self.kinds
    }
    fn accepts_intent(&self, _: IntentKind) -> bool {
        true
    }
    async fn deliver(&self, work: Work, _: Attempt) -> Result<()> {
        let kind = work.stream().1;
        let key = work.key();
        let began = Instant::now();
        // The test may be over.
        let _ = self.attempts.send((began, work));
        let mut answers = self.answers.clone();
        let answers = answers.wait_for(|answers| answers.get(&kind) != Some(&Answer::Hangs));
        let answer = answers.await?.get(&kind).copied();
        let Key::Operation(row, ..) = key else {
            panic!("no test has {key:?}")
        };
        match answer {
            None => anyhow::bail!("refused by the test"),
            Some(Answer::Held) => {
                let mut let_go = self.let_go.clone();
                let_go.wait_for(|until| *until >= began).await?;
            }
            Some(_) => {}
        }
        settle(&self.repo, &*self.clock, row.source_run, Some(row)).await;
        Ok(())
    }
}

/// A node with a number of homes, whose driver runs.
struct Driving {
    repo: Arc<Repo>,
    clock: Arc<dyn Clock>,
    owner: Arc<RwLock<ShardOwner>>,
    homes: u32,
    pages: mpsc::UnboundedReceiver<OutgoingPage>,
    attempts: mpsc::UnboundedReceiver<(Instant, Work)>,
    peer: watch::Sender<Answers>,
    let_go: watch::Sender<Instant>,
    announced: Arc<Announced>,
    cancel: CancellationToken,
    driver: JoinHandle<()>,
    start: Instant,
    looks: Vec<OutgoingPage>,
}

impl Driving {
    fn new(homes: u32) -> Self {
        Self::with_store(homes, |_| {})
    }

    fn with_store(homes: u32, prepare: impl FnOnce(&InMemoryStore)) -> Self {
        Self::of_kinds(EVERY_KIND, homes, prepare)
    }

    fn of_kinds(
        kinds: &'static [OperationKind],
        homes: u32,
        prepare: impl FnOnce(&InMemoryStore),
    ) -> Self {
        let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
        let store = InMemoryStore::with_shard_count(homes).with_clock(clock.clone());
        prepare(&store);
        let repo = Arc::new(Repo::with_inner(store));
        let (sender, pages) = mpsc::unbounded_channel();
        *repo.outgoing_pages.lock().unwrap() = Some(sender);
        let (sender, attempts) = mpsc::unbounded_channel();
        let (peer, answers) = watch::channel(Answers::new());
        let (let_go, held) = watch::channel(Instant::now());
        let announced = Arc::<Announced>::default();
        let mut owner = ShardOwner::new(homes);
        for home in (0..homes).map(ShardId) {
            owner.record_acquired(home, ShardEpoch(1));
            owner.mark_active(home);
        }
        let owner = Arc::new(RwLock::new(owner));
        let cancel = CancellationToken::new();
        let driver = tokio::spawn(run(
            repo.clone(),
            Arc::new(Peer {
                kinds,
                attempts: sender,
                answers,
                let_go: held,
                repo: repo.clone(),
                clock: clock.clone(),
                announced: announced.clone(),
            }),
            owner.clone(),
            cancel.clone(),
            clock.clone(),
        ));
        Self {
            repo,
            clock,
            owner,
            homes,
            pages,
            attempts,
            peer,
            let_go,
            announced,
            cancel,
            driver,
            start: Instant::now(),
            looks: Vec::new(),
        }
    }

    /// Go on for `time`, and answer with the looks that began meanwhile.
    async fn go_on(&mut self, time: Duration) -> Vec<OutgoingPage> {
        let end = Instant::now() + time;
        let mut looks = Vec::new();
        while let Ok(look) = tokio::time::timeout_at(end, self.pages.recv()).await {
            looks.push(look.unwrap());
        }
        self.looks.extend(&looks);
        looks
    }

    /// Go on for `time`, and let go of each held attempt once it has taken `takes`. Every time
    /// in the test is a multiple of the step, so no answer comes later than that.
    async fn go_on_and_let_go(&mut self, time: Duration, takes: Duration) {
        const STEP: Duration = Duration::from_millis(10);
        let end = Instant::now() + time;
        while Instant::now() < end {
            self.go_on(STEP).await;
            self.let_go.send_replace(Instant::now() - takes);
        }
    }

    fn peer_answers(&self, answers: &[(OutgoingStream, Answer)]) {
        let answers = answers.iter().map(|&(kind, answer)| (kind.into(), answer));
        self.peer.send_replace(answers.collect());
    }

    /// When the next attempt begins.
    async fn next_attempt(&mut self) -> Instant {
        self.attempts.recv().await.unwrap().0
    }

    /// Commit a row for `stream`. A call to a worker waits for `later` until it is due.
    async fn write(&self, stream: Named, later: Duration) -> RunKey {
        self.write_rows(stream, 1, later).await
    }

    /// Commit so many rows for `stream` at once, or one call.
    async fn write_rows(&self, stream: Named, rows: usize, later: Duration) -> RunKey {
        self.write_through(&*self.repo, stream, rows, later).await
    }

    /// Commit a row for `stream` of which the driver isn't told, as if another process did.
    async fn write_untold(&self, stream: Named) -> RunKey {
        let other = self.repo.inner.clone().with_own_wakes();
        self.write_through(&other, stream, 1, Duration::ZERO).await
    }

    async fn write_through(
        &self,
        repo: &impl RunRepository,
        (home, stream): Named,
        rows: usize,
        later: Duration,
    ) -> RunKey {
        let mut start = start_on_home(home, self.homes, self.clock.now());
        let state = &mut start.next_state;
        if stream == CALL {
            let call = deadline_operation(self.clock.now() + later);
            let calls = &mut state.pending_nexus_operations;
            calls.insert(call.operation_id.clone(), call);
        } else {
            for event in (100..).take(rows) {
                insert(state, event);
            }
            match stream {
                SIGNAL => state.pending_external_cancels.clear(),
                CANCEL => state.pending_external_signals.clear(),
                other => panic!("no test writes into {other:?}"),
            }
        }
        let run = state.run_key;
        let written = repo.commit_transition(run, start, WriteFence::Unfenced);
        assert!(matches!(
            written.await.unwrap(),
            CommitResult::Applied { .. }
        ));
        run
    }

    /// Commit that the run has nothing to send any more.
    async fn clear(&self, run: RunKey) {
        settle(&self.repo, &*self.clock, run, None).await;
    }

    /// Commit a row for `stream` and take it back at once, so that only the wake remains.
    async fn touch(&self, stream: Named) {
        let run = self.write(stream, Duration::ZERO).await;
        self.clear(run).await;
    }

    fn lose(&self, home: ShardId) {
        self.owner.write().unwrap().remove(home);
    }

    fn take(&self, home: ShardId, epoch: u64) {
        let mut owner = self.owner.write().unwrap();
        owner.record_acquired(home, ShardEpoch(epoch));
        owner.mark_active(home);
    }

    /// The pages of the stream's scans, without those for a single row that is due.
    fn scans_of(&self, stream: Named) -> Vec<OutgoingPage> {
        let looks = self.looks.iter().copied();
        looks
            .filter(|look| look.stream == stream && look.of_scan())
            .collect()
    }

    /// The same from `began` on: how many milliseconds later, and how many rows they had.
    fn pages_since(&self, began: Instant, stream: Named) -> Vec<(u128, Option<usize>)> {
        let pages = self.scans_of(stream).into_iter();
        pages
            .filter(|page| page.at >= began)
            .map(|page| ((page.at - began).as_millis(), page.rows))
            .collect()
    }

    fn streams(&self) -> BTreeSet<Named> {
        self.looks.iter().map(|look| look.stream).collect()
    }

    async fn stop(self) {
        self.cancel.cancel();
        self.driver.await.unwrap();
    }
}

/// What keeps a stream from resting.
#[derive(Clone, Copy, Debug)]
enum Trouble {
    /// The home's streams can't be read for so long.
    Unread(Duration),
    /// A signal that fails so many times.
    Failing(usize),
    /// A call that is due only after so long.
    Later(Duration),
}

fn trouble() -> impl Strategy<Value = Trouble> {
    prop_oneof![
        millis(100..5_000).prop_map(Trouble::Unread),
        (1..5_usize).prop_map(Trouble::Failing),
        millis(0..5_000).prop_map(Trouble::Later),
    ]
}

fn millis(range: std::ops::Range<u64>) -> impl Strategy<Value = Duration> {
    range.prop_map(Duration::from_millis)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    // Feature: quiet-scanners, Property 4: a stream in trouble is read once in a circle, and its
    // rows are tried by today's back-off, until a read finds it empty, and the others go on resting
    #[test]
    fn trouble_keeps_the_pace_of_a_stream(
        phases in prop::collection::vec(
            // Often so soon after the last trouble that its scan is still under way.
            (prop_oneof![millis(0..70_000), millis(0..400)], trouble()),
            1..4,
        ),
        rest in millis(1_000..70_000),
    ) {
        runtime().block_on(async {
            // Three rounds go once over the forty streams.
            const CIRCLE: Duration = Duration::from_millis(300);
            // After a failed read the stream waits for its turn, which may only end the scan
            // that was under way. The next round then reads the row.
            const FOUND: Duration = CIRCLE.saturating_add(TICK);
            let mut driving = Driving::new(5);
            let mut written = Vec::new();
            for (quiet, trouble) in phases {
                driving.go_on(quiet).await;
                match trouble {
                    Trouble::Unread(time) => {
                        driving.repo.unlisted.lock().unwrap().insert(BUSY);
                        driving.go_on(time).await;
                        driving.repo.unlisted.lock().unwrap().clear();
                    }
                    Trouble::Failing(times) => {
                        let at = Instant::now();
                        written.push((SIGNAL, at));
                        let run = driving.write((BUSY, SIGNAL), Duration::ZERO).await;
                        let mut last = driving.next_attempt().await;
                        prop_assert!(last <= at + FOUND);
                        for failures in 1..times {
                            let next = driving.next_attempt().await;
                            prop_assert_eq!(next - last, Duration::from_secs(1 << failures));
                            last = next;
                        }
                        driving.clear(run).await;
                    }
                    Trouble::Later(time) => {
                        let at = Instant::now();
                        written.push((CALL, at));
                        // The last of these can be at the same instant. It saw the former row.
                        let earlier = driving.looks.len();
                        let run = driving.write((BUSY, CALL), time).await;
                        let tried = driving.next_attempt().await;
                        prop_assert!(tried >= at + time && tried <= at + time.max(FOUND));
                        driving.clear(run).await;
                        // If a scan has seen it before, a read of its own has found it now.
                        driving.go_on(Duration::ZERO).await;
                        let looks = &mut driving.looks;
                        let own = |look: &OutgoingPage| look.stream == (BUSY, CALL);
                        let seen = |look| own(look) && look.at < tried && look.rows > Some(0);
                        if looks[earlier..].iter().any(seen) {
                            let last = looks.iter().rposition(|it| own(it) && it.at == tried);
                            looks.remove(last.unwrap());
                        }
                    }
                }
            }
            driving.go_on(rest).await;

            let end = Instant::now();
            let streams = driving.streams();
            prop_assert_eq!(streams.len(), 40);
            for stream in streams {
                let looks = driving.scans_of(stream);
                prop_assert!(looks[0].at <= driving.start + CIRCLE);
                let mut rest = Duration::from_secs(1);
                for (index, look) in looks.iter().enumerate() {
                    let next = looks.get(index + 1).map(|next| next.at);
                    if !look.empty_stream() {
                        prop_assert_eq!(stream.0, BUSY);
                        prop_assert!(next.is_none_or(|next| next >= look.at + TICK));
                        prop_assert!(next.unwrap_or(end) <= look.at + CIRCLE);
                        rest = Duration::from_secs(1);
                        continue;
                    }
                    let asked = written.iter().any(|&(kind, at)| {
                        stream == (BUSY, kind) && look.at <= at && next.is_some_and(|it| at <= it)
                    });
                    if asked {
                        rest = Duration::from_secs(1);
                        continue;
                    }
                    // It rests for twice as long each time, and it isn't overdue either.
                    prop_assert!(next.is_none_or(|next| next >= look.at + rest), "{:?}", look);
                    prop_assert!(next.unwrap_or(end) <= look.at + rest + CIRCLE);
                    rest = (rest * 2).min(Duration::from_secs(60));
                }
            }
            for (kind, at) in written {
                let looks = driving.scans_of((BUSY, kind));
                let first = looks.iter().find(|look| look.at >= at).unwrap();
                prop_assert!(first.at <= at + CIRCLE);
            }
            driving.stop().await;
            Ok(())
        })?;
    }

    // Feature: quiet-scanners, Property 4: a stream with work has its turns at the very times at
    // which it has them when no stream rests, whatever is written into it or into others. In
    // between it is read only until two scans after a commit into it are over, and nothing
    // exceeds a round
    #[test]
    fn no_commit_moves_the_turn_of_a_busy_stream(
        busy in prop::collection::btree_set((0..12_u32, 0..3_usize), 1..6),
        waiting in 0..30_usize,
        commits in prop::collection::vec(
            (millis(0..1_500), prop::collection::btree_set((0..12_u32, 0..3_usize), 1..30)),
            1..8,
        ),
    ) {
        runtime().block_on(async {
            // Six or seven rounds go once over the ninety-six streams.
            const CIRCLE: Duration = Duration::from_millis(700);
            let named = |&(home, kind)| (ShardId(home), [SIGNAL, CANCEL, CALL][kind]);
            let mut runs = Vec::new();
            for rests in [true, false] {
                let mut driving = Driving::with_store(12, |store| {
                    if !rests {
                        store.wakes().never_rest();
                    }
                });
                for stream in &busy {
                    driving.write(named(stream), Duration::ZERO).await;
                    if named(stream).1 == CALL {
                        for _ in 0..waiting {
                            driving.write(named(stream), Duration::from_secs(3_600)).await;
                        }
                    }
                }
                let mut touched = Vec::new();
                for (quiet, streams) in &commits {
                    driving.go_on(*quiet).await;
                    for stream in streams {
                        driving.touch(named(stream)).await;
                        touched.push((named(stream), Instant::now()));
                    }
                }
                driving.go_on(CIRCLE * 2).await;
                for &(stream, at) in &touched {
                    let looks = driving.scans_of(stream);
                    let next = looks.iter().find(|look| look.at >= at).unwrap();
                    prop_assert!(next.at <= at + CIRCLE);
                }
                // A visit can have two pages.
                let mut rounds = BTreeMap::<_, BTreeSet<_>>::new();
                for look in driving.looks.iter().filter(|look| look.of_scan()) {
                    rounds.entry(look.at).or_default().insert(look.stream);
                }
                prop_assert!(rounds.values().all(|visits| visits.len() <= VISITS_PER_PASS));
                let begins: Vec<_> = rounds.into_keys().collect();
                prop_assert!(begins.windows(2).all(|two| two[1] - two[0] >= TICK));
                let since_start = |at: Instant| at - driving.start;
                let of_busy = busy.iter().map(|stream| {
                    let looks = driving.scans_of(named(stream));
                    let commits = touched.iter().filter(|(of, _)| *of == named(stream));
                    let commits = commits.map(|&(_, at)| since_start(at));
                    // The first rows were written at the start.
                    let commits: Vec<_> = commits.chain([Duration::ZERO]).collect();
                    let looks = looks.iter().map(|look| since_start(look.at));
                    (looks.collect::<Vec<_>>(), commits)
                });
                runs.push(of_busy.collect::<Vec<_>>());
                driving.stop().await;
            }
            // The rows that wait, two others, and a page that is cut off by the places. Twice,
            // and as much again for the rounds that have no room.
            let over = TICK * (waiting as u32 / 8 + 2) * 4;
            let never = runs.pop().unwrap();
            for ((looks, commits), (turns, _)) in runs.pop().unwrap().into_iter().zip(never) {
                prop_assert!(turns.iter().all(|turn| looks.contains(turn)));
                for look in looks {
                    let called = |at: &Duration| (*at..=*at + over).contains(&look);
                    prop_assert!(turns.contains(&look) || commits.iter().any(called));
                }
            }
            Ok(())
        })?;
    }
}

#[tokio::test(start_paused = true)]
async fn an_idle_minute_costs_one_look_for_each_stream() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let mut driving = Driving::new(32);
    // The rests have grown to a minute.
    driving.go_on(Duration::from_secs(70)).await;
    let before = loop_counts(&recorder, BackgroundLoopLabel::Outgoing);
    assert_eq!(before.looks, driving.looks.len());
    driving.go_on(Duration::from_secs(60)).await;
    let after = loop_counts(&recorder, BackgroundLoopLabel::Outgoing);
    assert_eq!(after.looks, driving.looks.len());
    assert_eq!(after.looks - before.looks, 256);
    assert_eq!(after.resting, 256);
    // It ends at once, although nothing is due for long.
    let stopped = Instant::now();
    driving.stop().await;
    assert_eq!(stopped.elapsed(), Duration::ZERO);
    assert_eq!(
        loop_counts(&recorder, BackgroundLoopLabel::Outgoing).resting,
        0
    );
}

#[tokio::test(start_paused = true)]
async fn a_commit_has_only_its_own_stream_read_and_at_once() {
    let mut driving = Driving::new(32);
    driving.go_on(Duration::from_millis(200_030)).await;
    let committed = Instant::now();
    let stream = (ShardId(3), SIGNAL);
    driving.write(stream, Duration::ZERO).await;
    let looks = driving.go_on(Duration::from_secs(1)).await;
    let [look] = looks[..] else {
        panic!("{looks:?}");
    };
    assert_eq!(
        (look.at, look.stream, look.rows),
        (committed, stream, Some(1))
    );
    assert_eq!(driving.attempts.try_recv().unwrap().0, committed);
    driving.stop().await;
}

// If no stream has work, a round brings nobody's turn forward, so it needs no distance from the
// last one. While one has work, the others are read with the next round, also those of its own
// home.
#[tokio::test(start_paused = true)]
async fn a_commit_waits_for_the_next_round_only_while_another_stream_has_work() {
    let [first, second, third] = [1, 2, 3].map(|home| (ShardId(home), SIGNAL));
    for works in [false, true] {
        let mut driving = Driving::new(32);
        driving.go_on(Duration::from_millis(200_030)).await;
        let committed = Instant::now();
        if works {
            driving.write((BUSY, SIGNAL), Duration::ZERO).await;
        } else {
            driving.touch((BUSY, SIGNAL)).await;
        }
        for (stream, later) in [(first, 30), (second, 30), (third, 270)] {
            driving.go_on(Duration::from_millis(later)).await;
            driving.touch(stream).await;
        }
        driving.touch((BUSY, CANCEL)).await;
        driving.go_on(Duration::from_millis(1_700)).await;
        let first_look = |stream| {
            let looks = driving.looks.iter();
            let mut looks = looks.filter(|look| look.stream == stream && look.at >= committed);
            looks.next().unwrap().at - committed
        };
        let expected = if works {
            [100, 100, 400, 400]
        } else {
            [30, 60, 330, 330]
        };
        assert_eq!(
            [first, second, third, (BUSY, CANCEL)].map(first_look),
            expected.map(Duration::from_millis),
            "another stream has work: {works}"
        );
        driving.stop().await;
    }
}

// The page was read before the commit, so it can't answer for it. The answer took long.
#[tokio::test(start_paused = true)]
async fn a_row_that_is_committed_during_a_look_leads_to_another() {
    for (committed, answered) in [(0, 0), (5, 90), (5, 150)] {
        let [committed, answered] = [committed, answered].map(Duration::from_millis);
        let mut driving = Driving::new(1);
        driving.go_on(Duration::from_secs(200)).await;
        let (read, answer) = driving.repo.pause(Point::OutgoingPageRead);
        let began = Instant::now();
        driving.touch((BUSY, SIGNAL)).await;
        read.await.unwrap();
        driving.go_on(committed).await;
        driving.write((BUSY, SIGNAL), Duration::ZERO).await;
        driving.go_on(answered - committed).await;
        answer.send(()).unwrap();
        driving.go_on(Duration::from_millis(50)).await;
        let looks = driving.looks.iter().filter(|look| look.at >= began);
        let looks: Vec<_> = looks.map(|look| (look.at - began, look.rows)).collect();
        assert_eq!(looks, [(Duration::ZERO, Some(0)), (answered, Some(1))]);
        driving.stop().await;
    }
}

// A round can take long. The next one counts from its beginning, and so does the one after
// that. A stream with work is never read twice within a tenth of a second.
#[tokio::test(start_paused = true)]
async fn rounds_keep_their_distance_after_a_slow_one() {
    for (answered, expected) in [(90, [100, 200, 300]), (150, [150, 250, 350])] {
        let mut driving = Driving::new(1);
        driving.go_on(Duration::from_secs(200)).await;
        driving.write((BUSY, SIGNAL), Duration::ZERO).await;
        driving.go_on(Duration::from_millis(250)).await;
        let (read, answer) = driving.repo.pause(Point::OutgoingPageRead);
        read.await.unwrap();
        let began = Instant::now();
        driving.go_on(Duration::from_millis(answered)).await;
        answer.send(()).unwrap();
        driving.go_on(Duration::from_millis(390 - answered)).await;
        let looks = driving.scans_of((BUSY, SIGNAL));
        let looks = looks.iter().filter(|look| look.at > began);
        let looks: Vec<_> = looks.map(|look| look.at - began).collect();
        assert_eq!(looks, expected.map(Duration::from_millis), "{answered} ms");
        driving.stop().await;
    }
}

/// Cancellations of one home, one more than fit into its places, and signals of several homes
/// that commits add later and whose attempts take 200 ms. Answers with the first attempts of
/// each home's rows of one kind.
///
/// Each home has four streams, and four homes make a round. The stream of the signals is the
/// first of its home in the first circle, so it is found empty. It is the last in the second.
async fn first_attempts(
    homes: u32,
    cancels: ShardId,
    signals: &[u32],
    written: Duration,
    rests: bool,
) -> BTreeMap<Named, Vec<Duration>> {
    let kinds = &[OperationKind::ExternalSignal, OperationKind::ExternalCancel];
    let mut driving = Driving::of_kinds(kinds, homes, |store| {
        if !rests {
            store.wakes().never_rest();
        }
    });
    driving.peer_answers(&[(SIGNAL, Answer::Hangs)]);
    for _ in 0..=MAX_PER_HOME {
        driving.write((cancels, CANCEL), Duration::ZERO).await;
    }
    driving.go_on(written).await;
    for home in signals {
        for _ in 0..MAX_PER_HOME {
            let stream = (ShardId(*home), SIGNAL);
            driving.write(stream, Duration::ZERO).await;
        }
    }
    driving.go_on(TICK * 2).await;
    driving.peer_answers(&[]);
    driving.go_on(Duration::from_secs(1)).await;

    let mut seen = BTreeSet::new();
    let mut attempts = BTreeMap::<_, Vec<_>>::new();
    while let Ok((at, work)) = driving.attempts.try_recv() {
        if seen.insert(work.key()) {
            let (home, kind) = work.stream();
            let kind = if kind == SIGNAL.into() {
                SIGNAL
            } else {
                CANCEL
            };
            let attempts = attempts.entry((home, kind)).or_default();
            attempts.push(at - driving.start);
        }
    }
    driving.stop().await;
    attempts
}

// A stream that wakes up can bring rows that take the places of a home for long, or the places
// of all homes. A row that has waited for its turn since before finds its place all the same,
// as if no stream had rested, and the others come no later than then either.
#[tokio::test(start_paused = true)]
async fn rows_that_wake_a_stream_take_no_place_from_a_stream_with_work() {
    // The ninth cancellation has its turn one circle after the first eight.
    let cases: [(u32, u32, &[u32], u64, u64); 3] = [
        // The home's own places. The round before that turn has reads left for its signals.
        (8, 4, &[4], 150, 300),
        (8, 4, &[0, 4], 150, 300),
        // Those of all homes. In the round before, two have their turn, and two don't.
        (12, 8, &[0, 1, 4, 5], 350, 500),
    ];
    for (homes, cancels, signals, written, ninth) in cases {
        let (cancels, written) = (ShardId(cancels), Duration::from_millis(written));
        let rested = first_attempts(homes, cancels, signals, written, true).await;
        let never = first_attempts(homes, cancels, signals, written, false).await;
        let ninth = Duration::from_millis(ninth);
        for attempts in [&rested, &never] {
            let attempts = &attempts[&(cancels, CANCEL)];
            assert_eq!(attempts[MAX_PER_HOME], ninth, "signals of {signals:?}");
        }
        assert_eq!(rested.len(), never.len());
        for (stream, never) in never {
            let rested = &rested[&stream];
            assert_eq!(rested.len(), never.len(), "{stream:?}");
            let mut both = rested.iter().zip(&never);
            assert!(both.all(|(rested, never)| rested <= never), "{stream:?}");
        }
    }
}

/// What came of [`a_home_with_work`], in milliseconds.
#[derive(Debug, PartialEq)]
struct AtWork {
    /// The first attempts to send the signals.
    signals: Vec<u128>,
    /// The first attempts of the cancellations.
    cancels: Vec<u128>,
    /// The first look at the stream of calls after each time that it woke up.
    calls: Vec<u128>,
}

/// The order comes to each home every 1.6 seconds, and to this one first at 3.2 and then at 4.8.
/// Its stream of signals has had work from the start. Before the first of these turns nine
/// cancellations are written there, whose attempts end after it, and then three more signals.
/// The stream of calls wakes up between the turns, when all places are free, and after the
/// second. If `fails`, it wakes up only then, and the store can't read the home's streams in
/// the second turn.
async fn a_home_with_work(rests: bool, fails: bool) -> AtWork {
    let mut driving = Driving::with_store(32, |store| {
        if !rests {
            store.wakes().never_rest();
        }
    });
    let start = driving.start + SETTLED;
    let at = |time| start + Duration::from_millis(time) - Instant::now();
    let first = driving.write((BUSY, SIGNAL), Duration::ZERO).await;
    driving.go_on(at(2_050)).await;
    driving.peer_answers(&[(CANCEL, Answer::Hangs)]);
    for _ in 0..=MAX_PER_HOME {
        driving.write((BUSY, CANCEL), Duration::ZERO).await;
    }
    driving.go_on(at(2_150)).await;
    // The first one is done, so that only the others are left for the turn.
    driving.clear(first).await;
    for _ in 0..3 {
        driving.write((BUSY, SIGNAL), Duration::ZERO).await;
    }
    driving.go_on(at(3_250)).await;
    driving.peer_answers(&[]);
    driving.go_on(at(3_350)).await;
    let mut wakes = vec![4_850];
    if !fails {
        wakes.insert(0, 3_350);
        driving.touch((BUSY, CALL)).await;
    }
    driving.go_on(at(4_750)).await;
    if fails {
        driving.repo.unlisted.lock().unwrap().insert(BUSY);
    }
    driving.go_on(at(4_850)).await;
    driving.repo.unlisted.lock().unwrap().clear();
    driving.touch((BUSY, CALL)).await;
    driving.go_on(at(6_450)).await;

    let mut seen = BTreeSet::new();
    let mut attempts = BTreeMap::<_, Vec<_>>::new();
    while let Ok((at, work)) = driving.attempts.try_recv() {
        let Key::Operation(id, ..) = work.key() else {
            panic!("{work:?}")
        };
        if id.source_run != first && seen.insert(work.key()) {
            let of_kind = attempts.entry(id.kind).or_default();
            of_kind.push((at - start).as_millis());
        }
    }
    let looks = driving.scans_of((BUSY, CALL));
    let first_look = |woken| {
        let woken = start + Duration::from_millis(woken);
        let look = looks.iter().find(|look| look.at >= woken).unwrap();
        (look.at - start).as_millis()
    };
    let calls = wakes.into_iter().map(first_look).collect();
    driving.stop().await;
    AtWork {
        signals: attempts.remove(&OperationKind::ExternalSignal).unwrap(),
        cancels: attempts.remove(&OperationKind::ExternalCancel).unwrap(),
        calls,
    }
}

// A stream that wakes up is read with the next round, although another one of its home has
// work. It gets six places at most, so that the other one finds two at its turn. Once a stream
// has left rows behind because the places ran out, none of its home is read out of turn until
// a turn of that stream leaves none behind.
#[tokio::test(start_paused = true)]
async fn a_read_out_of_turn_leaves_places_for_the_streams_in_the_order() {
    let never = a_home_with_work(false, false).await;
    let expected = AtWork {
        signals: vec![3_200; 3],
        cancels: [[3_200; 5].as_slice(), &[4_800; 4]].concat(),
        calls: vec![4_800, 6_400],
    };
    assert_eq!(never, expected);
    let rests = a_home_with_work(true, false).await;
    let expected = AtWork {
        signals: vec![3_200, 3_200, 4_800],
        cancels: [[2_100; 6].as_slice(), &[4_800; 3]].concat(),
        calls: vec![4_800, 4_900],
    };
    assert_eq!(rests, expected);
    // A turn without an answer of the store doesn't show that nothing is left.
    let rests = a_home_with_work(true, true).await;
    assert_eq!(rests.calls, [6_400]);
}

// A stream that has just as many rows as it finds places isn't short of them. With one row more
// it is, and the other streams of its home wait for their turn, which is at 3.2 seconds.
#[tokio::test(start_paused = true)]
async fn a_stream_that_leaves_no_row_behind_holds_up_no_other() {
    for (rows, read) in [(EARLY_PER_HOME, 2_200), (EARLY_PER_HOME + 1, 3_200)] {
        let mut driving = Driving::new(32);
        driving.write((BUSY, SIGNAL), Duration::ZERO).await;
        driving.go_on(SETTLED + Duration::from_millis(2_050)).await;
        for _ in 0..rows {
            driving.write((BUSY, CANCEL), Duration::ZERO).await;
        }
        driving.go_on(TICK).await;
        let woken = Instant::now();
        driving.touch((BUSY, CALL)).await;
        driving.go_on(Duration::from_millis(1_100)).await;
        let looks = driving.scans_of((BUSY, CALL));
        let look = looks.iter().find(|look| look.at >= woken).unwrap();
        let at = (look.at - driving.start - SETTLED).as_millis();
        assert_eq!(at, read, "{rows} rows");
        driving.stop().await;
    }
}

// One commit after the other, and only then a round. The first stream takes every place of its
// home, so the second would find none. It isn't read, and so it needn't wait for its turn.
#[tokio::test(start_paused = true)]
async fn a_stream_whose_home_is_full_is_read_with_the_next_round() {
    let mut driving = Driving::new(32);
    driving.go_on(Duration::from_millis(200_030)).await;
    let committed = Instant::now();
    for _ in 0..MAX_PER_HOME {
        driving.write((BUSY, CANCEL), Duration::ZERO).await;
    }
    driving.touch((BUSY, CALL)).await;
    driving.go_on(Duration::from_millis(1_700)).await;
    let first_look = |stream| {
        let looks = driving.scans_of(stream);
        let look = looks.into_iter().find(|look| look.at >= committed);
        look.map(|look| (look.at - committed, look.rows)).unwrap()
    };
    let looks = [CANCEL, CALL].map(|kind| first_look((BUSY, kind)));
    let expected = [(Duration::ZERO, Some(MAX_PER_HOME)), (TICK, Some(0))];
    assert_eq!(looks, expected);
    driving.stop().await;
}

// Announced work and reads out of turn have six places of a home together. Otherwise the two
// could fill it, and a stream would find no place at its turn.
#[tokio::test(start_paused = true)]
async fn announced_work_and_a_read_out_of_turn_share_their_places() {
    let mut driving = Driving::new(32);
    let first = driving.write((BUSY, SIGNAL), Duration::ZERO).await;
    driving.go_on(SETTLED + Duration::from_millis(2_050)).await;
    driving.peer_answers(&[(CANCEL, Answer::Hangs)]);
    for _ in 0..4 {
        driving.write((BUSY, CANCEL), Duration::ZERO).await;
    }
    driving.go_on(TICK).await;
    let kind = OperationKind::ExternalCancel;
    let cancel = |event| announced::operation(BUSY, kind, event, &*driving.clock);
    driving.announced.add((1..=100).map(cancel).collect());
    for _ in 0..3 {
        driving.write((BUSY, SIGNAL), Duration::ZERO).await;
    }
    driving.clear(first).await;
    // The next turn of the home is at 3.2 seconds.
    driving.go_on(Duration::from_millis(1_100)).await;
    let mut attempts = Vec::new();
    while let Ok((at, work)) = driving.attempts.try_recv() {
        let Key::Operation(id, ..) = work.key() else {
            panic!("{work:?}")
        };
        if id.source_run != first {
            attempts.push((id.kind, (at - driving.start - SETTLED).as_millis()));
        }
    }
    let kinds = [[kind; 6].as_slice(), &[OperationKind::ExternalSignal; 2]].concat();
    let times = [2_100, 2_100, 2_100, 2_100, 2_150, 2_150, 3_200, 3_200];
    assert_eq!(attempts, kinds.into_iter().zip(times).collect::<Vec<_>>());
    driving.stop().await;
}

// A call that is due only in an hour keeps its stream at work, and the order comes to it every
// 1.6 seconds. What a commit adds goes with the next round, wherever that turn is.
#[tokio::test(start_paused = true)]
async fn what_a_commit_adds_to_a_stream_with_work_goes_with_the_next_round() {
    let mut driving = Driving::new(32);
    let hour = Duration::from_secs(3_600);
    driving.write((BUSY, CALL), hour).await;
    driving.go_on(SETTLED).await;
    let mut longest = Duration::ZERO;
    for nth in 0..40 {
        // Each comes at another time between two ticks.
        driving.go_on(Duration::from_millis(300 + nth * 7)).await;
        let written = Instant::now();
        let run = driving.write((BUSY, CALL), Duration::ZERO).await;
        let found = driving.attempt_for(run).await - written;
        assert!(found <= TICK, "{found:?}");
        longest = longest.max(found);
        driving.clear(run).await;
    }
    assert!(longest > TICK / 2, "{longest:?}");
    driving.stop().await;
}

// A commit writes eight calls into a stream that has work, and another one writes two rows into
// a second stream of its home. The next round sends six rows of the ten. So the second stream
// finds two places at its turn, although no attempt ends.
#[tokio::test(start_paused = true)]
async fn a_stream_with_work_takes_only_the_early_places_before_its_turn() {
    let mut driving = Driving::new(32);
    let hour = Duration::from_secs(3_600);
    driving.write((BUSY, CALL), hour).await;
    driving.go_on(SETTLED + Duration::from_millis(2_050)).await;
    driving.peer_answers(&[(CALL, Answer::Hangs), (CANCEL, Answer::Hangs)]);
    for _ in 0..MAX_PER_HOME {
        driving.write((BUSY, CALL), Duration::ZERO).await;
    }
    driving.go_on(Duration::from_millis(10)).await;
    driving.write_rows((BUSY, CANCEL), 2, Duration::ZERO).await;
    // The next turn of the home is at 3.2 seconds.
    driving.go_on(Duration::from_millis(1_200)).await;
    let mut cancels = 0;
    let mut times = Vec::new();
    while let Ok((at, work)) = driving.attempts.try_recv() {
        cancels += usize::from(work.stream().1 == CANCEL.into());
        times.push((at - driving.start - SETTLED).as_millis());
    }
    let expected = [[2_100; EARLY_PER_HOME].as_slice(), &[3_200; 2]].concat();
    assert_eq!((times, cancels), (expected, 2));
    driving.stop().await;
}

/// When the order comes to [`BUSY`] in [`before_an_older_row`], in milliseconds after
/// [`SETTLED`].
const ITS_TURN: u64 = 3_200;

impl Driving {
    /// Go on until so many milliseconds after [`SETTLED`].
    async fn until(&mut self, millis: u64) {
        let at = self.start + SETTLED + Duration::from_millis(millis);
        self.go_on(at - Instant::now()).await;
    }

    /// Commit four signals that the peer refuses, and later four more of the same run that it
    /// doesn't answer. The stream then has four rows to pass over before those.
    async fn write_behind_failed(&self, runs: &mut BTreeMap<ShardId, RunKey>, home: ShardId) {
        let Some(run) = runs.remove(&home) else {
            let run = self.write_rows((home, SIGNAL), 4, Duration::ZERO).await;
            runs.insert(home, run);
            return;
        };
        change(&self.repo, &*self.clock, run, "adds".into(), |state| {
            (104..108).for_each(|event| insert(state, event));
            state.pending_external_cancels.clear();
        })
        .await;
    }

    /// When the attempts of each stream began, in milliseconds after [`SETTLED`].
    fn attempts_after(&mut self, millis: u64) -> Vec<(StreamKind, u64)> {
        let settled = self.start + SETTLED;
        let attempts = std::iter::from_fn(|| self.attempts.try_recv().ok());
        attempts
            .map(|(at, work)| (work.stream().1, (at - settled).as_millis() as u64))
            .filter(|(_, at)| *at >= millis)
            .collect()
    }
}

/// A node of 32 homes. Shortly before the turn of [`BUSY`] another process writes a call there,
/// so that only the order finds it. The peer refuses signals until then, and afterwards it
/// answers nothing.
async fn before_an_older_row(failed: &[ShardId]) -> (Driving, BTreeMap<ShardId, RunKey>) {
    let mut driving = Driving::new(32);
    // It is due in an hour, so its stream never rests.
    let hour = Duration::from_secs(3_600);
    driving.write((BUSY, CALL), hour).await;
    driving.until(2_250).await;
    let mut runs = BTreeMap::new();
    for home in failed {
        driving.write_behind_failed(&mut runs, *home).await;
    }
    driving.until(3_050).await;
    driving.peer_answers(&[SIGNAL, CANCEL, CALL].map(|kind| (kind, Answer::Hangs)));
    driving.write_untold((BUSY, CALL)).await;
    (driving, runs)
}

// Eight homes are read before their turns, and each has four rows to pass over. Only the first
// pages of the round fit, and one of the second. What the others leave is read later, and a row
// that waits for the order finds its place in the next round.
#[tokio::test(start_paused = true)]
async fn second_pages_before_their_turn_leave_places_for_the_order() {
    let homes: Vec<_> = (8..16).map(ShardId).collect();
    let (mut driving, mut runs) = before_an_older_row(&homes).await;
    for home in &homes {
        driving.write_behind_failed(&mut runs, *home).await;
    }
    driving.until(ITS_TURN + 50).await;
    let attempts = driving.attempts_after(3_050);
    let signals = attempts.iter().filter(|(kind, _)| *kind == SIGNAL.into());
    assert_eq!(signals.count(), 2 * homes.len() + 2, "{attempts:?}");
    assert_eq!(attempts.last(), Some(&(CALL.into(), ITS_TURN)));

    driving.peer_answers(&[SIGNAL, CALL].map(|kind| (kind, Answer::Settles)));
    driving.until(ITS_TURN + 250).await;
    let attempts = driving.attempts_after(ITS_TURN + 50);
    assert_eq!(attempts.len(), 4 * homes.len() - (2 * homes.len() + 2));
    driving.stop().await;
}

// Three homes at rest wake up, and each has as many rows as places. That is all there is for
// work before its turn, so announced work waits, and a row that waits for the order doesn't.
#[tokio::test(start_paused = true)]
async fn homes_that_wake_up_and_announced_work_leave_places_for_the_order() {
    let (mut driving, _) = before_an_older_row(&[]).await;
    for home in [8, 9, 10].map(ShardId) {
        let rows = MAX_PER_HOME;
        driving
            .write_rows((home, SIGNAL), rows, Duration::ZERO)
            .await;
    }
    driving.until(3_150).await;
    let kind = OperationKind::ExternalCancel;
    let cancel = |home| announced::operation(ShardId(home), kind, 100, &*driving.clock);
    driving.announced.add((11..31).map(cancel).collect());
    driving.until(ITS_TURN + 50).await;
    let attempts = driving.attempts_after(3_050);
    let mut expected = vec![(SIGNAL.into(), 3_100); EARLY_IN_FLIGHT];
    expected.push((CALL.into(), ITS_TURN));
    assert_eq!(attempts, expected);

    driving.peer_answers(&[(SIGNAL, Answer::Settles), (CANCEL, Answer::Hangs)]);
    driving.until(ITS_TURN + 60).await;
    let attempts = driving.attempts_after(ITS_TURN + 50);
    assert_eq!(attempts, [(CANCEL.into(), ITS_TURN + 50); 20]);
    driving.stop().await;
}

// Nobody has work as the round begins, and four homes wake up. Six rows of the first are
// announced, so its first page has only rows whose attempts are under way. What the others take
// meanwhile counts for its second page, too. Two places more are taken in another home.
#[tokio::test(start_paused = true)]
async fn homes_that_wake_up_together_leave_places_for_the_order() {
    let mut driving = Driving::new(32);
    driving.go_on(SETTLED).await;
    driving.peer_answers(&[(SIGNAL, Answer::Hangs), (CANCEL, Answer::Hangs)]);
    // The round is still under way while these commits come, so it finds them all.
    let (read, answer) = driving.repo.pause(Point::OutgoingPageRead);
    driving.touch((BUSY, CALL)).await;
    read.await.unwrap();
    let announced = |home, kind, event, run| {
        let mut work = announced::operation(home, kind, event, &*driving.clock);
        if let (Work::Operation(row), Some(run)) = (&mut work, run) {
            row.incarnation.key.source_run = run;
        }
        work
    };
    let cancel = |event| announced(ShardId(12), OperationKind::ExternalCancel, event, None);
    driving.announced.add((0..2).map(cancel).collect());
    for (home, rows) in [(8, 8), (9, 9), (10, 8), (11, 8)] {
        let home = ShardId(home);
        let run = driving
            .write_rows((home, SIGNAL), rows, Duration::ZERO)
            .await;
        if home == ShardId(8) {
            let kind = OperationKind::ExternalSignal;
            let signal = |event| announced(home, kind, event, Some(run));
            driving.announced.add((100..106).map(signal).collect());
        }
    }
    answer.send(()).unwrap();
    // The turns of the four homes are at 400 and 500 ms.
    driving.until(350).await;
    let early = driving.attempts_after(0);
    assert_eq!(early.len(), EARLY_IN_FLIGHT, "{early:?}");
    driving.until(550).await;
    let in_turn = driving.attempts_after(0).into_iter().map(|(_, at)| at);
    let expected = [[400; 2].as_slice(), &[500; 6]].concat();
    assert_eq!(in_turn.collect::<Vec<_>>(), expected);
    driving.stop().await;
}

// All streams rest, and announced work has the places that are for work before its turn. A
// round could read nothing out of turn then, so a commit brings none forward. Otherwise one
// would follow the other until the order has come to the stream. Once there is room, the commit
// waits no longer.
#[tokio::test(start_paused = true)]
async fn a_commit_brings_a_round_forward_only_if_that_has_room() {
    // When the announced attempts end, and when the row is tried. The turn is at 400 ms.
    for (end, tried) in [(70, 70), (450, 400)] {
        let mut driving = Driving::new(32);
        driving.go_on(SETTLED + Duration::from_millis(50)).await;
        driving.peer_answers(&[(SIGNAL, Answer::Settles), (CANCEL, Answer::Hangs)]);
        let kind = OperationKind::ExternalCancel;
        let cancels = (0..EARLY_IN_FLIGHT as i64).map(|nth| {
            let home = ShardId(28 + nth as u32 % 4);
            announced::operation(home, kind, nth, &*driving.clock)
        });
        driving.announced.add(cancels.collect());
        driving.until(60).await;
        assert_eq!(driving.attempts_after(0).len(), EARLY_IN_FLIGHT);
        driving.write((ShardId(8), SIGNAL), Duration::ZERO).await;
        driving.until(end).await;
        driving.peer_answers(&[(SIGNAL, Answer::Settles)]);
        driving.until(500).await;
        assert_eq!(driving.attempts_after(0), [(SIGNAL.into(), tried)]);
        driving.stop().await;
    }
}

// The store answers the first page of a visit and not the second. As after any failure the
// stream then has its turns only, and the first of them reads the rest.
#[tokio::test(start_paused = true)]
async fn after_a_second_page_that_failed_a_stream_waits_for_its_turn() {
    let home = ShardId(8);
    let (mut driving, mut runs) = before_an_older_row(&[home]).await;
    let (read, answer) = driving.repo.pause(Point::OutgoingPageRead);
    driving.write_behind_failed(&mut runs, home).await;
    read.await.unwrap();
    *driving.repo.fail.lock().unwrap() = Some(Point::OutgoingPageRead);
    answer.send(()).unwrap();
    let began = Instant::now();
    // The turn of the home is at 3.6 seconds.
    driving.until(3_650).await;
    assert!(driving.repo.fail.lock().unwrap().is_none());
    let pages = driving.pages_since(began, (home, SIGNAL));
    assert_eq!(pages, [(0, Some(6)), (0, Some(2)), (500, Some(2))]);
    driving.stop().await;
}

// Commits write into more streams than a round can read. The one that was written into first is
// read first, whether it rests or has work, and however long ago the others were read.
#[tokio::test(start_paused = true)]
async fn of_the_streams_that_commits_write_into_the_first_is_read_first() {
    for first in [(BUSY, CANCEL), (ShardId(31), CALL)] {
        let mut driving = Driving::new(32);
        let hour = Duration::from_secs(3_600);
        let with_work = (12..32).map(|home| (ShardId(home), CALL));
        for stream in with_work.clone() {
            driving.write(stream, hour).await;
        }
        // The turns of the last homes have just been.
        driving.go_on(SETTLED + Duration::from_millis(10)).await;
        let written = Instant::now();
        driving.touch(first).await;
        driving.go_on(Duration::from_millis(10)).await;
        for stream in with_work.clone().filter(|stream| *stream != first) {
            driving.touch(stream).await;
        }
        driving.go_on(TICK).await;
        assert!(!driving.pages_since(written, first).is_empty(), "{first:?}");
        let read = with_work.filter(|it| !driving.pages_since(written, *it).is_empty());
        assert!(read.count() < 20, "{first:?}");
        driving.stop().await;
    }
}

// A stream with work that commits write into waits since the commit, or since its last visit if
// that was later. Otherwise it would come before all others until its scan is over.
#[tokio::test(start_paused = true)]
async fn a_stream_with_work_waits_since_the_commit_or_its_last_visit() {
    let last = Instant::now();
    let moment = Duration::from_millis(30);
    let mut scan = StreamScan::new(1, CALL.into());
    scan.times.busy(last);
    assert_eq!(scan.waits_out_of_turn(last + TICK, TICK), None);
    for (named, since) in [(last - moment, last), (last + moment, last + moment)] {
        scan.named = Some(named);
        assert_eq!(scan.waits_out_of_turn(last + TICK, TICK), Some(since));
        assert_eq!(scan.waits_out_of_turn(last + TICK - moment, TICK), None);
    }
}

/// How many calls wait in a long stream. They take five pages.
const LONG: usize = 40;

/// How many visits a commit into a long stream can cost. At most five pages are left of the
/// scan under way, and the next one takes six because of the new row.
const TWO_SCANS: u32 = 5 + 6;

impl Driving {
    /// Commit calls that are due in an hour, so that the stream never rests.
    async fn fill(&self, (home, stream): Named) {
        assert_eq!(stream, CALL);
        for _ in 0..LONG {
            self.write((home, CALL), Duration::from_secs(3_600)).await;
        }
    }

    /// When the next attempt for a row of `run` begins.
    async fn attempt_for(&mut self, run: RunKey) -> Instant {
        loop {
            let (at, work) = self.attempts.recv().await.unwrap();
            if matches!(work.key(), Key::Operation(row, ..) if row.source_run == run) {
                return at;
            }
        }
    }

    /// How long after `began` the stream was visited. The second page of a visit that has
    /// passed over rows comes at the same time.
    fn visits_since(&self, began: Instant, stream: Named) -> Vec<Duration> {
        let mut pages = self.pages_since(began, stream);
        pages.dedup_by_key(|page| page.0);
        let pages = pages.into_iter();
        pages
            .map(|page| Duration::from_millis(page.0 as u64))
            .collect()
    }
}

fn distances(visits: &[Duration]) -> impl Iterator<Item = Duration> {
    visits.windows(2).map(|two| two[1] - two[0])
}

// After a commit a long stream is visited in each round until a scan that began after the
// commit has ended. So the row is found wherever it lies. Then the stream has its turns only,
// and at none of these times is a row passed over or read twice.
#[tokio::test(start_paused = true)]
async fn a_commit_has_a_long_stream_read_until_the_next_scan_has_ended() {
    let mut driving = Driving::new(32);
    driving.fill((BUSY, CALL)).await;
    driving.go_on(SETTLED).await;
    for nth in 0..20 {
        driving
            .go_on(Duration::from_millis(3_000 + nth * 170))
            .await;
        let written = Instant::now();
        let run = driving.write((BUSY, CALL), Duration::ZERO).await;
        let found = driving.attempt_for(run).await - written;
        assert!(found <= TICK * TWO_SCANS, "{found:?}");
        driving.go_on(TURN * 4).await;
        let visits = driving.visits_since(written, (BUSY, CALL));
        assert!(visits[0] <= TICK, "{visits:?}");
        let quick = distances(&visits).take_while(|it| *it == TICK).count() + 1;
        // One of the visits can be the stream's turn.
        assert!(quick <= TWO_SCANS as usize + 1, "{visits:?}");
        let turns: Vec<_> = distances(&visits[quick..]).collect();
        assert!(turns.len() >= 2, "{visits:?}");
        assert!(turns.iter().all(|it| *it >= TURN - TICK * 2), "{visits:?}");
        driving.clear(run).await;
    }
    let mut scans = vec![0];
    for page in driving.scans_of((BUSY, CALL)) {
        if page.new_bound {
            scans.push(0);
        }
        *scans.last_mut().unwrap() += page.rows.unwrap();
    }
    // The first one began while the calls were written, and the last one goes on. During one a
    // new call can go and the next one come.
    let whole = &scans[2..scans.len() - 1];
    let every_row = LONG..=LONG + 2;
    assert!(whole.iter().all(|it| every_row.contains(it)), "{scans:?}");
    driving.stop().await;
}

// Commits write into long streams all the time, so each scan asks for another one. That gives
// such a stream one visit a round and no more. A row of another stream in the same home goes
// with the next round, or with the one after that if there are more long streams than visits.
// A stream that nobody writes into keeps its turns.
#[tokio::test(start_paused = true)]
async fn a_long_stream_that_is_written_all_the_time_holds_up_no_other() {
    for (long, rounds) in [(1, 1), (20, 2)] {
        let mut driving = Driving::new(32);
        let quiet = (ShardId(30), CALL);
        driving.write(quiet, Duration::from_secs(3_600)).await;
        let long: Vec<_> = (0..long).map(|home| (ShardId(home), CALL)).collect();
        for stream in &long {
            driving.fill(*stream).await;
        }
        driving.go_on(SETTLED).await;
        driving.peer_answers(&[(CANCEL, Answer::Settles)]);
        let began = Instant::now();
        for nth in 0..200 {
            for stream in &long {
                driving.touch(*stream).await;
            }
            // Ten rows, each at another time between two ticks and of the circle.
            let rare = nth % 20 == 10;
            let written = Instant::now();
            if rare {
                let run = driving.write((BUSY, CANCEL), Duration::ZERO).await;
                let sent = driving.attempt_for(run).await - written;
                assert!(sent <= TICK * rounds, "{} long: {sent:?}", long.len());
            }
            driving.go_on(Duration::from_millis(47)).await;
        }
        for stream in &long {
            let visits = driving.visits_since(began, *stream);
            assert!(distances(&visits).all(|it| it >= TICK), "{visits:?}");
            // With twenty of them there are places for sixteen in a round, less one or two
            // for turns.
            assert!(visits.len() >= 200 * 47 / 100 / rounds as usize - 5);
        }
        let turns = driving.visits_since(began, quiet);
        assert!(turns.len() >= 5, "{turns:?}");
        assert!(distances(&turns).all(|it| (TURN - TICK * 2..=TURN).contains(&it)));
        driving.stop().await;
    }
}

// The store doesn't answer for a while, or the home has no free place. Then the stream has its
// turns only, whatever commits ask for, and no round comes sooner. Once it can be read again,
// it is, in each round until a whole scan has ended, although no commit has asked again.
#[tokio::test(start_paused = true)]
async fn what_a_commit_asked_for_outlasts_a_failure_and_a_full_home() {
    for fails in [true, false] {
        let mut driving = Driving::new(32);
        let quiet = (ShardId(30), CALL);
        driving.write(quiet, Duration::from_secs(3_600)).await;
        driving.fill((BUSY, CALL)).await;
        driving.go_on(SETTLED + Duration::from_millis(330)).await;
        driving.peer_answers(&[(SIGNAL, Answer::Hangs)]);
        if fails {
            driving.repo.unlisted.lock().unwrap().insert(BUSY);
        } else {
            let places = MAX_PER_HOME;
            driving
                .write_rows((BUSY, SIGNAL), places, Duration::ZERO)
                .await;
            driving.go_on(TURN * 2).await;
        }
        let began = Instant::now();
        let run = driving.write((BUSY, CALL), Duration::ZERO).await;
        for _ in 0..40 {
            driving.touch((BUSY, CALL)).await;
            driving.go_on(Duration::from_millis(47)).await;
        }
        driving.go_on(TURN * 2).await;
        let visits = driving.visits_since(began, (BUSY, CALL));
        if fails {
            // The first one is out of turn, and nobody knew yet.
            assert!(visits[0] <= TICK && visits.len() <= 5, "{visits:?}");
        } else {
            assert!(visits.is_empty(), "{visits:?}");
        }
        let turns = driving.visits_since(began, quiet);
        assert!(
            distances(&turns).all(|it| it >= TURN - TICK * 2),
            "{turns:?}"
        );

        let over = Instant::now();
        driving.repo.unlisted.lock().unwrap().clear();
        driving.peer_answers(&[(SIGNAL, Answer::Settles)]);
        let within = TURN + TICK * TWO_SCANS;
        driving.go_on(within).await;
        let visits = driving.visits_since(over, (BUSY, CALL));
        assert!(visits.len() >= 6, "{visits:?}");
        let found = driving.attempt_for(run).await - over;
        assert!(found <= within, "{found:?}");
        driving.stop().await;
    }
}

// Once the last scan has ended and found nothing, the stream rests, although commits wrote into
// it while the one before went on.
#[tokio::test(start_paused = true)]
async fn a_long_stream_rests_once_it_is_empty() {
    let mut driving = Driving::new(32);
    let hour = Duration::from_secs(3_600);
    let mut runs = Vec::new();
    for _ in 0..LONG {
        runs.push(driving.write((BUSY, CALL), hour).await);
    }
    driving.go_on(SETTLED).await;
    driving.touch((BUSY, CALL)).await;
    driving.go_on(TICK * 2).await;
    for run in runs {
        driving.clear(run).await;
    }
    let cleared = Instant::now();
    driving.go_on(Duration::from_secs(20)).await;
    let looks = driving.scans_of((BUSY, CALL)).into_iter();
    let mut looks = looks.filter(|look| look.at >= cleared);
    let empty = looks.find(|look| look.empty_stream()).unwrap().at;
    assert!(empty - cleared <= TICK * 2, "{:?}", empty - cleared);
    let visits = driving.visits_since(empty, (BUSY, CALL));
    assert_eq!(visits, at_rest(empty.elapsed()));
    driving.stop().await;
}

// Rounds follow each other 10 ms apart for a backlog. A stream of another home has work, and
// commits write into it all the time. It isn't read more often for them than on the ticks.
#[tokio::test(start_paused = true)]
async fn a_backlog_doesnt_make_reads_out_of_turn_more_frequent() {
    let mut driving = Driving::new(32);
    let hour = Duration::from_secs(3_600);
    driving.write((BUSY, CALL), hour).await;
    driving.go_on(SETTLED).await;
    driving.peer_answers(&[(SIGNAL, Answer::Settles)]);
    let backlog = (ShardId(20), SIGNAL);
    let began = Instant::now();
    driving.write_rows(backlog, 100, Duration::ZERO).await;
    for _ in 0..150 {
        driving.touch((BUSY, CALL)).await;
        driving.go_on(Duration::from_millis(10)).await;
    }
    let pages = driving.pages_since(began, backlog);
    assert!(pages.iter().all(|page| page.1 == Some(8)), "{pages:?}");
    assert!(pages.len() >= 10, "{pages:?}");
    // One page in each tenth of a second, and one more at each turn, 160 ms apart.
    let looks = driving.pages_since(began, (BUSY, CALL)).len();
    assert!((15..=15 + 10).contains(&looks), "{looks}");
    driving.stop().await;
}

// Commits add rows to two streams of a home all the time, and an attempt takes 100 ms, about as
// long as a round. With a pair of rows each 110 ms the home has places for what two rounds find,
// so each row goes with the next one. With a pair each 40 or 20 ms a round finds up to three
// pairs or five. Once two rounds find more than eight rows, the home is read in turn only and
// falls behind. Neither stream keeps the other from its attempts then, nor a third one, whose
// rows only the order comes to because the driver isn't told of them.
#[tokio::test(start_paused = true)]
async fn streams_that_are_written_all_the_time_keep_none_from_its_turn() {
    for apart in [110, 40, 20] {
        let mut driving = Driving::new(32);
        // It is due in an hour, so its stream never rests.
        let hour = Duration::from_secs(3_600);
        driving.write((BUSY, CALL), hour).await;
        driving.go_on(SETTLED).await;
        let takes = Duration::from_millis(100);
        driving.peer_answers(&[(SIGNAL, Answer::Held), (CANCEL, Answer::Held)]);
        let began = Instant::now();
        let mut written = BTreeMap::new();
        while began.elapsed() < Duration::from_secs(20) {
            for stream in [SIGNAL, CANCEL] {
                let run = driving.write((BUSY, stream), Duration::ZERO).await;
                written.insert(run, (stream, Instant::now()));
            }
            // Every three seconds, but at another time of the circle.
            if began.elapsed().as_millis() % 3_000 < apart {
                let run = driving.write_untold((BUSY, CALL)).await;
                written.insert(run, (CALL, Instant::now()));
            }
            let apart = Duration::from_millis(apart as u64);
            driving.go_on_and_let_go(apart, takes).await;
        }
        driving.go_on_and_let_go(TURN * 3, takes).await;
        // For each stream when its last attempt began, the longest pause between two, and the
        // longest that a row had to wait for its attempt.
        let mut seen = BTreeMap::new();
        while let Ok((at, work)) = driving.attempts.try_recv() {
            let Key::Operation(row, ..) = work.key() else {
                panic!("{work:?}")
            };
            if let Some((stream, since)) = written.remove(&row.source_run) {
                let nothing = (began, Duration::ZERO, Duration::ZERO);
                let (last, pause, wait) = seen.entry(stream).or_insert(nothing);
                *pause = at.duration_since(*last).max(*pause);
                *wait = at.duration_since(since).max(*wait);
                *last = at;
            }
        }
        assert!(written.values().all(|(stream, _)| *stream != CALL));
        assert!(seen[&CALL].2 <= TURN * 3, "{apart} ms: {seen:?}");
        for stream in [SIGNAL, CANCEL] {
            let (_, pause, wait) = seen[&stream];
            assert!(pause <= TURN * 3, "{apart} ms: {stream:?} {seen:?}");
            assert!(apart < 100 || wait <= TICK, "{stream:?} {seen:?}");
        }
        driving.stop().await;
    }
}

// A stream with more rows than places goes on once the attempts for the last ones have settled.
// The order comes to it as always, but the rounds don't wait for the tick. They keep a distance,
// although the attempts end at once, and the tick is back as soon as the rest of the rows fits.
#[tokio::test(start_paused = true)]
async fn a_backlog_goes_on_without_the_tick() {
    // A home begins with another kind in each circle. So with many homes a stream can have its
    // turn a round sooner or later than after the sixteen that go once over all of them.
    for (homes, rounds) in [(1, 1..=1), (2, 1..=1), (32, 15..=17)] {
        let mut driving = Driving::new(homes);
        driving.peer_answers(&[(SIGNAL, Answer::Settles)]);
        driving.go_on(SETTLED).await;
        let began = Instant::now();
        let stream = (BUSY, SIGNAL);
        driving.write_rows(stream, 100, Duration::ZERO).await;
        let last = CLOSEST * 12 * *rounds.end();
        driving.go_on(last + TICK * (2 * rounds.end() + 5)).await;
        let pages = driving.pages_since(began, stream);
        let (times, rows): (Vec<_>, Vec<_>) = pages.into_iter().unzip();
        let expected = [[Some(8); 12].as_slice(), &[Some(4), Some(0), Some(0)]].concat();
        assert_eq!(rows, expected, "{homes} homes");
        let mut turns = times.windows(2).map(|two| two[1] - two[0]);
        let after = |distance: Duration| {
            let [first, last] = [rounds.start(), rounds.end()];
            (distance * *first).as_millis()..=(distance * *last).as_millis()
        };
        // The first page was out of turn, so the next can come at any time in a circle.
        assert!(turns.next().unwrap() <= *after(CLOSEST).end(), "{times:?}");
        let mut quick = turns.by_ref().take(11);
        assert!(quick.all(|it| after(CLOSEST).contains(&it)), "{times:?}");
        assert!(turns.all(|it| after(TICK).contains(&it)), "{times:?}");
        let mut attempts = BTreeSet::new();
        while let Ok((_, work)) = driving.attempts.try_recv() {
            assert!(attempts.insert(work.key()), "{work:?} was sent twice");
        }
        assert_eq!(attempts.len(), 100);
        driving.stop().await;
    }
}

// The attempts of a home hold its places and don't end, or they are refused at once. More of
// its rows are left, but no round comes sooner for them, whatever other homes send meanwhile.
// Once an attempt has settled, the next page doesn't wait for the tick.
#[tokio::test(start_paused = true)]
async fn a_backlog_whose_peer_doesnt_answer_keeps_to_the_tick() {
    let other = ShardId(1);
    for hangs in [true, false] {
        let mut driving = Driving::new(2);
        // It is due in an hour. Until then each round reads its stream.
        driving
            .write((other, CALL), Duration::from_secs(3_600))
            .await;
        driving.go_on(SETTLED + Duration::from_millis(50)).await;
        let settles = (CANCEL, Answer::Settles);
        let answers: &[_] = if hangs {
            &[settles, (SIGNAL, Answer::Hangs)]
        } else {
            &[settles]
        };
        driving.peer_answers(answers);
        let began = Instant::now();
        driving.write_rows((BUSY, SIGNAL), 40, Duration::ZERO).await;
        for _ in 0..20 {
            driving.write((other, CANCEL), Duration::ZERO).await;
            driving.go_on(Duration::from_millis(35)).await;
        }
        let rounds = driving.pages_since(began, (other, CALL));
        let rounds: Vec<_> = rounds.into_iter().map(|(at, _)| at).collect();
        assert_eq!(rounds, [50, 150, 250, 350, 450, 550, 650], "hangs: {hangs}");
        let pages = driving.pages_since(began, (BUSY, SIGNAL));
        let expected: &[_] = if hangs {
            &[50]
        } else {
            &[50, 150, 250, 350, 450]
        };
        let pages: Vec<_> = pages.into_iter().take(5).map(|(at, _)| at).collect();
        assert_eq!(pages, expected, "hangs: {hangs}");

        if hangs {
            let settled = Instant::now();
            driving.peer_answers(&[settles, (SIGNAL, Answer::Settles)]);
            driving.go_on(Duration::from_millis(35)).await;
            let pages = driving.pages_since(settled, (BUSY, SIGNAL));
            let expected = [(0, Some(8)), (10, Some(8)), (20, Some(8)), (30, Some(8))];
            assert_eq!(pages, expected);
        }
        driving.stop().await;
    }
}

// All homes together have no place left, and the last one has some of its own. So it can go on
// once an attempt of any home has settled.
#[tokio::test(start_paused = true)]
async fn a_backlog_takes_the_place_that_another_home_leaves() {
    let mut driving = Driving::new(5);
    driving.go_on(SETTLED).await;
    driving.peer_answers(&[(SIGNAL, Answer::Hangs), (CANCEL, Answer::Hangs)]);
    // The round is still under way while these commits come, so it finds them all.
    let (read, answer) = driving.repo.pause(Point::OutgoingPageRead);
    driving.touch((BUSY, CALL)).await;
    read.await.unwrap();
    let began = Instant::now();
    for (home, rows) in [(0, 8), (1, 8), (2, 8), (3, 4)] {
        let stream = (ShardId(home), CANCEL);
        driving.write_rows(stream, rows, Duration::ZERO).await;
    }
    let last = (ShardId(4), SIGNAL);
    driving.write_rows(last, 9, Duration::ZERO).await;
    answer.send(()).unwrap();
    driving.go_on(Duration::from_millis(250)).await;
    // Work before its turn leaves eight places, and the turns of the next round take them.
    assert_eq!(driving.pages_since(began, last), [(100, Some(4))]);

    driving.peer_answers(&[(SIGNAL, Answer::Hangs), (CANCEL, Answer::Settles)]);
    let settled = Instant::now();
    driving.go_on(Duration::from_secs(1)).await;
    let pages = driving.pages_since(settled, last);
    let [(at, Some(4))] = pages[..] else {
        panic!("{pages:?}")
    };
    // Three rounds go once over the forty streams.
    assert!(at < (CLOSEST * 3).as_millis(), "{pages:?}");
    driving.stop().await;
}

// The store has no answer for the home, so nobody knows whether its rows are still there.
#[tokio::test(start_paused = true)]
async fn a_backlog_that_cant_be_read_waits_for_the_tick() {
    let mut driving = Driving::new(1);
    driving.peer_answers(&[(SIGNAL, Answer::Settles)]);
    driving.go_on(SETTLED).await;
    let began = Instant::now();
    driving
        .write_rows((BUSY, SIGNAL), 100, Duration::ZERO)
        .await;
    driving.go_on(Duration::from_millis(15)).await;
    driving.repo.unlisted.lock().unwrap().insert(BUSY);
    driving.go_on(Duration::from_millis(300)).await;
    driving.repo.unlisted.lock().unwrap().clear();
    driving.go_on(Duration::from_millis(120)).await;
    let pages = driving.pages_since(began, (BUSY, SIGNAL));
    let read = Some(8);
    let expected = [
        (0, read),
        (10, read),
        (20, None),
        (120, None),
        (220, None),
        (320, read),
        (330, read),
    ];
    assert_eq!(pages[..7], expected);
    driving.stop().await;
}

impl Driving {
    /// Have the next commit applied and answered only so many milliseconds after it was sent.
    fn hold_next_commit(&self, applied: u64, answered: u64) -> PlannedFault {
        let held = CallFault::HeldBack {
            applied: Duration::from_millis(applied),
            answered: Duration::from_millis(answered),
            lost: false,
        };
        let held = PlannedFault::next(LeaseCall::Commit, held);
        self.repo.inner.plan_lease_fault(held.clone());
        held
    }

    /// Commit a row for each of these streams at the same time, and wait for the answers.
    async fn write_held(&self, streams: &[Named], applied: u64, answered: u64) {
        let write = |stream| {
            self.hold_next_commit(applied, answered);
            Box::pin(self.write(stream, Duration::ZERO))
        };
        let mut writes: Vec<_> = streams.iter().copied().map(write).collect();
        poll_fn(|cx| {
            writes.retain_mut(|write| write.as_mut().poll(cx).is_pending());
            if writes.is_empty() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

// More commits wait for their answers than a round can read, and nobody has work. A read that
// finds no row yet leaves its stream at rest. So the round for the last stream follows at once,
// and then there is a pause. Otherwise the driver would read as fast as the store answers.
#[tokio::test(start_paused = true)]
async fn many_commits_without_an_answer_leave_pauses_between_the_rounds() {
    let mut driving = Driving::new(32);
    driving.peer_answers(&[(SIGNAL, Answer::Settles)]);
    driving.go_on(Duration::from_millis(200_030)).await;
    *driving.repo.reads_take.lock().unwrap() = Duration::from_millis(1);
    let homes = 0..=VISITS_PER_PASS as u32;
    let streams: Vec<_> = homes.map(|home| (ShardId(home), SIGNAL)).collect();
    let sent = Instant::now();
    driving.write_held(&streams, 400, 800).await;
    driving.go_on(Duration::from_millis(200)).await;
    let mut scans = [0; 10];
    for (at, _) in streams.iter().flat_map(|it| driving.pages_since(sent, *it)) {
        scans[at as usize / 100] += 1;
    }
    assert_eq!(scans[..4], [streams.len(); 4], "{scans:?}");
    assert!(
        scans.iter().all(|count| *count <= streams.len()),
        "{scans:?}"
    );
    // Sixteen are found by the first round after 400 ms and the last one by the next.
    let attempts = std::iter::from_fn(|| driving.attempts.try_recv().ok());
    let attempts: Vec<_> = attempts.map(|(at, _)| (at - sent).as_millis()).collect();
    assert_eq!(attempts.len(), streams.len());
    let in_time = |at: &u128| (400..=400 + TICK.as_millis() + 1).contains(at);
    assert!(attempts.iter().all(in_time), "{attempts:?}");
    driving.stop().await;
}

// A backlog brings a hundred rounds a second. A commit elsewhere has no answer, and its stream
// rests. The first round that counts the commit reads the stream, and then one after each of
// its wake-ups, which come every 100 ms.
#[tokio::test(start_paused = true)]
async fn the_rounds_for_a_backlog_dont_all_read_the_stream_of_a_late_commit() {
    // How long before a round the commit is sent.
    for ahead in [0, 3, 7] {
        let mut driving = Driving::new(32);
        driving.peer_answers(&[(SIGNAL, Answer::Settles)]);
        driving.go_on(SETTLED).await;
        let backlog = (BUSY, SIGNAL);
        driving.write_rows(backlog, 80, Duration::ZERO).await;
        driving.go_on(Duration::from_millis(50 - ahead)).await;
        let late = (ShardId(20), CANCEL);
        let sent = Instant::now();
        driving.write_held(&[late], 450, 460).await;
        driving.go_on(Duration::from_millis(10)).await;
        let reads = driving.pages_since(sent, late);
        let expected = [50, 100, 200, 300, 400].map(|at| (at + ahead, Some(0)));
        let found = (460 + ahead, Some(1));
        let expected = expected.into_iter().chain([found]);
        let expected: Vec<_> = expected.map(|(at, rows)| (u128::from(at), rows)).collect();
        assert_eq!(reads, expected, "{ahead} ms ahead");
        // With ten rounds a second its turn would have come once at most.
        assert_eq!(driving.pages_since(sent, backlog).len(), 3);
        driving.stop().await;
    }
}

// The answer to the commit takes long, and its row is there long before. The stream rests. If
// another one is busy, only the rounds read it, and they come at whole tenths of a second.
#[tokio::test(start_paused = true)]
async fn a_row_is_found_in_time_while_its_commit_isnt_answered() {
    // When the commit is sent after a round, how long it then takes until the row is there,
    // and until it is tried.
    let at_rest = [(30, 5, 70), (30, 30, 70), (30, 101, 200), (30, 250, 300)];
    let busy = [
        // The first wake-up would come after 100 ms, just after the round.
        (50, 10, 50),
        // That round comes too soon, and the next one looks again.
        (50, 60, 150),
        // A commit that was sent just before the round may be over in a moment.
        (51, 10, 149),
        (70, 101, 130),
        (90, 711, 810),
    ];
    let cases = at_rest.map(|case| (false, case)).into_iter();
    for (busy, case) in cases.chain(busy.map(|case| (true, case))) {
        let (sent, applied, tried) = case;
        let [sent, tried] = [sent, tried].map(Duration::from_millis);
        let mut driving = Driving::new(32);
        if busy {
            let hour = Duration::from_secs(3_600);
            driving.write((ShardId(20), CALL), hour).await;
        }
        driving.go_on(Duration::from_secs(200) + sent).await;
        let held = driving.hold_next_commit(applied, 900);
        let sent = Instant::now();
        driving.write((BUSY, SIGNAL), Duration::ZERO).await;
        assert!(held.has_hit() && sent.elapsed() == Duration::from_millis(900));
        let first = driving.next_attempt().await - sent;
        assert_eq!(first, tried, "{case:?}, busy: {busy}");
        driving.stop().await;
    }
}

// A commit wakes its stream ten times a second until it is answered, and the rounds until then
// count it, too. While they are a tenth of a second apart, each reads the stream, from its first
// row on because the row can lie anywhere. After the answer there are two more at most.
#[tokio::test(start_paused = true)]
async fn a_commit_without_an_answer_costs_one_scan_in_each_round() {
    let mut driving = Driving::new(32);
    let hour = Duration::from_secs(3_600);
    driving.write((BUSY, CALL), hour).await;
    // The turns of the home are at 3.2 and at 4.8 seconds.
    driving.go_on(SETTLED + Duration::from_millis(3_210)).await;
    driving.hold_next_commit(850, 900);
    let sent = Instant::now();
    driving.write((BUSY, CALL), hour).await;
    driving.go_on(Duration::from_millis(600)).await;
    let scans = driving.scans_of((BUSY, CALL)).into_iter();
    let scans: Vec<_> = scans
        .filter(|page| page.at > sent && page.new_bound)
        .map(|page| ((page.at - sent).as_millis(), page.rows))
        .collect();
    let mut expected: Vec<_> = (0..8).map(|nth| (90 + 100 * nth, Some(1))).collect();
    expected.extend([(890, Some(2)), (990, Some(2))]);
    assert_eq!(scans, expected);
    driving.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_look_counts_from_when_its_read_is_sent() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let mut counted = 0;
    let stream = (BUSY, StreamKind::from(SIGNAL));
    for of_scan in [true, false] {
        for sent in [false, true] {
            let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
            let store = InMemoryStore::default().with_clock(clock.clone());
            let repo = Arc::new(Repo::with_inner(store));
            let (attempts, _) = mpsc::unbounded_channel();
            let (_, answers) = watch::channel(Answers::new());
            let (_, let_go) = watch::channel(Instant::now());
            let executor = Arc::new(Peer {
                kinds: EVERY_KIND,
                attempts,
                answers,
                let_go,
                repo: repo.clone(),
                clock: clock.clone(),
                announced: Arc::default(),
            });
            let cancel = CancellationToken::new();
            let mut pass =
                OutboundPass::new(repo.clone(), executor, owner(), cancel.clone(), clock, None);
            pass.discover().await;
            let reads = || repo.outbound_reads.lock().unwrap().len();
            let (before, looks) = (
                reads(),
                loop_counts(&recorder, BackgroundLoopLabel::Outgoing),
            );
            assert_eq!(looks.looks, counted + before);
            let page = if of_scan {
                PageRead::Discovery(Share::IN_TURN)
            } else {
                PageRead::Targeted(PageStart::Operation(None).cursor())
            };
            if sent {
                // The server stops before the answer.
                let (read, _answer) = repo.pause(Point::OutgoingPageRead);
                let stops = async {
                    read.await.unwrap();
                    cancel.cancel();
                };
                tokio::join!(pass.read_page(stream, page), stops);
            } else {
                cancel.cancel();
                pass.read_page(stream, page).await;
            }
            assert_eq!(reads() - before, usize::from(sent));
            counted += reads();
            let looks = loop_counts(&recorder, BackgroundLoopLabel::Outgoing).looks;
            assert_eq!(looks, counted, "of a scan: {of_scan}, sent: {sent}");
        }
    }
}

// A round of reads that each take their time would otherwise pass over what was written since
// it began, although a driver that never rests would find it.
#[tokio::test(start_paused = true)]
async fn a_row_that_is_committed_during_a_round_belongs_to_it() {
    for (first, second) in [(SIGNAL, CANCEL), (CANCEL, SIGNAL)] {
        let mut driving = Driving::new(1);
        driving.go_on(Duration::from_secs(200)).await;
        let (read, answer) = driving.repo.pause(Point::OutgoingPageRead);
        driving.touch((BUSY, first)).await;
        read.await.unwrap();
        driving.write((BUSY, second), Duration::ZERO).await;
        let began = Instant::now();
        answer.send(()).unwrap();
        let looks = driving.go_on(Duration::from_millis(50)).await;
        let looks: Vec<_> = looks
            .iter()
            .map(|look| (look.stream.1, look.at - began, look.rows))
            .collect();
        let expected = [(first, Some(0)), (second, Some(1))];
        assert_eq!(
            looks,
            expected.map(|(stream, rows)| (stream, Duration::ZERO, rows))
        );
        driving.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_home_that_goes_away_leaves_the_gauge_and_comes_back_due() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let resting = || loop_counts(&recorder, BackgroundLoopLabel::Outgoing).resting;
    let mut driving = Driving::new(2);
    driving.go_on(Duration::from_secs(10)).await;
    assert_eq!(resting(), 16);
    driving.lose(BUSY);
    driving.go_on(TICK * 2).await;
    assert_eq!(resting(), 8);

    // It comes back, and goes away again while its first page is read.
    let (read, answer) = driving.repo.pause(Point::OutgoingPageRead);
    driving.take(BUSY, 2);
    read.await.unwrap();
    driving.lose(BUSY);
    answer.send(()).unwrap();
    driving.go_on(TICK * 2).await;
    assert_eq!(resting(), 8, "the look doesn't bring the home back");

    // A new owner looks at everything first.
    driving.take(BUSY, 3);
    let looks = driving.go_on(TICK * 2).await;
    let home = looks.iter().filter(|look| look.stream.0 == BUSY);
    assert_eq!(home.count(), 8);
    assert_eq!(resting(), 16);
    driving.stop().await;
}

#[tokio::test(start_paused = true)]
async fn streams_that_never_rest_are_read_in_every_circle() {
    let mut driving = Driving::with_store(2, |store| store.wakes().never_rest());
    let looks = driving.go_on(Duration::from_millis(9_950)).await;
    assert_eq!(looks.len(), 100 * VISITS_PER_PASS);
    driving.stop().await;
}
