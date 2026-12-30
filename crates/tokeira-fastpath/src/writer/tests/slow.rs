//! A store that takes too long for a large append, so that the writer sends it in pieces.

use super::{
    copies::{ROW, Wants},
    *,
};
use crate::testing::takes;

/// Three of these and a few bytes more take four segments.
const MIB: Step = Step {
    bytes: 1024 * 1024,
    closes: false,
};

impl Appends {
    /// How many segments each of them had.
    fn segments(&self) -> Vec<usize> {
        let appends = self.0.borrow();
        let bytes = appends.iter().map(|(_, bytes)| *bytes);
        bytes.map(|bytes| bytes.div_ceil(VALUE_BYTES)).collect()
    }
}

/// What the test knows of a writer whose first large append got no answer.
struct Slow {
    bench: Bench,
    wants: Arc<Wants>,
    appends: Appends,
    /// A small run of which the large append has a copy.
    copied: RunKey,
    /// The answers to the three changes that go with the copy.
    sent: Vec<Sent>,
}

/// What the first attempt of the large append was.
type Large = Arc<Mutex<Option<Attempt>>>;

impl Slow {
    /// Send an append of four segments and a copy, whose first attempt never comes back.
    /// `script` says what happens to those after it, by their number from one on.
    async fn new<F>(script: impl FnOnce(InMemoryFastPathStore, Large) -> F) -> Self
    where
        F: Fn(usize, Append<'_>, At) -> Turn + Send + Sync + 'static,
    {
        let (store, appends) = (InMemoryFastPathStore::default(), Appends::default());
        let (wants, large) = (Arc::<Wants>::default(), Large::default());
        let script = script(store.clone(), large.clone());
        let noted = appends.clone();
        let script = Script(move |call: Call<'_>, at| {
            let Call::Append(append) = call else {
                return now(None);
            };
            if at == At::Sent {
                noted.note(append);
            }
            match noted.segments().iter().position(|segments| *segments > 1) {
                None => now(None),
                Some(first) if noted.count() == first + 1 => {
                    *large.lock().unwrap() = Some(Attempt::of(append));
                    never()
                }
                Some(first) => script(noted.count() - first - 1, append, at),
            }
        });
        let faulty = store.with_faults(Arc::new(script));
        let mut bench = Bench::copying(store, faulty, wants.clone(), Table::default()).await;
        let (copied, first) = bench.create("copied", SMALL).await;
        assert_eq!(first.await.unwrap(), Ok(()));

        // They go together because all of them are in the queue before the writer has a turn.
        wants.want(copied, ROW);
        let mut sent = Vec::new();
        for workflow_id in ["a", "b", "c"] {
            let (_, frame) = bench.world.create(workflow_id, MIB, None);
            let queue = bench.queue.clone();
            sent.push(tokio::spawn(async move { queue.write(entry(frame)).await }));
        }
        turns().await;
        appends.0.send_modify(|appends| {
            appends.remove(0);
        });
        assert_eq!(appends.segments(), [4]);
        Self {
            bench,
            wants,
            appends,
            copied,
            sent,
        }
    }

    async fn all_are_durable(&mut self) {
        for sent in self.sent.drain(..) {
            assert_eq!(sent.await.unwrap(), Ok(()));
        }
        self.bench.agrees().await;
        let table = self.bench.residents.table(LOG).clone();
        assert_eq!(table.tail.segments, self.written().await as u64);
    }

    /// How many segments the log has behind the claim.
    async fn written(&self) -> usize {
        self.bench.segments().await.len() - 1
    }

    /// Whether the store has a row of the copied run, and whether memory knows of it.
    async fn has_copy(&self) -> (bool, bool) {
        let row = self.bench.store.run(self.copied).await.unwrap();
        let table = self.bench.residents.table(LOG);
        let resident = table.get(self.copied).unwrap();
        (row.is_some(), resident.copy().is_some())
    }
}

/// The store takes 600 KiB in a second, so three segments are the most in five seconds.
#[tokio::test(start_paused = true)]
async fn an_append_that_takes_too_long_goes_in_pieces_that_do_not() {
    let appends = Appends::default();
    let noted = appends.clone();
    let mut bench = Bench::new(move |call: Call<'_>, at| {
        let (Call::Append(append), At::Sent) = (call, at) else {
            return now(None);
        };
        noted.note(append);
        let bytes = bytes_of(append.segments) as f64;
        takes(Duration::from_secs_f64(bytes / (600.0 * 1024.0)))
    })
    .await;
    let (_, large) = bench.create("a", LARGE).await;
    assert_eq!(large.await.unwrap(), Ok(()));
    let (first, others) = {
        let segments = appends.segments();
        (segments[..3].to_vec(), segments[3..].to_vec())
    };
    // From then on nothing is tried that can't work.
    assert_eq!(first, [9, 4, 2]);
    assert!(others.iter().all(|segments| *segments <= 2));
    // It was cut once.
    let segments = bench.segments().await;
    let full = |segment: &&Segment| segment.body.len() == VALUE_BYTES;
    let expected = 2 * (APPEND_BYTES / VALUE_BYTES) + LARGE.bytes % APPEND_BYTES / VALUE_BYTES;
    assert_eq!(segments.iter().filter(full).count(), expected);
    bench.agrees().await;
}

/// The first attempt has the rows of the copy and arrives in the end: before the first of the
/// smaller ones, between the two, or after both.
#[tokio::test(start_paused = true)]
async fn a_large_attempt_that_arrives_late_changes_nothing() {
    for (arrives, lands) in [(1, true), (2, false), (3, false)] {
        let landed = Arc::new(Mutex::new(None));
        let result = landed.clone();
        let mut slow = Slow::new(|store, large| {
            move |attempt, _: Append<'_>, at| {
                if (attempt, at) != (arrives, At::Sent) {
                    return now(None);
                }
                let (store, result) = (store.clone(), result.clone());
                let large = large.lock().unwrap().take().unwrap();
                Box::pin(async move {
                    *result.lock().unwrap() = Some(large.arrive(&store).await);
                    None
                })
            }
        })
        .await;
        slow.all_are_durable().await;
        assert_eq!(slow.appends.segments(), [4, 2, 2]);
        assert_eq!(slow.has_copy().await, (true, true));

        // Whichever attempt it was, the log goes on behind it.
        let (_, next) = slow.bench.create("d", SMALL).await;
        assert_eq!(next.await.unwrap(), Ok(()));
        slow.bench.agrees().await;
        let expected = if lands {
            Ok(())
        } else {
            Err(AppendError::Taken)
        };
        assert_eq!(landed.lock().unwrap().take(), Some(expected));
    }
}

/// The records in the first piece are there as a whole, and still they aren't true yet: the
/// rows that they speak of come with the last one.
#[tokio::test(start_paused = true)]
async fn a_server_that_ends_between_two_pieces_leaves_nothing_of_the_append() {
    let mut slow = Slow::new(|_, _| {
        |attempt, _: Append<'_>, _| if attempt == 1 { now(None) } else { never() }
    })
    .await;
    timeout(ms(6_000), &mut slow.sent[0]).await.unwrap_err();
    assert_eq!(slow.appends.segments(), [4, 2, 2]);
    slow.bench.task.abort();
    assert!((&mut slow.bench.task).await.unwrap_err().is_cancelled());

    assert_eq!(slow.written().await, 1 + 2, "the first piece is there");
    assert_eq!(slow.has_copy().await, (false, false));
    // Memory has nothing of it, and a restart finds the same.
    slow.bench.agrees().await;
}

/// The store refuses the copy with the last piece, when the first is durable.
#[tokio::test(start_paused = true)]
async fn a_refusal_after_the_first_piece_makes_the_append_begin_again() {
    let mut slow = Slow::new(|_, _| {
        |_, append: Append<'_>, at| {
            let refused = at == At::Read && !append.stored.is_empty();
            now(refused.then_some(Fault::Refused))
        }
    })
    .await;
    slow.all_are_durable().await;
    // All of the changes go again, behind the piece that has come to nothing.
    assert_eq!(slow.appends.segments(), [4, 2, 2, 4]);
    assert_eq!(slow.written().await, 1 + 2 + 4);
    assert_eq!(slow.has_copy().await, (false, false));
    let refused = slow.wants.refused.lock().unwrap();
    assert_eq!(refused[0].0, [slow.copied]);
}

/// All rows of an append go in one transaction, so there have to be few while the store is slow.
#[tokio::test(start_paused = true)]
async fn copies_get_as_much_room_as_gets_through() {
    let times_out = Arc::new(Mutex::new(false));
    let (store, wants) = (InMemoryFastPathStore::default(), Arc::<Wants>::default());
    let slow = times_out.clone();
    let faulty = store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
        let is_append = matches!((call, at), (Call::Append(_), At::Sent));
        if is_append && mem::take(&mut *slow.lock().unwrap()) {
            return never();
        }
        now(None)
    })));
    let mut bench = Bench::copying(store, faulty, wants.clone(), Table::default()).await;
    let all = |room: &Room| room.changes + room.bytes + Layout::SEVERAL_BYTES;
    let newest = || all(wants.rooms.lock().unwrap().last().unwrap());

    let (_, sent) = bench.create("a", MIB).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    assert_eq!(newest(), APPEND_BYTES);
    *times_out.lock().unwrap() = true;
    let (_, sent) = bench.create("b", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    turns().await;
    assert_eq!(newest(), 2 * VALUE_BYTES);
    // Small appends say nothing about how much more gets through.
    let (_, sent) = bench.create("c", SMALL).await;
    assert_eq!(sent.await.unwrap(), Ok(()));
    turns().await;
    assert_eq!(newest(), 2 * VALUE_BYTES);
    // Larger ones do, each as far as it goes.
    for (workflow_id, step, most) in [
        ("d", MIB, 2 * VALUE_BYTES),
        ("e", MIB, 4 * VALUE_BYTES),
        ("f", MIB, 4 * VALUE_BYTES),
        ("g", LARGE, APPEND_BYTES),
    ] {
        let (_, sent) = bench.create(workflow_id, step).await;
        assert_eq!(sent.await.unwrap(), Ok(()));
        turns().await;
        assert_eq!(newest(), most);
    }
}
