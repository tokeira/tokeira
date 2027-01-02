//! Asks the store what the last run of a workflow ID was, for many callers in one read.
//!
//! A start whose workflow ID memory doesn't know has to ask before it decides, because unknown
//! isn't absent. The first one is asked for at once. Those that come while it is on its way
//! wait for its answer and then go together. So one caller loses nothing, and a thousand cost a
//! few reads and not a thousand.

use std::{
    mem,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokeira_storage::fast_path::{FastPathStore, IdHash, LOGS, LastRunRow};
use tokio::{runtime::Handle, sync::oneshot, time::timeout};

/// The most workflow IDs in one read.
const TOGETHER: usize = 500;

/// How long a read may take, and how long a caller waits in all. The store has no deadline of
/// its own, and a caller has to hear something.
const PATIENCE: Duration = Duration::from_secs(5);

/// The store didn't say what somebody has to know.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the store can't be read: {0}")]
pub struct StoreUnavailable(pub String);

type Answer = Result<Option<LastRunRow>, StoreUnavailable>;

/// The reads of last runs, at most one at a time for each log.
#[derive(Debug)]
pub struct LastRuns {
    store: Arc<dyn FastPathStore>,
    logs: [Arc<Mutex<Waiting>>; LOGS as usize],
}

/// Who waits for the next read of a log.
#[derive(Debug, Default)]
struct Waiting {
    callers: Vec<(IdHash, oneshot::Sender<Answer>)>,
    /// Whether a task reads. It takes everybody who is here when its read is done.
    reading: bool,
}

impl LastRuns {
    /// The reads of `store`.
    #[must_use]
    pub fn new(store: Arc<dyn FastPathStore>) -> Self {
        Self {
            store,
            logs: Default::default(),
        }
    }

    /// The last run of `id`, whose runs belong to `log`, as the store has it. `None` if there
    /// is none in the store.
    ///
    /// The answer stays true only while the caller has the lock of the workflow ID. It also
    /// says nothing about runs that the store has no copy of yet, so memory comes first.
    ///
    /// The read runs on `runtime`, which should live as long as anybody can ask.
    ///
    /// # Errors
    ///
    /// If the store can't be read, or takes too long.
    pub async fn get(&self, runtime: &Handle, log: u8, id: IdHash) -> Answer {
        let (answer, answered) = oneshot::channel();
        let waiting = &self.logs[usize::from(log)];
        let begin = {
            let mut waiting = lock(waiting);
            waiting.callers.push((id, answer));
            !mem::replace(&mut waiting.reading, true)
        };
        if begin {
            // Not in this call, which can be dropped at any time and has others waiting for it.
            let reader = Reader {
                waiting: waiting.clone(),
                is_over: false,
            };
            runtime.spawn(read(self.store.clone(), reader));
        }
        // The time runs from here on, so that the reads before one's own count as well.
        match timeout(PATIENCE, answered).await {
            Ok(Ok(answer)) => answer,
            Ok(Err(_)) => Err(StoreUnavailable("the read was given up".to_owned())),
            Err(_) => Err(no_answer()),
        }
    }
}

fn no_answer() -> StoreUnavailable {
    StoreUnavailable(format!("no answer after {PATIENCE:?}"))
}

fn lock(waiting: &Mutex<Waiting>) -> MutexGuard<'_, Waiting> {
    waiting.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The one who reads for those who wait.
///
/// It can end at any time, because its task ends with its runtime. So it says when it is dropped
/// that nobody reads any more. Otherwise all who come would wait for it in vain.
struct Reader {
    waiting: Arc<Mutex<Waiting>>,
    /// It has said so, and the next one can read by now.
    is_over: bool,
}

impl Drop for Reader {
    fn drop(&mut self) {
        if !self.is_over {
            *lock(&self.waiting) = Waiting::default();
        }
    }
}

/// Read for all who wait, until nobody does.
async fn read(store: Arc<dyn FastPathStore>, mut reader: Reader) {
    loop {
        let callers: Vec<_> = {
            let mut waiting = lock(&reader.waiting);
            // Nothing is read for a caller that is gone.
            waiting.callers.retain(|(_, answer)| !answer.is_closed());
            if waiting.callers.is_empty() {
                waiting.reading = false;
                reader.is_over = true;
                return;
            }
            let together = waiting.callers.len().min(TOGETHER);
            waiting.callers.drain(..together).collect()
        };
        let ids: Vec<_> = callers.iter().map(|(id, _)| *id).collect();
        let found = match timeout(PATIENCE, store.last_runs(&ids)).await {
            Ok(Ok(found)) => Ok(found),
            Ok(Err(error)) => Err(StoreUnavailable(format!("{error:#}"))),
            Err(_) => Err(no_answer()),
        };
        match found {
            Ok(found) => {
                for ((_, answer), found) in callers.into_iter().zip(found) {
                    // Whoever is gone by now needs no answer.
                    let _ = answer.send(Ok(found));
                }
            }
            Err(error) => {
                tracing::warn!(%error, "the last runs of {} workflow IDs weren't read", ids.len());
                for (_, answer) in callers {
                    let _ = answer.send(Err(error.clone()));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use time::OffsetDateTime;
    use tokeira_storage::fast_path::{
        Append, Begins, Call, Fault, InMemoryFastPathStore, Place, Segment, Step, StoreLastRun,
        StoreRun,
    };
    use tokeira_types::{NamespaceId, RunKey};
    use tokio::{
        sync::Semaphore,
        task::yield_now,
        time::{Instant, advance},
    };
    use uuid::Uuid;

    use super::*;
    use crate::testing::{Script, now, paused_runtime, taken};

    fn id(number: usize) -> IdHash {
        IdHash(Uuid::from_u128(number as u128))
    }

    /// The reads of a store, each of which waits until the test lets it go and then ends as
    /// `fault` says. The list has how many workflow IDs each of them was for.
    fn held(fault: Option<Fault>) -> (Arc<LastRuns>, Arc<Semaphore>, Arc<Mutex<Vec<usize>>>) {
        let gate = Arc::new(Semaphore::new(0));
        let reads = Arc::new(Mutex::new(Vec::new()));
        let (goes, seen) = (gate.clone(), reads.clone());
        let script = Script(move |call: Call<'_>, step| {
            let Call::LastRuns(ids) = call else {
                return now(None);
            };
            if step != Step::Sent {
                return now(None);
            }
            seen.lock().unwrap().push(ids.len());
            let goes = goes.clone();
            Box::pin(async move {
                goes.acquire().await.unwrap().forget();
                fault
            })
        });
        let store = InMemoryFastPathStore::default().with_faults(Arc::new(script));
        (Arc::new(LastRuns::new(Arc::new(store))), gate, reads)
    }

    /// Ask for one ID. If that begins a read, it runs where the test does.
    async fn get(lookups: &LastRuns, number: usize) -> Answer {
        lookups.get(&Handle::current(), 1, id(number)).await
    }

    /// Ask for `ids` side by side, and come back once all of them wait.
    async fn ask(
        lookups: &Arc<LastRuns>,
        ids: std::ops::Range<usize>,
    ) -> Vec<tokio::task::JoinHandle<Answer>> {
        let tasks = ids.map(|number| {
            let lookups = lookups.clone();
            tokio::spawn(async move { get(&lookups, number).await })
        });
        let tasks: Vec<_> = tasks.collect();
        for _ in 0..tasks.len() + 2 {
            yield_now().await;
        }
        tasks
    }

    #[tokio::test(start_paused = true)]
    async fn those_that_wait_go_together() {
        let (lookups, gate, reads) = held(None);
        let mut asked = ask(&lookups, 0..1).await;
        assert_eq!(*reads.lock().unwrap(), [1], "one alone waits for nobody");
        asked.extend(ask(&lookups, 1..1_200).await);
        gate.add_permits(10);
        for answer in asked {
            assert_eq!(answer.await.unwrap(), Ok(None));
        }
        assert_eq!(*reads.lock().unwrap(), [1, 500, 500, 199]);
        // Nothing is left behind that would keep the next one waiting.
        assert_eq!(get(&lookups, 0).await, Ok(None));
    }

    // The runtime of the one who reads ends, before or while he does.
    #[test]
    fn a_read_that_ends_with_its_runtime_strands_nobody() {
        for begins in [false, true] {
            let (lookups, gate, reads) = held(None);
            let [stays, ends] = [(); 2].map(|()| paused_runtime());
            let began = stays.block_on(async { Instant::now() });
            let asked = [0, 1].map(|number| {
                let (lookups, ends) = (lookups.clone(), ends.handle().clone());
                stays.spawn(async move { lookups.get(&ends, 1, id(number)).await })
            });
            stays.block_on(yield_now());
            if begins {
                ends.block_on(yield_now());
            }
            assert_eq!(*reads.lock().unwrap(), vec![2; usize::from(begins)]);
            drop(ends);
            stays.block_on(async {
                for asked in asked {
                    let error = asked.await.unwrap().unwrap_err();
                    assert_eq!(error.0, "the read was given up");
                }
                assert_eq!(began.elapsed(), Duration::ZERO);
                gate.add_permits(1);
                assert_eq!(get(&lookups, 0).await, Ok(None));
            });
        }
    }

    #[tokio::test(start_paused = true)]
    async fn who_goes_away_strands_nobody() {
        let (lookups, gate, reads) = held(None);
        let first = ask(&lookups, 0..1).await;
        let second = ask(&lookups, 1..3).await;
        first[0].abort();
        second[0].abort();
        yield_now().await;
        gate.add_permits(10);
        let mut second = second.into_iter();
        assert!(second.next().unwrap().await.unwrap_err().is_cancelled());
        assert_eq!(second.next().unwrap().await.unwrap(), Ok(None));
        assert_eq!(*reads.lock().unwrap(), [1, 1]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_is_everybody_s_and_does_not_last() {
        let (lookups, gate, reads) = held(Some(Fault::NoAnswer));
        let first = ask(&lookups, 0..1).await;
        let second = ask(&lookups, 1..3).await;
        gate.add_permits(10);
        for asked in first.into_iter().chain(second) {
            let error = asked.await.unwrap().unwrap_err();
            assert!(error.to_string().starts_with("the store can't be read: "));
        }
        assert_eq!(*reads.lock().unwrap(), [1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_without_an_answer_is_given_up_after_five_seconds() {
        let (lookups, _gate, _) = held(None);
        let begun = Instant::now();
        let error = get(&lookups, 0).await.unwrap_err();
        assert_eq!(begun.elapsed(), PATIENCE);
        assert_eq!(error.0, "no answer after 5s");
    }

    #[tokio::test(start_paused = true)]
    async fn nobody_waits_longer_because_of_the_read_before() {
        let (lookups, _gate, reads) = held(None);
        let first = ask(&lookups, 0..1).await;
        advance(Duration::from_secs(3)).await;
        let begun = Instant::now();
        let second = ask(&lookups, 1..2).await;
        for asked in first.into_iter().chain(second) {
            let error = asked.await.unwrap().unwrap_err();
            assert_eq!(error.0, "no answer after 5s");
        }
        assert_eq!(begun.elapsed(), PATIENCE);
        assert_eq!(*reads.lock().unwrap(), [1, 1], "each had a read of its own");
    }

    #[tokio::test]
    async fn each_caller_gets_its_own_row() {
        let store = InMemoryFastPathStore::default();
        let owner = Uuid::from_u128(1);
        let first = taken(&store, 1, owner).await;
        let stored = [2, 4].map(|number| StoreRun {
            run: RunKey(id(number).0),
            namespace: NamespaceId::new(),
            version: 1,
            place: Place::Finished {
                delete_at: OffsetDateTime::UNIX_EPOCH,
            },
            parts: 0,
            body: vec![1],
            replaces: None,
            last_run: Some(StoreLastRun {
                id: id(number),
                body: vec![9],
                replaces: false,
            }),
        });
        let segments = [Segment {
            number: first,
            begins: Begins::Frame,
            body: vec![0],
        }];
        let append = Append {
            log: 1,
            owner,
            first,
            segments: &segments,
            stored: &stored,
            parts: &[],
            deleted: &[],
            trim: None,
        };
        store.append(append).await.unwrap();
        let lookups = Arc::new(LastRuns::new(Arc::new(store)));
        for (number, answer) in ask(&lookups, 0..6).await.into_iter().enumerate() {
            let row = [2, 4].contains(&number).then(|| LastRunRow {
                run: RunKey(id(number).0),
                body: vec![9],
            });
            assert_eq!(answer.await.unwrap(), Ok(row));
        }
    }
}
