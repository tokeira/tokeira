//! How the fast path ends.

use tokio::task::JoinHandle;

use super::*;
use crate::testing::Lines;

/// Call `shut_down`, and come back once it waits.
async fn shutting_down(logs: &Arc<Logs>) -> JoinHandle<()> {
    let logs = logs.clone();
    let task = tokio::spawn(async move { logs.shut_down().await });
    turns().await;
    task
}

/// The store says nothing about who has the logs, once another server has taken them.
#[tokio::test(start_paused = true)]
async fn all_logs_stop_at_once_when_one_of_them_belongs_to_another_server() {
    let lines = Lines::default();
    let _until_then = tracing::subscriber::set_default(lines.clone());
    let store = InMemoryFastPathStore::default();
    let world = Mutex::default();
    let silent = Arc::new(AtomicBool::new(false));
    let is_silent = silent.clone();
    let logs = served(store.with_faults(Arc::new(Script(move |call: Call<'_>, _| {
        if matches!(call, Call::Logs) && is_silent.load(Ordering::Relaxed) {
            return never();
        }
        now(None)
    }))));
    fill(&logs, &world).await;
    let other = served(store.clone());
    other.ready().await.unwrap();
    silent.store(true, Ordering::Relaxed);

    let begun = Instant::now();
    let log = log_for(NAMESPACE, "a");
    let (_, answer) = act(&logs, &world, "a", Act::Change(SMALL)).await.unwrap();
    let reason = StopReason::Replaced { log, by: None };
    assert_eq!(answer, Err(WriteError::Stopped(reason.clone())));
    assert_eq!(logs.serving(), Serving::Stopped(reason.clone()));
    for log in 0..LOGS {
        let refused = logs.lock(log, &[]).await.map(drop);
        assert_eq!(refused, Err(WriteError::Stopped(reason.clone())));
    }
    assert_eq!(begun.elapsed(), Duration::ZERO);

    // The writer that has found it out still asks who it was.
    logs.shut_down().await;
    assert_eq!(begun.elapsed(), PATIENCE);
    assert_eq!(lines.with("can't be read").len(), 1);
    assert_eq!(logs.serving(), Serving::Stopped(reason));
    change_all(&other, &world).await;
    agrees(&other, &store, &world).await;
}

#[tokio::test(start_paused = true)]
async fn each_call_of_a_shutdown_comes_back_when_the_last_writer_has_ended() {
    let store = InMemoryFastPathStore::default();
    let world = Arc::new(Mutex::default());
    let (held, gate) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(Semaphore::new(0)),
    );
    let (holds, goes) = (held.clone(), gate.clone());
    let logs = served(
        store.with_faults(Arc::new(Script(move |call: Call<'_>, at| {
            let is_append = matches!((call, at), (Call::Append(_), At::Sent));
            if !is_append || !holds.load(Ordering::Relaxed) {
                return now(None);
            }
            let goes = goes.clone();
            Box::pin(async move {
                goes.acquire().await.unwrap().forget();
                None
            })
        }))),
    );
    fill(&logs, &world).await;
    held.store(true, Ordering::Relaxed);
    let mut asked = Vec::new();
    for workflow_id in IDS {
        let (logs, world) = (logs.clone(), world.clone());
        asked.push(tokio::spawn(async move {
            act(&logs, &world, workflow_id, Act::Change(SMALL)).await
        }));
        // So the first one of each log goes alone.
        turns().await;
    }

    // One call goes away halfway.
    let gone = shutting_down(&logs).await;
    let first = shutting_down(&logs).await;
    gone.abort();
    assert!(gone.await.unwrap_err().is_cancelled());
    let second = shutting_down(&logs).await;
    // All logs but one get their last append through.
    gate.add_permits(usize::from(LOGS) - 1);
    turns().await;
    assert!(!first.is_finished() && !second.is_finished());
    gate.add_permits(1);
    first.await.unwrap();
    second.await.unwrap();
    // Everybody has an answer by now. In each log one change was under way.
    let mut answers = Vec::new();
    for asked in asked {
        assert!(asked.is_finished());
        answers.push(asked.await.unwrap().unwrap().1);
    }
    let durable = answers.iter().filter(|answer| **answer == Ok(())).count();
    assert_eq!(durable, usize::from(LOGS));
    let stopped = Err(WriteError::Stopped(StopReason::ShuttingDown));
    let others = answers.iter().filter(|answer| **answer == stopped).count();
    assert_eq!(durable + others, IDS.len());
    agrees(&logs, &store, &world).await;
    // There is nothing left to wait for.
    logs.shut_down().await;
}

#[tokio::test(start_paused = true)]
async fn a_shutdown_ends_a_start_or_keeps_it_from_happening() {
    let store = InMemoryFastPathStore::default();
    let silent = store.with_faults(Arc::new(Script(|_: Call<'_>, _| never())));
    let begun = Instant::now();
    let logs = served(silent);
    turns().await;
    logs.shut_down().await;
    assert_eq!(logs.serving(), Serving::Stopped(StopReason::ShuttingDown));

    let logs = logs_of(Arc::new(store.clone()), || true);
    logs.shut_down().await;
    logs.open();
    turns().await;
    assert_eq!(logs.serving(), Serving::Stopped(StopReason::ShuttingDown));
    assert_eq!(store.logs().await.unwrap(), []);
    assert_eq!(begun.elapsed(), Duration::ZERO);
}

/// Nobody has called `shut_down`, and nobody has the logs any more.
#[tokio::test(start_paused = true)]
async fn the_writers_end_with_the_last_one_who_has_the_logs() {
    let logs = served(InMemoryFastPathStore::default());
    logs.ready().await.unwrap();
    let (task, ended) = (logs.task.get().unwrap().clone(), Arc::downgrade(&logs));
    turns().await;
    assert!(!task.is_finished());
    drop(logs);
    turns().await;
    assert!(task.is_finished());
    assert!(ended.upgrade().is_none());
}
