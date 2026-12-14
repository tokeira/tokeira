//! Bounded concurrency inside the calling task.
//!
//! Shard recovery runs many independent storage operations whose futures
//! borrow the caller's state: the repository, the trackers, the acquisition.
//! Spawning them would need `'static` futures, and would put the work outside
//! the caller's cancellation: a sweep dropped on shutdown or on a lost
//! acquisition must drop its repairs with it. So the futures are polled here,
//! in the caller's own task, as the CHASM timer sweeper polls its evaluations
//! (`chasm/sweeper.rs`).

use std::{
    future::Future,
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
};

/// Run `work` on each item, at most `bound` at once, in the calling task, and
/// return the results of the items that started, in item order.
///
/// Items start in order. Once a run of `work` fails, no further item starts,
/// and the runs already going finish: none is dropped part way through a
/// transaction, and the caller sees every outcome of the work it began.
/// Dropping the returned future drops every run still going.
pub async fn run_bounded<I, T, E, F, Fut>(
    items: I,
    bound: NonZeroUsize,
    mut work: F,
) -> Vec<Result<T, E>>
where
    I: IntoIterator,
    F: FnMut(I::Item) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut items = items.into_iter();
    let mut running: Vec<(usize, Pin<Box<Fut>>)> = Vec::new();
    let mut results: Vec<Option<Result<T, E>>> = Vec::new();
    let mut failed = false;
    std::future::poll_fn(|cx: &mut Context<'_>| {
        loop {
            while !failed
                && running.len() < bound.get()
                && let Some(item) = items.next()
            {
                running.push((results.len(), Box::pin(work(item))));
                results.push(None);
            }
            if running.is_empty() {
                return Poll::Ready(());
            }
            let before = running.len();
            running.retain_mut(|(index, run)| match run.as_mut().poll(cx) {
                Poll::Ready(result) => {
                    failed |= result.is_err();
                    results[*index] = Some(result);
                    false
                }
                Poll::Pending => true,
            });
            // Nothing finished: every run still going has registered this
            // task's waker, so wait. Otherwise refill the freed places now.
            if running.len() == before {
                return Poll::Pending;
            }
        }
    })
    .await;
    results
        .into_iter()
        .map(|result| result.expect("every started item ran to completion"))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::{
        cell::{Cell, RefCell},
        num::NonZeroUsize,
    };

    use super::run_bounded;

    fn bound(value: usize) -> NonZeroUsize {
        NonZeroUsize::new(value).unwrap()
    }

    #[tokio::test]
    async fn runs_every_item_within_the_bound_and_keeps_item_order() {
        let going = Cell::new(0usize);
        let most = Cell::new(0usize);
        let results = run_bounded(0..10u32, bound(3), |item| {
            let going = &going;
            let most = &most;
            async move {
                going.set(going.get() + 1);
                most.set(most.get().max(going.get()));
                for _ in 0..=(item % 4) {
                    tokio::task::yield_now().await;
                }
                going.set(going.get() - 1);
                Ok::<_, ()>(item)
            }
        })
        .await;
        assert_eq!(results, (0..10).map(Ok).collect::<Vec<_>>());
        assert_eq!(most.get(), 3);
    }

    #[tokio::test]
    async fn a_failure_starts_nothing_more_and_lets_running_work_finish() {
        let started = RefCell::new(Vec::new());
        let results = run_bounded(0..6u32, bound(2), |item| {
            started.borrow_mut().push(item);
            async move {
                if item == 1 {
                    return Err(item);
                }
                for _ in 0..3 {
                    tokio::task::yield_now().await;
                }
                Ok(item)
            }
        })
        .await;
        assert_eq!(results, vec![Ok(0), Err(1)]);
        assert_eq!(started.into_inner(), vec![0, 1]);
    }

    #[tokio::test]
    async fn no_items_finish_at_once() {
        let results = run_bounded(Vec::<u32>::new(), bound(4), |item| async move {
            Ok::<_, ()>(item)
        })
        .await;
        assert!(results.is_empty());
    }
}
