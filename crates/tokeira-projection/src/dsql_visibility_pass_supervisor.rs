//! Starts the visibility pass by itself once an upgrade is finished.
//!
//! The pass never returns to a run behind its position, and a node of an earlier release
//! publishes runs without the rows that the pass adds. So the pass may start only when no
//! such node is left. That every shard has moved to this release doesn't say so: any
//! node publishes the standalone activities whose requests it serves, whatever shards it
//! holds. The recorded finish of the upgrade does.
//!
//! Every process on DSQL runs one of these, and the one that holds shard 0 runs the pass.
//! That saves work and is no fence: while the shard moves, two passes may walk at once,
//! which each of their writes allows for.

use std::{future::Future, time::Duration};

use tokio::{sync::watch, time::MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::{VisibilityPassOutcome, VisibilityPassReport};
use crate::HOME_CHECK_PERIOD;

/// The wait after a pass that failed, which doubles with each failure in a row.
const FIRST_WAIT: Duration = Duration::from_secs(1);

/// Text matches as before the upgrade while the pass fails, so a cause that has gone is
/// worth noticing within a minute.
const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// Run the visibility pass to its end on this node whenever the node holds shard 0,
/// until `cancel` fires.
///
/// `finished` resolves once the store has recorded that the upgrade is finished. `home`
/// gives the token of this node's active acquisition of shard 0, if it has one; the token
/// is cancelled when the acquisition ends. `pass` begins one run of the pass, which stops
/// at its token and counts the pages that it finishes.
///
/// This returns early once the pass has reached every run, or can't ever start. No call,
/// start, drain or release of a shard waits for it.
pub async fn supervise_visibility_pass<R>(
    finished: impl Future<Output = ()>,
    home: impl Fn() -> Option<CancellationToken>,
    pass: impl Fn(CancellationToken, watch::Sender<u64>) -> R,
    cancel: CancellationToken,
) where
    R: Future<Output = VisibilityPassReport> + Send + 'static,
{
    tokio::select! {
        biased;
        () = cancel.cancelled() => return,
        () = finished => {}
    }
    let (pages, mut worked) = watch::channel(0);
    let mut failures = 0u32;
    let mut looks = tokio::time::interval(HOME_CHECK_PERIOD);
    looks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        // The tick before every look also keeps a pass that is cancelled at once, by an
        // acquisition that is just ending, from being started again without a pause.
        tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            _ = looks.tick() => {}
        }
        let Some(home) = home() else {
            continue;
        };
        let stop = home.child_token();
        // A task of its own, so that a panic ends only this run of the pass. That helps a
        // host that unwinds, as an embedding one may. A release build of `tokeirad` aborts
        // on a panic, and the next owner of shard 0 goes on from the stored position.
        let mut running = tokio::spawn(pass(stop.clone(), pages.clone()));
        let ended = loop {
            tokio::select! {
                biased;
                () = cancel.cancelled(), if !stop.is_cancelled() => stop.cancel(),
                Ok(()) = worked.changed(), if failures > 0 => {
                    failures = 0;
                    info!("the visibility pass works again");
                }
                ended = &mut running => break ended,
            }
        };
        match ended {
            Ok(report) => match report.outcome {
                // Every run is complete, or nothing that this process does can start it.
                VisibilityPassOutcome::Completed
                | VisibilityPassOutcome::AttributeCopyUnfinished => return,
                // Shard 0 has gone, and its next owner goes on from the stored position.
                VisibilityPassOutcome::Cancelled => {}
            },
            Err(error) => {
                if failures == 0 {
                    warn!(
                        %error,
                        "the visibility pass failed and is started again until it works; \
                         Text matches as in Tokeira 0.9.1 meanwhile"
                    );
                }
                failures = failures.saturating_add(1);
                // Pages from before the failure don't show that it works again.
                worked.mark_unchanged();
                tokio::select! {
                    () = cancel.cancelled() => return,
                    () = tokio::time::sleep(wait_after(failures)) => {}
                }
            }
        }
    }
}

/// The wait after the `failures`-th failure in a row.
fn wait_after(failures: u32) -> Duration {
    FIRST_WAIT
        .saturating_mul(1 << failures.saturating_sub(1).min(6))
        .min(LONGEST_WAIT)
}
