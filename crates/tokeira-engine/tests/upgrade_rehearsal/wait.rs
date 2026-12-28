//! Waits that end. Each one has a limit, and says at its limit what it waited
//! for and what it saw last, because the person who reads that line has a
//! database running and wants to know which part of the run stands still.

use std::{fmt::Display, future::Future, time::Duration};

use anyhow::{Result, anyhow};
use tokio::time::{MissedTickBehavior, interval, timeout};

/// Runs `work`, and gives up after `limit`.
pub(crate) async fn within<T>(
    limit: Duration,
    what: impl Display,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    timeout(limit, work)
        .await
        .map_err(|_| anyhow!("gave up after {limit:?} waiting for {what}"))?
}

/// Looks every `every` until `look` finds what it is after. A look that finds
/// something else says what, for the line at the limit. A look that fails ends
/// the wait.
pub(crate) async fn until<T, F, Fut>(
    limit: Duration,
    every: Duration,
    what: impl Display,
    mut look: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<std::result::Result<T, String>>>,
{
    let mut seen = "nothing yet".to_owned();
    let search = async {
        let mut tick = interval(every);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            match look().await? {
                Ok(found) => return Ok(found),
                Err(other) => seen = other,
            }
        }
    };
    let ended = timeout(limit, search).await;
    match ended {
        Ok(result) => result,
        Err(_) => Err(anyhow!(
            "gave up after {limit:?} waiting for {what}; last seen: {seen}"
        )),
    }
}
