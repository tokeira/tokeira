//! What every stage has in common: its line in the recording, its end when it
//! is asked to stop, and the search of its logs.

use std::{
    future::Future,
    os::unix::process::parent_id,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, anyhow};
use serde_json::json;
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{interval, timeout},
};
use tokio_util::sync::CancellationToken;

use crate::record::{Recorder, logs_hold_no_secret};

/// What a stage works with.
#[derive(Clone, Debug)]
pub(crate) struct Stage {
    pub(crate) folder: PathBuf,
    pub(crate) recorder: Arc<Recorder>,
    /// Cancelled when the stage is asked to stop. A stage that can end in good
    /// order watches it.
    pub(crate) stop: CancellationToken,
}

/// Runs a stage until it ends or `asked` says why it has to stop. Then it has
/// `grace` to end by itself, and is dropped after that. The programs of a
/// stage belong to its body, so none of them outlives it, whichever way it
/// ends: by its end, by an error, by a panic, or here.
pub(crate) async fn run<F, Fut>(
    folder: &Path,
    name: &str,
    grace: Duration,
    asked: impl Future<Output = String>,
    body: F,
) -> Result<()>
where
    F: FnOnce(Stage) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let recorder = Recorder::open(folder, name)?;
    recorder.note("stage_started", json!({ "pid": std::process::id() }));
    let stop = CancellationToken::new();
    let result = {
        let body = body(Stage {
            folder: folder.to_owned(),
            recorder: Arc::clone(&recorder),
            stop: stop.clone(),
        });
        tokio::pin!(body);
        tokio::select! {
            result = &mut body => result,
            why = asked => {
                recorder.note("stage_asked_to_stop", json!({ "by": why }));
                stop.cancel();
                timeout(grace, &mut body)
                    .await
                    .unwrap_or_else(|_| Err(anyhow!("{name} was stopped by {why}")))
            }
        }
    };
    // The programs have ended, so their logs are complete.
    let result = match (result, logs_hold_no_secret(folder)) {
        (result, Ok(())) => result,
        (Ok(()), Err(secret)) => Err(secret),
        (Err(error), Err(secret)) => Err(error.context(format!("{secret:#}"))),
    };
    recorder.note(
        "stage_ended",
        json!({ "error": result.as_ref().err().map(|error| format!("{error:#}")) }),
    );
    result
}

/// Resolves when this process should stop: a signal, or the end of the process
/// that started it. `cargo test` passes no signal on to the program it runs,
/// so without the second a stopped script would leave its servers behind, with
/// a claim on a database that costs money.
pub(crate) async fn asked_to_stop() -> String {
    let started_by = parent_id();
    let listen = |kind| signal(kind).expect("a test may listen for this signal");
    let mut terminate = listen(SignalKind::terminate());
    let mut interrupt = listen(SignalKind::interrupt());
    let mut hangup = listen(SignalKind::hangup());
    let mut look = interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = terminate.recv() => return "SIGTERM".to_owned(),
            _ = interrupt.recv() => return "SIGINT".to_owned(),
            _ = hangup.recv() => return "SIGHUP".to_owned(),
            _ = look.tick() => if parent_id() != started_by {
                return format!("the end of process {started_by}, which started it");
            },
        }
    }
}
