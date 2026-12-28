//! Thin CLI entry point. All bootstrap logic lives in [`tokeirad`] (the
//! library target defined in the same crate). Tests and in-process harnesses
//! should use [`tokeirad::TokeiradHandle::start_in_memory`] rather than
//! forking this binary.

#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::time::Duration;

use anyhow::{Context, Result};

mod visibility_upgrade;

/// How long the process waits at its end for blocking calls that are still
/// running.
const LEFTOVER_LIMIT: Duration = Duration::from_secs(5);

fn main() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to build the async runtime")?;
    let ended = runtime.block_on(run());
    // Whatever must finish has finished: `run` waits for the requests under way,
    // the release of the node's claim and the final snapshot. What can be left is
    // a blocking call that a stop has made pointless, such as the read of a
    // snapshot from a disk that hangs, or a name lookup. Dropping the runtime, as
    // `#[tokio::main]` does, waits for such a call without a limit, and no signal
    // ends the process any more by then.
    runtime.shutdown_timeout(LEFTOVER_LIMIT);
    ended
}

async fn run() -> Result<()> {
    // Library-built HTTPS clients (including the trace exporter)
    // capture the provider at construction. Without a process default,
    // reqwest 0.12.28 falls back to ring (src/async_impl/client.rs:755-765).
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("main installs the TLS provider before constructing any clients");
    let cli = match visibility_upgrade::parse() {
        Ok(cli) => cli,
        Err(upgrade) => return upgrade.run().await,
    };
    #[cfg(feature = "conformance")]
    {
        tokeirad::conformance::run(cli).await
    }
    #[cfg(not(feature = "conformance"))]
    {
        tokeirad::run_from_cli(cli).await
    }
}
