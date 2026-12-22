//! Thin CLI entry point. All bootstrap logic lives in [`tokeirad`] (the
//! library target defined in the same crate). Tests and in-process harnesses
//! should use [`tokeirad::TokeiradHandle::start_in_memory`] rather than
//! forking this binary.

#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::Result;

mod visibility_upgrade;

#[tokio::main]
async fn main() -> Result<()> {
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
