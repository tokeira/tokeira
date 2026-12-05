//! Apply Tokeira's embedded DSQL migrations to a spike cluster, as
//! `tkr schema setup` does, without a `tkr` deployment record.
//!
//! The measurements run the existing DSQL backend through `tokeirad`, and a
//! listener-backed node never migrates the schema it shares (it only checks
//! it), so a fresh spike cluster needs this once before the node starts.
//!
//! ```text
//! cargo run -p tokeira-fastpath --features dsql --example migrate -- <endpoint> <region>
//! ```
#![allow(
    clippy::print_stdout,
    reason = "an operator tool reports to its terminal"
)]

use anyhow::{Context, Result, bail};
use tokeira_storage::dsql::{ConnectionFactory, MigrationRunner};

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let (Some(endpoint), Some(region)) = (args.next(), args.next()) else {
        bail!("usage: migrate <endpoint> <region>");
    };
    let mut connection = ConnectionFactory::new(&endpoint, &region)?
        .create_connection()
        .await
        .context("connect to DSQL as admin")?;
    let runner = MigrationRunner::embedded();
    let report = runner.apply_connection(&mut connection).await?;
    println!("applied {} migration(s)", report.applied);
    let status = runner.status_connection(&mut connection).await?;
    println!("schema version: {:?}", status.current_version);
    Ok(())
}
