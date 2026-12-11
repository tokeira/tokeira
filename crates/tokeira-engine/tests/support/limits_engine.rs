//! The in-memory engine for tests that push payloads of a megabyte or more
//! through the in-process gRPC endpoint.
//!
//! Encoding or decoding such a payload holds a runtime worker for
//! milliseconds, and longer in a debug build on a busy host. Start admission
//! reads that as overload: it sets a start limit near the test's own few
//! starts a second and refuses the next start, which a raw-gRPC test has no
//! SDK to retry. These tests check payload, history and command limits, not
//! admission, so their engine runs with start admission off.

use anyhow::Result;
use tokeira_engine::{Engine, StartAdmission, TokeiraConfig};

pub(super) async fn start() -> Result<Engine> {
    let mut config = TokeiraConfig::default();
    config.emergency.start_admission = StartAdmission::Off;
    Engine::start_with_config(config).await
}
