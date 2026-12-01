//! Construction policy shared by the runtime and its embedding stack.
//!
//! Production always starts its background drivers. Deterministic fixtures need
//! the same serving graph with explicit passes, so manual policy is feature gated.

use crate::RuntimeShutdownHandle;
use std::sync::Arc;
use tokeira_types::{IdentitySource, RandomIdentities};

/// Startup dependencies that must be shared before any task is spawned.
#[derive(Clone, Debug)]
pub struct RuntimeConstruction {
    /// Installed before the first spawn so startup and serving share one boundary.
    pub(crate) tasks: RuntimeShutdownHandle,
    /// Shared rather than copied, preserving one sequence across graph branches.
    pub(crate) identities: Arc<dyn IdentitySource>,
}

impl Default for RuntimeConstruction {
    fn default() -> Self {
        Self {
            tasks: RuntimeShutdownHandle::new(),
            identities: Arc::new(RandomIdentities),
        }
    }
}

impl RuntimeConstruction {
    /// Whether production's autonomous drivers should be started.
    pub fn background_enabled(&self) -> bool {
        !self.tasks.is_manual()
    }

    /// Allocation source installed before construction mints node identities.
    pub fn identities(&self) -> &Arc<dyn IdentitySource> {
        &self.identities
    }

    /// Build request-serving tasks without autonomous background drivers.
    /// The caller must retain the returned owner's cancellation and join boundary.
    #[cfg(feature = "test-support")]
    pub fn manual(identities: Arc<dyn IdentitySource>, tasks: RuntimeShutdownHandle) -> Self {
        assert!(
            tasks.is_manual(),
            "manual construction requires an abortable owner"
        );
        Self { tasks, identities }
    }
}
