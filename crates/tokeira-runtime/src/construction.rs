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
    /// Per-stack instrumentation, installed before placement and recovery reads.
    #[cfg(feature = "test-support")]
    store_hook: Option<Arc<dyn tokeira_storage::test_hooks::StoreHook>>,
    #[cfg(feature = "test-support")]
    hint_gate: Option<Arc<dyn tokeira_storage::test_hooks::HintGate>>,
}

impl Default for RuntimeConstruction {
    fn default() -> Self {
        Self {
            tasks: RuntimeShutdownHandle::new(),
            identities: Arc::new(RandomIdentities),
            #[cfg(feature = "test-support")]
            store_hook: None,
            #[cfg(feature = "test-support")]
            hint_gate: None,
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
        Self {
            tasks,
            identities,
            store_hook: None,
            #[cfg(feature = "test-support")]
            hint_gate: None,
        }
    }

    /// Attach instrumentation only to manual construction; production keeps its
    /// original repository type even when test support is compiled.
    #[cfg(feature = "test-support")]
    pub fn with_store_hook(
        mut self,
        hook: Option<Arc<dyn tokeira_storage::test_hooks::StoreHook>>,
    ) -> Self {
        assert!(
            self.tasks.is_manual(),
            "store hooks require manual construction"
        );
        self.tasks
            .set_activity(hook.as_ref().and_then(|hook| hook.activity()));
        self.store_hook = hook;
        self
    }

    /// Hook to wrap the run and lease roles before startup accesses the store.
    #[cfg(feature = "test-support")]
    pub fn store_hook(&self) -> Option<&Arc<dyn tokeira_storage::test_hooks::StoreHook>> {
        self.store_hook.as_ref()
    }
    /// Attach a nonblocking notification gate before any component is cloned.
    #[cfg(feature = "test-support")]
    pub fn with_hint_gate(
        mut self,
        gate: Option<Arc<dyn tokeira_storage::test_hooks::HintGate>>,
    ) -> Self {
        assert!(
            self.tasks.is_manual(),
            "hint gates require manual construction"
        );
        self.hint_gate = gate;
        self
    }

    /// Shared fixture gate for runtime and edge notifications.
    #[cfg(feature = "test-support")]
    pub fn hint_gate(&self) -> Option<&Arc<dyn tokeira_storage::test_hooks::HintGate>> {
        self.hint_gate.as_ref()
    }
}
