//! Construction policy shared by the runtime and its embedding stack.
//!
//! Production always starts its background drivers. Deterministic fixtures need
//! the same serving graph with explicit passes, so manual policy is feature gated.

use crate::RuntimeShutdownHandle;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokeira_types::{IdentitySource, IncarnationId, RandomIdentities, dsql_spread_uuid};
use uuid::Uuid;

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

/// Ids that follow from a node's incarnation id and the number of ids drawn
/// before.
///
/// A simulation runs one task at a time in an order that comes from its seed, so
/// each run of the seed draws the same run ids and the same random delays.
#[derive(Debug)]
struct IdsOfIncarnation {
    node_id: IncarnationId,
    drawn: AtomicU64,
}

impl IdentitySource for IdsOfIncarnation {
    fn next_uuid(&self) -> Uuid {
        // Each number has to be handed out once; nothing else is read with it.
        let drawn = self.drawn.fetch_add(1, Ordering::Relaxed);
        let spread = dsql_spread_uuid(&[self.node_id.0.as_bytes(), &drawn.to_le_bytes()]);
        // Version 4, as every id is that production draws.
        uuid::Builder::from_random_bytes(spread.into_bytes()).into_uuid()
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

    /// Let every id that the node draws follow from `node_id`, where production
    /// draws at random.
    ///
    /// Only for a caller that chooses the ids of its nodes, as a simulation does
    /// from its seed, and never uses one for two starts: on one store those would
    /// hand out the same ids twice.
    #[must_use]
    pub fn with_ids_of(mut self, node_id: IncarnationId) -> Self {
        self.identities = Arc::new(IdsOfIncarnation {
            node_id,
            drawn: AtomicU64::new(0),
        });
        self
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
    /// Attach a nonblocking notification gate before any component is cloned. Without manual
    /// construction no hint has a key, so only a gate that takes those without one can be
    /// attached: any other would see every hint and decide about none.
    #[cfg(feature = "test-support")]
    pub fn with_hint_gate(
        mut self,
        gate: Option<Arc<dyn tokeira_storage::test_hooks::HintGate>>,
    ) -> Self {
        assert!(
            self.tasks.is_manual() || gate.as_ref().is_some_and(|gate| gate.takes_unkeyed()),
            "a hint gate requires manual construction or has to take unkeyed hints"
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_of_an_incarnation_repeat_for_it_alone() {
        let ids = |node_id| {
            let construction =
                RuntimeConstruction::default().with_ids_of(IncarnationId(Uuid::from_u128(node_id)));
            // A clone goes on with the sequence, as the parts of one node do.
            let clone = construction.clone();
            [&construction, &clone, &construction].map(|part| part.identities().next_uuid())
        };
        let drawn = ids(1);
        assert_eq!(drawn, ids(1));
        assert_eq!(drawn[0].get_version(), Some(uuid::Version::Random));
        let mut all = [drawn, ids(2)].concat();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), 6, "an id was drawn twice");
    }
}
