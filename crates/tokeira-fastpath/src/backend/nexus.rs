//! What the calls of workflows over Nexus go through.

use std::{fmt, sync::Arc};

use tokeira_runtime::{
    NexusCompletionClient, NexusCompletionRuntimeConfig, NoopNexusCompletionClient,
};

/// The server's ways out over Nexus. The normal engine has the same.
#[derive(Clone)]
pub struct NexusDeps {
    /// Tells completion callbacks how a workflow has ended.
    pub completions: Arc<dyn NexusCompletionClient>,
    /// How that is done, and how often it is tried.
    pub completion_config: NexusCompletionRuntimeConfig,
}

impl Default for NexusDeps {
    /// Nobody is called.
    fn default() -> Self {
        Self {
            completions: Arc::new(NoopNexusCompletionClient),
            completion_config: NexusCompletionRuntimeConfig::default(),
        }
    }
}

impl fmt::Debug for NexusDeps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NexusDeps")
            .field("completion_config", &self.completion_config)
            .finish_non_exhaustive()
    }
}
