//! Durable namespace metadata, independent of workflow transitions.
//!
//! Persistence owns name uniqueness and conditional updates, matching
//! `common/persistence/sql/metadata.go:34-72,140-182 @ v1.31.0`. Admission caches
//! are derived views; management calls read this repository directly
//! (`service/frontend/namespace_handler.go:282,325,351-358,579-581 @ v1.31.0`).

use std::collections::BTreeMap;

use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokeira_types::NamespaceId;

/// Complete namespace record. The ID survives renaming and deletion marking
/// (`service/worker/deletenamespace/activities.go:143-163,207-219 @ v1.31.0`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredNamespace {
    /// Immutable random registration ID and repository primary key
    /// (`service/frontend/namespace_handler.go:185 @ v1.31.0`).
    pub namespace_id: NamespaceId,
    /// Unique current name, including names of deleted tombstones.
    pub name: String,
    /// Caller description, retained verbatim.
    pub description: String,
    /// Caller owner address, retained without validation.
    pub owner_email: String,
    /// Caller metadata; the edge applies the public merge semantics.
    pub data: BTreeMap<String, String>,
    /// Whether the namespace is global.
    pub is_global: bool,
    /// Whether visibility queries are admitted.
    pub visibility_enabled: bool,
    /// Deletion marker retained until execution reclaim completes.
    pub deleted: bool,
    /// Requested delay after execution reclaim, persisted when marking deleted
    /// (`service/worker/deletenamespace/reclaimresources/workflow.go:178-193 @ v1.31.0`).
    pub delete_delay: time::Duration,
    /// Earliest record removal, set once with a revision check after reclaim.
    /// Recovery retains this deadline rather than restarting the delay
    /// (`service/worker/deletenamespace/reclaimresources/workflow.go:175-200 @ v1.31.0`).
    pub remove_after: Option<time::OffsetDateTime>,
    /// Workflow history retention, including subsecond precision.
    pub retention: time::Duration,
    /// Repository-assigned revision, starting at one; ignored on input.
    pub revision: u64,
}

/// Expected refusals of a namespace mutation; no partial write is applied.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum NamespaceWriteError {
    /// A live record or tombstone already owns the name.
    #[error("namespace name already exists: {0}")]
    NameExists(String),
    /// Another record already owns the immutable ID.
    #[error("namespace ID already exists: {0:?}")]
    IdExists(NamespaceId),
    /// The read revision is stale, the record vanished, or DSQL rejected OCC.
    #[error("namespace changed concurrently; retry the request")]
    Conflict,
}

/// Authority for namespace management across nodes and restarts.
///
/// Create and rename enforce name uniqueness atomically, tombstones included.
/// Replacement compares the read revision and never retries a stale merge. The
/// edge maps a conflict to Unavailable, as in `common/persistence/sql/common.go:64-75
/// @ v1.31.0`. List includes deleted records for registry hydration
/// (`common/namespace/nsregistry/registry.go:542-553 @ v1.31.0`).
#[async_trait]
pub trait NamespaceRepository: Send + Sync {
    /// Create with revision one, refusing a taken name or ID distinctly.
    async fn create_namespace(&self, record: StoredNamespace) -> Result<StoredNamespace>;
    /// Read by current name directly from persistence.
    async fn load_namespace(&self, name: &str) -> Result<Option<StoredNamespace>>;
    /// Read by immutable ID, including a deletion tombstone.
    async fn load_namespace_by_id(&self, id: NamespaceId) -> Result<Option<StoredNamespace>>;
    /// Enumerate all records in deterministic name order, including tombstones.
    async fn list_namespaces(&self) -> Result<Vec<StoredNamespace>>;
    /// Replace the entire record selected by its ID only at `expected_revision`.
    /// The next revision is assigned by storage; a rename cannot take another name.
    async fn replace_namespace(
        &self,
        record: StoredNamespace,
        expected_revision: u64,
    ) -> Result<StoredNamespace>;
    /// Remove by immutable ID after reclaim; return whether a record existed.
    async fn delete_namespace(&self, id: NamespaceId) -> Result<bool>;
}

#[cfg(test)]
pub(crate) mod tests;
