//! Durable namespace metadata, independent of workflow transitions.
//!
//! Persistence owns name uniqueness and conditional updates, matching
//! `common/persistence/sql/metadata.go:34-72,140-182 @ v1.31.0`. Admission caches
//! are derived views; management calls read this repository directly
//! (`service/frontend/namespace_handler.go:282,325,351-358,579-581 @ v1.31.0`).

use std::collections::BTreeMap;

use anyhow::{Result, bail, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokeira_types::NamespaceId;

/// Namespace lifecycle state, one of v1.31.0's three
/// (`temporal/api/enums/v1/namespace.proto`; allowed moves in
/// `service/frontend/namespace_handler.go:1117-1152 @ v1.31.0`).
///
/// Stored by variant position: append new variants, never reorder these.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum NamespaceState {
    /// Accepts every call.
    #[default]
    Registered,
    /// Accepts every call except those that start new work.
    Deprecated,
    /// Accepts only `DeleteNamespace` and the calls outside the state check.
    Deleted,
}

/// A `DeleteNamespace` in progress: the durable form of v1.31.0's running
/// `ReclaimResourcesWorkflow`
/// (`service/worker/deletenamespace/workflow.go:170-188 @ v1.31.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceDeletion {
    /// Requested delay between execution reclaim and record removal
    /// (`service/worker/deletenamespace/reclaimresources/workflow.go:178-193 @ v1.31.0`).
    pub delay: time::Duration,
    /// Earliest record removal, set once with a revision check after reclaim.
    /// Recovery retains this deadline rather than restarting the delay
    /// (`service/worker/deletenamespace/reclaimresources/workflow.go:175-200 @ v1.31.0`).
    pub remove_after: Option<time::OffsetDateTime>,
}

/// Complete namespace record. The ID survives renaming and deletion marking
/// (`service/worker/deletenamespace/activities.go:143-163,207-219 @ v1.31.0`).
///
/// The state and the deletion are separate facts. `UpdateNamespace` and
/// `DeprecateNamespace` store a state and start nothing; only `DeleteNamespace`
/// stores a deletion, and only a record with one is reclaimed
/// (`service/frontend/namespace_handler.go:434-440,619-663`;
/// `service/worker/deletenamespace/workflow.go:140-188 @ v1.31.0`).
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
    /// Lifecycle state.
    pub state: NamespaceState,
    /// The `DeleteNamespace` in progress, if any. Absent on a namespace that an
    /// update only marked deleted.
    pub deletion: Option<NamespaceDeletion>,
    /// Workflow history retention, including subsecond precision.
    pub retention: time::Duration,
    /// Repository-assigned revision, starting at one; ignored on input.
    pub revision: u64,
}

/// The version [`encode_namespace_document`] writes.
///
/// Version 1 held one `deleted` flag for both the state and the deletion.
/// Version 2 holds them apart. An upgrade stops every node of the earlier
/// release first, so no reader of version 1 alone ever meets a version 2 record.
pub const NAMESPACE_DOCUMENT_VERSION: u32 = 2;

/// The fields of a version 1 document after its version, in their stored order.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct NamespaceDocumentV1 {
    pub(crate) namespace_id: NamespaceId,
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) owner_email: String,
    pub(crate) data: BTreeMap<String, String>,
    pub(crate) is_global: bool,
    pub(crate) visibility_enabled: bool,
    pub(crate) deleted: bool,
    pub(crate) delete_delay: time::Duration,
    pub(crate) remove_after: Option<time::OffsetDateTime>,
    pub(crate) retention: time::Duration,
    pub(crate) revision: u64,
}

/// The fields of a version 2 document after its version, in their stored order.
#[derive(Serialize, Deserialize)]
struct NamespaceDocumentV2 {
    namespace_id: NamespaceId,
    name: String,
    description: String,
    owner_email: String,
    data: BTreeMap<String, String>,
    is_global: bool,
    visibility_enabled: bool,
    state: NamespaceState,
    deletion: Option<NamespaceDeletion>,
    retention: time::Duration,
    revision: u64,
}

impl From<NamespaceDocumentV1> for StoredNamespace {
    /// Read a record an earlier release wrote.
    ///
    /// Its `deleted` flag is the state. It is also a deletion in progress only
    /// when the record carries a mark that just that release's `DeleteNamespace`
    /// leaves: the deleted-name suffix or a removal deadline. A record an update
    /// marked deleted has neither, and v1.31.0 reclaims nothing for it
    /// (`service/frontend/namespace_handler.go:434-440 @ v1.31.0`).
    fn from(document: NamespaceDocumentV1) -> Self {
        let deletion = (document.deleted
            && (document.remove_after.is_some()
                || has_deleted_name_suffix(&document.name, document.namespace_id)))
        .then_some(NamespaceDeletion {
            delay: document.delete_delay,
            remove_after: document.remove_after,
        });
        Self {
            namespace_id: document.namespace_id,
            name: document.name,
            description: document.description,
            owner_email: document.owner_email,
            data: document.data,
            is_global: document.is_global,
            visibility_enabled: document.visibility_enabled,
            state: if document.deleted {
                NamespaceState::Deleted
            } else {
                NamespaceState::Registered
            },
            deletion,
            retention: document.retention,
            revision: document.revision,
        }
    }
}

/// Whether `name` ends with `-deleted-` and a prefix of `id` of five characters
/// or more, the suffix `DeleteNamespace` renames to
/// (`service/worker/deletenamespace/activities.go:171-205 @ v1.31.0`). The full
/// ID is included: the earlier release could lengthen the prefix that far.
fn has_deleted_name_suffix(name: &str, id: NamespaceId) -> bool {
    let id = id.0.to_string();
    (5..=id.len()).any(|len| name.ends_with(&format!("-deleted-{}", &id[..len])))
}

/// A version 1 document's bytes, as the earlier release wrote them.
#[cfg(test)]
pub(crate) fn encode_namespace_document_v1(document: &NamespaceDocumentV1) -> Vec<u8> {
    let mut bytes = postcard::to_allocvec(&1_u32).expect("version encodes");
    bytes.extend(postcard::to_allocvec(document).expect("document encodes"));
    bytes
}

/// Serialize one complete namespace record as the current document version.
pub fn encode_namespace_document(record: &StoredNamespace) -> Result<Vec<u8>> {
    ensure!(
        record.revision > 0,
        "stored namespace revision must be positive"
    );
    let mut bytes = postcard::to_allocvec(&NAMESPACE_DOCUMENT_VERSION)?;
    bytes.extend(postcard::to_allocvec(&NamespaceDocumentV2 {
        namespace_id: record.namespace_id,
        name: record.name.clone(),
        description: record.description.clone(),
        owner_email: record.owner_email.clone(),
        data: record.data.clone(),
        is_global: record.is_global,
        visibility_enabled: record.visibility_enabled,
        state: record.state,
        deletion: record.deletion,
        retention: record.retention,
        revision: record.revision,
    })?);
    Ok(bytes)
}

/// Deserialize and validate one namespace record of either document version.
pub fn decode_namespace_document(bytes: &[u8]) -> Result<StoredNamespace> {
    let (version, body) = postcard::take_from_bytes::<u32>(bytes)?;
    let record = match version {
        1 => postcard::from_bytes::<NamespaceDocumentV1>(body)?.into(),
        NAMESPACE_DOCUMENT_VERSION => {
            let document: NamespaceDocumentV2 = postcard::from_bytes(body)?;
            StoredNamespace {
                namespace_id: document.namespace_id,
                name: document.name,
                description: document.description,
                owner_email: document.owner_email,
                data: document.data,
                is_global: document.is_global,
                visibility_enabled: document.visibility_enabled,
                state: document.state,
                deletion: document.deletion,
                retention: document.retention,
                revision: document.revision,
            }
        }
        other => bail!("unsupported namespace document version {other}"),
    };
    ensure!(
        record.revision > 0,
        "stored namespace revision must be positive"
    );
    Ok(record)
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
