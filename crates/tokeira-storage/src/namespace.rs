//! Durable namespace metadata, independent of workflow transitions.
//!
//! Persistence owns name uniqueness and conditional updates, matching
//! `common/persistence/sql/metadata.go:34-72,140-182 @ v1.32.0`. Admission caches
//! are derived views; management calls read this repository directly
//! (`service/frontend/namespace_handler.go:287,334,389-396,617-619 @ v1.32.0`).

use std::collections::BTreeMap;

use anyhow::{Result, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokeira_types::NamespaceId;

use crate::{SharedForms, UpgradeNotFinished};

/// Namespace lifecycle state, one of v1.32.0's three
/// (`temporal/api/enums/v1/namespace.proto`; allowed moves in
/// `service/frontend/namespace_handler.go:1168-1203 @ v1.32.0`).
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

/// A `DeleteNamespace` in progress: the durable form of v1.32.0's running
/// `ReclaimResourcesWorkflow`
/// (`service/worker/deletenamespace/workflow.go:170-188 @ v1.32.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceDeletion {
    /// Requested delay between execution reclaim and record removal
    /// (`service/worker/deletenamespace/reclaimresources/workflow.go:178-193 @ v1.32.0`).
    pub delay: time::Duration,
    /// Earliest record removal, set once with a revision check after reclaim.
    /// Recovery retains this deadline rather than restarting the delay
    /// (`service/worker/deletenamespace/reclaimresources/workflow.go:175-200 @ v1.32.0`).
    pub remove_after: Option<time::OffsetDateTime>,
}

/// Complete namespace record. The ID survives renaming and deletion marking
/// (`service/worker/deletenamespace/activities.go:143-163,207-219 @ v1.32.0`).
///
/// The state and the deletion are separate facts. `UpdateNamespace` and
/// `DeprecateNamespace` store a state and start nothing; only `DeleteNamespace`
/// stores a deletion, and only a record with one is reclaimed
/// (`service/frontend/namespace_handler.go:472-478,657-701`;
/// `service/worker/deletenamespace/workflow.go:140-188 @ v1.32.0`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredNamespace {
    /// Immutable random registration ID and repository primary key
    /// (`service/frontend/namespace_handler.go:190 @ v1.32.0`).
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
/// Version 1 holds one `deleted` flag for both the state and the deletion.
/// Version 2 holds them apart. Release 0.9.1 reads version 1 alone, and one
/// version 2 row fails its whole listing, and with it a node's start and its
/// refresh. A repository therefore writes version 1 until the upgrade is
/// finished (`encode_namespace_for`). Both versions are always read.
pub const NAMESPACE_DOCUMENT_VERSION: u32 = 2;

/// The version that 0.9.1 reads and writes.
const PREVIOUS_NAMESPACE_DOCUMENT_VERSION: u32 = 1;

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
    /// marked deleted has neither, and v1.32.0 reclaims nothing for it
    /// (`service/frontend/namespace_handler.go:472-478 @ v1.32.0`).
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
/// (`service/worker/deletenamespace/activities.go:171-205 @ v1.32.0`). The full
/// ID is included: the earlier release could lengthen the prefix that far.
fn has_deleted_name_suffix(name: &str, id: NamespaceId) -> bool {
    let id = id.0.to_string();
    (5..=id.len()).any(|len| name.ends_with(&format!("-deleted-{}", &id[..len])))
}

impl NamespaceDocumentV1 {
    /// The version 1 fields of `record`, with the state as the `deleted` flag.
    /// They can say less than the record does: see [`Self::of`].
    fn fields(record: &StoredNamespace) -> Self {
        let deletion = record.deletion;
        Self {
            namespace_id: record.namespace_id,
            name: record.name.clone(),
            description: record.description.clone(),
            owner_email: record.owner_email.clone(),
            data: record.data.clone(),
            is_global: record.is_global,
            visibility_enabled: record.visibility_enabled,
            deleted: record.state == NamespaceState::Deleted,
            // 0.9.1 writes an empty delay for a namespace without a deletion.
            delete_delay: deletion.map_or(time::Duration::ZERO, |deletion| deletion.delay),
            remove_after: deletion.and_then(|deletion| deletion.remove_after),
            retention: record.retention,
            revision: record.revision,
        }
    }

    /// The document that means `record` to both releases, if there is one.
    ///
    /// Version 1 has no deprecated state. A deleted namespace without a deletion
    /// has none either: at its start 0.9.1 resumes the deletion of every
    /// namespace with the flag, and deletes all its runs
    /// (`resume_namespace_deletions`,
    /// `crates/tokeira-edge/src/operator_service.rs @ v0.9.1`). The last check
    /// keeps a deletion that this release couldn't find again in the document.
    fn of(record: &StoredNamespace) -> Option<Self> {
        match (record.state, record.deletion) {
            (NamespaceState::Registered, None) | (NamespaceState::Deleted, Some(_)) => {}
            _ => return None,
        }
        let document = Self::fields(record);
        (StoredNamespace::from(document.clone()) == *record).then_some(document)
    }
}

/// Serialize the fields of a version 1 document, byte for byte as 0.9.1 does.
pub(crate) fn encode_namespace_document_v1(document: &NamespaceDocumentV1) -> Result<Vec<u8>> {
    ensure!(
        document.revision > 0,
        "stored namespace revision must be positive"
    );
    let mut bytes = postcard::to_allocvec(&PREVIOUS_NAMESPACE_DOCUMENT_VERSION)?;
    bytes.extend(postcard::to_allocvec(document)?);
    Ok(bytes)
}

/// Serialize `record` for a repository, in the version that `forms` allows.
///
/// Every repository write goes through here, so none can store a document that
/// stops the nodes of the release before. `stored` is the document that the
/// write replaces, read at the revision that the write expects.
///
/// # Errors
///
/// [`UpgradeNotFinished`] when `record` has no version 1 document while an
/// earlier node may be left, unless `stored` has the same state and deletion.
/// Then the write changes neither, and it keeps the version it found: a version
/// 2 document proves that another node has seen the end of the upgrade, and a
/// version 1 document already means to 0.9.1 what it will mean after the write.
pub(crate) fn encode_namespace_for(
    forms: SharedForms,
    record: &StoredNamespace,
    stored: Option<&[u8]>,
) -> Result<Vec<u8>> {
    if forms == SharedForms::Current {
        return encode_namespace_document(record);
    }
    if let Some(document) = NamespaceDocumentV1::of(record) {
        return encode_namespace_document_v1(&document);
    }
    if let Some(stored) = stored {
        let before = decode_namespace_document(stored)?;
        if (before.state, before.deletion) == (record.state, record.deletion) {
            return match postcard::take_from_bytes::<u32>(stored)?.0 {
                PREVIOUS_NAMESPACE_DOCUMENT_VERSION => {
                    encode_namespace_document_v1(&NamespaceDocumentV1::fields(record))
                }
                _ => encode_namespace_document(record),
            };
        }
    }
    Err(UpgradeNotFinished.into())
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

/// Namespace metadata decodes in the frontend. Keep the cause distinct from
/// history failures so the public status survives repository context.
#[derive(Debug, thiserror::Error)]
#[error("error deserializing using postcard encoding: {0}")]
pub struct NamespaceDecodeError(#[source] anyhow::Error);

/// Deserialize and validate one namespace record of either document version.
pub fn decode_namespace_document(bytes: &[u8]) -> Result<StoredNamespace> {
    // Version zero and a missing revision also make the document invalid.
    // Preserve the typed retry for a version that a newer reader understands.
    read_namespace_document(bytes).map_err(|error| {
        if crate::codec::UnknownStoredForm::in_chain(&error).is_some() {
            error
        } else {
            NamespaceDecodeError(error).into()
        }
    })
}

fn read_namespace_document(bytes: &[u8]) -> Result<StoredNamespace> {
    let (version, body) = postcard::take_from_bytes::<u32>(bytes)?;
    let record = match version {
        PREVIOUS_NAMESPACE_DOCUMENT_VERSION => {
            postcard::from_bytes::<NamespaceDocumentV1>(body)?.into()
        }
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
        other => {
            return Err(crate::codec::unsupported_version(
                "namespace document",
                other,
                NAMESPACE_DOCUMENT_VERSION,
            ));
        }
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
/// @ v1.32.0`. List includes deleted records for registry hydration
/// (`common/namespace/nsregistry/registry.go:558-569 @ v1.32.0`).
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
    /// Remove `record` after its reclaim, only while it is stored exactly as the caller
    /// read it. Return whether it was there.
    ///
    /// The ID and the revision alone don't identify what was read. A start registers
    /// `default` again under its fixed ID once the deleted one is gone, and its
    /// revisions begin at one again.
    ///
    /// # Errors
    ///
    /// [`NamespaceWriteError::Conflict`] when another record has the ID, which stays.
    async fn delete_namespace(&self, record: &StoredNamespace) -> Result<bool>;
}

#[cfg(test)]
pub(crate) mod tests;
