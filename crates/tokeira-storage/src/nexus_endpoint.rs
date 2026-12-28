//! Nexus endpoints as the store keeps them, and the interface to that store.
//!
//! An endpoint is a name that a workflow can call, with the place that the call
//! goes to. Endpoints belong to the whole cluster and to no namespace, so every
//! node has to know them all: the workflow that calls one can have its shard
//! anywhere. The rows are therefore the only authority. What a node keeps of
//! them for its lookups is the runtime's business
//! (`tokeira_runtime::nexus::NexusEndpointRegistry`).
//!
//! The store gives each endpoint its ID, its version and its times. A caller
//! gives only the specification, as with the table's owner at v1.32.0
//! (`service/matching/nexus_endpoint_client.go:103-133 @ v1.32.0`).

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

/// The part of an endpoint that a client writes (`persistencespb.NexusEndpointSpec`,
/// `service/frontend/nexus_endpoint_client.go:230-240 @ v1.32.0`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NexusEndpointSpec {
    /// Unique among all endpoints of the cluster.
    pub name: String,
    /// The bytes of an encoded `temporal.api.common.v1.Payload`, or none if the
    /// endpoint has no description. They are given back as they came, and nothing
    /// here reads them.
    pub description: Vec<u8>,
    /// Where calls go.
    pub target: NexusEndpointSpecTarget,
}

/// Where an endpoint's calls go.
///
/// A worker target has the namespace's name and its ID. Dispatch needs the ID,
/// and a client reads the name. The name can't be found from the ID without
/// another lookup, so both are stored.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum NexusEndpointSpecTarget {
    /// A server outside the cluster.
    External {
        /// An `http` or `https` address.
        url: String,
    },
    /// The workers that poll a task queue of this cluster.
    Worker {
        /// The namespace's name, as the client wrote it.
        namespace_name: String,
        /// The namespace's ID, a UUID.
        namespace_id: String,
        /// The queue the workers poll.
        task_queue: String,
    },
}

/// One stored endpoint.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NexusEndpointRecord {
    /// A UUID in its usual text form, given by the store.
    pub id: String,
    /// 1 after the create, and one more after each update. An update has to name
    /// the version that it replaces
    /// (`common/persistence/nexus_endpoint_manager.go:130 @ v1.32.0`).
    pub version: i64,
    /// What the client wrote.
    pub spec: NexusEndpointSpec,
    /// When the endpoint was created. An update keeps it.
    pub created_time_unix_nanos: i64,
    /// When the endpoint was last updated, or 0 if it never was. Clients see the
    /// time only from version 2 on
    /// (`service/frontend/nexus_endpoint_client.go:458-462 @ v1.32.0`).
    pub last_modified_time_unix_nanos: i64,
}

impl NexusEndpointRecord {
    /// A new endpoint, in version 1.
    pub(crate) fn created(id: Uuid, spec: NexusEndpointSpec, now_unix_nanos: i64) -> Self {
        Self {
            id: id.to_string(),
            version: 1,
            spec,
            created_time_unix_nanos: now_unix_nanos,
            last_modified_time_unix_nanos: 0,
        }
    }
}

/// Why the store didn't do what it was asked.
///
/// The texts are for logs. The edge has a text of its own for each call, because
/// v1.32.0 words the same refusal differently for an update and a delete.
#[derive(Debug, thiserror::Error)]
pub enum NexusEndpointStoreError {
    /// Another endpoint has the name.
    #[error("nexus endpoint name already registered: {0}")]
    DuplicateName(String),
    /// No endpoint has the ID.
    #[error("nexus endpoint not found: {0}")]
    NotFound(String),
    /// An update named another version than the stored one.
    #[error("nexus endpoint version mismatch. received: {received} expected {expected}")]
    VersionMismatch {
        /// What the caller sent.
        received: i64,
        /// What is stored.
        expected: i64,
    },
    /// The store has no room for a name of this length. The limit that a call has
    /// by default is far lower.
    #[error("nexus endpoint name is longer than {longest} bytes")]
    NameTooLong {
        /// The longest name that the store can keep, in bytes.
        longest: usize,
    },
    /// The page token isn't one that a listing gave.
    #[error("malformed page token of a nexus endpoint listing")]
    MalformedPageToken,
    /// The store didn't answer, or refused the call for a reason that has nothing
    /// to do with endpoints. Whether a write took effect isn't known.
    #[error(transparent)]
    Store(#[from] anyhow::Error),
}

/// One page of a listing.
#[derive(Clone, Debug, PartialEq)]
pub struct NexusEndpointPage {
    /// In the order of their IDs.
    pub entries: Vec<NexusEndpointRecord>,
    /// The ID to go on after. A full page always has one, so the page after the
    /// last endpoint can be empty
    /// (`common/persistence/sql/nexus_endpoint_store.go:157-168 @ v1.32.0`).
    pub next_page_token: Option<String>,
}

impl NexusEndpointPage {
    pub(crate) fn new(entries: Vec<NexusEndpointRecord>, page_size: usize) -> Self {
        let next_page_token = entries
            .last()
            .filter(|_| entries.len() == page_size)
            .map(|last| last.id.clone());
        Self {
            entries,
            next_page_token,
        }
    }
}

/// The ID that a listing goes on after.
pub(crate) fn page_start(token: Option<&str>) -> Result<Option<Uuid>, NexusEndpointStoreError> {
    token
        .map(|token| {
            Uuid::parse_str(token).map_err(|_| NexusEndpointStoreError::MalformedPageToken)
        })
        .transpose()
}

/// The stored endpoints of a cluster.
///
/// Each call sees every write that was finished before it began, whichever node
/// made it. A text that isn't a UUID names no endpoint.
#[async_trait]
pub trait NexusEndpointStore: Send + Sync {
    /// Store a new endpoint. Of several creates of one name at the same time
    /// exactly one succeeds, and each other one gets
    /// [`NexusEndpointStoreError::DuplicateName`].
    async fn create(
        &self,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError>;

    /// The endpoint with this ID, or [`NexusEndpointStoreError::NotFound`].
    async fn get(&self, id: &str) -> Result<NexusEndpointRecord, NexusEndpointStoreError>;

    /// Replace the specification if the stored version is `expected_version`.
    ///
    /// v1.32.0 doesn't look whether another endpoint has the new name, so two can
    /// end up with one name and only one of them is found by it
    /// (`service/matching/nexus_endpoint_client.go:150-180 @ v1.32.0`). Here the
    /// update gets [`NexusEndpointStoreError::DuplicateName`].
    async fn update(
        &self,
        id: &str,
        expected_version: i64,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError>;

    /// Remove an endpoint, whatever its version. v1.32.0 asks a client for a
    /// version above 0 and doesn't compare it
    /// (`service/frontend/nexus_endpoint_client.go:147-163,386-394 @ v1.32.0`).
    async fn delete(&self, id: &str) -> Result<(), NexusEndpointStoreError>;

    /// The next endpoints in the order of their IDs, at most `page_size`. The
    /// endpoint that the token names may have been deleted since: the listing goes
    /// on behind its place.
    async fn list(
        &self,
        start_after_id: Option<&str>,
        page_size: usize,
    ) -> Result<NexusEndpointPage, NexusEndpointStoreError>;

    /// The endpoint with exactly this name.
    async fn find_by_name(
        &self,
        name: &str,
    ) -> Result<Option<NexusEndpointRecord>, NexusEndpointStoreError>;

    /// Since when an endpoint that isn't here doesn't exist, or `None` as long as
    /// that can't be said.
    ///
    /// 0.9.1 kept its endpoints in the memory of the node that was asked, so
    /// nobody could have them in this store before its first new node. Until the
    /// upgrade from it is finished, one can still be missing that workflows call.
    /// A store that this release created knows them all from its creation. The
    /// time never changes once there is one, also not in a later upgrade. It is
    /// the store's own.
    async fn complete_since(&self) -> Result<Option<OffsetDateTime>, NexusEndpointStoreError>;
}

#[cfg(test)]
mod tests;
