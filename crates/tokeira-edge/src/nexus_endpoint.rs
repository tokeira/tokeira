//! The Nexus endpoint admin: the OperatorService `*NexusEndpoint(s)` CRUD/list
//! operations, ground-truthed to Temporal `v1.32.0` (`AGENTS §8`).
//!
//! This is the thin admission/translation seam over the stored endpoints. It
//! validates requests (the verbatim v1.32.0 issues), translates the public Nexus
//! API spec to the stored form and back, and maps the store's outcomes to the
//! exact gRPC codes. It owns no durable state and implements no dispatch.
//!
//! ## Where the calls go
//!
//! v1.32.0 sends create, update and delete to the one matching host that owns the
//! table, and reads get and list straight from persistence, so that a client sees
//! what it wrote (`service/frontend/nexus_endpoint_client.go:30-34 @ v1.32.0`).
//! Tokeira's table needs no owner: its rows settle a race themselves
//! ([`NexusEndpointStore`](tokeira_runtime::nexus::NexusEndpointStore)). Get and
//! list read the store too. A write goes through the node's
//! [`NexusEndpointRegistry`], which then forgets what it had read, so a call that
//! follows on the same node uses the new state.
//!
//! ## Authorization
//!
//! Endpoints are **global** resources, so the admin itself carries no namespace;
//! the calling [`OperatorService`](crate::operator_service::OperatorService) gates
//! every operation through the operator interceptor (`OperatorWrite` for create/
//! update/delete, `OperatorRead` for get/list) before delegating here — the same
//! authz path as the other OperatorService RPCs.

use std::sync::Arc;

use async_trait::async_trait;
use prost::Message as _;
use tokeira_proto::{common, operatorservice, public::temporal::api::nexus::v1 as nexus_v1};
use tokeira_runtime::nexus::{
    NexusEndpointRecord, NexusEndpointRegistry, NexusEndpointSpec, NexusEndpointSpecTarget,
    NexusEndpointStoreError,
};

use crate::{
    errors::{EdgeError, EdgeResult},
    namespace_cache::NamespaceCache,
};

/// `^[a-zA-Z][a-zA-Z0-9\-]*[a-zA-Z0-9]$` — the endpoint-name regex
/// (`EndpointNameRegex @ v1.32.0`). Matched by hand (no `regex` dep): first char
/// ASCII-alpha, last char ASCII-alphanumeric, interior ASCII-alphanumeric or `-`,
/// minimum length 2.
fn endpoint_name_matches_regex(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.len() < 2 {
        return false;
    }
    let is_alpha = |b: u8| b.is_ascii_alphabetic();
    let is_alnum = |b: u8| b.is_ascii_alphanumeric();
    if !is_alpha(bytes[0]) || !is_alnum(bytes[bytes.len() - 1]) {
        return false;
    }
    bytes[1..bytes.len() - 1]
        .iter()
        .all(|&b| is_alnum(b) || b == b'-')
}

/// How a description that is present and empty is stored: the payload's field `data` with a
/// length of zero.
///
/// Its usual encoding has no bytes, and a stored description without bytes means that there
/// is none. v1.32.0 keeps the two apart, because it stores the message with its presence
/// (`service/frontend/nexus_endpoint_client.go:230-240,460-470 @ v1.32.0`). Any protobuf
/// reader takes these bytes for an empty payload.
const EMPTY_DESCRIPTION: &[u8] = &[0x12, 0];

/// The six Nexus endpoint admin limits (the runtime values; the config surface that
/// carries the v1.32.0-faithful defaults lives in `tokeira-config`, mapped in at the
/// bootstrap so the edge stays config-agnostic — the same pattern as the activity
/// `max_id_length`). Defaults here mirror `common/dynamicconfig/constants.go @
/// v1.32.0` so a directly-constructed admin (tests) is still faithful.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NexusEndpointLimits {
    pub name_max_length: usize,
    pub external_url_max_length: usize,
    pub description_max_size: usize,
    pub task_queue_max_length: usize,
    pub list_default_page_size: usize,
    pub list_max_page_size: usize,
}

impl Default for NexusEndpointLimits {
    fn default() -> Self {
        Self {
            name_max_length: 200,
            external_url_max_length: 4 * 1024,
            description_max_size: 20_000,
            task_queue_max_length: 1000,
            list_default_page_size: 100,
            list_max_page_size: 1000,
        }
    }
}

/// Resolves a namespace name for the Worker-target check. `namespace_id` returns the
/// namespace's id when it exists, or `None` when it does not (the
/// `FAILED_PRECONDITION` "could not verify namespace…" branch). A trait so the admin
/// is testable without a full namespace cache.
#[async_trait]
pub trait NexusNamespaceResolver: Send + Sync {
    /// The id for `name`, or `None` if the namespace does not exist.
    async fn namespace_id(&self, name: &str) -> Option<String>;
}

/// [`NexusNamespaceResolver`] backed by the edge namespace cache: a namespace exists
/// iff the cache has it, using the immutable ID stored in that record
/// (the deterministic id the rest of the edge routes on, so dispatch resolves the
/// same namespace).
pub struct CacheNamespaceResolver {
    cache: Arc<dyn NamespaceCache>,
}

// Manual impl: composed of trait objects with no `Debug` bound.
impl std::fmt::Debug for CacheNamespaceResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheNamespaceResolver")
            .finish_non_exhaustive()
    }
}

impl CacheNamespaceResolver {
    pub fn new(cache: Arc<dyn NamespaceCache>) -> Self {
        Self { cache }
    }
}

#[async_trait]
impl NexusNamespaceResolver for CacheNamespaceResolver {
    async fn namespace_id(&self, name: &str) -> Option<String> {
        match self.cache.get(name).await {
            Ok(Some(namespace)) => Some(namespace.namespace_id.0.to_string()),
            _ => None,
        }
    }
}

/// The Nexus endpoint admin over the node's [`NexusEndpointRegistry`].
pub struct NexusEndpointAdmin {
    endpoints: NexusEndpointRegistry,
    namespaces: Arc<dyn NexusNamespaceResolver>,
    limits: NexusEndpointLimits,
}

// Manual impl: composed of trait objects with no `Debug` bound.
impl std::fmt::Debug for NexusEndpointAdmin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NexusEndpointAdmin").finish_non_exhaustive()
    }
}

impl NexusEndpointAdmin {
    /// Administer the endpoints through the registry that the node's dispatch
    /// uses too, so that the node calls what a client has just written.
    pub fn new(
        endpoints: NexusEndpointRegistry,
        namespaces: Arc<dyn NexusNamespaceResolver>,
        limits: NexusEndpointLimits,
    ) -> Self {
        // An operator can raise the limits. Over DSQL's own limit for one value its error
        // would have the client try again without end. Two values of this size fit into
        // one row. v1.32.0 has no upper bound (common/dynamicconfig/constants.go:615-640
        // @ v1.32.0).
        let most = |limit: usize| limit.min(tokeira_storage::value_parts::PART_BYTES);
        Self {
            endpoints,
            namespaces,
            limits: NexusEndpointLimits {
                external_url_max_length: most(limits.external_url_max_length),
                description_max_size: most(limits.description_max_size),
                task_queue_max_length: most(limits.task_queue_max_length),
                ..limits
            },
        }
    }

    /// Create an endpoint (`Create @ v1.32.0`): validate the spec, translate, then
    /// the store authors the id/version and returns the persisted entry.
    pub async fn create(
        &self,
        req: operatorservice::CreateNexusEndpointRequest,
    ) -> EdgeResult<operatorservice::CreateNexusEndpointResponse> {
        let spec = self.validate_and_translate_spec(req.spec).await?;
        let record = self
            .endpoints
            .create(spec, now_unix_nanos())
            .await
            .map_err(|e| map_store_error(e, StoreOp::Create))?;
        Ok(operatorservice::CreateNexusEndpointResponse {
            endpoint: Some(self.record_to_proto(record)),
        })
    }

    /// Read an endpoint by id (`Get @ v1.32.0`, read-after-write).
    pub async fn get(
        &self,
        req: operatorservice::GetNexusEndpointRequest,
    ) -> EdgeResult<operatorservice::GetNexusEndpointResponse> {
        validate_endpoint_id(&req.id)?;
        let record = self
            .endpoints
            .store()
            .get(&req.id)
            .await
            .map_err(|e| map_store_error(e, StoreOp::Get(&req.id)))?;
        Ok(operatorservice::GetNexusEndpointResponse {
            endpoint: Some(self.record_to_proto(record)),
        })
    }

    /// Update an endpoint (`Update @ v1.32.0`): validate the spec, then the store
    /// applies the mutation iff the supplied version matches.
    pub async fn update(
        &self,
        req: operatorservice::UpdateNexusEndpointRequest,
    ) -> EdgeResult<operatorservice::UpdateNexusEndpointResponse> {
        let spec = self.validate_and_translate_spec(req.spec).await?;
        let record = self
            .endpoints
            .update(&req.id, req.version, spec, now_unix_nanos())
            .await
            .map_err(|e| map_store_error(e, StoreOp::Update))?;
        Ok(operatorservice::UpdateNexusEndpointResponse {
            endpoint: Some(self.record_to_proto(record)),
        })
    }

    /// Delete an endpoint (`Delete @ v1.32.0`): validate id + `version > 0`, then
    /// delete by id. The version is **not** CAS-checked — v1.32.0's matching delete
    /// removes by id without comparing the version (`service/matching/
    /// nexus_endpoint_client.go:200-220 @ v1.32.0`); the `> 0` guard is the only
    /// version rule.
    pub async fn delete(
        &self,
        req: operatorservice::DeleteNexusEndpointRequest,
    ) -> EdgeResult<operatorservice::DeleteNexusEndpointResponse> {
        validate_delete_request(&req)?;
        self.endpoints
            .delete(&req.id)
            .await
            .map_err(|e| map_store_error(e, StoreOp::Delete))?;
        Ok(operatorservice::DeleteNexusEndpointResponse {})
    }

    /// List endpoints (`List @ v1.32.0`). A non-empty `name` is the list-and-filter
    /// path: it ignores `page_size`/`next_page_token` and returns the single match
    /// or an empty list. Otherwise it paginates by id with the page-size bounds.
    pub async fn list(
        &self,
        req: operatorservice::ListNexusEndpointsRequest,
    ) -> EdgeResult<operatorservice::ListNexusEndpointsResponse> {
        if !req.name.is_empty() {
            let endpoints = self
                .endpoints
                .store()
                .find_by_name(&req.name)
                .await
                .map_err(|e| map_store_error(e, StoreOp::List))?
                .map(|record| vec![self.record_to_proto(record)])
                .unwrap_or_default();
            return Ok(operatorservice::ListNexusEndpointsResponse {
                next_page_token: Vec::new(),
                endpoints,
            });
        }

        // page_size == 0 is "unset" and defaults; only a set page size is validated.
        let page_size = if req.page_size == 0 {
            self.limits.list_default_page_size
        } else {
            self.validate_page_size(req.page_size)?
        };
        // The token is the ID of the last endpoint of a full page, and the next page begins
        // after it (`common/persistence/sql/nexus_endpoint_store.go:157-168 @ v1.32.0`).
        // Temporal wraps that ID in JSON. Clients don't look into a token, so it can be plain here.
        let start_after = if req.next_page_token.is_empty() {
            None
        } else {
            Some(String::from_utf8(req.next_page_token).map_err(|_| {
                map_store_error(NexusEndpointStoreError::MalformedPageToken, StoreOp::List)
            })?)
        };
        let page = self
            .endpoints
            .store()
            .list(start_after.as_deref(), page_size)
            .await
            .map_err(|e| map_store_error(e, StoreOp::List))?;
        Ok(operatorservice::ListNexusEndpointsResponse {
            next_page_token: page
                .next_page_token
                .map(String::into_bytes)
                .unwrap_or_default(),
            endpoints: page
                .entries
                .into_iter()
                .map(|record| self.record_to_proto(record))
                .collect(),
        })
    }

    /// The name of the first endpoint, in ID order, whose Worker target is the
    /// namespace `namespace_id`, or `None`. `DeleteNamespace` refuses such a
    /// namespace, paging through the whole registry at the default page size
    /// (`service/worker/deletenamespace/activities.go:106-134 @ v1.32.0`).
    pub async fn endpoint_targeting_namespace(
        &self,
        namespace_id: &str,
    ) -> Result<Option<String>, NexusEndpointStoreError> {
        let mut start_after: Option<String> = None;
        loop {
            let page = self
                .endpoints
                .store()
                .list(start_after.as_deref(), self.limits.list_default_page_size)
                .await?;
            for record in page.entries {
                if matches!(
                    &record.spec.target,
                    NexusEndpointSpecTarget::Worker { namespace_id: target, .. }
                        if target == namespace_id
                ) {
                    return Ok(Some(record.spec.name));
                }
            }
            match page.next_page_token {
                Some(token) => start_after = Some(token),
                None => return Ok(None),
            }
        }
    }

    /// `validateUpsertSpec @ v1.32.0`: accumulate name/target/description issues into
    /// a single `INVALID_ARGUMENT` (not fail-fast), then translate the spec to the
    /// stored form. The one exception is the Worker namespace-existence check, which
    /// returns `FAILED_PRECONDITION` immediately rather than accumulating.
    async fn validate_and_translate_spec(
        &self,
        spec: Option<nexus_v1::EndpointSpec>,
    ) -> EdgeResult<NexusEndpointSpec> {
        let spec = spec.unwrap_or_default();
        let mut issues: Vec<String> = Vec::new();

        // Name (`getEndpointNameIssues`): empty short-circuits the rest of the name
        // checks (matching the Go `return issues` after the empty append).
        let name = spec.name.clone();
        if name.is_empty() {
            issues.push("endpoint name not set".to_owned());
        } else {
            if name.len() > self.limits.name_max_length {
                issues.push(format!(
                    "endpoint name exceeds length limit of {}",
                    self.limits.name_max_length
                ));
            }
            if !endpoint_name_matches_regex(&name) {
                // %q-quoted regex literal, matching Go's
                // `Appendf("...regex: %q", EndpointNameRegex.String())`.
                issues.push(
                    r#"endpoint name must match the regex: "^[a-zA-Z][a-zA-Z0-9\\-]*[a-zA-Z0-9]$""#
                        .to_owned(),
                );
            }
        }

        // Target variant. An unset variant short-circuits (returns the issues so far),
        // mirroring the `return issues.GetError()` after appending "empty target
        // variant".
        let target = match spec.target.as_ref().and_then(|t| t.variant.as_ref()) {
            None => {
                issues.push("empty target variant".to_owned());
                return Err(invalid_argument(issues));
            }
            Some(variant) => variant,
        };

        let translated_target = match target {
            nexus_v1::endpoint_target::Variant::Worker(worker) => {
                if worker.namespace.is_empty() {
                    issues.push("target namespace not set".to_owned());
                    // No id to resolve; leave a placeholder, the issues abort below.
                    NexusEndpointSpecTarget::Worker {
                        namespace_name: String::new(),
                        namespace_id: String::new(),
                        task_queue: worker.task_queue.clone(),
                    }
                } else {
                    // No such namespace can be registered. Preserve the
                    // target lookup error without binding the name as text
                    // (service/frontend/nexus_endpoint_client.go:340-349 @ v1.32.0).
                    let namespace = if worker.namespace.contains('\0') {
                        None
                    } else {
                        self.namespaces.namespace_id(&worker.namespace).await
                    };
                    match namespace {
                        None => {
                            return Err(EdgeError::FailedPrecondition(format!(
                                "could not verify namespace referenced by target exists: namespace {} not found",
                                worker.namespace
                            )));
                        }
                        Some(namespace_id) => NexusEndpointSpecTarget::Worker {
                            namespace_name: worker.namespace.clone(),
                            namespace_id,
                            task_queue: worker.task_queue.clone(),
                        },
                    }
                }
            }
            nexus_v1::endpoint_target::Variant::External(external) => {
                NexusEndpointSpecTarget::External {
                    url: external.url.clone(),
                }
            }
        };

        // Task queue validation accumulates (Worker only).
        if let NexusEndpointSpecTarget::Worker { task_queue, .. } = &translated_target
            && let Err(message) = validate_task_queue(task_queue, self.limits.task_queue_max_length)
        {
            issues.push(format!("invalid target task queue: {message:?}"));
        }
        // External URL validation accumulates.
        if let NexusEndpointSpecTarget::External { url } = &translated_target
            && let Err(issue) = validate_external_url(url, self.limits.external_url_max_length)
        {
            issues.push(issue);
        }

        // Description: opaque encoded Payload bytes; the size limit is the proto
        // `Size()` of the Payload (`spec.GetDescription().Size() @ v1.32.0`).
        let given = spec.description.as_ref();
        let size = given.map_or(0, |payload| payload.encoded_len());
        let description = match given {
            None => Vec::new(),
            Some(_) if size == 0 => EMPTY_DESCRIPTION.to_vec(),
            Some(payload) => payload.encode_to_vec(),
        };
        if size > self.limits.description_max_size {
            issues.push(format!(
                "description size exceeds limit of {}",
                self.limits.description_max_size
            ));
        }

        if !issues.is_empty() {
            return Err(invalid_argument(issues));
        }

        Ok(NexusEndpointSpec {
            name,
            description,
            target: translated_target,
        })
    }

    /// `validatePageSize @ v1.32.0`: a negative page size is rejected, and one over
    /// the max is rejected; otherwise the (positive) size is used as-is.
    fn validate_page_size(&self, page_size: i32) -> EdgeResult<usize> {
        if page_size < 0 {
            return Err(EdgeError::BadRequest("page_size is negative".to_owned()));
        }
        if page_size as usize > self.limits.list_max_page_size {
            return Err(EdgeError::BadRequest(format!(
                "page_size exceeds limit of {}",
                self.limits.list_max_page_size
            )));
        }
        Ok(page_size as usize)
    }

    /// Translate a stored record to the external `Endpoint`
    /// (`endpointPersistedEntryToExternalAPI @ v1.32.0`): the Worker target echoes
    /// the stored namespace *name*; `last_modified_time` is set only when the
    /// endpoint has been modified (`version > 1`); `url_prefix` is the dispatch route
    /// for the id.
    fn record_to_proto(&self, record: NexusEndpointRecord) -> nexus_v1::Endpoint {
        let target = match record.spec.target {
            NexusEndpointSpecTarget::External { url } => nexus_v1::EndpointTarget {
                variant: Some(nexus_v1::endpoint_target::Variant::External(
                    nexus_v1::endpoint_target::External { url },
                )),
            },
            NexusEndpointSpecTarget::Worker {
                namespace_name,
                task_queue,
                ..
            } => nexus_v1::EndpointTarget {
                variant: Some(nexus_v1::endpoint_target::Variant::Worker(
                    nexus_v1::endpoint_target::Worker {
                        namespace: namespace_name,
                        task_queue,
                    },
                )),
            },
        };
        let description = (!record.spec.description.is_empty())
            .then(|| common::Payload::decode(record.spec.description.as_slice()).ok())
            .flatten();
        let spec = nexus_v1::EndpointSpec {
            name: record.spec.name,
            description,
            target: Some(target),
        };
        nexus_v1::Endpoint {
            version: record.version,
            id: record.id.clone(),
            spec: Some(spec),
            created_time: unix_nanos_to_timestamp(record.created_time_unix_nanos),
            // Only set once the endpoint has actually been modified (`version > 1`).
            last_modified_time: (record.version > 1)
                .then(|| unix_nanos_to_timestamp(record.last_modified_time_unix_nanos))
                .flatten(),
            url_prefix: format!("/nexus/endpoints/{}/services", record.id),
        }
    }
}

/// Which operation a store error came from — selects the verbatim "not found"
/// message, which differs between update and delete (`service/matching/
/// nexus_endpoint_client.go:152,218 @ v1.32.0`).
#[derive(Clone, Copy)]
enum StoreOp<'a> {
    Create,
    /// With the ID that the client asked for.
    Get(&'a str),
    Update,
    Delete,
    List,
}

/// What a client is told when the store refuses a call or doesn't answer it.
///
/// v1.32.0 hides a failed read behind `INTERNAL` with a fixed text, and passes on
/// what persistence says of a failed write, which is `UNAVAILABLE`
/// (`service/frontend/nexus_endpoint_client.go:173-178,205-213,287-290`,
/// `common/persistence/sql/common.go:52-80` and
/// `common/persistence/sql/nexus_endpoint_store.go:200 @ v1.32.0`). A refusal
/// that names its own status keeps it, as when the node is short of connections,
/// closes, or meets an endpoint that a later release wrote.
fn map_store_error(error: NexusEndpointStoreError, op: StoreOp<'_>) -> EdgeError {
    match error {
        NexusEndpointStoreError::DuplicateName(name) => EdgeError::AlreadyExists(format!(
            "error creating Nexus endpoint. Endpoint with name {name} already registered"
        )),
        NexusEndpointStoreError::NotFound(id) => {
            let message = match op {
                StoreOp::Update => {
                    format!("error updating Nexus endpoint. endpoint ID {id} not found")
                }
                StoreOp::Delete => format!("error deleting nexus endpoint with ID: {id}"),
                // Get/Create/List not-found surfaces a generic lookup message; the
                // suite exercises not-found on update/delete.
                _ => format!("error looking up Nexus endpoint with ID `{id}`"),
            };
            EdgeError::NotFound(message)
        }
        // Version mismatch is FAILED_PRECONDITION — never ABORTED (`:155-156 @ v1.32.0`).
        NexusEndpointStoreError::VersionMismatch { received, expected } => {
            EdgeError::FailedPrecondition(format!(
                "nexus endpoint version mismatch. received: {received} expected {expected}"
            ))
        }
        // As for a name over the configured limit. An operator can set that one higher
        // than what the store can keep.
        NexusEndpointStoreError::NameTooLong { longest } => invalid_argument(vec![format!(
            "endpoint name exceeds length limit of {longest}"
        )]),
        NexusEndpointStoreError::MalformedPageToken => EdgeError::Internal(LIST_FAILED.to_owned()),
        NexusEndpointStoreError::Store(cause) => {
            tracing::warn!(error = ?cause, "a call for Nexus endpoints failed in the store");
            if let Some(closed) = cause.downcast_ref::<tokeira_storage::StorageClosed>() {
                return EdgeError::StoreUnavailable(closed.to_string());
            }
            match (EdgeError::from(cause), op) {
                (EdgeError::Internal(_) | EdgeError::StoreUnavailable(_), StoreOp::Get(id)) => {
                    EdgeError::Internal(format!("error looking up Nexus endpoint with ID `{id}`"))
                }
                (EdgeError::Internal(_) | EdgeError::StoreUnavailable(_), StoreOp::List) => {
                    EdgeError::Internal(LIST_FAILED.to_owned())
                }
                (EdgeError::Internal(message), _) => EdgeError::ServiceUnavailable(message),
                (classified, _) => classified,
            }
        }
    }
}

/// `service/frontend/nexus_endpoint_client.go:212 @ v1.32.0`.
const LIST_FAILED: &str = "error listing Nexus endpoints";

/// `getEndpointIDIssues @ v1.32.0`: id non-empty and a parseable UUID.
fn validate_endpoint_id(id: &str) -> EdgeResult<()> {
    let mut issues: Vec<String> = Vec::new();
    if id.is_empty() {
        issues.push("endpoint ID not set".to_owned());
    } else if let Err(err) = uuid::Uuid::parse_str(id) {
        issues.push(format!("malformed endpoint ID: {err:?}"));
    }
    if issues.is_empty() {
        Ok(())
    } else {
        Err(invalid_argument(issues))
    }
}

/// `validateDeleteRequest @ v1.32.0`: id issues plus `version > 0`.
fn validate_delete_request(req: &operatorservice::DeleteNexusEndpointRequest) -> EdgeResult<()> {
    let mut issues: Vec<String> = Vec::new();
    if req.id.is_empty() {
        issues.push("endpoint ID not set".to_owned());
    } else if let Err(err) = uuid::Uuid::parse_str(&req.id) {
        issues.push(format!("malformed endpoint ID: {err:?}"));
    }
    if req.version <= 0 {
        issues.push("endpoint version is non-positive".to_owned());
    }
    if issues.is_empty() {
        Ok(())
    } else {
        Err(invalid_argument(issues))
    }
}

/// Mirror of `common/tqid.Validate(taskQueue, maxLength) @ v1.32.0`: non-empty,
/// length-bounded, and not starting with the reserved `/_sys/` prefix. Returns the
/// inner message Go produces (the endpoint client wraps it as
/// `invalid target task queue: %q`). Client starts share it for the name's
/// length and prefix checks.
pub(crate) fn validate_task_queue(task_queue: &str, max_length: usize) -> Result<(), String> {
    if task_queue.is_empty() {
        return Err("taskQueue is not set".to_owned());
    }
    if task_queue.len() > max_length {
        return Err("taskQueue length exceeds limit".to_owned());
    }
    if task_queue.starts_with("/_sys/") {
        return Err("task queue name cannot start with reserved prefix /_sys/".to_owned());
    }
    crate::text_admission::check_text("TaskQueue", task_queue)?;
    Ok(())
}

/// Admission checks syntax and scheme (service/frontend/nexus_endpoint_client.go:351-362
/// @ v1.32.0). Joining a service to `http://` makes it the host in Go
/// (common/nexus/nexusrpc/client.go:258-264 and common/nexus/nexusrpc/handle.go:25
/// @ v1.32.0, Go 1.26.8 net/url/url.go:823-842,1233-1251). Tokeira backs off
/// before connecting so a workflow cannot select the server's destination
/// through its service name.
fn validate_external_url(url: &str, max_length: usize) -> Result<(), String> {
    if url.is_empty() {
        return Err("empty target URL".to_owned());
    }
    if url.len() > max_length {
        return Err(format!("target URL length exceeds limit of {max_length}"));
    }
    let scheme = crate::grpc::translate::callback_url::parse(url)
        .map_err(|err| format!("invalid target URL: {err}"))?
        .scheme;
    if scheme != "http" && scheme != "https" {
        return Err(format!(
            "invalid target URL scheme: {scheme:?}, expected http or https"
        ));
    }
    // Go's parser takes a NUL after the `#`, and so does v1.32.0
    // (service/frontend/nexus_endpoint_client.go:357-362 @ v1.32.0). DSQL can't store one,
    // and its error would have the client try again without end.
    crate::text_admission::check_text("TargetUrl", url)
}

/// Join accumulated validation issues into one `INVALID_ARGUMENT`
/// (`RequestIssues.GetError() @ v1.32.0` joins with ", ").
fn invalid_argument(issues: Vec<String>) -> EdgeError {
    EdgeError::BadRequest(issues.join(", "))
}

fn now_unix_nanos() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

fn unix_nanos_to_timestamp(nanos: i64) -> Option<prost_types::Timestamp> {
    (nanos > 0).then_some(prost_types::Timestamp {
        seconds: nanos / 1_000_000_000,
        nanos: (nanos % 1_000_000_000) as i32,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use tokeira_runtime::nexus::{NexusEndpointPage, NexusEndpointStore};
    use tokeira_storage::{
        InMemoryStore,
        test_hooks::{StoreFault, repository::backend_fault},
    };

    use super::*;

    /// A resolver that knows a fixed set of namespace names.
    struct FakeResolver {
        existing: Vec<String>,
    }

    #[async_trait]
    impl NexusNamespaceResolver for FakeResolver {
        async fn namespace_id(&self, name: &str) -> Option<String> {
            self.existing
                .iter()
                .any(|n| n == name)
                .then(|| format!("ns-id-{name}"))
        }
    }

    fn admin(existing_namespaces: &[&str]) -> NexusEndpointAdmin {
        admin_over(Arc::new(InMemoryStore::default()), existing_namespaces)
    }

    fn admin_over(
        store: Arc<dyn NexusEndpointStore>,
        existing_namespaces: &[&str],
    ) -> NexusEndpointAdmin {
        NexusEndpointAdmin::new(
            NexusEndpointRegistry::new(store),
            Arc::new(FakeResolver {
                existing: existing_namespaces.iter().map(|s| s.to_string()).collect(),
            }),
            NexusEndpointLimits::default(),
        )
    }

    fn external_spec(name: &str, url: &str) -> nexus_v1::EndpointSpec {
        nexus_v1::EndpointSpec {
            name: name.to_owned(),
            description: None,
            target: Some(nexus_v1::EndpointTarget {
                variant: Some(nexus_v1::endpoint_target::Variant::External(
                    nexus_v1::endpoint_target::External {
                        url: url.to_owned(),
                    },
                )),
            }),
        }
    }

    fn worker_spec(name: &str, namespace: &str, task_queue: &str) -> nexus_v1::EndpointSpec {
        nexus_v1::EndpointSpec {
            name: name.to_owned(),
            description: None,
            target: Some(nexus_v1::EndpointTarget {
                variant: Some(nexus_v1::endpoint_target::Variant::Worker(
                    nexus_v1::endpoint_target::Worker {
                        namespace: namespace.to_owned(),
                        task_queue: task_queue.to_owned(),
                    },
                )),
            }),
        }
    }

    async fn create(
        admin: &NexusEndpointAdmin,
        spec: nexus_v1::EndpointSpec,
    ) -> EdgeResult<nexus_v1::Endpoint> {
        admin
            .create(operatorservice::CreateNexusEndpointRequest { spec: Some(spec) })
            .await
            .map(|r| r.endpoint.expect("endpoint"))
    }

    // Feature: api-conformance-nexus-admin, Property 1: CRUD round trip.
    #[tokio::test]
    async fn create_round_trips_with_authored_id_version_and_url_prefix() {
        let admin = admin(&[]);
        let endpoint = create(&admin, external_spec("my-endpoint", "https://h"))
            .await
            .expect("create");
        assert_eq!(endpoint.version, 1);
        assert!(!endpoint.id.is_empty());
        assert_eq!(
            endpoint.url_prefix,
            format!("/nexus/endpoints/{}/services", endpoint.id)
        );
        assert!(
            endpoint.last_modified_time.is_none(),
            "unmodified: no last_modified"
        );
        let spec = endpoint.spec.expect("spec");
        assert_eq!(spec.name, "my-endpoint");

        // Get returns the same record (read-after-write).
        let got = admin
            .get(operatorservice::GetNexusEndpointRequest {
                id: endpoint.id.clone(),
            })
            .await
            .expect("get")
            .endpoint
            .expect("endpoint");
        assert_eq!(got.id, endpoint.id);
        assert_eq!(got.version, 1);
    }

    /// `Description` is the client's message, in both directions
    /// (service/frontend/nexus_endpoint_client.go:237,466 @ v1.32.0).
    #[tokio::test]
    async fn an_empty_description_is_not_the_same_as_none() {
        let row = format!("| `nexus_endpoint.rs EMPTY_DESCRIPTION = {EMPTY_DESCRIPTION:02x?}` | ");
        assert!(
            include_str!("../../../.kiro/specs/online-upgrades/design.md")
                .lines()
                .any(|line| line.starts_with(&row)),
            "missing {row}"
        );
        let mut admin = admin(&[]);
        // An empty payload has no size, so it passes the smallest limit.
        admin.limits.description_max_size = 0;
        let mut spec = external_spec("empty", "https://h");
        let created = create(&admin, spec.clone()).await.unwrap();
        assert_eq!(created.spec.as_ref(), Some(&spec));
        let mut version = created.version;
        for description in [Some(common::Payload::default()), None] {
            spec.description = description;
            let request = operatorservice::UpdateNexusEndpointRequest {
                id: created.id.clone(),
                version,
                spec: Some(spec.clone()),
            };
            let updated = admin.update(request).await.unwrap().endpoint.unwrap();
            assert_eq!(updated.spec.as_ref(), Some(&spec));
            version = updated.version;
            let id = created.id.clone();
            let request = operatorservice::GetNexusEndpointRequest { id };
            let got = admin.get(request).await.unwrap().endpoint.unwrap();
            assert_eq!(got.spec.as_ref(), Some(&spec));
        }
        spec.name = "empty-at-first".to_owned();
        spec.description = Some(common::Payload::default());
        let created = create(&admin, spec.clone()).await.unwrap();
        assert_eq!(created.spec, Some(spec));
    }

    // Worker target round-trips the namespace NAME (not the resolved id).
    #[tokio::test]
    async fn worker_target_echoes_namespace_name() {
        let admin = admin(&["payments"]);
        let endpoint = create(&admin, worker_spec("wep", "payments", "tq"))
            .await
            .expect("create");
        let variant = endpoint
            .spec
            .unwrap()
            .target
            .unwrap()
            .variant
            .expect("variant");
        match variant {
            nexus_v1::endpoint_target::Variant::Worker(w) => {
                assert_eq!(w.namespace, "payments");
                assert_eq!(w.task_queue, "tq");
            }
            other => panic!("expected worker target, got {other:?}"),
        }
    }

    fn expect_bad_request(err: EdgeError) -> String {
        match err {
            EdgeError::BadRequest(message) => message,
            other => panic!("expected BadRequest, got {other:?}"),
        }
    }

    // Feature: api-conformance-nexus-admin, Property 3: validation code/message fidelity.
    #[tokio::test]
    async fn empty_name_is_invalid_argument_with_verbatim_message() {
        let admin = admin(&[]);
        let err = create(&admin, external_spec("", "https://h"))
            .await
            .unwrap_err();
        assert_eq!(expect_bad_request(err), "endpoint name not set");
    }

    #[tokio::test]
    async fn bad_name_regex_is_rejected() {
        let admin = admin(&[]);
        for name in ["1bad", "bad\0name"] {
            let err = create(&admin, external_spec(name, "https://h"))
                .await
                .unwrap_err();
            let message = expect_bad_request(err);
            assert!(
                message.contains("endpoint name must match the regex:"),
                "got: {message}"
            );
        }
    }

    #[tokio::test]
    async fn unset_target_variant_is_rejected() {
        let admin = admin(&[]);
        let spec = nexus_v1::EndpointSpec {
            name: "ok-name".to_owned(),
            description: None,
            target: Some(nexus_v1::EndpointTarget { variant: None }),
        };
        let err = create(&admin, spec).await.unwrap_err();
        assert_eq!(expect_bad_request(err), "empty target variant");
    }

    #[tokio::test]
    async fn worker_namespace_not_found_is_failed_precondition() {
        let admin = admin(&[]); // "missing" does not exist
        let err = create(&admin, worker_spec("wep", "missing\0", "tq"))
            .await
            .unwrap_err();
        match err {
            EdgeError::FailedPrecondition(message) => assert!(
                message.contains("could not verify namespace referenced by target exists"),
                "got: {message}"
            ),
            other => panic!("expected FailedPrecondition, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn external_url_rejects_bad_password_escapes_before_dispatch() {
        let admin = admin(&[]);
        let err = create(&admin, external_spec("ep", "https://user:p%zz@h"))
            .await
            .unwrap_err();
        assert_eq!(
            expect_bad_request(err),
            r#"invalid target URL: parse "https://user:p%zz@h": invalid URL escape "%zz""#
        );
        create(&admin, external_spec("ep", "https://ex%c3%a4mple.test/x"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn external_url_refuses_a_nul_that_the_store_cannot_keep() {
        let admin = admin(&[]);
        let created = create(&admin, external_spec("ep", "https://h/#a"))
            .await
            .unwrap();
        let spec = external_spec("ep", "https://h/#a\0");
        let update = operatorservice::UpdateNexusEndpointRequest {
            id: created.id,
            version: created.version,
            spec: Some(spec.clone()),
        };
        for refused in [
            create(&admin, spec).await.unwrap_err(),
            admin.update(update).await.unwrap_err(),
        ] {
            assert_eq!(
                expect_bad_request(refused),
                "TargetUrl must not contain the NUL character (U+0000)."
            );
        }
        // Before the `#` Go's parser refuses it itself.
        let refused = create(&admin, external_spec("ep", "https://h/a\0"));
        let message = expect_bad_request(refused.await.unwrap_err());
        assert!(
            message.contains("invalid control character in URL"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn external_url_accepts_empty_host_at_creation() {
        let admin = admin(&[]);
        let spec = external_spec("ep", "http://");
        let endpoint = create(&admin, spec.clone()).await.unwrap();
        assert_eq!(endpoint.spec, Some(spec));
    }

    #[tokio::test]
    async fn external_url_accepts_out_of_range_port_at_update() {
        let admin = admin(&[]);
        let other = create(&admin, external_spec("other", "https://other"))
            .await
            .unwrap();
        let created = create(&admin, external_spec("ep", "http://h"))
            .await
            .unwrap();
        let spec = external_spec("ep", "http://h:99999");
        let updated = admin
            .update(operatorservice::UpdateNexusEndpointRequest {
                id: created.id,
                version: created.version,
                spec: Some(spec.clone()),
            })
            .await
            .unwrap()
            .endpoint
            .unwrap();
        assert_eq!(updated.spec, Some(spec));
        let unchanged = admin
            .get(operatorservice::GetNexusEndpointRequest {
                id: other.id.clone(),
            })
            .await
            .unwrap()
            .endpoint
            .unwrap();
        assert_eq!(other, unchanged);
    }

    #[tokio::test]
    async fn external_url_reports_missing_scheme() {
        let admin = admin(&[]);
        let mut errors = Vec::new();
        for url in ["foo", "//h/x"] {
            let err = create(&admin, external_spec("ep", url)).await.unwrap_err();
            errors.push(expect_bad_request(err));
        }
        assert_eq!(
            errors,
            [r#"invalid target URL scheme: "", expected http or https"#; 2]
        );
    }

    #[tokio::test]
    async fn external_url_scheme_and_empty_and_parse_errors() {
        let admin = admin(&[]);
        // Empty URL.
        let err = create(&admin, external_spec("ep1", "")).await.unwrap_err();
        assert_eq!(expect_bad_request(err), "empty target URL");
        // Non-http scheme.
        let err = create(&admin, external_spec("ep2", "smtp://foo"))
            .await
            .unwrap_err();
        assert!(expect_bad_request(err).contains("invalid target URL scheme:"));
        // Unparseable (matches the corpus's "invalid target URL: parse" prefix).
        let err = create(&admin, external_spec("ep3", "-http://foo"))
            .await
            .unwrap_err();
        assert!(expect_bad_request(err).contains("invalid target URL: parse"));
    }

    // However far an operator raises the limits, DSQL takes 1 MiB for one value.
    #[tokio::test]
    async fn no_limit_goes_beyond_what_the_store_can_keep() {
        const LONGEST: usize = 983_040;
        let admin = NexusEndpointAdmin::new(
            NexusEndpointRegistry::new(Arc::new(InMemoryStore::default())),
            Arc::new(FakeResolver {
                existing: vec!["ns".to_owned()],
            }),
            NexusEndpointLimits {
                external_url_max_length: usize::MAX,
                description_max_size: usize::MAX,
                task_queue_max_length: usize::MAX,
                ..Default::default()
            },
        );
        let spec = |more: usize| {
            let start = "https://h/";
            let url = start.to_owned() + &"x".repeat(LONGEST - start.len() + more);
            // The rest of the payload's encoding is its key and its length.
            let data = vec![b'd'; LONGEST - 4 + more];
            let description = tokeira_proto::public::temporal::api::common::v1::Payload {
                data,
                ..Default::default()
            };
            assert_eq!(description.encoded_len(), LONGEST + more);
            nexus_v1::EndpointSpec {
                description: Some(description),
                ..external_spec("ep", &url)
            }
        };
        let refused = create(&admin, spec(1)).await.unwrap_err();
        assert_eq!(
            expect_bad_request(refused),
            "target URL length exceeds limit of 983040, \
             description size exceeds limit of 983040"
        );
        create(&admin, spec(0)).await.expect("the longest values");
        let queue = "q".repeat(LONGEST + 1);
        let refused = create(&admin, worker_spec("ep2", "ns", &queue)).await;
        assert!(expect_bad_request(refused.unwrap_err()).contains("taskQueue length"));
    }

    // Feature: api-conformance-nexus-admin, Property 3: id validators.
    #[tokio::test]
    async fn get_malformed_id_is_invalid_argument() {
        let admin = admin(&[]);
        let err = admin
            .get(operatorservice::GetNexusEndpointRequest {
                id: "not-a-uuid".to_owned(),
            })
            .await
            .unwrap_err();
        assert!(expect_bad_request(err).contains("malformed endpoint ID:"));
    }

    #[tokio::test]
    async fn delete_non_positive_version_is_invalid_argument() {
        let admin = admin(&[]);
        let created = create(&admin, external_spec("ep", "https://h"))
            .await
            .unwrap();
        let err = admin
            .delete(operatorservice::DeleteNexusEndpointRequest {
                id: created.id,
                version: 0,
            })
            .await
            .unwrap_err();
        assert_eq!(expect_bad_request(err), "endpoint version is non-positive");
    }

    // Feature: api-conformance-nexus-admin, Property 2: optimistic update safety.
    #[tokio::test]
    async fn update_version_mismatch_is_failed_precondition() {
        let admin = admin(&[]);
        let created = create(&admin, external_spec("ep", "https://h"))
            .await
            .unwrap();
        let err = admin
            .update(operatorservice::UpdateNexusEndpointRequest {
                id: created.id,
                version: created.version + 5,
                spec: Some(external_spec("ep", "https://h2")),
            })
            .await
            .unwrap_err();
        match err {
            EdgeError::FailedPrecondition(message) => {
                assert_eq!(
                    message,
                    format!(
                        "nexus endpoint version mismatch. received: {} expected {}",
                        created.version + 5,
                        created.version
                    )
                );
            }
            other => panic!("expected FailedPrecondition, got {other:?}"),
        }
    }

    // Duplicate name on create → AlreadyExists with the verbatim message.
    #[tokio::test]
    async fn duplicate_name_is_already_exists() {
        let admin = admin(&[]);
        create(&admin, external_spec("dup", "https://h"))
            .await
            .unwrap();
        let err = create(&admin, external_spec("dup", "https://h2"))
            .await
            .unwrap_err();
        match err {
            EdgeError::AlreadyExists(message) => assert_eq!(
                message,
                "error creating Nexus endpoint. Endpoint with name dup already registered"
            ),
            other => panic!("expected AlreadyExists, got {other:?}"),
        }
    }

    // List by name ignores paging and returns the single match (or empty).
    #[tokio::test]
    async fn list_by_name_returns_single_match() {
        let admin = admin(&[]);
        create(&admin, external_spec("found", "https://h"))
            .await
            .unwrap();
        let resp = admin
            .list(operatorservice::ListNexusEndpointsRequest {
                page_size: 0,
                next_page_token: Vec::new(),
                name: "found".to_owned(),
            })
            .await
            .expect("list");
        assert_eq!(resp.endpoints.len(), 1);
        assert_eq!(resp.endpoints[0].spec.as_ref().unwrap().name, "found");

        let empty = admin
            .list(operatorservice::ListNexusEndpointsRequest {
                page_size: 0,
                next_page_token: Vec::new(),
                name: "absent".to_owned(),
            })
            .await
            .expect("list");
        assert!(empty.endpoints.is_empty());
    }

    #[tokio::test]
    async fn list_page_size_over_max_is_invalid_argument() {
        let admin = admin(&[]);
        let err = admin
            .list(operatorservice::ListNexusEndpointsRequest {
                page_size: NexusEndpointLimits::default().list_max_page_size as i32 + 1,
                next_page_token: Vec::new(),
                name: String::new(),
            })
            .await
            .unwrap_err();
        assert!(expect_bad_request(err).contains("page_size exceeds limit of"));
    }

    fn list(token: &[u8], name: &str) -> operatorservice::ListNexusEndpointsRequest {
        operatorservice::ListNexusEndpointsRequest {
            page_size: 0,
            next_page_token: token.to_vec(),
            name: name.to_owned(),
        }
    }

    /// An administrator can ask any node, and each one sees at once what was done
    /// through another.
    #[tokio::test]
    async fn two_nodes_administer_the_same_endpoints() {
        let store = Arc::new(InMemoryStore::default());
        let (one, other) = (
            admin_over(store.clone(), &[]),
            admin_over(store.clone(), &[]),
        );
        let made = create(&one, external_spec("ep", "https://a"))
            .await
            .unwrap();
        let get = operatorservice::GetNexusEndpointRequest {
            id: made.id.clone(),
        };
        assert_eq!(
            other.get(get.clone()).await.unwrap().endpoint,
            Some(made.clone())
        );
        assert!(matches!(
            create(&other, external_spec("ep", "https://b")).await,
            Err(EdgeError::AlreadyExists(_))
        ));

        let update = operatorservice::UpdateNexusEndpointRequest {
            id: made.id.clone(),
            version: made.version,
            spec: Some(external_spec("ep", "https://b")),
        };
        let updated = other.update(update.clone()).await.unwrap().endpoint;
        assert_eq!(one.get(get.clone()).await.unwrap().endpoint, updated);
        // The first node's client has an old version now.
        assert!(matches!(
            one.update(update).await,
            Err(EdgeError::FailedPrecondition(message))
                if message == "nexus endpoint version mismatch. received: 1 expected 2"
        ));

        // A delete with the old version still deletes, as in v1.32.0
        // (`service/matching/nexus_endpoint_client.go:202-235 @ v1.32.0`).
        one.delete(operatorservice::DeleteNexusEndpointRequest {
            id: made.id,
            version: made.version,
        })
        .await
        .unwrap();
        assert!(matches!(other.get(get).await, Err(EdgeError::NotFound(_))));
        assert!(
            other
                .list(list(b"", ""))
                .await
                .unwrap()
                .endpoints
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_token_that_no_listing_gave_is_an_internal_error() {
        for token in [&b"not-an-id"[..], &[0xff]] {
            let error = admin(&[]).list(list(token, "")).await.unwrap_err();
            assert!(
                matches!(&error, EdgeError::Internal(message)
                    if message == "error listing Nexus endpoints"),
                "{error:?}"
            );
        }
    }

    /// A store that fails each call in one way.
    #[derive(Debug)]
    pub(crate) struct Failing(pub(crate) fn() -> anyhow::Error);

    #[async_trait]
    impl NexusEndpointStore for Failing {
        async fn create(
            &self,
            _: NexusEndpointSpec,
            _: i64,
        ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
            Err((self.0)().into())
        }
        async fn get(&self, _: &str) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
            Err((self.0)().into())
        }
        async fn update(
            &self,
            _: &str,
            _: i64,
            _: NexusEndpointSpec,
            _: i64,
        ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
            Err((self.0)().into())
        }
        async fn delete(&self, _: &str) -> Result<(), NexusEndpointStoreError> {
            Err((self.0)().into())
        }
        async fn list(
            &self,
            _: Option<&str>,
            _: usize,
        ) -> Result<NexusEndpointPage, NexusEndpointStoreError> {
            Err((self.0)().into())
        }
        async fn find_by_name(
            &self,
            _: &str,
        ) -> Result<Option<NexusEndpointRecord>, NexusEndpointStoreError> {
            Err((self.0)().into())
        }
        async fn complete_since(
            &self,
        ) -> Result<Option<time::OffsetDateTime>, NexusEndpointStoreError> {
            Err((self.0)().into())
        }
    }

    /// The errors of each administration call, in the order create, update,
    /// delete, get, list, list by name.
    async fn failures(cause: fn() -> anyhow::Error) -> [EdgeError; 6] {
        let admin = admin_over(Arc::new(Failing(cause)), &[]);
        let id = "00000000-0000-0000-0000-000000000001".to_owned();
        let spec = external_spec("ep", "https://a");
        [
            create(&admin, spec.clone()).await.unwrap_err(),
            admin
                .update(operatorservice::UpdateNexusEndpointRequest {
                    id: id.clone(),
                    version: 1,
                    spec: Some(spec),
                })
                .await
                .unwrap_err(),
            admin
                .delete(operatorservice::DeleteNexusEndpointRequest {
                    id: id.clone(),
                    version: 1,
                })
                .await
                .unwrap_err(),
            admin
                .get(operatorservice::GetNexusEndpointRequest { id })
                .await
                .unwrap_err(),
            admin.list(list(b"", "")).await.unwrap_err(),
            admin.list(list(b"", "ep")).await.unwrap_err(),
        ]
    }

    #[tokio::test]
    async fn a_store_without_an_answer_is_unavailable_to_writes_and_internal_to_reads() {
        // A database that is out of reach, and a fault that nobody has classified.
        let causes: [(fn() -> anyhow::Error, &str); 2] = [
            (
                || backend_fault::<()>(StoreFault::TimeoutBeforeApply).unwrap_err(),
                "store operation timed out",
            ),
            (|| anyhow::anyhow!("no such column"), "no such column"),
        ];
        for (cause, said) in causes {
            let [create, update, delete, get, list, by_name] = failures(cause).await;
            for write in [create, update, delete].map(tonic::Status::from) {
                assert_eq!(write.code(), tonic::Code::Unavailable);
                assert!(write.message().contains(said), "{write:?}");
            }
            for (read, expected) in [
                (
                    get,
                    "error looking up Nexus endpoint with ID \
                     `00000000-0000-0000-0000-000000000001`",
                ),
                (list, "error listing Nexus endpoints"),
                (by_name, "error listing Nexus endpoints"),
            ] {
                let read = tonic::Status::from(read);
                assert_eq!(read.code(), tonic::Code::Internal);
                assert_eq!(read.message(), expected);
            }
        }
    }

    #[test]
    fn a_name_too_long_for_the_store_is_refused_like_one_over_the_limit() {
        let refused = NexusEndpointStoreError::NameTooLong { longest: 987 };
        let refused = tonic::Status::from(map_store_error(refused, StoreOp::Create));
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
        let limit = "endpoint name exceeds length limit of 987";
        assert!(refused.message().contains(limit), "{refused:?}");
    }

    #[tokio::test]
    async fn a_node_short_of_connections_or_closing_says_so_on_each_call() {
        for error in failures(|| tokeira_storage::PersistenceCapacityExhausted.into()).await {
            assert!(
                matches!(error, EdgeError::PersistenceLimitExceeded),
                "{error:?}"
            );
        }
        for error in failures(|| tokeira_storage::StorageClosed.into()).await {
            assert!(matches!(error, EdgeError::StoreUnavailable(_)), "{error:?}");
        }
    }

    // A node of the later release can answer the next try.
    #[tokio::test]
    async fn an_endpoint_of_a_later_release_is_unavailable_to_each_call() {
        let unknown = || {
            tokeira_storage::codec::UnknownStoredForm {
                kind: "Nexus endpoint target",
                found: 0,
            }
            .into()
        };
        for error in failures(unknown).await.map(tonic::Status::from) {
            assert_eq!(error.code(), tonic::Code::Unavailable);
            assert_eq!(
                error.message(),
                "stored data is not readable by this node, please retry"
            );
        }
    }
}
