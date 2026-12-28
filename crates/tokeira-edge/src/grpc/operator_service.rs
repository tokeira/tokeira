//! OperatorService wire translation. Admission and namespace resolution run
//! through the same interceptor path as the other operator calls.

use tonic::{Request, Response, Status};

use tokeira_projection::{STANDARD_SEARCH_ATTRIBUTES, SearchAttrType};
use tokeira_proto::{
    enums::IndexedValueType,
    operatorservice::{
        self,
        operator_service_server::{
            OperatorService as OperatorServiceGrpcApi, OperatorServiceServer,
        },
    },
};
use tonic::codec::CompressionEncoding;

use crate::{
    errors::{EdgeError, EdgeResult},
    grpc::metadata::metadata_to_header_map,
    interceptors::Action,
    operator_service::{INITIAL_FAILOVER_VERSION, OperatorService},
};

#[derive(Clone, Debug)]
pub struct OperatorServiceGrpc {
    inner: OperatorService,
}

impl OperatorServiceGrpc {
    pub fn new(inner: OperatorService) -> Self {
        Self { inner }
    }

    pub fn into_service(
        self,
    ) -> super::status_limit::StatusMessageLimit<OperatorServiceServer<Self>> {
        // Negotiate gzip for parity with the SDKs (see WorkflowServiceGrpc).
        super::status_limit::StatusMessageLimit::new(
            OperatorServiceServer::new(self)
                .accept_compressed(CompressionEncoding::Gzip)
                .send_compressed(CompressionEncoding::Gzip),
        )
    }

    // Tonic supplies a message even for an empty protobuf body. Direct calls
    // distinguish a missing request from that default message
    // (service/frontend/operator_handler.go:335-342,719-724 @ v1.32.0).
    async fn handle_list_clusters(
        &self,
        request: Option<Request<operatorservice::ListClustersRequest>>,
    ) -> Result<Response<operatorservice::ListClustersResponse>, Status> {
        let request = request.ok_or_else(|| Status::invalid_argument("Request is nil."))?;
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let local = self.inner.list_clusters(&headers).await?;
        match req.next_page_token.as_ref() {
            AFTER_LOCAL_CLUSTER => return Ok(Response::new(Default::default())),
            [] => {}
            // common/persistence/sql/cluster_metadata.go:27-31 and
            // common/persistence/sql/common.go:93-100 @ v1.32.0
            _ => {
                return Err(Status::internal(
                    "error deserializing page token: Error in deserialization: invalid cluster cursor",
                ));
            }
        }
        // Use GetClusterInfo's identity and failover version. Only the local
        // cluster is active, with no peer replication or HTTP frontend
        // (temporal/fx.go:793-809 and service/frontend/operator_handler.go:734-750 @ v1.32.0).
        Ok(Response::new(operatorservice::ListClustersResponse {
            clusters: vec![operatorservice::ClusterMetadata {
                cluster_id: local.cluster_name.clone(),
                cluster_name: local.cluster_name,
                address: local.address,
                http_address: String::new(),
                history_shard_count: local.shard_count,
                initial_failover_version: INITIAL_FAILOVER_VERSION,
                is_connection_enabled: true,
                is_replication_enabled: false,
            }],
            next_page_token: if cluster_page_size(req.page_size) == 1 {
                AFTER_LOCAL_CLUSTER.to_vec()
            } else {
                Vec::new()
            },
        }))
    }

    async fn handle_remove_search_attributes(
        &self,
        request: Option<Request<operatorservice::RemoveSearchAttributesRequest>>,
    ) -> Result<Response<operatorservice::RemoveSearchAttributesResponse>, Status> {
        let request = request.ok_or_else(|| Status::invalid_argument("Request is nil."))?;
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        self.inner
            .remove_search_attributes(&headers, &req.namespace, req.search_attributes)
            .await?;
        Ok(Response::new(
            operatorservice::RemoveSearchAttributesResponse {},
        ))
    }
}

// The single-cluster cursor has just one position after the first page. A
// full last page still emits a token, but consuming it always terminates.
// PostgreSQL omits the name used for its cursor from the selected columns
// (common/persistence/sql/sqlplugin/postgresql/cluster_metadata.go:21-24,91-106
// and common/persistence/sql/cluster_metadata.go:51-58 @ v1.32.0).
const AFTER_LOCAL_CLUSTER: &[u8] = &[1];

fn cluster_page_size(size: i32) -> i32 {
    // service/frontend/operator_handler.go:722-724 and service/frontend/admin_handler.go:77 @ v1.32.0
    if size <= 0 { 100 } else { size }
}

#[tonic::async_trait]
impl OperatorServiceGrpcApi for OperatorServiceGrpc {
    async fn add_search_attributes(
        &self,
        request: Request<operatorservice::AddSearchAttributesRequest>,
    ) -> Result<Response<operatorservice::AddSearchAttributesResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();

        // Keep the iterator lazy so even an invalid first name is checked
        // only after admission (service/frontend/fx.go:297-305 @ v1.32.0).
        let attributes = req.search_attributes.into_iter().map(|(name, value)| {
            crate::operator_service::validate_search_attribute_name(&name)?;
            Ok((name, indexed_value_type_to_edge(value)?))
        });
        self.inner
            .add_search_attributes(&headers, &req.namespace, attributes)
            .await?;

        Ok(Response::new(
            operatorservice::AddSearchAttributesResponse {},
        ))
    }

    async fn remove_search_attributes(
        &self,
        request: Request<operatorservice::RemoveSearchAttributesRequest>,
    ) -> Result<Response<operatorservice::RemoveSearchAttributesResponse>, Status> {
        self.handle_remove_search_attributes(Some(request)).await
    }

    async fn list_search_attributes(
        &self,
        request: Request<operatorservice::ListSearchAttributesRequest>,
    ) -> Result<Response<operatorservice::ListSearchAttributesResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace = if req.namespace.is_empty() {
            None
        } else {
            Some(req.namespace.as_str())
        };
        let attrs = self
            .inner
            .list_search_attributes(&headers, namespace)
            .await?;

        Ok(Response::new(
            operatorservice::ListSearchAttributesResponse {
                system_attributes: STANDARD_SEARCH_ATTRIBUTES
                    .iter()
                    .map(|attr| {
                        (
                            attr.name.to_owned(),
                            indexed_value_type_from_projection(attr.attr_type) as i32,
                        )
                    })
                    .collect(),
                custom_attributes: attrs
                    .into_iter()
                    .map(|attr| {
                        Ok((
                            attr.name,
                            indexed_value_type_from_edge(&attr.attr_type)? as i32,
                        ))
                    })
                    .collect::<Result<_, Status>>()?,
                storage_schema: Default::default(),
            },
        ))
    }

    async fn delete_namespace(
        &self,
        request: Request<operatorservice::DeleteNamespaceRequest>,
    ) -> Result<Response<operatorservice::DeleteNamespaceResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let delay = || {
            req.namespace_delete_delay
                .map(|duration| {
                    if duration.seconds < 0 || !(0..1_000_000_000).contains(&duration.nanos) {
                        return Err(EdgeError::BadRequest(
                            "namespace_delete_delay must be a non-negative protobuf duration"
                                .into(),
                        ));
                    }
                    Ok(std::time::Duration::new(
                        duration.seconds as u64,
                        duration.nanos as u32,
                    ))
                })
                .transpose()
        };
        let response = self
            .inner
            .delete_namespace_with_delay(
                &headers,
                (!req.namespace.is_empty()).then_some(req.namespace.as_str()),
                (!req.namespace_id.is_empty()).then_some(req.namespace_id.as_str()),
                delay,
            )
            .await?;
        Ok(Response::new(operatorservice::DeleteNamespaceResponse {
            deleted_namespace: response.deleted_namespace,
        }))
    }

    async fn add_or_update_remote_cluster(
        &self,
        request: Request<operatorservice::AddOrUpdateRemoteClusterRequest>,
    ) -> Result<Response<operatorservice::AddOrUpdateRemoteClusterResponse>, Status> {
        self.inner
            .admit_remote_cluster(
                &metadata_to_header_map(request.metadata()),
                Action::AddOrUpdateRemoteCluster,
            )
            .await?;
        Err(Status::unimplemented("add_or_update_remote_cluster"))
    }

    async fn remove_remote_cluster(
        &self,
        request: Request<operatorservice::RemoveRemoteClusterRequest>,
    ) -> Result<Response<operatorservice::RemoveRemoteClusterResponse>, Status> {
        self.inner
            .admit_remote_cluster(
                &metadata_to_header_map(request.metadata()),
                Action::RemoveRemoteCluster,
            )
            .await?;
        Err(Status::unimplemented("remove_remote_cluster"))
    }

    async fn list_clusters(
        &self,
        request: Request<operatorservice::ListClustersRequest>,
    ) -> Result<Response<operatorservice::ListClustersResponse>, Status> {
        self.handle_list_clusters(Some(request)).await
    }

    async fn get_nexus_endpoint(
        &self,
        request: Request<operatorservice::GetNexusEndpointRequest>,
    ) -> Result<Response<operatorservice::GetNexusEndpointResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let resp = self
            .inner
            .get_nexus_endpoint(&headers, request.into_inner())
            .await?;
        Ok(Response::new(resp))
    }

    async fn create_nexus_endpoint(
        &self,
        request: Request<operatorservice::CreateNexusEndpointRequest>,
    ) -> Result<Response<operatorservice::CreateNexusEndpointResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let resp = self
            .inner
            .create_nexus_endpoint(&headers, request.into_inner())
            .await?;
        Ok(Response::new(resp))
    }

    async fn update_nexus_endpoint(
        &self,
        request: Request<operatorservice::UpdateNexusEndpointRequest>,
    ) -> Result<Response<operatorservice::UpdateNexusEndpointResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let resp = self
            .inner
            .update_nexus_endpoint(&headers, request.into_inner())
            .await?;
        Ok(Response::new(resp))
    }

    async fn delete_nexus_endpoint(
        &self,
        request: Request<operatorservice::DeleteNexusEndpointRequest>,
    ) -> Result<Response<operatorservice::DeleteNexusEndpointResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let resp = self
            .inner
            .delete_nexus_endpoint(&headers, request.into_inner())
            .await?;
        Ok(Response::new(resp))
    }

    async fn list_nexus_endpoints(
        &self,
        request: Request<operatorservice::ListNexusEndpointsRequest>,
    ) -> Result<Response<operatorservice::ListNexusEndpointsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let resp = self
            .inner
            .list_nexus_endpoints(&headers, request.into_inner())
            .await?;
        Ok(Response::new(resp))
    }
}

fn indexed_value_type_from_projection(value: SearchAttrType) -> IndexedValueType {
    match value {
        SearchAttrType::Keyword => IndexedValueType::Keyword,
        SearchAttrType::KeywordList => IndexedValueType::KeywordList,
        SearchAttrType::Int => IndexedValueType::Int,
        SearchAttrType::Bool => IndexedValueType::Bool,
        SearchAttrType::Double => IndexedValueType::Double,
        SearchAttrType::Datetime => IndexedValueType::Datetime,
        SearchAttrType::Text => IndexedValueType::Text,
    }
}

fn indexed_value_type_to_edge(value: i32) -> EdgeResult<Option<String>> {
    let value = IndexedValueType::try_from(value)
        .map_err(|_| EdgeError::BadRequest(format!("Unknown search attribute type: {value}.")))?;

    let name = match value {
        // Zero is a known enum. SQL allocation handles it after the namespace
        // check (service/frontend/operator_handler.go:153-160,261-264,277-305 @ v1.32.0).
        IndexedValueType::Unspecified => return Ok(None),
        IndexedValueType::Keyword => "keyword",
        IndexedValueType::KeywordList => "keyword_list",
        IndexedValueType::Int => "int",
        IndexedValueType::Bool => "bool",
        IndexedValueType::Double => "double",
        IndexedValueType::Datetime => "datetime",
        IndexedValueType::Text => "text",
    };

    Ok(Some(name.to_string()))
}

fn indexed_value_type_from_edge(value: &str) -> Result<IndexedValueType, Status> {
    match value {
        "keyword" | "INDEXED_VALUE_TYPE_KEYWORD" => Ok(IndexedValueType::Keyword),
        "keyword_list" | "INDEXED_VALUE_TYPE_KEYWORD_LIST" => Ok(IndexedValueType::KeywordList),
        "int" | "INDEXED_VALUE_TYPE_INT" => Ok(IndexedValueType::Int),
        "bool" | "INDEXED_VALUE_TYPE_BOOL" => Ok(IndexedValueType::Bool),
        "double" | "INDEXED_VALUE_TYPE_DOUBLE" => Ok(IndexedValueType::Double),
        "datetime" | "INDEXED_VALUE_TYPE_DATETIME" => Ok(IndexedValueType::Datetime),
        "text" | "INDEXED_VALUE_TYPE_TEXT" => Ok(IndexedValueType::Text),
        other => Err(Status::internal(format!(
            "unknown search attribute type in edge response: {other}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use anyhow::Result;
    use async_trait::async_trait;
    use proptest::prelude::*;
    use tokeira_runtime::RuntimeShutdownHandle;
    use tokio::sync::Notify;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        interceptors::EdgeInterceptors,
        namespace_cache::{
            InMemoryNamespaceCache, NamespaceCache, NamespaceDeletion, NamespaceState,
            ResolvedNamespace,
        },
        operator_service::{InMemoryOperatorApi, NamespaceDeletionApi, OperatorApi},
    };

    async fn operator() -> OperatorServiceGrpc {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::default())
            .await
            .unwrap();
        OperatorServiceGrpc::new(OperatorService::new(
            Arc::new(
                InMemoryOperatorApi::new("local", "test").with_cluster_metadata(
                    32,
                    "127.0.0.1:7233".to_owned(),
                    "dsql",
                ),
            ),
            Arc::new(EdgeInterceptors::permissive(namespaces)),
        ))
    }

    #[tokio::test]
    async fn absent_operator_requests_are_invalid() {
        let grpc = operator().await;
        for error in [
            grpc.handle_list_clusters(None).await.unwrap_err(),
            grpc.handle_remove_search_attributes(None)
                .await
                .unwrap_err(),
        ] {
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(error.message(), "Request is nil.");
        }
    }

    // Feature: temporal-v1.32-compatibility, Property 10
    // Every page size lists the local cluster exactly once and then terminates.
    proptest! {
        #[test]
        fn list_clusters_terminates(size in prop_oneof![Just(1i32), Just(0), any::<i32>()]) {
            tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
                let grpc = operator().await;
                let first = grpc.list_clusters(Request::new(operatorservice::ListClustersRequest {
                    page_size: size, ..Default::default()
                })).await.unwrap().into_inner();
                assert_eq!(cluster_page_size(size), if size <= 0 { 100 } else { size });
                assert_eq!(first.clusters, [operatorservice::ClusterMetadata {
                    cluster_name: "local".to_owned(), cluster_id: "local".to_owned(),
                    address: "127.0.0.1:7233".to_owned(), http_address: String::new(),
                    initial_failover_version: 1, history_shard_count: 32,
                    is_connection_enabled: true, is_replication_enabled: false,
                }]);
                assert_eq!(!first.next_page_token.is_empty(), size == 1);
                if size == 1 {
                    let next = grpc.list_clusters(Request::new(operatorservice::ListClustersRequest {
                        page_size: size, next_page_token: first.next_page_token,
                    })).await.unwrap().into_inner();
                    assert!(next.clusters.is_empty() && next.next_page_token.is_empty());
                }
            });
        }
    }

    #[tokio::test]
    async fn list_clusters_refuses_malformed_tokens() {
        let error = operator()
            .await
            .list_clusters(Request::new(operatorservice::ListClustersRequest {
                next_page_token: b"bogus".to_vec(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
        assert!(
            error
                .message()
                .starts_with("error deserializing page token: Error in deserialization: ")
        );
    }

    #[tokio::test]
    async fn remove_search_attributes_checks_namespace_and_names_before_writing() {
        let grpc = operator().await;
        grpc.add_search_attributes(Request::new(operatorservice::AddSearchAttributesRequest {
            namespace: "default".into(),
            search_attributes: ["Paid", "Bool01"]
                .into_iter()
                .map(|name| (name.to_owned(), IndexedValueType::Bool as i32))
                .collect(),
        }))
        .await
        .unwrap();
        let remove = |ns: &str, names: &[&str]| {
            grpc.remove_search_attributes(Request::new(
                operatorservice::RemoveSearchAttributesRequest {
                    namespace: ns.to_owned(),
                    search_attributes: names.iter().map(|s| (*s).to_owned()).collect(),
                },
            ))
        };
        let list = || {
            grpc.list_search_attributes(Request::new(
                operatorservice::ListSearchAttributesRequest {
                    namespace: "default".into(),
                },
            ))
        };
        let long = "x".repeat(crate::namespace_cache::MAX_NAMESPACE_NAME_LENGTH + 1);
        for (ns, names, code, message) in [
            (
                long.as_str(),
                vec![],
                tonic::Code::InvalidArgument,
                "Namespace length exceeds limit.",
            ),
            (
                "missing",
                vec![],
                tonic::Code::NotFound,
                "Namespace missing is not found.",
            ),
            (
                "",
                vec![],
                tonic::Code::InvalidArgument,
                "SearchAttributes are not set on request.",
            ),
            (
                "default",
                vec![],
                tonic::Code::InvalidArgument,
                "SearchAttributes are not set on request.",
            ),
            (
                "",
                vec!["WorkflowId"],
                tonic::Code::InvalidArgument,
                "Namespace is not set on request.",
            ),
            (
                "default",
                vec!["Paid", "missing", "WorkflowId", "RunId"],
                tonic::Code::InvalidArgument,
                "Unable to remove non-custom search attributes: WorkflowId.",
            ),
            (
                "default",
                vec!["BuildIds"],
                tonic::Code::InvalidArgument,
                "Unable to remove non-custom search attributes: BuildIds.",
            ),
            (
                "default",
                vec!["Keyword10"],
                tonic::Code::InvalidArgument,
                "Unable to remove non-custom search attributes: Keyword10.",
            ),
        ] {
            let err = remove(ns, &names).await.unwrap_err();
            assert_eq!(err.code(), code);
            assert_eq!(err.message(), message);
        }
        assert_eq!(
            list().await.unwrap().into_inner().custom_attributes.len(),
            2
        );
        for names in [
            &["Paid", "Paid", "Bool01"][..],
            &["Paid", "Unknown", "Keyword11", ""],
        ] {
            assert_eq!(
                remove("default", names).await.unwrap().into_inner(),
                operatorservice::RemoveSearchAttributesResponse {}
            );
            assert!(
                list()
                    .await
                    .unwrap()
                    .into_inner()
                    .custom_attributes
                    .is_empty()
            );
        }
    }

    #[derive(Debug, Default)]
    struct RecordingNamespaceDeletion {
        called: Notify,
    }

    #[async_trait]
    impl NamespaceDeletionApi for RecordingNamespaceDeletion {
        async fn reclaim_namespace_runs(
            &self,
            _namespace_id: tokeira_types::NamespaceId,
            _stopping: &CancellationToken,
        ) -> Result<()> {
            self.called.notify_one();
            Ok(())
        }
    }

    #[tokio::test]
    async fn add_search_attributes_upserts_multiple_attributes() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(crate::namespace_cache::ResolvedNamespace::default())
            .await
            .unwrap();
        let api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));
        let service = OperatorService::new(
            api.clone(),
            Arc::new(EdgeInterceptors::permissive(namespaces)),
        );
        let grpc = OperatorServiceGrpc::new(service);

        grpc.add_search_attributes(Request::new(operatorservice::AddSearchAttributesRequest {
            namespace: "default".to_string(),
            search_attributes: [
                (
                    "CustomKeyword".to_string(),
                    IndexedValueType::Keyword as i32,
                ),
                ("CustomInt".to_string(), IndexedValueType::Int as i32),
            ]
            .into_iter()
            .collect(),
        }))
        .await
        .expect("add search attributes should succeed");

        let attrs = api
            .list_search_attributes(Some("default"))
            .await
            .expect("list search attributes should succeed");

        assert_eq!(attrs.len(), 2);
        assert!(
            attrs
                .iter()
                .any(|attr| attr.name == "CustomKeyword" && attr.attr_type == "keyword")
        );
        assert!(
            attrs
                .iter()
                .any(|attr| attr.name == "CustomInt" && attr.attr_type == "int")
        );
    }

    #[tokio::test]
    async fn list_search_attributes_exposes_standard_system_catalog() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(crate::namespace_cache::ResolvedNamespace::default())
            .await
            .unwrap();
        let api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));
        let service = OperatorService::new(api, Arc::new(EdgeInterceptors::permissive(namespaces)));
        let grpc = OperatorServiceGrpc::new(service);

        let response = grpc
            .list_search_attributes(Request::new(operatorservice::ListSearchAttributesRequest {
                namespace: "default".to_string(),
            }))
            .await
            .expect("list search attributes")
            .into_inner();

        assert_eq!(
            response.system_attributes.get("ExecutionDuration").copied(),
            Some(IndexedValueType::Int as i32)
        );
        assert_eq!(
            response.system_attributes.get("TemporalPauseInfo").copied(),
            Some(IndexedValueType::KeywordList as i32)
        );
        assert!(response.custom_attributes.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn delete_namespace_marks_renames_then_removes_after_reclaim() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        let namespace_id = uuid::Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        namespaces
            .insert(ResolvedNamespace {
                namespace_id: tokeira_types::NamespaceId(namespace_id),
                ..ResolvedNamespace::active("delete-me")
            })
            .await
            .unwrap();
        let deletion = Arc::new(RecordingNamespaceDeletion::default());
        let api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));
        let service = OperatorService::new(
            api,
            Arc::new(EdgeInterceptors::permissive(namespaces.clone())),
        )
        .with_namespace_deletion(namespaces.clone(), deletion.clone());
        let grpc = OperatorServiceGrpc::new(service);

        let response = grpc
            .delete_namespace(Request::new(operatorservice::DeleteNamespaceRequest {
                namespace: "delete-me".to_owned(),
                ..Default::default()
            }))
            .await
            .expect("delete namespace")
            .into_inner();
        assert_eq!(response.deleted_namespace, "delete-me-deleted-12345");
        let tombstone = namespaces
            .get_by_id(&namespace_id.to_string())
            .await
            .unwrap()
            .expect("deleted tombstone remains immediately observable");
        assert!(tombstone.is_deleted());
        assert_eq!(tombstone.name, response.deleted_namespace);
        assert!(namespaces.get("delete-me").await.unwrap().is_none());

        deletion.called.notified().await;
        tokio::time::advance(std::time::Duration::from_millis(3_900)).await;
        settle().await;
        assert!(stored(&namespaces).await.is_some());
        tokio::time::advance(std::time::Duration::from_millis(100)).await;
        settle().await;
        assert!(stored(&namespaces).await.is_none());
    }

    /// A node of 0.9.1 chooses a deadline that comes before every node has noticed the
    /// deletion. The node that takes over from it can't tell when the deletion began.
    #[tokio::test(start_paused = true)]
    async fn a_deletion_that_is_taken_over_waits_for_the_other_nodes_too() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        let marked = ResolvedNamespace {
            namespace_id: delete_namespace_id(),
            state: NamespaceState::Deleted,
            deletion: Some(NamespaceDeletion {
                delay: time::Duration::ZERO,
                remove_after: Some(time::OffsetDateTime::UNIX_EPOCH),
            }),
            ..ResolvedNamespace::active("taken-over-deleted-12345")
        };
        namespaces.insert(marked.clone()).await.unwrap();
        let deletion = Arc::new(CountingNamespaceDeletion::default());
        let service = deletion_operator(&namespaces, deletion.clone());
        let resumed = tokio::spawn(async move {
            service
                .resume_namespace_deletions(CancellationToken::new())
                .await
        });
        settle().await;
        tokio::time::advance(std::time::Duration::from_millis(3_900)).await;
        settle().await;
        assert_eq!(stored(&namespaces).await, Some(marked));
        let before = deletion.calls.load(std::sync::atomic::Ordering::SeqCst);
        tokio::time::advance(std::time::Duration::from_millis(100)).await;
        resumed.await.unwrap().expect("the deletion ends");
        assert_eq!(stored(&namespaces).await, None);
        // What was started meanwhile goes in a pass of its own.
        let passes = deletion.calls.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(passes, before + 1);
    }

    /// Has an execution that can't be deleted.
    #[derive(Default)]
    struct NeverEmpty {
        tried: Notify,
    }

    #[async_trait]
    impl NamespaceDeletionApi for NeverEmpty {
        async fn reclaim_namespace_runs(
            &self,
            _: tokeira_types::NamespaceId,
            _: &CancellationToken,
        ) -> Result<()> {
            self.tried.notify_one();
            anyhow::bail!("an execution stays")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_deletion_that_goes_on_failing_is_tried_less_often() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace {
                namespace_id: delete_namespace_id(),
                ..ResolvedNamespace::active("damaged")
            })
            .await
            .unwrap();
        let deletion = Arc::new(NeverEmpty::default());
        let grpc = OperatorServiceGrpc::new(deletion_operator(&namespaces, deletion.clone()));
        let began = tokio::time::Instant::now();
        grpc.delete_namespace(delete_by_name("damaged", 0))
            .await
            .expect("delete namespace");
        for second in [0, 2, 6, 14, 30, 62, 122, 182] {
            deletion.tried.notified().await;
            assert_eq!(began.elapsed().as_secs(), second);
        }
        assert!(stored(&namespaces).await.is_some());
    }

    /// Another node accepts a second delete during the last pass over the namespace.
    struct RepeatedMeanwhile {
        namespaces: Arc<InMemoryNamespaceCache>,
        passes: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl NamespaceDeletionApi for RepeatedMeanwhile {
        async fn reclaim_namespace_runs(
            &self,
            _: tokeira_types::NamespaceId,
            _: &CancellationToken,
        ) -> Result<()> {
            let passes = &self.passes;
            if passes.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
                let mut namespace = stored(&self.namespaces).await.expect("the record");
                namespace.deletion = Some(NamespaceDeletion {
                    delay: time::Duration::seconds(60),
                    remove_after: None,
                });
                let revision = namespace.revision;
                self.namespaces.replace(namespace, revision).await?;
            }
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_repeated_delete_during_the_last_pass_keeps_its_own_delay() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace {
                namespace_id: delete_namespace_id(),
                ..ResolvedNamespace::active("repeat")
            })
            .await
            .unwrap();
        let deletion = Arc::new(RepeatedMeanwhile {
            namespaces: namespaces.clone(),
            passes: Default::default(),
        });
        let grpc = OperatorServiceGrpc::new(deletion_operator(&namespaces, deletion));
        grpc.delete_namespace(delete_by_name("repeat", 5))
            .await
            .expect("delete namespace");
        let first = removal_deadline(&namespaces, None).await;
        tokio::time::advance(std::time::Duration::from_secs(6)).await;
        removal_deadline(&namespaces, Some(first)).await;
        tokio::time::advance(std::time::Duration::from_secs(58)).await;
        settle().await;
        assert!(stored(&namespaces).await.is_some());
        tokio::time::advance(std::time::Duration::from_secs(4)).await;
        settle().await;
        assert!(stored(&namespaces).await.is_none());
    }

    #[derive(Debug, Default)]
    struct CountingNamespaceDeletion {
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl NamespaceDeletionApi for CountingNamespaceDeletion {
        async fn reclaim_namespace_runs(
            &self,
            _namespace_id: tokeira_types::NamespaceId,
            _stopping: &CancellationToken,
        ) -> Result<()> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    const DELETE_NAMESPACE_ID: &str = "12345678-1234-1234-1234-123456789abc";

    fn delete_namespace_id() -> tokeira_types::NamespaceId {
        tokeira_types::NamespaceId(uuid::Uuid::parse_str(DELETE_NAMESPACE_ID).unwrap())
    }

    fn deletion_operator(
        namespaces: &Arc<InMemoryNamespaceCache>,
        deletion: Arc<dyn NamespaceDeletionApi>,
    ) -> OperatorService {
        OperatorService::new(
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            Arc::new(EdgeInterceptors::permissive(namespaces.clone())),
        )
        .with_namespace_deletion(namespaces.clone(), deletion)
    }

    fn delete_by_name(
        namespace: &str,
        delay_seconds: i64,
    ) -> Request<operatorservice::DeleteNamespaceRequest> {
        Request::new(operatorservice::DeleteNamespaceRequest {
            namespace: namespace.to_owned(),
            namespace_delete_delay: Some(prost_types::Duration {
                seconds: delay_seconds,
                nanos: 0,
            }),
            ..Default::default()
        })
    }

    async fn stored(namespaces: &InMemoryNamespaceCache) -> Option<ResolvedNamespace> {
        namespaces.get_by_id(DELETE_NAMESPACE_ID).await.unwrap()
    }

    /// Wait for the reclaim to publish a removal deadline other than `previous`.
    async fn removal_deadline(
        namespaces: &InMemoryNamespaceCache,
        previous: Option<time::OffsetDateTime>,
    ) -> time::OffsetDateTime {
        for _ in 0..10_000 {
            let deadline = stored(namespaces)
                .await
                .and_then(|namespace| namespace.deletion)
                .and_then(|deletion| deletion.remove_after);
            if let Some(deadline) = deadline.filter(|deadline| Some(*deadline) != previous) {
                return deadline;
            }
            tokio::task::yield_now().await;
        }
        panic!("the reclaim did not publish its removal deadline")
    }

    async fn settle() {
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }

    /// An update that marks a namespace deleted starts no reclaim, and a later
    /// delete renames it and applies its delay like any other
    /// (`service/frontend/namespace_handler.go:472-478`;
    /// `service/worker/deletenamespace/workflow.go:140-188 @ v1.32.0`).
    #[tokio::test(start_paused = true)]
    async fn delete_of_a_namespace_an_update_marked_deleted_renames_and_applies_the_delay() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        let marked = ResolvedNamespace {
            namespace_id: delete_namespace_id(),
            state: NamespaceState::Deleted,
            ..ResolvedNamespace::active("marked")
        };
        namespaces.insert(marked.clone()).await.unwrap();
        let deletion = Arc::new(CountingNamespaceDeletion::default());
        let service = deletion_operator(&namespaces, deletion.clone());

        // Startup resumes nothing for it, however long it waits.
        service
            .resume_namespace_deletions(CancellationToken::new())
            .await
            .expect("resume deletions");
        tokio::time::advance(std::time::Duration::from_secs(3600)).await;
        settle().await;
        assert_eq!(deletion.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(stored(&namespaces).await, Some(marked));

        let grpc = OperatorServiceGrpc::new(service);
        let response = grpc
            .delete_namespace(delete_by_name("marked", 30))
            .await
            .expect("delete namespace")
            .into_inner();
        assert_eq!(response.deleted_namespace, "marked-deleted-12345");
        let renamed = stored(&namespaces).await.expect("record remains");
        assert_eq!(renamed.name, "marked-deleted-12345");
        assert_eq!(renamed.state, NamespaceState::Deleted);
        assert_eq!(
            renamed.deletion.map(|deletion| deletion.delay),
            Some(time::Duration::seconds(30))
        );
        assert!(namespaces.get("marked").await.unwrap().is_none());

        removal_deadline(&namespaces, None).await;
        tokio::time::advance(std::time::Duration::from_secs(29)).await;
        settle().await;
        assert!(stored(&namespaces).await.is_some());
        tokio::time::advance(std::time::Duration::from_secs(2)).await;
        settle().await;
        assert!(stored(&namespaces).await.is_none());
    }

    /// A delete repeated while the reclaim is in progress replaces it: the new
    /// delay applies from a fresh deadline, and the earlier deadline removes
    /// nothing (`service/worker/deletenamespace/workflow.go:63-70, 170-188
    /// @ v1.32.0`).
    #[tokio::test(start_paused = true)]
    async fn repeated_delete_restarts_the_reclaim_with_the_new_delay() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace {
                namespace_id: delete_namespace_id(),
                ..ResolvedNamespace::active("repeat")
            })
            .await
            .unwrap();
        let deletion = Arc::new(CountingNamespaceDeletion::default());
        let grpc = OperatorServiceGrpc::new(deletion_operator(&namespaces, deletion.clone()));

        let first = grpc
            .delete_namespace(delete_by_name("repeat", 5))
            .await
            .expect("delete namespace")
            .into_inner();
        assert_eq!(first.deleted_namespace, "repeat-deleted-12345");
        let first_deadline = removal_deadline(&namespaces, None).await;
        let reclaims = deletion.calls.load(std::sync::atomic::Ordering::SeqCst);

        // The repeat names the deleted name, keeps it, and stores a new deletion.
        let second = grpc
            .delete_namespace(delete_by_name("repeat-deleted-12345", 60))
            .await
            .expect("repeat delete")
            .into_inner();
        assert_eq!(second.deleted_namespace, "repeat-deleted-12345");
        let second_deadline = removal_deadline(&namespaces, Some(first_deadline)).await;
        assert!(second_deadline > first_deadline);
        assert!(deletion.calls.load(std::sync::atomic::Ordering::SeqCst) > reclaims);
        let replaced = stored(&namespaces).await.expect("record remains");
        assert_eq!(replaced.name, "repeat-deleted-12345");
        assert_eq!(
            replaced.deletion.map(|deletion| deletion.delay),
            Some(time::Duration::seconds(60))
        );

        // The first deadline passes without removing the record.
        tokio::time::advance(std::time::Duration::from_secs(6)).await;
        settle().await;
        assert_eq!(
            stored(&namespaces)
                .await
                .and_then(|namespace| namespace.deletion)
                .and_then(|deletion| deletion.remove_after),
            Some(second_deadline)
        );
        tokio::time::advance(std::time::Duration::from_secs(52)).await;
        settle().await;
        assert!(stored(&namespaces).await.is_some());
        tokio::time::advance(std::time::Duration::from_secs(10)).await;
        settle().await;
        assert!(stored(&namespaces).await.is_none());
    }

    /// A namespace that a Nexus endpoint targets is refused, by the endpoint's
    /// name, before anything is marked
    /// (`service/worker/deletenamespace/activities.go:106-134 @ v1.32.0`).
    #[tokio::test(start_paused = true)]
    async fn delete_refuses_a_namespace_a_nexus_endpoint_targets() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        let target = ResolvedNamespace {
            namespace_id: delete_namespace_id(),
            ..ResolvedNamespace::active("target")
        };
        namespaces.insert(target.clone()).await.unwrap();
        namespaces
            .insert(ResolvedNamespace::active("other"))
            .await
            .unwrap();
        let admin = Arc::new(crate::nexus_endpoint::NexusEndpointAdmin::new(
            tokeira_runtime::nexus::NexusEndpointRegistry::default(),
            Arc::new(crate::nexus_endpoint::CacheNamespaceResolver::new(
                namespaces.clone(),
            )),
            crate::nexus_endpoint::NexusEndpointLimits {
                // One endpoint a page, so the check has to read every page.
                list_default_page_size: 1,
                ..Default::default()
            },
        ));
        let worker_endpoint = |name: &str, namespace: &str| {
            operatorservice::CreateNexusEndpointRequest {
                spec: Some(tokeira_proto::public::temporal::api::nexus::v1::EndpointSpec {
                    name: name.to_owned(),
                    description: None,
                    target: Some(tokeira_proto::public::temporal::api::nexus::v1::EndpointTarget {
                        variant: Some(
                            tokeira_proto::public::temporal::api::nexus::v1::endpoint_target::Variant::Worker(
                                tokeira_proto::public::temporal::api::nexus::v1::endpoint_target::Worker {
                                    namespace: namespace.to_owned(),
                                    task_queue: "queue".to_owned(),
                                },
                            ),
                        ),
                    }),
                }),
            }
        };
        let mut endpoint_ids = Vec::new();
        for (name, namespace) in [
            ("to-other-a", "other"),
            ("to-target", "target"),
            ("to-other-b", "other"),
        ] {
            let endpoint = admin
                .create(worker_endpoint(name, namespace))
                .await
                .expect("create endpoint")
                .endpoint
                .expect("endpoint");
            endpoint_ids.push((name, endpoint.id, endpoint.version));
        }
        let deletion = Arc::new(CountingNamespaceDeletion::default());
        let grpc = OperatorServiceGrpc::new(
            deletion_operator(&namespaces, deletion.clone()).with_nexus_endpoints(admin.clone()),
        );

        for request in [
            delete_by_name("target", 0),
            Request::new(operatorservice::DeleteNamespaceRequest {
                namespace_id: DELETE_NAMESPACE_ID.to_owned(),
                ..Default::default()
            }),
        ] {
            let error = grpc
                .delete_namespace(request)
                .await
                .expect_err("an endpoint targets the namespace");
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert_eq!(
                error.message(),
                "cannot delete a namespace that is a target of a Nexus endpoint to-target"
            );
        }
        settle().await;
        assert_eq!(stored(&namespaces).await, Some(target));
        assert_eq!(deletion.calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        // Without the endpoint the delete goes through.
        let (_, id, version) = endpoint_ids
            .into_iter()
            .find(|(name, _, _)| *name == "to-target")
            .expect("endpoint");
        admin
            .delete(operatorservice::DeleteNexusEndpointRequest { id, version })
            .await
            .expect("delete endpoint");
        let response = grpc
            .delete_namespace(delete_by_name("target", 0))
            .await
            .expect("delete namespace")
            .into_inner();
        assert_eq!(response.deleted_namespace, "target-deleted-12345");
    }

    #[tokio::test(start_paused = true)]
    async fn delete_without_a_look_at_the_endpoints_says_whether_to_try_again() {
        let causes: [(fn() -> anyhow::Error, _, _); 5] = [
            (
                || tokeira_storage::PersistenceCapacityExhausted.into(),
                tonic::Code::ResourceExhausted,
                "",
            ),
            (
                || tokeira_storage::StorageClosed.into(),
                tonic::Code::Unavailable,
                "",
            ),
            (
                || {
                    tokeira_storage::test_hooks::repository::backend_fault::<()>(
                        tokeira_storage::test_hooks::StoreFault::TimeoutBeforeApply,
                    )
                    .unwrap_err()
                },
                tonic::Code::Unavailable,
                "timed out",
            ),
            (
                || {
                    tokeira_storage::codec::UnknownStoredForm {
                        kind: "Nexus endpoint target",
                        found: 0,
                    }
                    .into()
                },
                tonic::Code::Unavailable,
                "stored data is not readable by this node, please retry",
            ),
            (
                || anyhow::anyhow!("no such column"),
                tonic::Code::Internal,
                "unable to list Nexus endpoints for namespace target",
            ),
        ];
        for (cause, code, said) in causes {
            let namespaces = Arc::new(InMemoryNamespaceCache::new());
            let target = ResolvedNamespace {
                namespace_id: delete_namespace_id(),
                ..ResolvedNamespace::active("target")
            };
            namespaces.insert(target.clone()).await.unwrap();
            let admin = crate::nexus_endpoint::NexusEndpointAdmin::new(
                tokeira_runtime::nexus::NexusEndpointRegistry::new(Arc::new(
                    crate::nexus_endpoint::tests::Failing(cause),
                )),
                Arc::new(crate::nexus_endpoint::CacheNamespaceResolver::new(
                    namespaces.clone(),
                )),
                Default::default(),
            );
            let deletion = Arc::new(CountingNamespaceDeletion::default());
            let grpc = OperatorServiceGrpc::new(
                deletion_operator(&namespaces, deletion.clone())
                    .with_nexus_endpoints(Arc::new(admin)),
            );
            let lines = crate::workflow_service::LogLines::default();
            let refused = {
                let _collecting = lines.collect();
                grpc.delete_namespace(delete_by_name("target", 0)).await
            }
            .unwrap_err();

            assert_eq!(refused.code(), code, "{refused:?}");
            assert!(refused.message().contains(said), "{refused:?}");
            let cause = cause().to_string();
            assert!(
                lines
                    .take()
                    .iter()
                    .any(|line| line.contains("target") && line.contains(&cause)),
                "the log doesn't say {cause}"
            );
            settle().await;
            assert_eq!(stored(&namespaces).await, Some(target));
            assert_eq!(deletion.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn delete_namespace_rejects_both_selectors_without_mutation() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::active("keep-me"))
            .await
            .unwrap();
        let deletion = Arc::new(RecordingNamespaceDeletion::default());
        let service = OperatorService::new(
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            Arc::new(EdgeInterceptors::permissive(namespaces.clone())),
        )
        .with_namespace_deletion(namespaces.clone(), deletion);
        let grpc = OperatorServiceGrpc::new(service);

        let error = grpc
            .delete_namespace(Request::new(operatorservice::DeleteNamespaceRequest {
                namespace: "keep-me".to_owned(),
                namespace_id: "12345678-1234-1234-1234-123456789abc".to_owned(),
                ..Default::default()
            }))
            .await
            .expect_err("two selectors are invalid");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            error.message(),
            "Only one of namespace name or Id should be set on request."
        );
        assert!(namespaces.get("keep-me").await.unwrap().is_some());
    }

    /// What a deletion is at when its stack ends.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum At {
        Read,
        /// The wait after a read that failed.
        Retry,
        Reclaim,
        Deadline,
        Delay,
        Removal,
    }

    /// A store that keeps a deletion waiting at one step, until `answer`.
    struct SlowNamespaces {
        inner: InMemoryNamespaceCache,
        at: At,
        reached: Notify,
        answer: Notify,
    }

    impl SlowNamespaces {
        async fn hold(&self, at: At) {
            if self.at == at {
                self.reached.notify_one();
                self.answer.notified().await;
            }
        }
    }

    #[async_trait]
    impl NamespaceCache for SlowNamespaces {
        async fn get(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
            self.inner.get(name).await
        }

        async fn load_by_id(&self, id: &str) -> Result<Option<ResolvedNamespace>> {
            self.hold(At::Read).await;
            if self.at == At::Retry {
                self.reached.notify_one();
                anyhow::bail!("the store fails");
            }
            self.inner.load_by_id(id).await
        }

        async fn list_all(&self) -> Result<Vec<ResolvedNamespace>> {
            self.inner.list_all().await
        }

        async fn insert(&self, namespace: ResolvedNamespace) -> Result<()> {
            self.inner.insert(namespace).await
        }

        async fn replace(
            &self,
            namespace: ResolvedNamespace,
            revision: u64,
        ) -> Result<ResolvedNamespace> {
            let deletion = namespace.deletion.expect("only a deletion writes");
            // The call itself writes one without a deadline.
            if deletion.remove_after.is_some() {
                self.hold(At::Deadline).await;
            }
            self.inner.replace(namespace, revision).await
        }

        async fn remove_unchanged(&self, namespace: &ResolvedNamespace) -> Result<()> {
            self.hold(At::Removal).await;
            self.inner.remove_unchanged(namespace).await
        }
    }

    #[async_trait]
    impl NamespaceDeletionApi for SlowNamespaces {
        async fn reclaim_namespace_runs(
            &self,
            _: tokeira_types::NamespaceId,
            stopping: &CancellationToken,
        ) -> Result<()> {
            if self.at == At::Reclaim {
                self.reached.notify_one();
                // It leaves the rest of the runs, as the real one does.
                stopping.cancelled().await;
            }
            Ok(())
        }
    }

    /// Between the last read of a record and its removal, its deletion can be repeated.
    /// Or another node finishes it, and a start registers the ID again.
    #[tokio::test(start_paused = true)]
    async fn a_record_that_changes_just_before_its_removal_stays() {
        for repeated in [true, false] {
            let namespaces = Arc::new(SlowNamespaces {
                inner: InMemoryNamespaceCache::new(),
                at: At::Removal,
                reached: Notify::new(),
                answer: Notify::new(),
            });
            let registered = ResolvedNamespace {
                namespace_id: delete_namespace_id(),
                ..ResolvedNamespace::active("changes")
            };
            namespaces.insert(registered.clone()).await.unwrap();
            let service = OperatorService::new(
                Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
                Arc::new(EdgeInterceptors::permissive(namespaces.clone())),
            )
            .with_namespace_deletion(namespaces.clone(), namespaces.clone());
            let grpc = OperatorServiceGrpc::new(service);
            let first = grpc.delete_namespace(delete_by_name("changes", 0)).await;
            first.expect("delete namespace");
            namespaces.reached.notified().await;

            let read = stored(&namespaces.inner).await.expect("it is still there");
            if repeated {
                let second = grpc
                    .delete_namespace(delete_by_name(&read.name, 3600))
                    .await;
                second.expect("repeat delete");
                let waited_for = read.deletion.expect("a deletion").remove_after;
                removal_deadline(&namespaces.inner, waited_for).await;
            } else {
                namespaces.inner.remove(&read.name).await.unwrap();
                let again = ResolvedNamespace {
                    revision: read.revision,
                    ..registered
                };
                namespaces.insert(again).await.unwrap();
            }
            let expected = stored(&namespaces.inner).await;
            namespaces.answer.notify_one();
            settle().await;
            tokio::time::advance(std::time::Duration::from_secs(3500)).await;
            settle().await;
            assert!(expected.is_some());
            assert_eq!(stored(&namespaces.inner).await, expected, "{repeated}");

            tokio::time::advance(std::time::Duration::from_secs(200)).await;
            settle().await;
            namespaces.answer.notify_one();
            settle().await;
            let left = stored(&namespaces.inner).await;
            assert_eq!(left, expected.filter(|_| !repeated), "{repeated}");
        }
    }

    /// The record of an ID's next deletion, beside the record that a pass began with.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Again {
        Other,
        /// Only its name is another one.
        SameDeadline,
        /// As with `default`: a fixed ID, so the same name, and as many changes since its
        /// registration.
        Equal,
    }

    /// At the end of one pass over the namespace, another node has finished its deletion, and
    /// the ID has been registered and deleted again.
    struct DeletedAgainMeanwhile {
        namespaces: Arc<InMemoryNamespaceCache>,
        passes: std::sync::atomic::AtomicUsize,
        during: usize,
        takes: std::time::Duration,
        fails: bool,
        delay: time::Duration,
        again: Again,
    }

    #[async_trait]
    impl NamespaceDeletionApi for DeletedAgainMeanwhile {
        async fn reclaim_namespace_runs(
            &self,
            _: tokeira_types::NamespaceId,
            _: &CancellationToken,
        ) -> Result<()> {
            let passes = &self.passes;
            if passes.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == self.during {
                tokio::time::sleep(self.takes).await;
                let done = stored(&self.namespaces).await.expect("the record");
                self.namespaces.remove(&done.name).await?;
                let deadline = done.deletion.expect("a deletion").remove_after;
                let again = match self.again {
                    Again::Equal => done,
                    other => ResolvedNamespace {
                        name: "again".into(),
                        deletion: Some(NamespaceDeletion {
                            delay: self.delay,
                            remove_after: deadline.filter(|_| other == Again::SameDeadline),
                        }),
                        // The revision can be the same.
                        ..done
                    },
                };
                self.namespaces.insert(again).await?;
                anyhow::ensure!(!self.fails, "an execution stays");
            }
            Ok(())
        }
    }

    /// Its delay is its own, and without one the other nodes still need the time to notice it,
    /// also after a pass that took longer than that or failed.
    #[tokio::test(start_paused = true)]
    async fn the_next_deletion_of_an_id_keeps_its_own_times() {
        let mut wrong = Vec::new();
        for (during, takes, fails, delay, stays, again) in [
            (0, 0, false, 3600, 3500, Again::Other),
            (1, 0, false, 0, 3, Again::Other),
            (0, 5, false, 0, 3, Again::Other),
            (0, 5, true, 0, 3, Again::Other),
            (1, 0, false, 0, 3, Again::SameDeadline),
            (0, 5, false, 0, 3, Again::Equal),
        ] {
            let namespaces = Arc::new(InMemoryNamespaceCache::new());
            let registered = ResolvedNamespace {
                namespace_id: delete_namespace_id(),
                ..ResolvedNamespace::active("first")
            };
            namespaces.insert(registered).await.unwrap();
            let deletion = Arc::new(DeletedAgainMeanwhile {
                namespaces: namespaces.clone(),
                passes: Default::default(),
                during,
                takes: std::time::Duration::from_secs(takes),
                fails,
                delay: time::Duration::seconds(delay),
                again,
            });
            let grpc = OperatorServiceGrpc::new(deletion_operator(&namespaces, deletion));
            let deleted = grpc.delete_namespace(delete_by_name("first", 0)).await;
            let first = deleted.expect("delete namespace").into_inner();
            settle().await;
            // The last pass over the first deletion is due after four seconds, and the next
            // try two seconds after a failure.
            for seconds in [6, stays] {
                tokio::time::advance(std::time::Duration::from_secs(seconds)).await;
                settle().await;
            }
            let left = stored(&namespaces).await.map(|namespace| namespace.name);
            tokio::time::advance(std::time::Duration::from_secs(200)).await;
            settle().await;
            let at_last = stored(&namespaces).await;
            let name = match again {
                Again::Equal => first.deleted_namespace,
                _ => "again".into(),
            };
            if left != Some(name) || at_last.is_some() {
                let pass = format!("pass {during}, {takes} s, failure {fails}, {again:?}");
                wrong.push((pass, left, at_last));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Whichever began it, a call or a start.
    #[tokio::test(start_paused = true)]
    async fn a_deletion_ends_with_its_stack_and_finishes_only_its_write() {
        let steps = [
            At::Read,
            At::Retry,
            At::Reclaim,
            At::Deadline,
            At::Delay,
            At::Removal,
        ];
        for (at, resumed) in steps.into_iter().flat_map(|at| [(at, false), (at, true)]) {
            let namespaces = Arc::new(SlowNamespaces {
                inner: InMemoryNamespaceCache::new(),
                at,
                reached: Notify::new(),
                answer: Notify::new(),
            });
            let delay = if at == At::Removal { 0 } else { 3600 };
            let mut namespace = ResolvedNamespace {
                namespace_id: delete_namespace_id(),
                ..ResolvedNamespace::active("ends")
            };
            if resumed {
                namespace.state = NamespaceState::Deleted;
                namespace.deletion = Some(NamespaceDeletion {
                    delay: time::Duration::seconds(delay),
                    remove_after: None,
                });
            }
            namespaces.insert(namespace).await.unwrap();

            let tasks = RuntimeShutdownHandle::new();
            let service = OperatorService::new(
                Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
                Arc::new(
                    EdgeInterceptors::permissive(namespaces.clone()).with_task_owner(tasks.clone()),
                ),
            )
            .with_namespace_deletion(namespaces.clone(), namespaces.clone());
            if resumed {
                let stopping = tasks.cancellation_token();
                let _resumed = tasks.spawn(async move {
                    let ended = service.resume_namespace_deletions(stopping).await;
                    ended.expect("the deletion ends by itself");
                });
            } else {
                let request = delete_by_name("ends", delay);
                let answer = OperatorServiceGrpc::new(service)
                    .delete_namespace(request)
                    .await;
                answer.expect("the namespace is marked");
            }
            if at == At::Delay {
                removal_deadline(&namespaces.inner, None).await;
            } else {
                namespaces.reached.notified().await;
            }
            settle().await;
            assert_eq!(tasks.remaining_tasks(), 1, "{at:?}, {resumed}");

            tasks.begin_shutdown();
            settle().await;
            let writes = matches!(at, At::Deadline | At::Removal);
            let left = tasks.remaining_tasks();
            assert_eq!(left, usize::from(writes), "{at:?}, {resumed}");
            namespaces.answer.notify_one();
            settle().await;
            assert_eq!(tasks.remaining_tasks(), 0, "{at:?}, {resumed}");

            // The next start goes on from what the record says.
            let deletion = stored(&namespaces.inner)
                .await
                .map(|namespace| namespace.deletion.expect("the intent stays"));
            let deadline = deletion.map(|deletion| deletion.remove_after.is_some());
            let expected = match at {
                At::Read | At::Retry | At::Reclaim => Some(false),
                At::Deadline | At::Delay => Some(true),
                At::Removal => None,
            };
            assert_eq!(deadline, expected, "{at:?}, {resumed}");
        }
    }
}
