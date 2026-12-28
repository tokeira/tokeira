//! Exercise the registry through the admitted RPCs with an in-memory heartbeat store.

use std::collections::BTreeSet;

use proptest::prelude::*;
use prost::Message as _;
use time::OffsetDateTime;
use tokeira_auth::{AuthPrincipal, Claims, Role};
use tokeira_proto::{
    public::temporal::api::worker::v1::{
        EnvironmentInfo, WorkerHeartbeat,
        environment_info::{
            HostingEnvironment, LinuxPlatform, MacOsPlatform, Platform, Runtime, WindowsPlatform,
            platform::Variant,
        },
    },
    workflowservice::{
        CountWorkersRequest, DescribeWorkerRequest, ListWorkersRequest, ListWorkersResponse,
        RecordWorkerHeartbeatRequest, ShutdownWorkerRequest,
        workflow_service_server::WorkflowService as _,
    },
};
use tokeira_types::DEFAULT_NAMESPACE_ID;
use tonic::{Code, Request};

use super::{
    WorkflowServiceGrpc, nexus_poll_request, test_worker_heartbeat,
    worker_heartbeat_service_with_claims, worker_heartbeat_test_service,
};
use crate::{Action, translate::worker_heartbeat::worker_heartbeat_from_proto};

fn heartbeat(key: &str, queue: &str) -> WorkerHeartbeat {
    WorkerHeartbeat {
        task_queue: queue.to_owned(),
        ..test_worker_heartbeat(key)
    }
}

async fn record(grpc: &WorkflowServiceGrpc, workers: Vec<WorkerHeartbeat>) {
    grpc.record_worker_heartbeat(Request::new(RecordWorkerHeartbeatRequest {
        namespace: "default".into(),
        worker_heartbeat: workers,
        ..Default::default()
    }))
    .await
    .unwrap();
}

async fn describe(grpc: &WorkflowServiceGrpc, key: &str) -> WorkerHeartbeat {
    grpc.describe_worker(Request::new(DescribeWorkerRequest {
        namespace: "default".into(),
        worker_instance_key: key.into(),
    }))
    .await
    .unwrap()
    .into_inner()
    .worker_info
    .unwrap()
    .worker_heartbeat
    .unwrap()
}

async fn list_and_count(
    grpc: &WorkflowServiceGrpc,
    query: &str,
    include_system_workers: bool,
) -> ListWorkersResponse {
    let list = grpc
        .list_workers(Request::new(ListWorkersRequest {
            namespace: "default".into(),
            query: query.into(),
            include_system_workers,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let count = grpc
        .count_workers(Request::new(CountWorkersRequest {
            namespace: "default".into(),
            query: query.into(),
            include_system_workers,
        }))
        .await
        .unwrap()
        .into_inner()
        .count;
    assert_eq!(count, list.workers.len() as i64, "{query}");
    assert_eq!(count, list.workers_info.len() as i64, "{query}");
    list
}

#[tokio::test]
async fn count_workers_matches_the_registry_examples_and_operand_order() {
    let (grpc, _) = worker_heartbeat_test_service().await;
    record(
        &grpc,
        vec![
            heartbeat("a", "temporal-sys-per-ns-tq"),
            heartbeat("b", "q1"),
            heartbeat("c", "q2"),
        ],
    )
    .await;
    for (query, include, expected) in [
        ("", false, 2),
        ("", true, 3),
        ("TaskQueue='q1'", false, 1),
        ("WorkerInstanceKey='nonexistent'", false, 0),
        ("InvalidField='foo'", false, 0),
        ("InvalidField='foo' OR TaskQueue='q1'", false, 0),
        ("TaskQueue='q1' OR InvalidField='foo'", false, 1),
        ("TaskQueue='temporal-sys-per-ns-tq'", false, 0),
        ("TaskQueue='temporal-sys-per-ns-tq'", true, 1),
    ] {
        let list = list_and_count(&grpc, query, include).await;
        assert_eq!(list.workers.len(), expected, "{query}");
    }
    let page = grpc
        .list_workers(Request::new(ListWorkersRequest {
            namespace: "default".into(),
            page_size: 1,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page.workers[0].worker_instance_key, "b");
    assert!(!page.next_page_token.is_empty());
}

#[tokio::test]
async fn worker_reads_admit_the_namespace_before_validating_the_query() {
    let (grpc, _) = worker_heartbeat_test_service().await;
    assert_eq!(
        Action::CountWorkers.classification(),
        Action::ListWorkers.classification()
    );
    assert_eq!(
        Action::CountWorkers.api_name(),
        "/temporal.api.workflowservice.v1.WorkflowService/CountWorkers"
    );
    for (namespace, query, code, prefix) in [
        ("unknown", "TaskQueue =", Code::NotFound, ""),
        (
            "default",
            "InvalidField =",
            Code::InvalidArgument,
            "malformed query: ",
        ),
        (
            "default",
            "TaskQueue='q1' OR (",
            Code::InvalidArgument,
            "malformed query: ",
        ),
        (
            "default",
            "InvalidField='x' LIMIT 1",
            Code::InvalidArgument,
            "operation is not supported: 'limit' clause",
        ),
    ] {
        let count = grpc
            .count_workers(Request::new(CountWorkersRequest {
                namespace: namespace.into(),
                query: query.into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        let list = grpc
            .list_workers(Request::new(ListWorkersRequest {
                namespace: namespace.into(),
                query: query.into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(count.code(), code);
        assert_eq!(list.code(), code);
        assert_eq!(count.message(), list.message());
        assert!(count.message().starts_with(prefix), "{count}");
    }
}

#[tokio::test]
async fn worker_query_prefix_errors_are_masked_on_both_reads() {
    let (grpc, _) = worker_heartbeat_test_service().await;
    for query in ["  WhErE TaskQueue='q1'  ", "SELECT * FROM workers"] {
        let original = format!("invalid filter: {}", query.trim());
        let expected = format!(
            "something went wrong, please retry ({:08x})",
            tokeira_runtime::fingerprint32(original.as_bytes())
        );
        let count = grpc
            .count_workers(Request::new(CountWorkersRequest {
                namespace: "default".into(),
                query: query.into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        let list = grpc
            .list_workers(Request::new(ListWorkersRequest {
                namespace: "default".into(),
                query: query.into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        for error in [count, list] {
            assert_eq!(error.code(), Code::Unknown);
            assert_eq!(error.message(), expected);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn admitted_principal_overrides_the_queue_on_every_heartbeat_path() {
    for (auth_type, queue, visible) in [
        ("temporal", "public", 0),
        ("jwt", "temporal-sys-internal", 3),
    ] {
        let (grpc, _) = worker_heartbeat_service_with_claims(Some(Claims {
            subject: "caller".to_owned(),
            auth_type: auth_type.to_owned(),
            system: Role::WRITER,
            ..Claims::default()
        }))
        .await;
        record(&grpc, vec![heartbeat("direct", queue)]).await;
        let mut poll = nexus_poll_request("5S");
        poll.get_mut().worker_heartbeat = vec![heartbeat("nexus", queue)];
        grpc.poll_nexus_task_queue(poll).await.unwrap();
        grpc.shutdown_worker(Request::new(ShutdownWorkerRequest {
            namespace: "default".into(),
            worker_instance_key: "final".into(),
            task_queue: queue.into(),
            worker_heartbeat: Some(heartbeat("final", queue)),
            ..Default::default()
        }))
        .await
        .unwrap();
        assert_eq!(list_and_count(&grpc, "", true).await.workers.len(), 3);
        assert_eq!(
            list_and_count(&grpc, "", false).await.workers.len(),
            visible
        );
    }
}

#[tokio::test]
async fn each_heartbeat_reclassifies_the_same_worker_key() {
    let (grpc, _) = worker_heartbeat_test_service().await;
    for (queue, visible) in [("q", 1), ("temporal-sys-q", 0), ("temporal-sys", 1)] {
        record(&grpc, vec![heartbeat("worker", queue)]).await;
        assert_eq!(
            list_and_count(&grpc, "", false).await.workers.len(),
            visible
        );
        assert_eq!(describe(&grpc, "worker").await.task_queue, queue);
    }
}

fn environment() -> impl Strategy<Value = EnvironmentInfo> {
    let platform = (0..5, any::<String>(), any::<i32>(), any::<i32>()).prop_map(
        |(kind, version, architecture, library)| {
            let variant = match kind {
                0 => return None,
                1 => None,
                2 => Some(Variant::Linux(LinuxPlatform {
                    version,
                    architecture,
                    libc: library,
                })),
                3 => Some(Variant::Macos(MacOsPlatform {
                    version,
                    architecture,
                })),
                _ => Some(Variant::Windows(WindowsPlatform {
                    version,
                    architecture,
                    crt: library,
                })),
            };
            Some(Platform { variant })
        },
    );
    let component = (prop_oneof![0i32..11, any::<i32>()], any::<String>());
    (
        prop::collection::vec(component.clone(), 0..5),
        prop::collection::vec(component, 0..5),
        platform,
    )
        .prop_map(|(runtimes, hosts, platform)| EnvironmentInfo {
            runtimes: runtimes
                .into_iter()
                .map(|(r#type, version)| Runtime { r#type, version })
                .collect(),
            hosting_environments: hosts
                .into_iter()
                .map(|(r#type, version)| HostingEnvironment { r#type, version })
                .collect(),
            platform,
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: v132-batch-operations-and-workers, Property 6: system workers are excluded consistently
    // A principal overrides the queue prefix for both reads. Lookup by key sees every worker.
    #[test]
    fn property_system_workers_are_excluded_consistently(
        workers in prop::collection::vec((any::<bool>(), 0u8..4, prop::sample::select(vec![None, Some("temporal"), Some("jwt")])), 0..13),
        queue_filter in prop::option::of(0u8..4),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let (grpc, _) = worker_heartbeat_test_service().await;
            let store = grpc.inner.heartbeat_store();
            let mut expected = Vec::new();
            for (index, (internal, queue, principal_type)) in workers.into_iter().enumerate() {
                let key = format!("worker-{index}");
                let prefix = if internal { "temporal-sys-" } else { "" };
                let hb = heartbeat(&key, &format!("{prefix}q{queue}"));
                let principal = principal_type.map(|kind| AuthPrincipal {
                    principal_type: kind.into(), name: key.clone(),
                });
                store.insert(worker_heartbeat_from_proto(
                    DEFAULT_NAMESPACE_ID, hb.clone(), OffsetDateTime::UNIX_EPOCH, principal.as_ref(),
                )).unwrap();
                assert_eq!(describe(&grpc, &key).await, hb);
                let system = matches!(principal_type, Some("temporal")) || (principal_type.is_none() && internal);
                expected.push((key, queue, system));
            }

            let query = queue_filter.map(|q| format!("TaskQueue='q{q}' OR TaskQueue='temporal-sys-q{q}'")).unwrap_or_default();
            for include in [false, true] {
                let list = list_and_count(&grpc, &query, include).await;
                let actual = list.workers.iter().map(|worker| &worker.worker_instance_key).collect::<BTreeSet<_>>();
                let selected = expected.iter()
                    .filter(|(_, queue, system)| (include || !system) && queue_filter.is_none_or(|q| q == *queue))
                    .map(|(key, _, _)| key).collect::<BTreeSet<_>>();
                assert_eq!(actual, selected);
            }
        });
    }

    // Feature: v132-batch-operations-and-workers, Property 8: environment round-trips
    // Both full representations preserve even unfamiliar enum numbers and layered hosting environments.
    #[test]
    fn property_environment_round_trips(environment in environment()) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let (grpc, _) = worker_heartbeat_test_service().await;
            let expected = environment.encode_to_vec();
            let mut worker = heartbeat("worker", "q1");
            worker.environment = Some(environment);
            record(&grpc, vec![worker]).await;
            let described = describe(&grpc, "worker").await;
            let mut list = list_and_count(&grpc, "", false).await;
            let listed = list.workers_info.pop().unwrap().worker_heartbeat.unwrap();
            for worker in [described, listed] {
                assert_eq!(worker.environment.unwrap().encode_to_vec(), expected);
            }
        });
    }
}

mod routing;
