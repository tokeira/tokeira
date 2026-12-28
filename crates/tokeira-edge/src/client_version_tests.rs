use std::sync::Arc;

use prost::Message as _;
use tokeira_compatibility::sdk::SDK_MATRIX;
use tokeira_proto::public::temporal::api::errordetails::v1::{
    ClientVersionNotSupportedFailure, ServerVersionNotSupportedFailure,
};
use tonic::{Code, Status};

use super::*;
use crate::{
    grpc::errors::status_details,
    interceptors::EdgeInterceptors,
    namespace_cache::{InMemoryNamespaceCache, NamespaceCache, ResolvedNamespace},
};

const OTHER_SERVERS: &str = ">=2.0.0";

fn headers(name: &str, version: &str, servers: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (key, value) in [
        ("client-name", name),
        ("client-version", version),
        ("supported-server-versions", servers),
    ] {
        if !value.is_empty() {
            headers.insert(key, value.parse().expect("a header value"));
        }
    }
    headers
}

async fn edge() -> EdgeInterceptors {
    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    namespaces
        .insert(ResolvedNamespace::default())
        .await
        .expect("namespace");
    EdgeInterceptors::permissive(namespaces)
}

async fn begin(headers: &HeaderMap, action: Action) -> Result<(), Status> {
    edge()
        .await
        .begin(headers, Some("default"), action, false)
        .await
        .map(|_| ())
        .map_err(Status::from)
}

/// Each known client passes below the end of its range, a pre-release of that end
/// included, and is refused from the end on.
#[tokio::test]
async fn each_known_client_is_checked_against_its_range() {
    for (name, supported) in SUPPORTED_CLIENTS {
        let end = supported.strip_prefix('<').expect("an upper bound");
        for version in ["0.0.0", "1.99.99", "2.0.0-rc.1"] {
            begin(&headers(name, version, ""), Action::GetSystemInfo)
                .await
                .unwrap_or_else(|status| panic!("{name} {version}: {status:?}"));
        }
        for version in [end.to_owned(), format!("{end}+build"), "99.0.0".to_owned()] {
            let status = begin(&headers(name, &version, ""), Action::GetSystemInfo)
                .await
                .expect_err("a version out of range");
            assert_eq!(status.code(), Code::FailedPrecondition);
            assert_eq!(
                status.message(),
                format!(
                    "Client version {version} is not supported. Server supports {name} \
                     versions: {supported}"
                )
            );
            let [(kind, detail)] = &status_details(&status)[..] else {
                panic!("one detail: {status:?}");
            };
            assert_eq!(
                kind,
                "type.googleapis.com/temporal.api.errordetails.v1.ClientVersionNotSupportedFailure"
            );
            assert_eq!(
                ClientVersionNotSupportedFailure::decode(&detail[..]).expect("the detail"),
                ClientVersionNotSupportedFailure {
                    client_version: version,
                    client_name: name.to_owned(),
                    supported_versions: supported.to_owned(),
                }
            );
        }
    }
}

#[tokio::test]
async fn an_unreadable_version_is_an_invalid_argument() {
    let status = begin(&headers("temporal-go", "v1.2.3", ""), Action::GetSystemInfo)
        .await
        .expect_err("an unreadable client version");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "Unable to parse client version: Invalid character(s) found in major number \"v1\""
    );

    let status = begin(
        &headers("another-client", "1.0.0", "~1.0.0"),
        Action::GetSystemInfo,
    )
    .await
    .expect_err("an unreadable range of servers");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "Unable to parse supported server versions: Could not parse Range \"~1.0.0\": Could not \
         parse comparator \"~\" in \"~1.0.0\""
    );
}

/// The server versions count for any client that names itself and its version.
#[tokio::test]
async fn a_client_of_other_servers_is_refused() {
    for name in ["temporal-go", "temporal-python"] {
        for servers in [
            ">=1.0.0 <2.0.0".to_owned(),
            format!("={TEMPORAL_SERVER_COMPAT}"),
            format!("<1.0.0 || >={TEMPORAL_SERVER_COMPAT}"),
        ] {
            begin(&headers(name, "1.0.0", &servers), Action::GetSystemInfo)
                .await
                .unwrap_or_else(|status| panic!("{name} {servers}: {status:?}"));
        }
        let status = begin(
            &headers(name, "1.0.0", OTHER_SERVERS),
            Action::GetSystemInfo,
        )
        .await
        .expect_err("a client of other servers");
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(
            status.message(),
            format!(
                "Server version {TEMPORAL_SERVER_COMPAT} is not supported. Client supports \
                 server versions: >=2.0.0"
            )
        );
        let [(kind, detail)] = &status_details(&status)[..] else {
            panic!("one detail: {status:?}");
        };
        assert_eq!(
            kind,
            "type.googleapis.com/temporal.api.errordetails.v1.ServerVersionNotSupportedFailure"
        );
        assert_eq!(
            ServerVersionNotSupportedFailure::decode(&detail[..]).expect("the detail"),
            ServerVersionNotSupportedFailure {
                server_version: TEMPORAL_SERVER_COMPAT.to_owned(),
                client_supported_server_versions: OTHER_SERVERS.to_owned(),
            }
        );
    }
}

/// Only the four batch calls ask about a caller that doesn't name both itself and its
/// version, and then only about the server versions.
#[tokio::test]
async fn a_caller_that_names_no_version_is_checked_by_the_batch_calls_only() {
    let batch = [
        Action::StartBatchOperation,
        Action::StopBatchOperation,
        Action::DescribeBatchOperation,
        Action::ListBatchOperations,
    ];
    for (name, version) in [("", ""), ("temporal-go", ""), ("", "malformed")] {
        for action in Action::ALL.iter().copied() {
            begin(&headers(name, version, ""), action)
                .await
                .unwrap_or_else(|status| panic!("{action:?} {name}: {status:?}"));
            let refused = begin(&headers(name, version, OTHER_SERVERS), action)
                .await
                .is_err();
            assert_eq!(refused, batch.contains(&action), "{action:?} {name}");
        }
    }
}

/// Every call checks, after it has found the namespace.
#[tokio::test]
async fn every_call_checks_the_client_after_the_namespace() {
    let edge = edge().await;
    let old = headers("temporal-go", "2.0.0", "");
    for action in Action::ALL.iter().copied() {
        let error = edge
            .begin(&old, Some("default"), action, false)
            .await
            .expect_err("an unsupported client");
        assert!(
            matches!(error, EdgeError::ClientVersionNotSupported { .. }),
            "{action:?}: {error:?}"
        );
    }
    let error = edge
        .begin(&old, Some("missing"), Action::ListWorkflowExecutions, false)
        .await
        .expect_err("a missing namespace");
    assert!(
        matches!(error, EdgeError::NamespaceNotFound(_)),
        "{error:?}"
    );

    let id = ResolvedNamespace::default().namespace_id.0.to_string();
    let error = edge
        .begin_describe_namespace_by_id(&old, &id)
        .await
        .expect_err("an unsupported client");
    assert!(
        matches!(error, EdgeError::ClientVersionNotSupported { .. }),
        "{error:?}"
    );
}

/// The SDKs that Tokeira lists, the CLI and the UI, each as it names itself.
#[tokio::test]
async fn the_supported_sdks_the_cli_and_the_ui_pass() {
    const SERVERS: &str = ">=1.0.0 <2.0.0";
    for entry in SDK_MATRIX {
        let name = match entry.language {
            ".NET" => "temporal-dotnet",
            "Go" => "temporal-go",
            "Java" => "temporal-java",
            "Python" => "temporal-python",
            "TypeScript" => "temporal-typescript",
            language => panic!("no client name for {language}"),
        };
        let tested = Some(entry.maximum_tested_version).filter(|version| *version != "unknown");
        for version in [Some(entry.minimum_supported_version), tested]
            .into_iter()
            .flatten()
        {
            begin(&headers(name, version, SERVERS), Action::GetSystemInfo)
                .await
                .unwrap_or_else(|status| panic!("{name} {version}: {status:?}"));
        }
    }
    for (name, version) in [
        ("temporal-cli", "1.7.0"),
        ("temporal-cli", "0.0.0-DEV"),
        ("temporal-ui", "2.45.0"),
        ("temporal-server-http", TEMPORAL_SERVER_COMPAT),
    ] {
        begin(&headers(name, version, SERVERS), Action::GetSystemInfo)
            .await
            .unwrap_or_else(|status| panic!("{name} {version}: {status:?}"));
    }
}

#[test]
fn a_user_agent_names_a_client_with_one_version() {
    for accepted in [
        None,
        Some(""),
        Some("temporalio/server"),
        Some("Nexus-go-sdk/v1.99.0"),
        Some("Nexus-go-sdk/v"),
        Some("Nexus-go-sdk/2.0.0"),
        Some("Nexus-go-sdk/v2.0.0/v3.0.0"),
        Some("another-client/v2.0.0"),
    ] {
        assert_eq!(check_user_agent(accepted), Ok(()), "{accepted:?}");
    }
    assert_eq!(
        check_user_agent(Some("Nexus-go-sdk/v2.0.0")).expect_err("a version out of range"),
        "Client version 2.0.0 is not supported. Server supports Nexus-go-sdk versions: <2.0.0"
    );
    assert_eq!(
        check_user_agent(Some("Nexus-go-sdk/v2")).expect_err("an unreadable version"),
        "Unable to parse client version: No Major.Minor.Patch elements found"
    );
}
