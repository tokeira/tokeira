//! Refuses a call from a client that doesn't work with this server.
//!
//! A client can name itself and its version, and the server versions that it works
//! with. v1.32.0 knows eight clients, each with the range of versions that it
//! supports. It refuses one of the eight outside its range, or with a version that it
//! can't read, and any caller that works only with other server versions
//! (`common/headers/version_checker.go:116-148 @ v1.32.0`). A caller that doesn't
//! name both itself and its version isn't checked, and a client that isn't one of
//! the eight may have any version.
//!
//! The check comes after authorization and the namespace's state, so it tells a
//! caller who is refused there nothing (`service/frontend/fx.go:285-314 @ v1.32.0`).
//! [`crate::interceptors`] applies it to gRPC and HTTP API calls, and the Nexus
//! endpoints apply it to the `User-Agent` of a Nexus client.
//!
//! The ranges have their own syntax and their own treatment of pre-release versions,
//! which [`ranges`] reads.

mod ranges;

use std::borrow::Cow;

use http::HeaderMap;
use tokeira_build_info::TEMPORAL_SERVER_COMPAT;

use crate::{
    errors::{EdgeError, EdgeResult},
    interceptors::Action,
};

/// The clients that v1.32.0 names, with the versions that it supports. It names no
/// Python SDK (`common/headers/version_checker.go:44-53 @ v1.32.0`).
pub(crate) const SUPPORTED_CLIENTS: [(&str, &str); 8] = [
    ("temporal-go", "<2.0.0"),
    ("temporal-java", "<2.0.0"),
    ("temporal-php", "<2.0.0"),
    ("temporal-typescript", "<2.0.0"),
    ("temporal-cli", "<2.0.0"),
    ("temporal-server", "<2.0.0"),
    ("temporal-ui", "<3.0.0"),
    ("Nexus-go-sdk", "<2.0.0"),
];

/// Check the caller of a gRPC or HTTP API call.
///
/// v1.32.0's interceptor asks only about a caller that names both itself and its
/// version, so the server versions of any other caller go unread
/// (`common/rpc/interceptor/sdk_version.go:34-49 @ v1.32.0`). The four batch calls
/// ask again for themselves, whoever calls
/// (`service/frontend/workflow_handler.go:5737,6043,6086,6216 @ v1.32.0`).
pub(crate) fn check_headers(headers: &HeaderMap, action: Action) -> EdgeResult<()> {
    let value = |name: &str| {
        headers.get(name).map_or(Cow::Borrowed(""), |value| {
            String::from_utf8_lossy(value.as_bytes())
        })
    };
    let (name, version) = (value("client-name"), value("client-version"));
    let asks_for_itself = matches!(
        action,
        Action::StartBatchOperation
            | Action::StopBatchOperation
            | Action::DescribeBatchOperation
            | Action::ListBatchOperations
    );
    if (name.is_empty() || version.is_empty()) && !asks_for_itself {
        return Ok(());
    }
    check(&name, &version, &value("supported-server-versions"))
}

/// Check the client of a Nexus request, which names itself in its `User-Agent` as
/// `<name>/v<version>`. A value with no `/v` or with several names no client
/// (`service/frontend/nexus_handler.go:139-155`,
/// `service/frontend/nexus_completion_http_handler.go:514-526 @ v1.32.0`).
///
/// The error is the text that v1.32.0 gives the client in a `BAD_REQUEST`, whichever
/// part of the check refuses (`common/nexus/failure.go:314-337 @ v1.32.0`).
pub(crate) fn check_user_agent(user_agent: Option<&str>) -> Result<(), String> {
    let Some((name, version)) = user_agent
        .and_then(|value| value.split_once("/v"))
        .filter(|(_, version)| !version.contains("/v"))
    else {
        return Ok(());
    };
    check(name, version, "").map_err(|error| tonic::Status::from(error).message().to_owned())
}

fn check(name: &str, version: &str, server_versions: &str) -> EdgeResult<()> {
    let supported = SUPPORTED_CLIENTS
        .iter()
        .find(|(client, _)| *client == name)
        .filter(|_| !version.is_empty());
    if let Some((_, supported)) = supported {
        let parsed = ranges::parse_version(version).map_err(|error| {
            EdgeError::BadRequest(format!("Unable to parse client version: {error}"))
        })?;
        if !ranges::contains(supported, &parsed).expect("the supported ranges are readable") {
            return Err(EdgeError::ClientVersionNotSupported {
                version: version.to_owned(),
                name: name.to_owned(),
                supported,
            });
        }
    }

    if !server_versions.is_empty() {
        let server =
            ranges::parse_version(TEMPORAL_SERVER_COMPAT).expect("the pinned version is readable");
        let works = ranges::contains(server_versions, &server).map_err(|error| {
            EdgeError::BadRequest(format!(
                "Unable to parse supported server versions: {error}"
            ))
        })?;
        if !works {
            return Err(EdgeError::ServerVersionNotSupported {
                supported: server_versions.to_owned(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "client_version_tests.rs"]
mod tests;
