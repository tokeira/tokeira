//! Public task-token envelopes owned by the compatibility edge.
//!
//! Runtime task tokens fence authoritative workflow and activity transitions.
//! Namespace identity instead belongs to public request admission, so the edge
//! adds it only to the self-describing JSON bytes returned to workers. This
//! mirrors the stable namespace identity in Temporal task tokens without
//! coupling kernel token equality or runtime retry reconstruction to edge policy.
//!
//! A workflow task's bytes also name its workflow and run IDs, as Temporal's
//! do, so an answer about a run whose row is gone can still name it. Every
//! field the envelope adds is optional and absent fields are omitted, so bytes
//! from either side of a release decode on the other: an older decoder ignores
//! the IDs, and a newer one reads their absence as unknown.

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokeira_types::NamespaceId;

/// Edge wire envelope around an internal workflow or activity fencing token.
#[derive(Debug, Serialize, Deserialize)]
struct NamespacedTaskToken<T> {
    /// Stable namespace identity used for pre-authentication back-fill and
    /// post-authorization mismatch validation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    namespace_id: Option<NamespaceId>,
    /// The workflow ID of a workflow task's run, for answers that name it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workflow_id: Option<String>,
    /// The run ID of a workflow task's run, for answers that name it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
    /// Runtime fencing fields retain their historical top-level JSON shape so
    /// pre-change in-flight tokens remain decodable.
    #[serde(flatten)]
    token: T,
}

/// Serialize an internal task token with its stable namespace identity.
pub(crate) fn encode<T: Serialize>(
    token: T,
    namespace_id: NamespaceId,
) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&NamespacedTaskToken {
        namespace_id: Some(namespace_id),
        workflow_id: None,
        run_id: None,
        token,
    })
}

/// Serialize a workflow task token with its namespace and the IDs of its run.
pub(crate) fn encode_workflow<T: Serialize>(
    token: T,
    namespace_id: NamespaceId,
    workflow_id: &str,
    run_id: &str,
) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&NamespacedTaskToken {
        namespace_id: Some(namespace_id),
        workflow_id: Some(workflow_id.to_owned()),
        run_id: Some(run_id.to_owned()),
        token,
    })
}

/// Decode both current namespaced bytes and legacy namespace-less JSON bytes.
pub(crate) fn decode<T: DeserializeOwned>(
    bytes: &[u8],
) -> Result<(T, Option<NamespaceId>), serde_json::Error> {
    let envelope: NamespacedTaskToken<T> = serde_json::from_slice(bytes)?;
    Ok((envelope.token, envelope.namespace_id))
}

/// The workflow and run IDs a workflow task's bytes name, or `None` for
/// bytes encoded before they carried them.
pub(crate) fn execution_ids(bytes: &[u8]) -> Option<(String, String)> {
    #[derive(Deserialize)]
    struct ExecutionIds {
        #[serde(default)]
        workflow_id: Option<String>,
        #[serde(default)]
        run_id: Option<String>,
    }
    let ids: ExecutionIds = serde_json::from_slice(bytes).ok()?;
    Some((ids.workflow_id?, ids.run_id?))
}

#[cfg(test)]
mod tests {
    use tokeira_types::{ActivityTaskToken, LogicalTaskSeq, RunKey, ShardEpoch, WorkflowTaskToken};

    use super::*;

    use base64::Engine as _;
    use tokeira_proto::{conversions::common::failure_to_payload, failure::Failure};
    use tokeira_runtime::{
        CompletionContext, SYSTEM_CALLBACK_URL, completion_failure_body,
        nexus::{NexusCompletionFailureBody, NexusCompletionToken},
        nexus_completion_headers, nexus_content_type_header,
    };
    use tokeira_types::{Payload, WorkflowId};

    fn check_keys(name: &str, value: &serde_json::Value) {
        check_names(name, value.as_object().unwrap().keys().map(String::as_str));
    }

    fn check_names<'a>(name: &str, fields: impl Iterator<Item = &'a str>) {
        let mut keys = fields.collect::<Vec<_>>();
        keys.sort_unstable();
        let row = format!("| `{name} {}` | ", keys.join(" "));
        assert!(
            include_str!("../../../.kiro/specs/online-upgrades/design.md")
                .lines()
                .filter_map(|line| line.strip_prefix(&row))
                .any(|reading| !reading.trim_end_matches('|').trim().is_empty()),
            "missing {row}"
        );
    }

    #[test]
    fn callback_fields_have_a_reading_by_the_previous_release() {
        let token = NexusCompletionToken {
            namespace_id: Some(NamespaceId::new()),
            workflow_id: Some(WorkflowId("workflow".into())),
            originator_run_key: RunKey::new(),
            operation_id: "id".into(),
            scheduled_event_id: 1,
            request_id: "request".into(),
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
        };
        let envelope: serde_json::Value = serde_json::from_str(&token.encode().unwrap()).unwrap();
        check_keys("Callback", &envelope);
        let inner = base64::engine::general_purpose::URL_SAFE
            .decode(envelope["d"].as_str().unwrap())
            .unwrap();
        check_keys("Callback.d", &serde_json::from_slice(&inner).unwrap());
        let failure = NexusCompletionFailureBody {
            message: "failed".into(),
            failure: Payload::new(vec![1]),
        };
        let body = serde_json::from_slice(&failure.encode()).unwrap();
        check_keys("Failure", &body);
        check_keys("Failure.failure", &body["failure"]);
    }

    #[test]
    fn completion_formats_have_a_reading_by_the_previous_release() {
        let payload = failure_to_payload(&Failure {
            message: "outer".into(),
            stack_trace: "trace".into(),
            cause: Some(Box::new(Failure {
                message: "inner".into(),
                ..Default::default()
            })),
            ..Default::default()
        });
        let url = "https://example.org/nexus/callback";
        for (address, unfinished, name) in [
            (SYSTEM_CALLBACK_URL, true, "Failure"),
            (url, true, "MixedFailure"),
            (url, false, "NexusFailure"),
            (SYSTEM_CALLBACK_URL, false, "NexusFailure"),
        ] {
            let bytes = completion_failure_body("failed", &payload, address, unfinished);
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            check_keys(name, &body);
            if unfinished {
                check_keys("Failure.failure", &body["failure"]);
                assert_eq!(
                    NexusCompletionFailureBody::decode(&bytes).unwrap().failure,
                    payload
                );
            } else {
                assert!(NexusCompletionFailureBody::decode(&bytes).is_err());
            }
            if name != "Failure" {
                check_keys("NexusFailure.metadata", &body["metadata"]);
                assert_eq!(body["cause"]["message"], "inner");
                assert!(body["cause"].get("failure").is_none());
            }
        }
        let time = Some(time::OffsetDateTime::UNIX_EPOCH);
        let headers = nexus_completion_headers(
            url,
            "failed",
            "callback",
            "operation",
            &nexus_content_type_header(Some("application/json")),
            &CompletionContext {
                header: &[("nexus-link".to_owned(), "link".to_owned())].into(),
                links: &[],
                start_time: time,
                close_time: time,
            },
        )
        .unwrap();
        check_names("CompletionHeaders", headers.keys().map(|key| key.as_str()));
    }

    fn token() -> WorkflowTaskToken {
        WorkflowTaskToken {
            run_key: RunKey::new(),
            logical_seq: LogicalTaskSeq(7),
            started_event_id: 11,
            attempt: 2,
            shard_epoch: ShardEpoch(3),
        }
    }

    // Release 0.9.1 serves the same workers during an upgrade. It reads these
    // fields, passes over the run's IDs, and can't decode a token without an
    // epoch.
    #[test]
    fn a_token_keeps_the_bytes_that_0_9_1_reads() {
        let namespace_id = NamespaceId(uuid::Uuid::from_u128(1));
        let run_key = RunKey(uuid::Uuid::from_u128(2));
        let workflow = WorkflowTaskToken { run_key, ..token() };
        let bytes = encode_workflow(workflow.clone(), namespace_id, "wf", "run").expect("encode");
        check_keys("WorkflowTask", &serde_json::from_slice(&bytes).unwrap());
        assert_eq!(
            String::from_utf8(bytes.clone()).expect("JSON"),
            "{\"namespace_id\":\"00000000-0000-0000-0000-000000000001\",\
             \"workflow_id\":\"wf\",\"run_id\":\"run\",\
             \"run_key\":\"00000000-0000-0000-0000-000000000002\",\
             \"logical_seq\":7,\"started_event_id\":11,\"attempt\":2,\"shard_epoch\":3}"
        );
        assert_eq!(
            decode(&bytes).expect("decode"),
            (workflow, Some(namespace_id))
        );

        let activity = ActivityTaskToken {
            run_key,
            activity_id: "activity".into(),
            schedule_event_id: 5,
            attempt: 2,
            shard_epoch: ShardEpoch(3),
        };
        let bytes = encode(activity.clone(), namespace_id).expect("encode");
        check_keys("ActivityTask", &serde_json::from_slice(&bytes).unwrap());
        assert_eq!(
            String::from_utf8(bytes.clone()).expect("JSON"),
            "{\"namespace_id\":\"00000000-0000-0000-0000-000000000001\",\
             \"run_key\":\"00000000-0000-0000-0000-000000000002\",\
             \"activity_id\":\"activity\",\"schedule_event_id\":5,\
             \"attempt\":2,\"shard_epoch\":3}"
        );
        assert_eq!(
            decode(&bytes).expect("decode"),
            (activity, Some(namespace_id))
        );
    }

    #[test]
    fn current_envelope_round_trips_namespace_and_fencing_fields() {
        let token = token();
        let namespace_id = NamespaceId::new();
        let bytes = encode(token.clone(), namespace_id).expect("encode");
        let (decoded, decoded_namespace) = decode::<WorkflowTaskToken>(&bytes).expect("decode");
        assert_eq!(decoded, token);
        assert_eq!(decoded_namespace, Some(namespace_id));
    }

    #[test]
    fn workflow_ids_decode_across_releases() {
        // The envelope as it stood before it carried the run's IDs.
        #[derive(Serialize, Deserialize)]
        struct Previous<T> {
            #[serde(default, skip_serializing_if = "Option::is_none")]
            namespace_id: Option<NamespaceId>,
            #[serde(flatten)]
            token: T,
        }
        let token = token();
        let namespace_id = NamespaceId::new();
        let current =
            encode_workflow(token.clone(), namespace_id, "wf", "run").expect("encode current");
        let previous: Previous<WorkflowTaskToken> =
            serde_json::from_slice(&current).expect("previous decoder reads current bytes");
        assert_eq!(previous.token, token);
        assert_eq!(previous.namespace_id, Some(namespace_id));
        assert_eq!(
            execution_ids(&current),
            Some(("wf".to_owned(), "run".to_owned()))
        );

        let older = serde_json::to_vec(&Previous {
            namespace_id: Some(namespace_id),
            token: token.clone(),
        })
        .expect("encode previous");
        let (decoded, decoded_namespace) =
            decode::<WorkflowTaskToken>(&older).expect("current decoder reads previous bytes");
        assert_eq!(decoded, token);
        assert_eq!(decoded_namespace, Some(namespace_id));
        assert_eq!(execution_ids(&older), None);
        // Tokens without a run keep their bytes.
        assert_eq!(encode(token.clone(), namespace_id).expect("encode"), older);
    }

    #[test]
    fn legacy_flat_json_decodes_without_namespace_identity() {
        let token = token();
        let legacy = serde_json::to_vec(&token).expect("legacy token");
        let (decoded, decoded_namespace) =
            decode::<WorkflowTaskToken>(&legacy).expect("legacy decode");
        assert_eq!(decoded, token);
        assert_eq!(decoded_namespace, None);
    }
}
