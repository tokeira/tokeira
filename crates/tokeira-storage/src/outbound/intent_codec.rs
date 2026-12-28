//! Positional run-intent recipes can survive an upgrade between the
//! predecessor close and successor publication. Read the version before
//! deserializing anything whose offsets depend on that version.

use anyhow::Result;
#[cfg(any(feature = "dsql", test))]
use anyhow::ensure;

use super::IntentPayload;

mod v1;
pub(crate) use v1::SnapshotIntent;

// Only a successor embeds the expanded start policy and inherited notification
// revisions. v0.9.1 refuses version 2, so changing the tag on a child
// obligation would prevent an older publisher from retiring it on rollback.
const VERSION: u32 = 2;

/// Snapshot 8 embeds recipes without a tag. Only version 1 fits its layout.
pub(crate) fn payload_version(payload: &IntentPayload) -> u32 {
    match payload {
        IntentPayload::Successor { .. } => VERSION,
        IntentPayload::ParentClose { .. }
        | IntentPayload::ChildResult { .. }
        | IntentPayload::ChildRelease { .. } => 1,
        // batch_close partitions out only child obligations and expand_row
        // rejects everything else. Still inspect the payloads because postcard
        // gives nested recipes no tag of their own. A successor anywhere in
        // the batch would shift offsets for a version 1 reader.
        IntentPayload::CloseBatch { obligations } => obligations
            .iter()
            .map(|(_, child)| payload_version(child))
            .max()
            .unwrap_or(1),
    }
}

/// The write budget and both backends must price the same bytes.
pub(crate) fn encode(payload: &IntentPayload) -> Result<Vec<u8>> {
    Ok(postcard::to_allocvec(&(payload_version(payload), payload))?)
}

/// An undecodable obligation must retain its reservation for a compatible reader.
#[cfg(any(feature = "dsql", test))]
pub(crate) fn decode(bytes: &[u8]) -> Result<IntentPayload> {
    let (version, rest) = postcard::take_from_bytes::<u32>(bytes)?;
    let (payload, trailing) = match version {
        1 => v1::decode(rest)?,
        VERSION => postcard::take_from_bytes::<IntentPayload>(rest)?,
        _ => {
            return Err(crate::codec::unsupported_version(
                "outbound intent payload",
                version,
                VERSION,
            ));
        }
    };
    ensure!(
        trailing.is_empty(),
        "trailing bytes in outbound intent payload"
    );
    Ok(payload)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use time::Duration;
    use tokeira_kernel::{
        CallbackSpec, CallbackState, ChildOutcomeIdentity, ChildReleaseState, Link,
        LinkWorkflowEventReference, ParentClosePolicy, VersionTarget, VersioningOverride,
    };
    use tokeira_types::{
        EventPrincipal, NamespaceId, RetryPolicy, RunId, RunKey, SearchAttrValue, WorkflowId,
    };
    use uuid::Uuid;

    fn bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    /// A released retry with nonempty nested values so a change to a type
    /// shared by the two readers cannot hide behind an empty collection.
    pub(crate) fn released_successor() -> Vec<u8> {
        bytes(concat!(
            "0102102318a538b943818d8a43385ccf6525f3f0012c031000000000000000000000000000000001",
            "05636861696e100000000000000000000000000000000302776601710101070108656e636f64696e",
            "67037261770000000106526567696f6e00047765737400001400010400000000000000f83f013c00",
            "040107496e76616c696400000000010001640370696e0001001668747470733a2f2f6578616d706c",
            "652e6f72672f636201036b65790576616c75650101036a6f620001e41e0100000000000000020201",
            "046661696c0108656e636f64696e6704746578740001e41e010000000000000001e41e0100000000",
            "000000000100026e7306706172656e740372756e0100100600000101020110000000000000000000",
            "00000000000002011000000000000000000000000000000002000000000000000001100000000000",
            "0000000000000000000002000001e41e010000000000000015696e7465726e616c2d756e61747472",
            "6962757465640001036a777405616c696365e41e0100000000000000e41e01000000000000000000",
            "000001010101640370696e000054000000000100",
        ))
    }

    #[test]
    fn an_intent_is_unknown_only_above_its_version() {
        let unknown = |bytes: &[u8]| {
            let error = decode(bytes).unwrap_err();
            crate::codec::UnknownStoredForm::in_chain(&error).map(|form| form.found)
        };
        assert_eq!(unknown(&[VERSION as u8 + 1]), Some(VERSION + 1));
        for damaged in [&[][..], &[0], &[1], &[VERSION as u8]] {
            assert_eq!(unknown(damaged), None);
        }
    }

    #[test]
    fn frozen_successor_intents_are_versioned_and_lossless() {
        let v1 = released_successor();
        let v2 = bytes(concat!(
            "0202102318a538b943818d8a43385ccf6525f3f0012c030110000000000000000000000000000000",
            "0105636861696e100000000000000000000000000000000302776601710101070108656e636f6469",
            "6e67037261770000000106526567696f6e00047765737400001400010400000000000000f83f013c",
            "00040107496e76616c696400000000010001640370696e0001001668747470733a2f2f6578616d70",
            "6c652e6f72672f636201036b65790576616c75650101036a6f620001e41e01000000000000000202",
            "01046661696c0108656e636f64696e6704746578740001e41e010000000000000001e41e01000000",
            "00000000000100026e7306706172656e740372756e01001006000001010201100000000000000000",
            "00000000000000020110000000000000000000000000000000020000000000000000011000000000",
            "000000000000000000000002000001e41e010000000000000015696e7465726e616c2d756e617474",
            "726962757465640001036a777405616c696365e41e0100000000000000e41e010000000000000000",
            "00000001010101640370696e000054000000000100000e",
        ));
        assert!(v1::released_reader_accepts(&v1));
        assert!(!v1::released_reader_accepts(&v2));
        let mut payload = decode(&v1).unwrap();
        let IntentPayload::Successor { start } = &mut payload else {
            unreachable!()
        };
        assert_eq!(start.advice_policy.history_size_threshold_bytes, 120);
        assert_eq!(start.advice_policy.history_count_threshold, 22);
        assert_eq!(start.advice_policy.total_updates_suggest_threshold, 3);
        assert!(start.advice_policy.target_version_changed_enabled);
        assert_eq!(start.input.0[0].metadata["encoding"], b"raw");
        assert_eq!(
            start.search_attributes.0["Region"],
            SearchAttrValue::Keyword("west".into())
        );
        assert_eq!(
            start.retry_policy,
            Some(RetryPolicy {
                initial_interval: Duration::seconds(2),
                backoff_coefficient: 1.5,
                maximum_interval: Some(Duration::seconds(30)),
                maximum_attempts: 4,
                non_retryable_error_types: vec!["Invalid".into()],
            })
        );
        assert_eq!(
            start.request.principal,
            Some(EventPrincipal {
                principal_type: "jwt".into(),
                name: "alice".into(),
            })
        );
        assert_eq!(
            start.links,
            [Link::WorkflowEvent {
                namespace: "ns".into(),
                workflow_id: "parent".into(),
                run_id: "run".into(),
                reference: Some(LinkWorkflowEventReference::Event {
                    event_id: 8,
                    event_type: 3
                }),
            }]
        );
        let [callback] = start.completion_callbacks.as_slice() else {
            panic!("expected one callback")
        };
        assert_eq!(
            callback.spec,
            CallbackSpec::Nexus {
                url: "https://example.org/cb".into(),
                header: [("key".into(), "value".into())].into(),
            }
        );
        assert_eq!(
            callback.links,
            [Link::BatchJob {
                job_id: "job".into()
            }]
        );
        assert_eq!(callback.state, CallbackState::BackingOff);
        assert_eq!(callback.attempt, 2);
        assert_eq!(
            callback.last_attempt_failure.as_ref().unwrap().metadata["encoding"],
            b"text"
        );
        assert!(matches!(
            start.versioning_override,
            Some(VersioningOverride::Pinned { .. })
        ));
        let info = start.inherited_versioning_info.as_mut().unwrap();
        assert_eq!(info.revision_number, 42);
        assert_eq!(
            info.declined_target_version_upgrade,
            Some(VersionTarget::Unversioned)
        );
        assert_eq!(
            (info.last_notified_revision, info.declined_revision),
            (0, 0)
        );
        info.declined_revision = 7;
        assert_eq!(encode(&payload).unwrap(), v2);
        assert_eq!(decode(&v2).unwrap(), payload);
        for mut bad in [v1, v2] {
            bad.push(0);
            assert!(decode(&bad).is_err());
            bad[0] = 3;
            assert!(decode(&bad[..bad.len() - 1]).is_err());
        }
    }

    fn parent_close() -> IntentPayload {
        IntentPayload::ParentClose {
            namespace_id: NamespaceId(Uuid::from_u128(1)),
            workflow_id: WorkflowId("child".into()),
            initiating_event: 5,
            first_child_run: Some(RunId(Uuid::from_u128(2))),
            policy: ParentClosePolicy::RequestCancel,
        }
    }

    fn child_release() -> IntentPayload {
        IntentPayload::ChildRelease {
            release: ChildReleaseState {
                namespace_id: NamespaceId(Uuid::from_u128(1)),
                workflow_id: WorkflowId("other".into()),
                initiating_event: 6,
                child_run_id: RunId(Uuid::from_u128(5)),
                parent_started_event_id: Some(8),
                parent_close_policy: ParentClosePolicy::Abandon,
            },
        }
    }

    fn assert_released_intent(payload: IntentPayload, frozen: &str) {
        let released = bytes(frozen);
        assert_eq!(encode(&payload).unwrap(), released);
        assert!(v1::released_reader_accepts(&released));
        assert_eq!(decode(&released).unwrap(), payload);
    }

    #[test]
    fn parent_close_keeps_released_bytes() {
        assert_released_intent(
            parent_close(),
            concat!(
                "01001000000000000000000000000000000001056368696c640a0110000000000000000000000000",
                "0000000201",
            ),
        );
    }

    #[test]
    fn child_result_keeps_released_bytes() {
        assert_released_intent(
            IntentPayload::ChildResult {
                parent_run: RunKey(Uuid::from_u128(3)),
                identity: ChildOutcomeIdentity {
                    parent_initiated_event: 5,
                    child_first_run: RunId(Uuid::from_u128(2)),
                    child_final_run: RunId(Uuid::from_u128(4)),
                },
                terminal_event: 16,
            },
            concat!(
                "010110000000000000000000000000000000030a1000000000000000000000000000000002100000",
                "000000000000000000000000000420",
            ),
        );
    }

    #[test]
    fn child_release_keeps_released_bytes() {
        assert_released_intent(
            child_release(),
            concat!(
                "01031000000000000000000000000000000001056f746865720c1000000000000000000000000000",
                "000005011002",
            ),
        );
    }

    #[test]
    fn a_batch_with_a_successor_cannot_write_a_version_one_tag() {
        let mut payload = decode(&released_successor()).unwrap();
        for _ in 0..2 {
            payload = IntentPayload::CloseBatch {
                obligations: vec![(1, parent_close()), (2, payload), (3, child_release())],
            };
            let encoded = encode(&payload).unwrap();
            assert_eq!(postcard::take_from_bytes::<u32>(&encoded).unwrap().0, 2);
            assert_eq!(decode(&encoded).unwrap(), payload);
        }
    }

    #[test]
    fn close_batch_keeps_released_bytes() {
        assert_released_intent(
            IntentPayload::CloseBatch {
                obligations: vec![(1, parent_close()), (3, child_release())],
            },
            concat!(
                "01040201001000000000000000000000000000000001056368696c640a0110000000000000000000",
                "000000000000020103031000000000000000000000000000000001056f746865720c100000000000",
                "0000000000000000000005011002",
            ),
        );
    }
}
