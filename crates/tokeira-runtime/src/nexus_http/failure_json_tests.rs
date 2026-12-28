use serde::Deserialize;
use tokeira_proto::conversions::common::failure_to_payload;
use tokeira_types::ExternalPayloadDetail;

use super::*;
use crate::{admit_nexus_completion_failure, nexus_completion_cause};
use prost::Message as _;

/// What `applyToHTTPRequest` of v1.32.0 wrote for each of these failures: a name, the
/// operation's state, the failure as base64 of its protobuf form, and the body
/// (`common/nexus/nexusrpc/completion.go:113-182 @ v1.32.0`).
const WRITTEN_BY_V1_32_0: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/nexus_completion_failures_v1_32_0.tsv"
));

const PUBLIC_URL: &str = "https://callbacks.example/nexus/callback";

struct Recorded {
    name: &'static str,
    failure: failure::Failure,
    body: &'static str,
}

fn recorded() -> Vec<Recorded> {
    let lines = WRITTEN_BY_V1_32_0.lines().map(|line| {
        let [name, _, failure, body] =
            <[_; 4]>::try_from(line.split('\t').collect::<Vec<_>>()).expect("four columns");
        let failure = STANDARD.decode(failure).unwrap();
        Recorded {
            name,
            failure: failure::Failure::decode(failure.as_slice()).unwrap(),
            body,
        }
    });
    lines.collect()
}

fn text(body: Vec<u8>) -> String {
    String::from_utf8(body).unwrap()
}

fn read(body: &[u8]) -> failure::Failure {
    nexus_completion_cause(&admit_nexus_completion_failure(body).unwrap(), false).unwrap()
}

/// 0.9.1's reader (`crates/tokeira-runtime/src/nexus.rs:965-984` and
/// `crates/tokeira-types/src/payload.rs:23-55` there).
#[derive(Debug, Deserialize)]
struct BodyOf091 {
    message: String,
    failure: PayloadOf091,
}

#[derive(Debug, Deserialize)]
struct PayloadOf091 {
    data: Vec<u8>,
    metadata: BTreeMap<String, String>,
    #[serde(default)]
    external_payloads: Vec<ExternalPayloadDetail>,
}

fn read_by_0_9_1(body: &[u8]) -> BodyOf091 {
    serde_json::from_slice(body).expect("0.9.1 would refuse it for good")
}

#[test]
fn a_body_is_byte_for_byte_that_of_v1_32_0() {
    let recorded = recorded();
    assert_eq!(recorded.len(), 35);
    for Recorded {
        name,
        failure,
        body,
    } in recorded
    {
        for url in [SYSTEM_CALLBACK_URL, PUBLIC_URL] {
            let written =
                completion_failure_body("unused", &failure_to_payload(&failure), url, false);
            assert_eq!(text(written), body, "{name}");
        }
    }
}

#[test]
fn a_body_of_v1_32_0_is_read_whole() {
    for Recorded {
        name,
        mut failure,
        body,
    } in recorded()
    {
        // The one thing that the SDK's type for a handler's error has no place for.
        let mut level = Some(&mut failure);
        while let Some(failure) = level {
            if handler_info(failure).is_some() {
                failure.source.clear();
            }
            level = failure.cause.as_deref_mut();
        }
        assert_eq!(read(body.as_bytes()), failure, "{name}");
    }
}

/// While 0.9.1 may serve, it finds its form at every address, and a receiver outside finds
/// v1.32.0's at a public one.
#[test]
fn during_an_upgrade_each_receiver_finds_the_form_that_it_reads() {
    for Recorded {
        name,
        failure,
        body,
    } in recorded()
    {
        let payload = failure_to_payload(&failure);
        for url in [SYSTEM_CALLBACK_URL, PUBLIC_URL] {
            let written = completion_failure_body("operation failed", &payload, url, true);
            let older = read_by_0_9_1(&written);
            assert_eq!(older.failure.data, payload.data, "{name}");
            assert_eq!(older.failure.metadata["encoding"], "temporal/failure+proto");
            assert!(older.failure.external_payloads.is_empty());
            assert_eq!(read(&written), failure, "{name}: nothing is lost");

            let earlier = NexusCompletionFailureBody {
                message: "operation failed".to_owned(),
                failure: payload.clone(),
            };
            if url == SYSTEM_CALLBACK_URL {
                assert_eq!(written, earlier.encode(), "{name}");
                assert_eq!(older.message, "operation failed");
                continue;
            }
            let member = serde_json::to_string(&earlier.failure_member()).unwrap();
            let without = text(written)
                .strip_suffix(&format!(",\"failure\":{member}}}"))
                .map(|rest| format!("{rest}}}"))
                .expect("the earlier form comes last");
            let without = without.replacen(r#"{"message":"","#, "{", 1);
            assert_eq!(without, body, "{name}");
            assert_eq!(older.message, failure.message);
        }
    }
}

/// No node of 0.9.1 takes a body over the limit, so the larger form isn't worth its bytes.
#[test]
fn a_body_that_would_pass_the_limit_goes_out_in_the_smaller_form() {
    let failure = failure::Failure {
        message: "x".repeat(300_000),
        ..Default::default()
    };
    for url in [SYSTEM_CALLBACK_URL, PUBLIC_URL] {
        let body = |padding: usize| {
            let mut payload = failure_to_payload(&failure);
            let padding = b"p".repeat(padding);
            payload.metadata.insert("padding".to_owned(), padding);
            completion_failure_body("operation failed", &payload, url, true)
        };
        let padding = NEXUS_PAYLOAD_SIZE_LIMIT - body(0).len();
        let largest = body(padding);
        assert_eq!(largest.len(), NEXUS_PAYLOAD_SIZE_LIMIT);
        assert_eq!(read_by_0_9_1(&largest).failure.metadata.len(), 2);

        let payload = failure_to_payload(&failure);
        let smaller = completion_failure_body("operation failed", &payload, url, false);
        assert_eq!(text(body(padding + 1)), text(smaller), "{url}");
    }
}

fn chain(messages: impl IntoIterator<Item = String>) -> failure::Failure {
    let failure = failure::Failure::default();
    messages
        .into_iter()
        .fold(failure, |cause, message| failure::Failure {
            message,
            cause: Some(Box::new(cause)),
            ..Default::default()
        })
}

/// v1.32.0's form repeats a cause at each level above it, and that of 0.9.1 doesn't.
#[test]
fn causes_that_fit_only_in_the_form_of_0_9_1_go_out_in_it() {
    let failure = chain((0..12).map(|_| "x".repeat(30_000)));
    let payload = failure_to_payload(&failure);
    for (url, upgrade_unfinished) in [
        (SYSTEM_CALLBACK_URL, true),
        (SYSTEM_CALLBACK_URL, false),
        (PUBLIC_URL, true),
    ] {
        let body = completion_failure_body("", &payload, url, upgrade_unfinished);
        assert!(body.len() <= NEXUS_PAYLOAD_SIZE_LIMIT, "{url}");
        assert_eq!(read_by_0_9_1(&body).failure.data, payload.data);
        assert_eq!(read(&body), failure);
        assert!(!only_this_release_takes(&body));
    }
    // After the upgrade a receiver outside may know v1.32.0's form alone, whatever its size.
    let body = completion_failure_body("", &payload, PUBLIC_URL, false);
    assert!(body.len() > NEXUS_PAYLOAD_SIZE_LIMIT);
    assert!(NexusCompletionFailureBody::decode(&body).is_err());
}

#[test]
fn only_a_body_within_the_limit_that_0_9_1_cannot_read_is_for_this_release_alone() {
    for (length, at_the_system_address, elsewhere) in [
        (300_000, false, false),
        // Each form fits, but not both together.
        (450_000, false, true),
        (600_000, true, true),
        (2_200_000, false, false),
    ] {
        let failure = chain(["x".repeat(length)]);
        let payload = failure_to_payload(&failure);
        let alone =
            |url| only_this_release_takes(&completion_failure_body("", &payload, url, true));
        assert_eq!(alone(SYSTEM_CALLBACK_URL), at_the_system_address);
        assert_eq!(alone(PUBLIC_URL), elsewhere, "{length}");
    }
}

/// The deepest chain that the caller's history takes is read from either form.
#[test]
fn the_longest_chain_of_causes_arrives() {
    let failure = chain((1..90).map(|level| level.to_string()));
    for upgrade_unfinished in [false, true] {
        let payload = failure_to_payload(&failure);
        let body = completion_failure_body("", &payload, PUBLIC_URL, upgrade_unfinished);
        assert_eq!(read(&body), failure);
    }
}

/// A payload that isn't a Temporal failure, as an older store may hold it.
#[test]
fn a_payload_that_is_no_failure_arrives_as_its_text() {
    let payload = Payload {
        data: b"sealed".to_vec(),
        metadata: BTreeMap::new(),
        external_payloads: Vec::new(),
    };
    let body = completion_failure_body("operation failed", &payload, PUBLIC_URL, false);
    assert_eq!(
        text(body),
        r#"{"message":"sealed","metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{}}"#
    );
}
