//! The internal protocols cross a release boundary on every rolling upgrade.
//! Compare with the internal files of the descriptor set at v0.9.1, stripped
//! of imports and source locations by protoc. A new field needs a reading
//! even when its message already has an entry in the design.

use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use prost_types::{DescriptorProto, EnumDescriptorProto, FileDescriptorSet};

const DESIGN: &str = include_str!("../../../.kiro/specs/online-upgrades/design.md");

type Members = BTreeMap<String, BTreeMap<String, Vec<u8>>>;

fn add_enum(members: &mut Members, parent: &str, kind: EnumDescriptorProto) {
    let name = format!("{parent}.{}", kind.name());
    let values = members.entry(name).or_default();
    for value in kind.value {
        values.insert(
            format!("{}={}", value.name(), value.number()),
            value.encode_to_vec(),
        );
    }
}

fn add_message(members: &mut Members, parent: &str, message: DescriptorProto) {
    let name = format!("{parent}.{}", message.name());
    let fields = members.entry(name.clone()).or_default();
    for field in message.field {
        fields.insert(
            format!("{}={}", field.name(), field.number()),
            field.encode_to_vec(),
        );
    }
    for nested in message.nested_type {
        add_message(members, &name, nested);
    }
    for kind in message.enum_type {
        add_enum(members, &name, kind);
    }
}

fn members(bytes: &[u8]) -> Members {
    let mut result = Members::new();
    for file in FileDescriptorSet::decode(bytes)
        .expect("valid internal descriptor set")
        .file
    {
        let Some(package) = file.package().strip_prefix("tokeira.internal.") else {
            continue;
        };
        let package = package.to_owned();
        for message in file.message_type {
            add_message(&mut result, &package, message);
        }
        for kind in file.enum_type {
            add_enum(&mut result, &package, kind);
        }
        for service in file.service {
            let methods = result
                .entry(format!("{package}.{}", service.name()))
                .or_default();
            for method in service.method {
                methods.insert(method.name().to_owned(), method.encode_to_vec());
            }
        }
    }
    result
}

// This message is written by hand, so there is no descriptor to compare.
// Pair each public field with its prost tag, including multiline attributes.
fn activity_fields(source: &str) -> BTreeSet<String> {
    let body = source
        .split_once("struct ActivityState {")
        .expect("standalone activity declaration")
        .1
        .split_once("\n}")
        .expect("closing brace of ActivityState")
        .0;
    let mut tag = None;
    let mut fields = BTreeSet::new();
    for line in body.lines().map(str::trim) {
        if line.starts_with('/') {
            continue;
        }
        if let Some((_, value)) = line.split_once("tag = \"") {
            assert!(
                tag.replace(value.split_once('"').expect("quoted prost tag").0)
                    .is_none()
            );
        }
        if let Some(field) = line.strip_prefix("pub ") {
            let name = field.split_once(':').expect("named field and type").0;
            assert!(fields.insert(format!(
                "{name}={}",
                tag.take().expect("a prost tag on each activity field")
            )));
        }
    }
    assert!(tag.is_none());
    fields
}

#[test]
fn every_added_standalone_activity_field_has_a_reading() {
    let old = activity_fields(include_str!(
        "../../tokeira-chasm-activity/src/previous_release.rs"
    ));
    let current = activity_fields(include_str!("../../tokeira-chasm-activity/src/state.rs"));
    assert_eq!(old.len(), 40);
    assert!(old.is_subset(&current));
    for added in current.difference(&old) {
        let prefix = format!("| `{added}` | ");
        assert!(
            DESIGN
                .lines()
                .filter_map(|line| line.strip_prefix(&prefix))
                .any(|reading| !reading.trim_end_matches('|').trim().is_empty()),
            "{added}"
        );
    }
}

// gRPC metadata crosses the same boundary without appearing in the descriptor.
#[test]
fn private_headers_have_a_reading_by_the_previous_release() {
    let previous = BTreeSet::from([
        "x-tokeira-peer-authorization",
        "x-tokeira-stale-workflow-offer",
        "x-tokeira-workflow-reply-forwarded",
    ]);
    let current = [
        include_str!("../src/grpc/activity_dispatch.rs"),
        include_str!("../src/grpc/workflow_dispatch.rs"),
        include_str!("../src/grpc/workflow_service.rs"),
        include_str!("../src/grpc/worker_registry.rs"),
        include_str!("../src/grpc/nexus_dispatch/query.rs"),
    ]
    .into_iter()
    .flat_map(|source| source.split('"'))
    .filter(|text| text.starts_with("x-tokeira-"))
    .collect::<BTreeSet<_>>();
    assert!(previous.is_subset(&current));
    for name in current.difference(&previous) {
        let prefix = format!("| `{name}` | ");
        assert!(
            DESIGN.lines().any(|line| line.starts_with(&prefix)),
            "{name}"
        );
    }
}

#[test]
fn every_added_internal_field_value_and_method_has_a_reading() {
    let old = members(include_bytes!("previous_release/internal-0.9.1.bin"));
    let mut current = members(tokeira_proto::internal::FILE_DESCRIPTOR_SET);
    for (name, previous) in old {
        let record = current
            .get_mut(&name)
            .unwrap_or_else(|| panic!("missing {name}"));
        for (key, bytes) in previous {
            assert_eq!(record.remove(&key), Some(bytes), "{name}.{key}");
        }
        if record.is_empty() {
            current.remove(&name);
        }
    }
    let added = current
        .into_iter()
        .map(|(name, fields)| {
            let fields = fields.into_keys().collect::<Vec<_>>().join(" ");
            format!("{name} {fields}").trim_end().to_owned()
        })
        .collect::<BTreeSet<_>>();
    let listed: BTreeSet<_> = DESIGN
        .split_once("#### Internal protobuf additions")
        .expect("internal protocol inventory")
        .1
        .split("\n#")
        .next()
        .expect("contents after the heading")
        .lines()
        .filter_map(|line| line.strip_prefix("| `"))
        .map(|line| {
            let (name, reading) = line
                .split_once("` | ")
                .expect("declaration and old reading");
            assert!(!reading.trim_end_matches('|').trim().is_empty(), "{name}");
            name.to_owned()
        })
        .collect();
    assert_eq!(added, listed);
}
