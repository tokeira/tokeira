//! Search attribute admission for requests and workflow task commands.
//!
//! [`admit_commands`] checks bound command targets and search attributes
//! in command order. Mapping precedes the key count, so an unmapped name wins
//! even on an oversized map. A continue-as-new refusal waits for the lane
//! because a remaining buffered event must fail the close first
//! (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1047-1078,1172-1199,1328-1351`
//! and `common/searchattribute/validator.go:79-96 @ v1.32.0`).
//!
//! StartWorkflowExecution, SignalWithStartWorkflowExecution, the start
//! operation of ExecuteMultiOperation and StartActivityExecution all check
//! their search attributes the same way, in two stages
//! (`service/frontend/workflow_handler.go:656-665, 715-728, 2342`;
//! `chasm/lib/activity/validator.go:248-271 @ v1.31.0`;
//! `service/frontend/workflow_handler.go:667-676, 862, 2355`;
//! `chasm/lib/workflow/validator.go:126-146, 210-214`;
//! `chasm/lib/activity/validator.go:297-319 @ v1.32.0`):
//!
//! 1. **Un-alias** every key (`common/searchattribute/mapper.go:173-207
//!    @ v1.31.0`; `common/searchattribute/mapper.go:185-223 @ v1.32.0`).
//!    System and predefined names pass through. Any other name the namespace
//!    has not registered is refused before anything else is looked at.
//! 2. **Validate** (`common/searchattribute/validator.go:60-177 @ v1.31.0`;
//!    `common/searchattribute/validator.go:79-232 @ v1.32.0`): the key
//!    count; then per key, that it is not a system attribute, that it is not a
//!    predefined attribute reserved to the server, and that its value decodes
//!    as the key's registered type; then each value's size and the map's size.
//!
//! This module owns that order. The registry belongs to the projection plane
//! and is read through [`VisibilityApi::search_attribute_types`], one read per
//! key that is neither a system nor a predefined name, stopping at the first
//! unregistered key. A deployment without a registry refuses no key and checks
//! no custom attribute's type; the checks that need no registry still apply.
//!
//! Go visits a map's keys in random order, so with several faulty keys the key
//! v1.31.0 names varies from call to call. Keys are visited here in their
//! sorted order, which is one of the orders v1.31.0 can take.

use std::collections::{BTreeMap, HashMap};

use tokeira_kernel::{FieldChange, WorkflowCommand};
use tokeira_projection::{
    STANDARD_SEARCH_ATTRIBUTES, SearchAttrType, SearchAttributeLookup, StandardSearchAttr,
    StandardSearchAttrCategory, VisibilityApi,
};
use tokeira_proto::public::temporal::api::common::v1 as proto_common;
use tokeira_runtime::ContinueAsNewError;
use tokeira_types::{NamespaceId, SearchAttrValue};

use crate::{
    errors::{EdgeError, EdgeResult},
    grpc::{
        payload_limits,
        translate::{
            CROSS_NAMESPACE_DENIED, child_attribute_error, external_command_failure, invalid_child,
        },
    },
    text_admission::check_text,
    translate::CommandAdmission,
};

/// Whether a list of several values is accepted for a search attribute of a
/// scalar type. v1.31.0 decides it by the visibility store: a SQL store never
/// allows it, and only another store consults `system.visibilityAllowList`
/// (`common/persistence/visibility/defs.go:19-35`;
/// `service/frontend/workflow_handler.go:366-369 @ v1.31.0`). v1.32.0 decides
/// it the same way (`common/persistence/visibility/defs.go:19-35`;
/// `common/resource/fx.go:215-218 @ v1.32.0`). Tokeira's visibility is SQL,
/// so it is off: an empty list and a list of one value are accepted, a longer
/// list is refused
/// (`common/searchattribute/sadefs/encode_value.go:105-129 @ v1.31.0`;
/// `common/searchattribute/sadefs/encode_value.go:106-134 @ v1.32.0`).
const SCALAR_TYPES_ALLOW_LISTS: bool = false;

/// Standard names have a type even without a namespace registry.
pub(crate) fn standard_attribute(name: &str) -> Option<&'static StandardSearchAttr> {
    STANDARD_SEARCH_ATTRIBUTES
        .iter()
        .find(|attribute| attribute.name == name)
}

// A NUL alias can never be registered. Give the mapper's normal error
// without binding the name as TEXT (common/namespace/namespace.go:365-373
// @ v1.32.0), including when there is no registry to consult.
pub(crate) fn unmappable_name(attributes: &proto_common::SearchAttributes) -> Option<&str> {
    attributes
        .indexed_fields
        .keys()
        .find(|key| key.contains('\0'))
        .map(String::as_str)
}

pub(crate) fn missing_mapping(namespace: &str, key: &str) -> String {
    format!("Namespace {namespace} has no mapping defined for search attribute {key}")
}

// The scheduler checks aliases before decoding the action's search values
// (service/frontend/workflow_handler.go:3971-3978 @ v1.32.0).
pub(crate) fn check_text_fields(
    namespace: &str,
    attributes: Option<&proto_common::SearchAttributes>,
) -> Result<(), String> {
    if let Some(attributes) = attributes {
        if let Some(name) = unmappable_name(attributes) {
            return Err(missing_mapping(namespace, name));
        }
        for (name, value) in &attributes.indexed_fields {
            check_strings(name, value, None)?;
        }
    }
    Ok(())
}

// Extend validateStrings (common/searchattribute/sadefs/encode_value.go:62-89
// @ v1.32.0) for DSQL. Only a Unicode escape can encode NUL in JSON. Decode
// candidates before checking so a literal backslash followed by u0000 passes.
fn check_strings(
    name: &str,
    value: &proto_common::Payload,
    registered: Option<SearchAttrType>,
) -> Result<(), String> {
    if !value.data.contains(&b'\\') {
        return Ok(());
    }
    let Some(json) = go_json(&value.data) else {
        return Ok(());
    };
    fn strings(value: &serde_json::Value) -> Result<(), String> {
        match value {
            serde_json::Value::String(text) => check_text("value", text),
            serde_json::Value::Array(items) => items.iter().try_for_each(strings),
            _ => Ok(()),
        }
    }
    strings(&json).map_err(|reason| {
        let kind = registered
            .map(type_name)
            .or_else(|| tokeira_proto::conversions::common::search_attr_payload_type(value))
            .unwrap_or(if json.is_array() {
                "KeywordList"
            } else {
                "Keyword"
            });
        // common/searchattribute/validator.go:155-169 @ v1.32.0
        format!("invalid value for search attribute {name} of type {kind}: {reason}")
    })
}

/// The keys of `attributes` the namespace's registry must be asked about, in
/// the order [`validate`] expects their answers: every key that is neither a
/// system nor a predefined name. Those two kinds are not mappable in v1.31.0
/// and never reach the namespace's mapper
/// (`common/searchattribute/sadefs/constants.go:298-306 @ v1.31.0`).
pub(crate) fn registry_keys(attributes: &proto_common::SearchAttributes) -> Vec<String> {
    mappable_keys(attributes.indexed_fields.keys())
}

/// Only user-defined names need a namespace mapping, including on child
/// starts (common/searchattribute/mapper.go:200-210 and
/// common/searchattribute/sadefs/constants.go:314-322 @ v1.32.0).
pub(crate) fn mappable_keys<'a>(names: impl Iterator<Item = &'a String>) -> Vec<String> {
    names
        .filter(|name| standard_attribute(name).is_none())
        .cloned()
        .collect()
}

/// Check `attributes` in v1.31.0's order and return its first fault's text.
/// `lookup` is the registry's answer for [`registry_keys`] of the same map.
pub(crate) fn validate(
    namespace: &str,
    attributes: &proto_common::SearchAttributes,
    lookup: &SearchAttributeLookup,
) -> Result<(), String> {
    // Un-aliasing comes first, so an unregistered key outranks the key count
    // (`common/namespace/namespace.go:348-356 @ v1.31.0`).
    if let SearchAttributeLookup::Unknown(key) = lookup {
        return Err(missing_mapping(namespace, key));
    }
    validate_values(attributes, lookup, true)?;
    payload_limits::check_search_attribute_sizes(Some(attributes))
}

// Command sizes are checked against the merged image by the kernel.
// Reject an invalid value before those limits can terminate the workflow
// (common/searchattribute/validator.go:79-170 and
// service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1344-1360 @ v1.32.0).
fn validate_values(
    attributes: &proto_common::SearchAttributes,
    lookup: &SearchAttributeLookup,
    check_text_now: bool,
) -> Result<(), String> {
    let registered = registered_types(attributes, lookup);
    if attributes.indexed_fields.is_empty() {
        return Ok(());
    }
    payload_limits::check_search_attribute_count(Some(attributes))?;
    for (name, value) in &attributes.indexed_fields {
        let standard = standard_attribute(name);
        if standard
            .is_some_and(|attribute| attribute.category == StandardSearchAttrCategory::System)
            || tokeira_types::is_banned_predefined_search_attribute(name)
        {
            // A banned predefined name always has a type, so its refusal is
            // never preceded by a type lookup error
            // (`common/searchattribute/validator.go:87-121 @ v1.31.0`).
            return Err(format!("{name} attribute can't be set in SearchAttributes"));
        }
        let attr_type = standard
            .map(|attribute| attribute.attr_type)
            .or_else(|| registered.get(name).copied());
        if let Some(attr_type) = attr_type
            && !value_decodes_as(value, attr_type)
        {
            return Err(format!(
                "invalid value for search attribute {name} of type {}: {}",
                type_name(attr_type),
                invalid_value_text(value)
            ));
        }
        // The kernel checks a command's decoded text after its pending
        // and size limits. A request has no later storage check.
        if check_text_now && (attr_type.is_none() || encoding(value) == Some(b"json/plain")) {
            check_strings(name, value, attr_type)?;
        }
    }
    Ok(())
}

/// The registered type of each custom key of `attributes` that `lookup`
/// answers for; empty when the deployment has no registry.
fn registered_types(
    attributes: &proto_common::SearchAttributes,
    lookup: &SearchAttributeLookup,
) -> HashMap<String, SearchAttrType> {
    match lookup {
        SearchAttributeLookup::Registered(types) => registry_keys(attributes)
            .into_iter()
            .zip(types.iter().copied())
            .collect(),
        SearchAttributeLookup::Unavailable | SearchAttributeLookup::Unknown(_) => HashMap::new(),
    }
}

/// Read the registry for `attributes` and check them, as a request's error.
/// An absent map passes every stage, as a nil map does in v1.31.0. The
/// registry's answer is returned for [`to_stored`], so one read serves both.
pub(crate) async fn admit(
    visibility: &dyn VisibilityApi,
    namespace_id: NamespaceId,
    namespace: &str,
    attributes: Option<&proto_common::SearchAttributes>,
) -> EdgeResult<SearchAttributeLookup> {
    let Some(attributes) = attributes else {
        return Ok(SearchAttributeLookup::Registered(Vec::new()));
    };
    let keys = registry_keys(attributes);
    let lookup = if let Some(name) = unmappable_name(attributes) {
        SearchAttributeLookup::Unknown(name.to_owned())
    } else if keys.is_empty() {
        SearchAttributeLookup::Registered(Vec::new())
    } else {
        visibility
            .search_attribute_types(namespace_id, &keys)
            .await
            .map_err(EdgeError::from)?
    };
    validate(namespace, attributes, &lookup).map_err(EdgeError::BadRequest)?;
    Ok(lookup)
}

/// Convert checked search attributes into the form a run stores. `lookup` is
/// the registry's answer [`admit`] returned for the same map.
///
/// A value is read as its key's type, the registered one or a standard
/// attribute's own, as v1.31.0 decodes it; the payload's `type` metadata is
/// consulted only where no type is known, which here is a custom key in a
/// deployment without a registry
/// (`common/searchattribute/sadefs/encode_value.go:39-69 @ v1.31.0`). What
/// that decoding yields is what is stored
/// (`encode_value.go:105-129 @ v1.31.0`): a list of one value for a scalar
/// type as the value, a null element as the type's zero value, and a
/// KeywordList given as a list holding one list as the inner list.
///
/// A nil value is left out before any decoding, by the same test the run's
/// events and Describe apply
/// ([`tokeira_proto::conversions::common::is_temporal_nil_payload`]): data
/// that is empty, `null` or `[]`, whatever its encoding. That is v1.32.0's
/// test for a start's search attributes, which keeps such a value out of the
/// started event and so out of Describe and visibility (`isNilPayload` and
/// `FilterNilSearchAttributes`, `common/payload/payload.go:84-95, 101-111
/// @ v1.32.0`). v1.31.0 kept an exact `null` in the started event
/// (`common/payload/payload.go:65-92, 98-108 @ v1.31.0`).
///
/// A value of a known type that only decodes as nil, such as ` null` or
/// `[ ]` for a scalar, is left out too. v1.32.0 keeps it in the started event and Describe
/// (`service/history/api/describeworkflow/api.go:254-259 @ v1.32.0`) and
/// leaves it out of visibility only
/// (`common/searchattribute/sadefs/encode_value.go:110-123 @ v1.32.0`), but a
/// run stores one typed map for all three, and that map has no nil value.
pub(crate) fn to_stored(
    attributes: &proto_common::SearchAttributes,
    lookup: &SearchAttributeLookup,
) -> Result<tokeira_types::SearchAttributes, String> {
    let registered = registered_types(attributes, lookup);
    let mut stored = std::collections::BTreeMap::new();
    for (name, value) in &attributes.indexed_fields {
        if tokeira_proto::conversions::common::is_temporal_nil_payload(value) {
            continue;
        }
        let attr_type = standard_attribute(name)
            .map(|attribute| attribute.attr_type)
            .or_else(|| registered.get(name).copied());
        let converted = match attr_type {
            Some(attr_type) => typed_value(value, attr_type)
                .ok_or_else(|| format!("search attribute {name} cannot be stored"))?,
            None => untyped_value(name, value)?,
        };
        if let Some(converted) = converted {
            stored.insert(name.clone(), converted);
        }
    }
    Ok(tokeira_types::SearchAttributes(stored))
}

/// Use the namespace IDs bound during authorization and target lookup.
/// A second lookup could see a new namespace under the same name.
/// Resolve attribute names before checking the key count or decoding values.
/// The first refusal remains in command order so an earlier command can
/// still fail the task (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1172-1199,1328-1351 @ v1.32.0).
pub(crate) async fn admit_commands(
    visibility: &dyn VisibilityApi,
    namespace_id: NamespaceId,
    namespace: &str,
    allow_cross_namespace: bool,
    commands: &mut [WorkflowCommand],
    sizes: &[tokeira_kernel::CommandPayloadSizes],
    pending: &BTreeMap<usize, CommandAdmission>,
) -> EdgeResult<Option<ContinueAsNewError>> {
    // All registered namespaces are local. An alias with the same ID
    // passes even when commands to other namespaces are disabled
    // (service/history/api/command_attr_validator.go:585-614 @ v1.32.0).
    let denied = |target| !allow_cross_namespace && target != namespace_id;
    for (index, original) in commands.iter_mut().enumerate() {
        let command = original.semantic_command_mut();
        let admission = pending.get(&index);
        match command {
            WorkflowCommand::InvalidSearchAttributes { .. }
            | WorkflowCommand::InvalidDuration { .. } => break,
            WorkflowCommand::SignalExternalWorkflowExecution {
                target_namespace_id,
                ..
            }
            | WorkflowCommand::RequestCancelExternalWorkflowExecution {
                target_namespace_id,
                ..
            } => {
                let denied = denied(*target_namespace_id);
                if let Some(failure) = external_command_failure(
                    command,
                    admission.and_then(|entry| entry.external_error.as_ref()),
                    denied,
                ) {
                    *original = failure;
                    break;
                }
                continue;
            }
            _ => {}
        }
        let wire = admission.and_then(|entry| entry.search_attributes.as_ref());
        let (target, name, keys) = match &*command {
            WorkflowCommand::UpsertSearchAttributesPatch(patch) => (
                namespace_id,
                namespace,
                wire.map_or_else(|| mappable_keys(patch.0.keys()), registry_keys),
            ),
            WorkflowCommand::StartChildWorkflow {
                search_attributes, ..
            }
            | WorkflowCommand::ContinueAsNew {
                search_attributes, ..
            } => {
                let (target, name) = match &*command {
                    WorkflowCommand::StartChildWorkflow {
                        namespace_id,
                        namespace: child,
                        ..
                    } => (*namespace_id, child.as_deref().unwrap_or(namespace)),
                    _ => (namespace_id, namespace),
                };
                // Nil values disappear from history. The original names
                // still need mappings, even on a nil-only command
                // (common/searchattribute/mapper.go:196-215 @ v1.32.0).
                let keys = if let Some(wire) = wire {
                    registry_keys(wire)
                } else if let Some(info) =
                    sizes.get(index).and_then(|s| s.search_attributes.as_ref())
                {
                    mappable_keys(info.value_sizes.keys())
                } else {
                    mappable_keys(search_attributes.0.keys())
                };
                (target, name, keys)
            }
            _ => continue,
        };
        let lookup = if let Some(key) = keys.iter().find(|key| key.contains('\0')) {
            SearchAttributeLookup::Unknown(key.clone())
        } else if keys.is_empty() {
            SearchAttributeLookup::Registered(Vec::new())
        } else {
            visibility
                .search_attribute_types(target, &keys)
                .await
                .map_err(EdgeError::from)?
        };
        if let SearchAttributeLookup::Unknown(key) = lookup {
            let message = missing_mapping(name, &key);
            if matches!(command, WorkflowCommand::ContinueAsNew { .. }) {
                // No part of an unmapped command is admitted. Keep the
                // close intact until the lane checks for buffered events
                // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1047-1060 @ v1.32.0).
                return Ok(Some(ContinueAsNewError::Mapping(message)));
            }
            *original = WorkflowCommand::InvalidSearchAttributes { message };
            break;
        }
        // Mapping precedes command validation. Leave a refused close intact
        // so that buffered events and the inherited queue still take priority
        // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1047-1078,1172-1199
        // and service/history/api/command_attr_validator.go:418-453,489-535 @ v1.32.0).
        let timing = admission.and_then(|entry| entry.timing_error.as_deref());
        match &*command {
            WorkflowCommand::ContinueAsNew { .. } => {
                if let Some(message) = timing {
                    return Ok(Some(ContinueAsNewError::Timing(message.to_owned())));
                }
            }
            WorkflowCommand::StartChildWorkflow {
                child_workflow_id,
                workflow_type,
                cron_schedule,
                ..
            } => {
                // Unalias in the destination before comparing IDs, then
                // validate the child's own fields (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1172-1199
                // and service/history/api/command_attr_validator.go:467-505 @ v1.32.0).
                if denied(target) {
                    *original = invalid_child(CROSS_NAMESPACE_DENIED.to_owned());
                    break;
                }
                if let Some(message) = child_attribute_error(
                    &child_workflow_id.0,
                    &workflow_type.0,
                    name,
                    timing,
                    cron_schedule.as_deref(),
                ) {
                    *original = invalid_child(message);
                    break;
                }
            }
            _ => {}
        }
        let message = if let Some(wire) = wire
            && let Err(message) = apply_command_types(command, wire, &lookup)
        {
            // Only validation errors carry command context. Mapping
            // failures go directly to the task failure handler
            // (service/history/api/command_attr_validator.go:365-367,451-453,529-531 @ v1.32.0).
            match command {
                WorkflowCommand::ContinueAsNew { .. } => {
                    return Ok(Some(ContinueAsNewError::Validation(message)));
                }
                WorkflowCommand::StartChildWorkflow {
                    child_workflow_id,
                    workflow_type,
                    namespace: child,
                    ..
                } => format!(
                    "invalid SearchAttributes on StartChildWorkflowCommand: {message}. \
                        WorkflowId={} WorkflowType={} Namespace={}",
                    child_workflow_id.0,
                    workflow_type.0,
                    child.as_deref().unwrap_or(namespace)
                ),
                _ => message,
            }
        } else if let Some(message) = admission.and_then(|entry| entry.priority_error.as_ref()) {
            *original = invalid_child(message.clone());
            break;
        } else if let WorkflowCommand::UpsertSearchAttributesPatch(patch) = command
            && patch.0.len() > payload_limits::search_attributes_number_of_keys_limit()
        {
            format!(
                "number of search attributes {} exceeds limit {}",
                patch.0.len(),
                payload_limits::search_attributes_number_of_keys_limit()
            )
        } else {
            continue;
        };
        *original = WorkflowCommand::InvalidSearchAttributes { message };
        break;
    }
    Ok(None)
}

fn apply_command_types(
    command: &mut WorkflowCommand,
    sent: &proto_common::SearchAttributes,
    lookup: &SearchAttributeLookup,
) -> Result<(), String> {
    validate_values(sent, lookup, false)?;
    let mut stored = to_stored(sent, lookup)?;
    match command {
        WorkflowCommand::UpsertSearchAttributesPatch(patch) => {
            // Starts omit nils, but an upsert must also retire the old
            // value of each key whose payload decoded as nil.
            patch.0 = sent
                .indexed_fields
                .keys()
                .map(|key| {
                    let change = stored
                        .0
                        .remove(key)
                        .map_or(FieldChange::Clear, FieldChange::Set);
                    (key.clone(), change)
                })
                .collect();
        }
        WorkflowCommand::StartChildWorkflow {
            search_attributes, ..
        }
        | WorkflowCommand::ContinueAsNew {
            search_attributes, ..
        } => *search_attributes = stored,
        _ => unreachable!("only search attribute commands carry a map"),
    }
    Ok(())
}

/// A value of a key whose type is unknown, typed by the payload's own `type`
/// metadata, as before: a list of one value for a scalar type is its value.
fn untyped_value(
    name: &str,
    value: &proto_common::Payload,
) -> Result<Option<SearchAttrValue>, String> {
    let mut value = value.clone();
    let scalar_type = matches!(
        tokeira_proto::conversions::common::search_attr_payload_type(&value),
        Some("Keyword" | "Text" | "Int" | "Double" | "Bool" | "Datetime")
    );
    if scalar_type
        && encoding(&value) == Some(b"json/plain")
        && let Ok(serde_json::Value::Array(mut items)) =
            serde_json::from_slice::<serde_json::Value>(&value.data)
        && items.len() == 1
        && let Ok(data) = serde_json::to_vec(&items.remove(0))
    {
        value.data = data;
    }
    let single = proto_common::SearchAttributes {
        indexed_fields: [(name.to_owned(), value)].into(),
    };
    tokeira_proto::conversions::common::search_attributes_to_domain(&single)
        .map(|converted| converted.0.into_iter().next().map(|(_, value)| value))
        .map_err(|error| error.to_string())
}

/// The value `sadefs.DecodeValue` yields for a payload [`value_decodes_as`]
/// accepts as `attr_type`: `Some(None)` for a nil value, and `None` for a
/// payload it would not accept.
fn typed_value(
    value: &proto_common::Payload,
    attr_type: SearchAttrType,
) -> Option<Option<SearchAttrValue>> {
    match encoding(value) {
        Some(b"binary/null") => return Some(None),
        Some(b"json/protobuf") if value.data == b"null" => return Some(None),
        Some(b"json/plain") => {}
        _ => return None,
    }
    if attr_type == SearchAttrType::Datetime && !datetime_is_unescaped(value) {
        return None;
    }
    if attr_type == SearchAttrType::Int && is_negative_zero_literal(&value.data) {
        return Some(Some(SearchAttrValue::Int(0)));
    }
    let json = go_json(&value.data)?;
    if json.is_null() {
        return Some(None);
    }
    if attr_type == SearchAttrType::KeywordList {
        let strings = |items: &[serde_json::Value]| {
            items
                .iter()
                .map(|item| match item {
                    serde_json::Value::Null => Some(String::new()),
                    serde_json::Value::String(text) => Some(text.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
        };
        let items = json.as_array()?;
        // The exact [] clear has already been filtered by payload bytes.
        // Both [ ] and [[]] decode to a present list with zero elements
        // (common/payload/payload.go:90-95 and
        // common/searchattribute/sadefs/encode_value.go:65-66,110-129 @ v1.32.0).
        let list = strings(items).or_else(|| match items.as_slice() {
            [serde_json::Value::Array(inner)] => strings(inner),
            _ => None,
        })?;
        return Some(Some(SearchAttrValue::KeywordList(list)));
    }
    let scalar = match &json {
        serde_json::Value::Array(items) => match items.as_slice() {
            [] => return Some(None),
            [item] => item,
            _ => return None,
        },
        scalar => scalar,
    };
    Some(Some(match attr_type {
        SearchAttrType::Keyword => SearchAttrValue::Keyword(match scalar {
            serde_json::Value::Null => String::new(),
            other => other.as_str()?.to_owned(),
        }),
        SearchAttrType::Text => SearchAttrValue::Text(match scalar {
            serde_json::Value::Null => String::new(),
            other => other.as_str()?.to_owned(),
        }),
        SearchAttrType::Int => SearchAttrValue::Int(match scalar {
            serde_json::Value::Null => 0,
            other => other.as_i64()?,
        }),
        SearchAttrType::Double => SearchAttrValue::Double(match scalar {
            serde_json::Value::Null => 0.0,
            other => other.as_f64()?,
        }),
        SearchAttrType::Bool => SearchAttrValue::Bool(match scalar {
            serde_json::Value::Null => false,
            other => other.as_bool()?,
        }),
        // Go's zero `time.Time` is the first instant of year 1, in UTC.
        SearchAttrType::Datetime => SearchAttrValue::Datetime(match scalar {
            serde_json::Value::Null => go_rfc3339("0001-01-01T00:00:00Z")?,
            other => go_rfc3339(other.as_str()?)?,
        }),
        SearchAttrType::KeywordList => return None,
    }))
}

/// Whether `data` is the JSON integer literal `-0`, alone or as a list's one
/// element. Go reads it into an `int64` as 0; it reaches this module's JSON
/// reader as a float, indistinguishable from `-0.0`, which Go refuses.
fn is_negative_zero_literal(data: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(data) else {
        return false;
    };
    let text = text.trim_matches([' ', '\t', '\n', '\r']);
    let inner = text
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .map_or(text, |inner| inner.trim_matches([' ', '\t', '\n', '\r']));
    inner == "-0"
}

/// Parse a time as Go's `time.Time` reads it from JSON under the Go 1.26.2
/// that v1.31.0 builds with (`go.mod:3 @ v1.31.0`). `Time.UnmarshalJSON`
/// hands the text between the quotes to `parseStrictRFC3339`, whose strict
/// checks are switched off, so whatever `time.Parse(time.RFC3339, text)`
/// accepts is accepted (`time/time.go:1604-1616`,
/// `time/format_rfc3339.go:154-187`, `time/format.go:1072-1290, 1381-1392`
/// in that toolchain): a four-digit year, a two-digit month and day, `T`, an
/// hour of one or two digits under 24, a two-digit minute and second under
/// 60 (so a leap second is refused), an optional fraction after a period or
/// a comma whose digits past the ninth are dropped, then `Z` or an offset
/// `+HH:MM` or `-HH:MM` whose hour is at most 24 and minute at most 60. `T`
/// and `Z` are upper case and nothing may follow.
///
/// A value whose offset is 24 hours or more is returned in UTC, so that it
/// can be written back as RFC 3339. Tokeira refuses one whose instant in UTC
/// falls in a year outside 0000 to 9999, which v1.31.0 accepts.
fn go_rfc3339(text: &str) -> Option<time::OffsetDateTime> {
    let digit = |bytes: &[u8], index: usize| -> Option<u32> {
        bytes
            .get(index)
            .filter(|byte| byte.is_ascii_digit())
            .map(|byte| u32::from(byte - b'0'))
    };
    // `getnum`: two digits, or one where `fixed` is false and no second
    // digit follows.
    let number = |bytes: &mut &[u8], fixed: bool| -> Option<u32> {
        let first = digit(bytes, 0)?;
        match digit(bytes, 1) {
            Some(second) => {
                *bytes = &bytes[2..];
                Some(first * 10 + second)
            }
            None if fixed => None,
            None => {
                *bytes = &bytes[1..];
                Some(first)
            }
        }
    };
    let literal = |bytes: &mut &[u8], expected: u8| -> Option<()> {
        (bytes.first() == Some(&expected)).then(|| *bytes = &bytes[1..])
    };

    let mut rest = text.as_bytes();
    let year = (0..4).try_fold(0, |year, index| Some(year * 10 + digit(rest, index)?))?;
    rest = &rest[4..];
    literal(&mut rest, b'-')?;
    let month = number(&mut rest, true).filter(|month| (1..=12).contains(month))?;
    literal(&mut rest, b'-')?;
    let day = number(&mut rest, true)?;
    literal(&mut rest, b'T')?;
    let hour = number(&mut rest, false).filter(|hour| *hour < 24)?;
    literal(&mut rest, b':')?;
    let minute = number(&mut rest, true).filter(|minute| *minute < 60)?;
    literal(&mut rest, b':')?;
    let second = number(&mut rest, true).filter(|second| *second < 60)?;
    let mut nanosecond = 0_u32;
    if matches!(rest.first(), Some(b'.' | b',')) && digit(rest, 1).is_some() {
        let digits = rest[1..]
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        for index in 0..9 {
            nanosecond = nanosecond * 10 + digit(&rest[1..1 + digits], index).unwrap_or(0);
        }
        rest = &rest[1 + digits..];
    }
    let offset_seconds = if rest.first() == Some(&b'Z') {
        rest = &rest[1..];
        0
    } else {
        if rest.len() < 6 || rest[3] != b':' {
            return None;
        }
        let hours = digit(rest, 1)? * 10 + digit(rest, 2)?;
        let minutes = digit(rest, 4)? * 10 + digit(rest, 5)?;
        // "Some people do write offsets of 24 hours or 60 minutes."
        if hours > 24 || minutes > 60 {
            return None;
        }
        let seconds = i32::try_from((hours * 60 + minutes) * 60).ok()?;
        let sign = match rest[0] {
            b'+' => 1,
            b'-' => -1,
            _ => return None,
        };
        rest = &rest[6..];
        sign * seconds
    };
    if !rest.is_empty() {
        return None;
    }
    // The day is checked against the month last.
    let date = time::Date::from_calendar_date(
        i32::try_from(year).ok()?,
        time::Month::try_from(u8::try_from(month).ok()?).ok()?,
        u8::try_from(day).ok()?,
    )
    .ok()?;
    let time = time::Time::from_hms_nano(
        u8::try_from(hour).ok()?,
        u8::try_from(minute).ok()?,
        u8::try_from(second).ok()?,
        nanosecond,
    )
    .ok()?;
    let offset = time::UtcOffset::from_whole_seconds(offset_seconds).ok()?;
    let read = time::OffsetDateTime::new_in_offset(date, time, offset);
    if offset_seconds.abs() < 24 * 60 * 60 {
        return Some(read);
    }
    // RFC 3339 can't write an offset of 24 hours or more, so the same instant
    // is kept in UTC. At either end of the years it can write that instant
    // falls outside them, and the value is refused.
    read.checked_to_offset(time::UtcOffset::UTC)
        .filter(|utc| (0..=9999).contains(&utc.year()))
}

/// Decode `data` as Go's `encoding/json` decodes it where it differs from
/// `serde_json`: inside a string, a byte that is not valid UTF-8 and an
/// escape of a surrogate without its pair each become U+FFFD instead of
/// failing the document (`encoding/json/decode.go` `unquoteBytes` in the Go
/// toolchain v1.31.0 builds with).
fn go_json(data: &[u8]) -> Option<serde_json::Value> {
    // One U+FFFD for each invalid byte, as `utf8.DecodeRune` reports them.
    let mut text = String::with_capacity(data.len());
    let mut rest = data;
    loop {
        match std::str::from_utf8(rest) {
            Ok(valid) => {
                text.push_str(valid);
                break;
            }
            Err(error) => {
                let (valid, invalid) = rest.split_at(error.valid_up_to());
                text.push_str(std::str::from_utf8(valid).ok()?);
                text.push('\u{fffd}');
                rest = &invalid[1..];
            }
        }
    }
    serde_json::from_str(&pair_surrogate_escapes(&text)).ok()
}

/// Rewrite every four-digit unicode escape of a surrogate that is not half
/// of a pair as the escape of U+FFFD.
fn pair_surrogate_escapes(text: &str) -> std::borrow::Cow<'_, str> {
    let bytes = text.as_bytes();
    let escape_at = |index: usize| -> Option<u32> {
        let hex = bytes.get(index..index + 6)?;
        (hex[0] == b'\\' && hex[1] == b'u')
            .then(|| std::str::from_utf8(&hex[2..]).ok())
            .flatten()
            .and_then(|hex| u32::from_str_radix(hex, 16).ok())
    };
    let mut lone = Vec::new();
    let (mut index, mut in_string) = (0, false);
    while index < bytes.len() {
        match bytes[index] {
            b'"' => {
                in_string = !in_string;
                index += 1;
            }
            b'\\' if in_string => match escape_at(index) {
                Some(0xd800..=0xdbff) if matches!(escape_at(index + 6), Some(0xdc00..=0xdfff)) => {
                    index += 12;
                }
                Some(0xd800..=0xdfff) => {
                    lone.push(index);
                    index += 6;
                }
                Some(_) => index += 6,
                // Any other escape: skip the escaped character too.
                None => index += 2,
            },
            _ => index += 1,
        }
    }
    if lone.is_empty() {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut fixed = text.to_owned();
    for index in lone {
        fixed.replace_range(index + 2..index + 6, "fffd");
    }
    std::borrow::Cow::Owned(fixed)
}

/// Whether Go reads `value` as a time. `Time.UnmarshalJSON` parses the bytes
/// between the quotes as they are, without undoing JSON escapes
/// (`time/time.go:1608-1614`), so a value written with an escape is refused.
fn datetime_is_unescaped(value: &proto_common::Payload) -> bool {
    !value.data.contains(&b'\\')
}

/// Short name shared by validation errors and payload metadata
/// (enums/v1/common.pb.go:128-148 @ go.temporal.io/api v1.63.5).
pub(crate) fn type_name(attr_type: SearchAttrType) -> &'static str {
    match attr_type {
        SearchAttrType::Keyword => "Keyword",
        SearchAttrType::KeywordList => "KeywordList",
        SearchAttrType::Int => "Int",
        SearchAttrType::Bool => "Bool",
        SearchAttrType::Double => "Double",
        SearchAttrType::Datetime => "Datetime",
        SearchAttrType::Text => "Text",
    }
}

fn encoding(value: &proto_common::Payload) -> Option<&[u8]> {
    value.metadata.get("encoding").map(Vec::as_slice)
}

/// Whether `value` decodes as `attr_type`, as `sadefs.DecodeValue` judges it
/// (`common/searchattribute/sadefs/encode_value.go:39-129 @ v1.31.0`). Only the
/// registered type counts: the payload's own `type` metadata is ignored.
///
/// The value is decoded by its `encoding` metadata. `binary/null` is a nil
/// value, which is valid for every type, and so is `json/protobuf` holding
/// exactly `null`. `json/plain` is decoded as the type or as a list of it. No
/// other encoding can produce a search attribute value.
fn value_decodes_as(value: &proto_common::Payload, attr_type: SearchAttrType) -> bool {
    match encoding(value) {
        Some(b"binary/null") => true,
        // The proto JSON converter reads exactly `null` as a nil value, for
        // any type, and nothing else that is not a proto message
        // (go.temporal.io/sdk v1.41.1
        // converter/proto_json_payload_converter.go:136-166).
        Some(b"json/protobuf") => value.data == b"null",
        Some(b"json/plain")
            if attr_type == SearchAttrType::Datetime && !datetime_is_unescaped(value) =>
        {
            false
        }
        Some(b"json/plain") => {
            (attr_type == SearchAttrType::Int && is_negative_zero_literal(&value.data))
                || go_json(&value.data).is_some_and(|json| json_decodes_as(&json, attr_type))
        }
        _ => false,
    }
}

fn json_decodes_as(json: &serde_json::Value, attr_type: SearchAttrType) -> bool {
    if attr_type == SearchAttrType::KeywordList {
        // A list of strings; failing that, a list holding exactly one list of
        // strings. A single string is not a list.
        let string_list = |json: &serde_json::Value| {
            json.as_array()
                .is_some_and(|items| items.iter().all(|item| item.is_null() || item.is_string()))
        };
        return json.is_null()
            || string_list(json)
            || json.as_array().is_some_and(|lists| {
                lists.len() == 1 && (lists[0].is_null() || string_list(&lists[0]))
            });
    }
    // Go decodes into a pointer to the type first, so JSON null is a nil
    // value; then into a list of the type, where a null element leaves that
    // element at its zero value.
    if json.is_null() || json_scalar_is(json, attr_type) {
        return true;
    }
    json.as_array().is_some_and(|items| {
        items
            .iter()
            .all(|item| item.is_null() || json_scalar_is(item, attr_type))
            && (SCALAR_TYPES_ALLOW_LISTS || items.len() <= 1)
    })
}

/// Whether Go's `json.Unmarshal` accepts `json` for the scalar type.
fn json_scalar_is(json: &serde_json::Value, attr_type: SearchAttrType) -> bool {
    match attr_type {
        SearchAttrType::Bool => json.is_boolean(),
        // `time.Time` reads an RFC 3339 string, as `time.Parse` does.
        SearchAttrType::Datetime => json.as_str().is_some_and(|text| go_rfc3339(text).is_some()),
        SearchAttrType::Double => json.is_number(),
        // An integer literal within int64: `1.0` and `1e3` are refused. Go
        // also reads `-0`, which arrives here as a float: the caller accepts
        // that literal from the payload's text.
        SearchAttrType::Int => json.as_i64().is_some(),
        SearchAttrType::Keyword | SearchAttrType::Text => json.is_string(),
        SearchAttrType::KeywordList => false,
    }
}

/// The refused value as v1.31.0 prints it: the payload decoded without a type
/// and formatted with Go's `%v`
/// (`common/searchattribute/validator.go:124-128 @ v1.31.0`).
///
/// A payload that does not decode at all is printed there as the payload's
/// protobuf text form, whose spacing Go deliberately varies between builds.
/// That case is written here in the same form with single spaces, so it is
/// close to, not equal to, v1.31.0's text.
fn invalid_value_text(value: &proto_common::Payload) -> String {
    match encoding(value) {
        Some(b"binary/null") => "<nil>".to_owned(),
        Some(b"json/plain") => {
            if let Some(json) = go_json(&value.data) {
                return go_value_text(&json);
            }
            undecodable_payload_text(value)
        }
        // Raw bytes decode as a byte slice, which `%v` prints as numbers.
        Some(b"binary/plain") => format!(
            "[{}]",
            value
                .data
                .iter()
                .map(u8::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        ),
        _ => undecodable_payload_text(value),
    }
}

fn undecodable_payload_text(value: &proto_common::Payload) -> String {
    let mut fields: Vec<String> = value
        .metadata
        .iter()
        .map(|(key, bytes)| {
            format!(
                "metadata:{{key:{} value:{}}}",
                prototext_quote(key.as_bytes()),
                prototext_quote(bytes)
            )
        })
        .collect();
    if !value.data.is_empty() {
        fields.push(format!("data:{}", prototext_quote(&value.data)));
    }
    format!("value from <{}>", fields.join(" "))
}

/// Quote a string or bytes field as the protobuf text format writes it in a
/// message's `String()`, which is how v1.32.0 prints the payload
/// (`common/searchattribute/validator.go:159, 179 @ v1.32.0`; `appendString`,
/// `internal/encoding/text/encode.go:118-164` in google.golang.org/protobuf
/// v1.36.11, the version v1.32.0 builds with, `go.mod:85 @ v1.32.0`; its
/// `Format` leaves ASCII-only output off).
///
/// A quote, a backslash, a line feed, a carriage return and a tab take a
/// backslash; any other control character, delete, and each byte that isn't
/// part of a well-formed UTF-8 character are `\x` and two lower-case hex
/// digits; a character from U+0080 to U+009F is `\u` and four; every other
/// character, non-ASCII included, stands for itself. So the bytes `caf` `e9`
/// are `"caf\xe9"` and `café` is `"café"`. Go decodes each byte of a malformed
/// sequence on its own, as Rust's UTF-8 chunks split them, so the escapes
/// match byte for byte.
fn prototext_quote(bytes: &[u8]) -> String {
    let mut quoted = String::with_capacity(bytes.len() + 2);
    quoted.push('"');
    for chunk in bytes.utf8_chunks() {
        for character in chunk.valid().chars() {
            match character {
                '"' => quoted.push_str("\\\""),
                '\\' => quoted.push_str("\\\\"),
                '\n' => quoted.push_str("\\n"),
                '\r' => quoted.push_str("\\r"),
                '\t' => quoted.push_str("\\t"),
                '\0'..='\u{1f}' | '\u{7f}' => {
                    quoted.push_str(&format!("\\x{:02x}", u32::from(character)));
                }
                '\u{80}'..='\u{9f}' => {
                    quoted.push_str(&format!("\\u{:04x}", u32::from(character)));
                }
                character => quoted.push(character),
            }
        }
        for byte in chunk.invalid() {
            quoted.push_str(&format!("\\x{byte:02x}"));
        }
    }
    quoted.push('"');
    quoted
}

/// Go's `%v` of a value `json.Unmarshal` decoded into an `any`: `<nil>`, a
/// bool, a `float64`, a bare string, a list as `[a b]`, and an object as
/// `map[k:v]` with its keys sorted.
fn go_value_text(json: &serde_json::Value) -> String {
    match json {
        serde_json::Value::Null => "<nil>".to_owned(),
        serde_json::Value::Bool(flag) => flag.to_string(),
        serde_json::Value::Number(number) => go_float_text(number.as_f64().unwrap_or(f64::NAN)),
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Array(items) => format!(
            "[{}]",
            items
                .iter()
                .map(go_value_text)
                .collect::<Vec<_>>()
                .join(" ")
        ),
        serde_json::Value::Object(fields) => {
            let mut fields: Vec<_> = fields.iter().collect();
            fields.sort_by_key(|(left, _)| *left);
            format!(
                "map[{}]",
                fields
                    .into_iter()
                    .map(|(key, value)| format!("{key}:{}", go_value_text(value)))
                    .collect::<Vec<_>>()
                    .join(" ")
            )
        }
    }
}

/// Go's `%v` of a `float64`, which is `strconv.FormatFloat(value, 'g', -1, 64)`:
/// the shortest digits that read back as the value, in exponent form when the
/// decimal exponent is below -4 or at least 6, with an exponent of at least two
/// digits (`fmt/print.go`, `strconv/ftoa.go` in the Go toolchain that v1.31.0
/// builds with, `go.mod:3 @ v1.31.0`). A whole number from JSON is a `float64`
/// too, so 1234567 prints as `1.234567e+06`.
fn go_float_text(value: f64) -> String {
    if value == 0.0 {
        return if value.is_sign_negative() { "-0" } else { "0" }.to_owned();
    }
    // Rust's exponent form also uses the shortest digits that round-trip.
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("exponent form always has an exponent");
    let exponent: i32 = exponent.parse().expect("exponent is an integer");
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", mantissa),
    };
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    if !(-4..6).contains(&exponent) {
        let fraction = if digits.len() > 1 {
            format!(".{}", &digits[1..])
        } else {
            String::new()
        };
        let exponent_sign = if exponent < 0 { '-' } else { '+' };
        return format!(
            "{sign}{}{fraction}e{exponent_sign}{:02}",
            &digits[..1],
            exponent.abs()
        );
    }
    if exponent < 0 {
        let zeros = "0".repeat((-exponent - 1) as usize);
        return format!("{sign}0.{zeros}{digits}");
    }
    let whole_digits = exponent as usize + 1;
    if digits.len() <= whole_digits {
        let zeros = "0".repeat(whole_digits - digits.len());
        format!("{sign}{digits}{zeros}")
    } else {
        format!(
            "{sign}{}.{}",
            &digits[..whole_digits],
            &digits[whole_digits..]
        )
    }
}

#[cfg(test)]
mod tests;
