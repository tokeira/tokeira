use std::collections::BTreeMap;

use super::*;
use proptest::prelude::*;
use tokeira_proto::conversions::common::search_attributes_without_nil_from_domain;

fn json(value: &str) -> proto_common::Payload {
    proto_common::Payload {
        metadata: BTreeMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
        data: value.as_bytes().to_vec(),
        ..Default::default()
    }
}

fn nil() -> proto_common::Payload {
    proto_common::Payload {
        metadata: BTreeMap::from([("encoding".to_owned(), b"binary/null".to_vec())]),
        ..Default::default()
    }
}

fn attributes(fields: &[(&str, proto_common::Payload)]) -> proto_common::SearchAttributes {
    proto_common::SearchAttributes {
        indexed_fields: fields
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect(),
    }
}

/// The registry's answer when every custom key of `attributes` has `attr_type`.
fn all_registered(
    attributes: &proto_common::SearchAttributes,
    attr_type: SearchAttrType,
) -> SearchAttributeLookup {
    SearchAttributeLookup::Registered(vec![attr_type; registry_keys(attributes).len()])
}

fn check_one(attr_type: SearchAttrType, value: proto_common::Payload) -> Result<(), String> {
    let attributes = attributes(&[("Custom", value)]);
    let lookup = all_registered(&attributes, attr_type);
    validate("ns", &attributes, &lookup)
}

#[test]
fn command_nul_values_reach_the_kernel_for_limit_checks() {
    let sent = attributes(&[("Title", json(r#""a\u0000b""#))]);
    let lookup = all_registered(&sent, SearchAttrType::Text);
    let mut command = WorkflowCommand::UpsertSearchAttributesPatch(Default::default());
    apply_command_types(&mut command, &sent, &lookup).unwrap();
    let WorkflowCommand::UpsertSearchAttributesPatch(patch) = command else {
        panic!("expected upsert patch")
    };
    assert_eq!(
        patch.0["Title"],
        FieldChange::Set(SearchAttrValue::Text("a\0b".into()))
    );
}

#[test]
fn command_typing_rejects_bad_values_and_preserves_clears() {
    let mut sent = attributes(&[
        ("Clear", nil()),
        ("Count", json(r#""many""#)),
        ("Title", json(r#""winter""#)),
    ]);
    let mut command = WorkflowCommand::UpsertSearchAttributesPatch(Default::default());
    let lookup = SearchAttributeLookup::Registered(vec![
        SearchAttrType::Text,
        SearchAttrType::Int,
        SearchAttrType::Text,
    ]);
    assert_eq!(
        apply_command_types(&mut command, &sent, &lookup).unwrap_err(),
        "invalid value for search attribute Count of type Int: many"
    );
    sent.indexed_fields.insert("Count".into(), json("[3]"));
    apply_command_types(&mut command, &sent, &lookup).unwrap();
    let WorkflowCommand::UpsertSearchAttributesPatch(patch) = command else {
        panic!("expected upsert patch")
    };
    assert_eq!(patch.0["Clear"], FieldChange::Clear);
    assert_eq!(patch.0["Count"], FieldChange::Set(SearchAttrValue::Int(3)));
    assert_eq!(
        patch.0["Title"],
        FieldChange::Set(SearchAttrValue::Text("winter".into()))
    );
}

#[test]
fn only_custom_keys_are_asked_of_the_registry() {
    let attributes = attributes(&[
        ("WorkflowId", json("\"a\"")),
        ("BatcherUser", json("\"a\"")),
        ("CustomB", json("\"a\"")),
        ("CustomA", json("\"a\"")),
    ]);
    let mut keys = registry_keys(&attributes);
    keys.sort();
    assert_eq!(keys, ["CustomA", "CustomB"]);
}

#[test]
fn an_unregistered_key_is_refused_with_the_namespace_and_the_key() {
    let attributes = attributes(&[("Missing", json("\"a\""))]);
    assert_eq!(
        validate(
            "orders",
            &attributes,
            &SearchAttributeLookup::Unknown("Missing".to_owned())
        ),
        Err("Namespace orders has no mapping defined for search attribute Missing".to_owned())
    );
}

#[test]
fn a_registry_that_knows_nothing_refuses_no_custom_key_and_checks_no_custom_type() {
    let attributes = attributes(&[("Anything", json("{\"nested\":true}"))]);
    assert_eq!(
        validate("ns", &attributes, &SearchAttributeLookup::Unavailable),
        Ok(())
    );
    // The checks that need no registry still apply.
    let system = attributes_with_system_key();
    assert_eq!(
        validate("ns", &system, &SearchAttributeLookup::Unavailable),
        Err("WorkflowId attribute can't be set in SearchAttributes".to_owned())
    );
}

fn attributes_with_system_key() -> proto_common::SearchAttributes {
    attributes(&[("WorkflowId", json("\"a\""))])
}

#[test]
fn system_and_reserved_predefined_keys_are_refused() {
    for name in [
        "WorkflowId",
        "ExecutionStatus",
        "TemporalWorkerDeploymentVersion",
        "TemporalExternalPayloadCount",
    ] {
        let attributes = attributes(&[(name, json("\"a\""))]);
        assert_eq!(
            validate(
                "ns",
                &attributes,
                &SearchAttributeLookup::Registered(Vec::new())
            ),
            Err(format!("{name} attribute can't be set in SearchAttributes")),
            "{name}"
        );
    }
}

#[test]
fn a_predefined_key_is_typed_without_the_registry() {
    let accepted = attributes(&[("BatcherUser", json("\"someone\""))]);
    assert_eq!(
        validate(
            "ns",
            &accepted,
            &SearchAttributeLookup::Registered(Vec::new())
        ),
        Ok(())
    );
    let refused = attributes(&[("TemporalSchedulePaused", json("\"yes\""))]);
    assert_eq!(
        validate("ns", &refused, &SearchAttributeLookup::Unavailable),
        Err(
            "invalid value for search attribute TemporalSchedulePaused of type Bool: yes"
                .to_owned()
        )
    );
}

#[test]
fn a_value_is_checked_against_the_registered_type() {
    use SearchAttrType::{Bool, Datetime, Double, Int, Keyword, KeywordList, Text};
    let accepted = [
        (Keyword, "\"a\""),
        (Text, "\"some text\""),
        (Int, "7"),
        (Int, "-9223372036854775808"),
        (Double, "7"),
        (Double, "7.5"),
        (Bool, "true"),
        (Datetime, "\"2024-01-02T03:04:05Z\""),
        (Datetime, "\"2024-01-02T03:04:05.123456789+01:00\""),
        (KeywordList, "[\"a\",\"b\"]"),
        (KeywordList, "[]"),
        // JSON null is a nil value for every type.
        (Keyword, "null"),
        (Int, "null"),
        (KeywordList, "null"),
        // An empty list and a list of one value are accepted for a scalar type.
        (Keyword, "[]"),
        (Keyword, "[\"a\"]"),
        (Int, "[7]"),
        (Bool, "[null]"),
    ];
    for (attr_type, value) in accepted {
        assert_eq!(
            check_one(attr_type, json(value)),
            Ok(()),
            "{attr_type:?} {value}"
        );
    }

    let refused = [
        (Keyword, "7", "Keyword", "7"),
        (Keyword, "true", "Keyword", "true"),
        (Text, "[1]", "Text", "[1]"),
        (Int, "\"7\"", "Int", "7"),
        (Int, "7.5", "Int", "7.5"),
        (Int, "1e3", "Int", "1000"),
        (Int, "9223372036854775808", "Int", "9.223372036854776e+18"),
        (Double, "\"7.5\"", "Double", "7.5"),
        (Bool, "1", "Bool", "1"),
        (Bool, "\"true\"", "Bool", "true"),
        (Datetime, "\"yesterday\"", "Datetime", "yesterday"),
        (
            Datetime,
            "\"2024-01-02t03:04:05z\"",
            "Datetime",
            "2024-01-02t03:04:05z",
        ),
        (Datetime, "1704164645", "Datetime", "1.704164645e+09"),
        // A single string is not a list.
        (KeywordList, "\"a\"", "KeywordList", "a"),
        (KeywordList, "[1,2]", "KeywordList", "[1 2]"),
        (
            Keyword,
            "{\"b\":1,\"a\":[true,null]}",
            "Keyword",
            "map[a:[true <nil>] b:1]",
        ),
    ];
    for (attr_type, value, type_name, printed) in refused {
        assert_eq!(
            check_one(attr_type, json(value)),
            Err(format!(
                "invalid value for search attribute Custom of type {type_name}: {printed}"
            )),
            "{attr_type:?} {value}"
        );
    }
}

/// A SQL visibility store never accepts several values for a scalar type
/// (`common/persistence/visibility/defs.go:19-35`;
/// `common/searchattribute/sadefs/encode_value.go:105-129 @ v1.31.0`).
#[test]
fn a_list_of_several_values_is_refused_for_a_scalar_type() {
    assert_eq!(
        check_one(SearchAttrType::Keyword, json("[\"a\",\"b\"]")),
        Err("invalid value for search attribute Custom of type Keyword: [a b]".to_owned())
    );
    assert_eq!(
        check_one(SearchAttrType::Int, json("[1,2]")),
        Err("invalid value for search attribute Custom of type Int: [1 2]".to_owned())
    );
}

#[test]
fn a_nil_value_is_accepted_for_every_type() {
    for attr_type in [
        SearchAttrType::Keyword,
        SearchAttrType::KeywordList,
        SearchAttrType::Int,
        SearchAttrType::Bool,
        SearchAttrType::Double,
        SearchAttrType::Datetime,
        SearchAttrType::Text,
    ] {
        assert_eq!(check_one(attr_type, nil()), Ok(()), "{attr_type:?}");
    }
}

#[test]
fn the_payloads_own_type_metadata_is_ignored() {
    let mut value = json("\"a\"");
    value.metadata.insert("type".to_owned(), b"Int".to_vec());
    assert_eq!(check_one(SearchAttrType::Keyword, value.clone()), Ok(()));
    assert_eq!(
        check_one(SearchAttrType::Int, value),
        Err("invalid value for search attribute Custom of type Int: a".to_owned())
    );
}

#[test]
fn a_value_with_another_encoding_is_refused() {
    let raw = proto_common::Payload {
        metadata: BTreeMap::from([("encoding".to_owned(), b"binary/plain".to_vec())]),
        data: vec![1, 2, 255],
        ..Default::default()
    };
    assert_eq!(
        check_one(SearchAttrType::Keyword, raw),
        Err("invalid value for search attribute Custom of type Keyword: [1 2 255]".to_owned())
    );
}

// A value that doesn't decode is printed as the payload's protobuf text, each
// string and bytes field quoted as protobuf-go's text encoder quotes it: a
// byte that isn't UTF-8 as `\x`, a C1 control character as `\u`, and other
// non-ASCII text as it is.
#[test]
fn an_undecodable_value_is_printed_as_protobuf_text() {
    let mut value = json("{");
    value.metadata.insert(
        "k".to_owned(),
        b"caf\xe9 \xc2\x85\x07\x00\xc3\xa9\"\\'\xc2\xa0\x7f\n".to_vec(),
    );
    assert_eq!(
        check_one(SearchAttrType::Int, value),
        Err(
            "invalid value for search attribute Custom of type Int: value from \
             <metadata:{key:\"encoding\" value:\"json/plain\"} \
             metadata:{key:\"k\" value:\"caf\\xe9 \\u0085\\x07\\x00é\\\"\\\\'\u{a0}\\x7f\\n\"} \
             data:\"{\">"
                .to_owned()
        )
    );
}

// An enum type name is a scalar type too, so a list of one value is that value.
#[test]
fn an_enum_type_name_types_an_unregistered_value() {
    let mut value = json("[\"a\"]");
    value
        .metadata
        .insert("type".to_owned(), b"INDEXED_VALUE_TYPE_KEYWORD".to_vec());
    let stored = to_stored(
        &attributes(&[("Custom", value)]),
        &SearchAttributeLookup::Unavailable,
    );
    assert_eq!(
        stored.map(|stored| stored.0),
        Ok(BTreeMap::from([(
            "Custom".to_owned(),
            SearchAttrValue::Keyword("a".to_owned())
        )]))
    );
}

#[test]
fn faults_are_reported_in_order() {
    let limit = 100;
    let many: Vec<(String, proto_common::Payload)> = (0..=limit)
        .map(|index| (format!("Custom{index:03}"), json("7")))
        .collect();
    let many = proto_common::SearchAttributes {
        indexed_fields: many.into_iter().collect(),
    };
    assert!(many.indexed_fields.len() > limit);

    // An unregistered key outranks the key count.
    assert_eq!(
        validate(
            "ns",
            &many,
            &SearchAttributeLookup::Unknown("Custom000".to_owned())
        ),
        Err("Namespace ns has no mapping defined for search attribute Custom000".to_owned())
    );
    // The key count outranks a key's own fault: every value here is the wrong type.
    let count = validate("ns", &many, &all_registered(&many, SearchAttrType::Keyword))
        .expect_err("over the key limit");
    assert!(
        count.starts_with("number of search attributes 101 exceeds limit"),
        "{count}"
    );

    // A key's own fault outranks the sizes.
    let oversized = "x".repeat(5000);
    let both = attributes(&[
        ("WorkflowId", json("\"a\"")),
        ("Zed", json(&format!("\"{oversized}\""))),
    ]);
    assert_eq!(
        validate("ns", &both, &all_registered(&both, SearchAttrType::Keyword)),
        Err("WorkflowId attribute can't be set in SearchAttributes".to_owned())
    );
    let wrong_type = attributes(&[("Big", json(&format!("\"{oversized}\"")))]);
    let error = validate(
        "ns",
        &wrong_type,
        &all_registered(&wrong_type, SearchAttrType::Int),
    )
    .expect_err("wrong type");
    assert!(
        error.starts_with("invalid value for search attribute Big of type Int: "),
        "{error}"
    );
    let size_only = validate(
        "ns",
        &wrong_type,
        &all_registered(&wrong_type, SearchAttrType::Keyword),
    )
    .expect_err("over the value size");
    assert!(
        size_only.starts_with("search attribute Big value size 5002 exceeds size limit"),
        "{size_only}"
    );
}

#[test]
fn an_empty_map_passes() {
    let empty = proto_common::SearchAttributes::default();
    assert_eq!(
        validate("ns", &empty, &SearchAttributeLookup::Registered(Vec::new())),
        Ok(())
    );
}

/// `%v` of a `float64` (`strconv.FormatFloat(value, 'g', -1, 64)`).
#[test]
fn numbers_print_as_go_prints_a_float64() {
    for (value, printed) in [
        (0.0, "0"),
        (1.0, "1"),
        (-1.5, "-1.5"),
        (100000.0, "100000"),
        (999999.0, "999999"),
        (1000000.0, "1e+06"),
        (1234567.0, "1.234567e+06"),
        (0.0001, "0.0001"),
        (0.00001, "1e-05"),
        (123.456, "123.456"),
        (1e21, "1e+21"),
        (-2.5e-7, "-2.5e-07"),
        (1e100, "1e+100"),
    ] {
        assert_eq!(go_float_text(value), printed, "{value}");
    }
}

fn typed(value: &str, type_name: &str) -> proto_common::Payload {
    let mut payload = json(value);
    payload
        .metadata
        .insert("type".to_owned(), type_name.as_bytes().to_vec());
    payload
}

/// What is stored for one custom key registered as `attr_type`.
fn stored_one(
    attr_type: SearchAttrType,
    value: proto_common::Payload,
) -> Option<tokeira_types::SearchAttrValue> {
    let attributes = attributes(&[("Custom", value)]);
    let lookup = all_registered(&attributes, attr_type);
    assert_eq!(validate("ns", &attributes, &lookup), Ok(()));
    to_stored(&attributes, &lookup)
        .expect("a checked value is stored")
        .0
        .remove("Custom")
}

proptest! {
    // Feature: temporal-v1.32-compatibility, Property 16
    // A present empty KeywordList survives a read followed by a second write.
    #[test]
    fn empty_keyword_list_round_trips(whitespace in "[ \\t\\n\\r]{0,16}", nested in any::<bool>()) {
        let empty = format!("[{whitespace}]");
        let data = if nested { format!("[{empty}]") } else { empty };
        let sent = attributes(&[("Custom", json(&data))]);
        let lookup = all_registered(&sent, SearchAttrType::KeywordList);
        let stored = to_stored(&sent, &lookup).unwrap();
        prop_assert_eq!(stored.0.contains_key("Custom"), data != "[]");
        let returned = search_attributes_without_nil_from_domain(&stored);
        prop_assert_eq!(to_stored(&returned, &lookup).unwrap(), stored);
    }
}

fn instant(text: &str) -> tokeira_types::SearchAttrValue {
    tokeira_types::SearchAttrValue::Datetime(
        time::OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339).unwrap(),
    )
}

/// A value is stored as its key's registered type decodes it, whatever the
/// payload's own `type` metadata says
/// (`common/searchattribute/sadefs/encode_value.go:39-129 @ v1.31.0`).
#[test]
fn a_value_is_stored_as_its_registered_type() {
    use SearchAttrType as T;
    use tokeira_types::SearchAttrValue as V;
    let keyword = |text: &str| V::Keyword(text.to_owned());
    let list =
        |items: &[&str]| V::KeywordList(items.iter().map(|item| (*item).to_owned()).collect());

    let cases: Vec<(&str, T, proto_common::Payload, Option<V>)> = vec![
        // The payload's type metadata disagrees with the registered type.
        (
            "Int as Keyword",
            T::Int,
            typed("7", "Keyword"),
            Some(V::Int(7)),
        ),
        (
            "Keyword as Int",
            T::Keyword,
            typed("\"a\"", "Int"),
            Some(keyword("a")),
        ),
        (
            "Double as Int",
            T::Double,
            typed("7.5", "Int"),
            Some(V::Double(7.5)),
        ),
        (
            "Keyword as Text",
            T::Keyword,
            typed("\"a\"", "Text"),
            Some(keyword("a")),
        ),
        // No type metadata: the registered type still decides.
        (
            "untyped Datetime",
            T::Datetime,
            json("\"2024-01-01T00:00:00Z\""),
            Some(instant("2024-01-01T00:00:00Z")),
        ),
        (
            "untyped Text",
            T::Text,
            json("\"a\""),
            Some(V::Text("a".to_owned())),
        ),
        ("untyped Double", T::Double, json("7"), Some(V::Double(7.0))),
        // A list of one value for a scalar type is its value.
        ("[7]", T::Int, json("[7]"), Some(V::Int(7))),
        ("[true]", T::Bool, json("[true]"), Some(V::Bool(true))),
        ("[1.5]", T::Double, json("[1.5]"), Some(V::Double(1.5))),
        ("[a]", T::Keyword, json("[\"a\"]"), Some(keyword("a"))),
        (
            "[a] typed",
            T::Keyword,
            typed("[\"a\"]", "Keyword"),
            Some(keyword("a")),
        ),
        (
            "[a] as list",
            T::Keyword,
            typed("[\"a\"]", "KeywordList"),
            Some(keyword("a")),
        ),
        (
            "[time]",
            T::Datetime,
            json("[\"2024-01-01T00:00:00+05:30\"]"),
            Some(instant("2024-01-01T00:00:00+05:30")),
        ),
        // A null element is the type's zero value, with or without metadata.
        (
            "Keyword [null]",
            T::Keyword,
            json("[null]"),
            Some(keyword("")),
        ),
        (
            "Keyword [null] typed",
            T::Keyword,
            typed("[null]", "Keyword"),
            Some(keyword("")),
        ),
        (
            "Text [null]",
            T::Text,
            json("[null]"),
            Some(V::Text(String::new())),
        ),
        (
            "Int [null]",
            T::Int,
            typed("[null]", "Int"),
            Some(V::Int(0)),
        ),
        (
            "Double [null]",
            T::Double,
            json("[null]"),
            Some(V::Double(0.0)),
        ),
        ("Bool [null]", T::Bool, json("[null]"), Some(V::Bool(false))),
        (
            "Datetime [null]",
            T::Datetime,
            json("[null]"),
            Some(instant("0001-01-01T00:00:00Z")),
        ),
        // KeywordList: a list, a list holding one list, and null elements.
        (
            "list",
            T::KeywordList,
            json("[\"a\",\"b\"]"),
            Some(list(&["a", "b"])),
        ),
        (
            "nested list",
            T::KeywordList,
            json("[[\"a\",\"b\"]]"),
            Some(list(&["a", "b"])),
        ),
        (
            "nested list typed",
            T::KeywordList,
            typed("[[\"a\",\"b\"]]", "KeywordList"),
            Some(list(&["a", "b"])),
        ),
        (
            "null element",
            T::KeywordList,
            json("[\"a\",null]"),
            Some(list(&["a", ""])),
        ),
        (
            "only null",
            T::KeywordList,
            typed("[null]", "KeywordList"),
            Some(list(&[""])),
        ),
        (
            "nested empty",
            T::KeywordList,
            json("[[]]"),
            Some(list(&[])),
        ),
        // Go reads the integer literal -0 as 0.
        ("-0", T::Int, json("-0"), Some(V::Int(0))),
        ("[-0]", T::Int, json("[ -0 ]"), Some(V::Int(0))),
        // A nil value sets nothing.
        ("nil", T::Int, nil(), None),
        ("null", T::Keyword, json("null"), None),
        ("empty list", T::Keyword, json("[]"), None),
        ("keyword list clear", T::KeywordList, json("[]"), None),
        (
            "spaced empty list",
            T::KeywordList,
            json(" [ ] "),
            Some(list(&[])),
        ),
    ];
    for (name, attr_type, value, expected) in cases {
        assert_eq!(stored_one(attr_type, value), expected, "{name}");
    }

    // `-0.0` and `-0e0` are not integer literals.
    for (value, printed) in [("-0.0", "-0"), ("-0e0", "-0"), ("[-0.0]", "[-0]")] {
        assert_eq!(
            check_one(T::Int, json(value)),
            Err(format!(
                "invalid value for search attribute Custom of type Int: {printed}"
            )),
            "{value}"
        );
    }
}

/// A Datetime is read as Go's `time.Time` reads it from JSON under the Go
/// 1.26.2 that v1.31.0 builds with: whatever `time.Parse(time.RFC3339, text)`
/// accepts, since `parseStrictRFC3339`'s strict checks are switched off, and
/// from the bytes between the quotes as they are (`time/time.go:1604-1616`,
/// `time/format_rfc3339.go:154-187`, `time/format.go:1072-1290, 1381-1392`).
#[test]
fn a_datetime_is_read_as_go_reads_it() {
    // What is accepted, and the instant it is stored as.
    for (accepted, stored) in [
        ("2024-01-02T03:04:05Z", "2024-01-02T03:04:05Z"),
        ("2024-02-29T23:59:59.5-23:59", "2024-03-01T23:58:59.5Z"),
        ("0000-01-01T00:00:00Z", "0000-01-01T00:00:00Z"),
        // Digits of the fraction past the ninth are dropped.
        (
            "2024-01-02T03:04:05.1234567891Z",
            "2024-01-02T03:04:05.123456789Z",
        ),
        // An hour of one digit.
        ("2024-01-02T3:04:05Z", "2024-01-02T03:04:05Z"),
        // A comma before the fraction.
        ("2024-01-02T03:04:05,5Z", "2024-01-02T03:04:05.5Z"),
        ("2024-01-02T3:04:05,25+01:00", "2024-01-02T02:04:05.25Z"),
        // An offset of 24 hours, or of 60 minutes.
        ("2024-01-02T03:04:05+24:00", "2024-01-01T03:04:05Z"),
        ("2024-01-02T03:04:05-24:00", "2024-01-03T03:04:05Z"),
        ("2024-01-02T03:04:05+01:60", "2024-01-02T01:04:05Z"),
        ("2024-01-02T03:04:05+24:60", "2024-01-01T02:04:05Z"),
    ] {
        assert_eq!(
            stored_one(SearchAttrType::Datetime, json(&format!("\"{accepted}\""))),
            Some(instant(stored)),
            "{accepted}"
        );
        // The same in a list of one value.
        assert_eq!(
            stored_one(SearchAttrType::Datetime, json(&format!("[\"{accepted}\"]"))),
            Some(instant(stored)),
            "[{accepted}]"
        );
    }
    for refused in [
        // A second of 60, a minute of 60, an hour of 24.
        "2016-12-31T23:59:60Z",
        "2024-01-02T03:60:05Z",
        "2024-01-02T24:00:00Z",
        // Lower case.
        "2024-01-02t03:04:05Z",
        "2024-01-02T03:04:05z",
        // A day the month does not have, a month out of range.
        "2023-02-29T00:00:00Z",
        "2024-01-00T00:00:00Z",
        "2024-13-01T00:00:00Z",
        // An offset over 24 hours or over 60 minutes, or without its sign.
        "2024-01-02T03:04:05+25:00",
        "2024-01-02T03:04:05+01:61",
        "2024-01-02T03:04:05 01:00",
        "2024-01-02T03:04:05+0100",
        "2024-01-02T03:04:05+1:00",
        // No zone, a separator without a fraction, a space for the `T`.
        "2024-01-02T03:04:05",
        "2024-01-02T03:04:05.Z",
        "2024-01-02T03:04:05,Z",
        "2024-01-02 03:04:05Z",
        // Only the hour may be one digit.
        "2024-1-02T03:04:05Z",
        "2024-01-2T03:04:05Z",
        "2024-01-02T03:4:05Z",
        "2024-01-02T03:04:5Z",
        "024-01-02T03:04:05Z",
        "20240-01-02T03:04:05Z",
        // Nothing may follow.
        "2024-01-02T03:04:05Zx",
        "2024-01-02T03:04:05Z ",
        "",
    ] {
        assert_eq!(
            check_one(SearchAttrType::Datetime, json(&format!("\"{refused}\""))),
            Err(format!(
                "invalid value for search attribute Custom of type Datetime: {refused}"
            )),
            "{refused}"
        );
    }
    // The bytes between the quotes are parsed as they are, so a time written
    // with a JSON escape is refused; the text prints the decoded value.
    for escaped in [
        r#""2024-01-02T03:04:05\u005a""#,
        r#""2024-01-02\u005403:04:05Z""#,
        r#"["2024-01-02T03:04:05\u005a"]"#,
    ] {
        let printed = if escaped.starts_with('[') {
            "[2024-01-02T03:04:05Z]"
        } else {
            "2024-01-02T03:04:05Z"
        };
        assert_eq!(
            check_one(SearchAttrType::Datetime, json(escaped)),
            Err(format!(
                "invalid value for search attribute Custom of type Datetime: {printed}"
            )),
            "{escaped}"
        );
    }
}

/// RFC 3339 can't write an offset of 24 hours or more, which Go reads, so
/// such a value is kept in UTC: what is stored for the run, what is written
/// back to a client and what is measured all carry the instant, never an
/// empty text.
#[test]
fn a_datetime_with_an_offset_of_a_day_is_kept_in_utc() {
    use tokeira_proto::conversions::common::{
        search_attr_payload_to_domain, search_attr_value_to_payload,
    };

    for (accepted, written) in [
        ("2024-01-02T03:04:05+24:00", "2024-01-01T03:04:05Z"),
        ("2024-01-02T03:04:05-24:00", "2024-01-03T03:04:05Z"),
        ("2024-01-02T03:04:05.5+24:60", "2024-01-01T02:04:05.5Z"),
        ("2024-01-02T03:04:05-24:60", "2024-01-03T04:04:05Z"),
        // The first and last instants whose UTC year can be written.
        ("0000-01-02T00:00:00+24:00", "0000-01-01T00:00:00Z"),
        ("9999-12-30T23:59:59-24:00", "9999-12-31T23:59:59Z"),
        // A smaller offset is kept as sent.
        ("2024-01-02T03:04:05+23:59", "2024-01-02T03:04:05+23:59"),
        ("2024-01-02T03:04:05-23:59", "2024-01-02T03:04:05-23:59"),
        ("2024-01-02T03:04:05+00:60", "2024-01-02T03:04:05+01:00"),
    ] {
        for sent in [format!("\"{accepted}\""), format!("[\"{accepted}\"]")] {
            let stored = stored_one(SearchAttrType::Datetime, json(&sent)).expect("stored");
            let tokeira_types::SearchAttrValue::Datetime(value) = &stored else {
                panic!("{accepted}: a Datetime, got {stored:?}");
            };
            assert_eq!(
                tokeira_types::datetime_rfc3339(value),
                written,
                "{accepted}"
            );

            // What a client is given back.
            let payload = search_attr_value_to_payload(&stored);
            assert_eq!(
                String::from_utf8(payload.data.clone()).unwrap(),
                format!("\"{written}\""),
                "{accepted}"
            );
            assert_eq!(
                search_attr_payload_to_domain(&payload).ok().as_ref(),
                Some(&stored),
                "{accepted}"
            );
            // What the size check measures.
            assert_eq!(
                tokeira_kernel::payload_size::search_attribute_payload_size(&stored).data,
                written.len() + 2,
                "{accepted}"
            );
            // What the run's stored state holds.
            let state = serde_json::to_string(&stored).expect("serialized");
            assert_eq!(
                serde_json::from_str::<tokeira_types::SearchAttrValue>(&state).unwrap(),
                stored,
                "{accepted}"
            );
        }
    }

    // Tokeira's own: an instant whose UTC year RFC 3339 can't write.
    for refused in ["0000-01-01T00:00:00+24:00", "9999-12-31T00:00:00-24:00"] {
        assert_eq!(
            check_one(SearchAttrType::Datetime, json(&format!("\"{refused}\""))),
            Err(format!(
                "invalid value for search attribute Custom of type Datetime: {refused}"
            )),
            "{refused}"
        );
    }
}

/// Go's `encoding/json` turns a byte that is not valid UTF-8 inside a JSON
/// string, and an escape of a surrogate without its pair, into U+FFFD, so
/// `validateStrings` sees valid text and the value is accepted
/// (`encoding/json/decode.go` `unquoteBytes`;
/// `common/searchattribute/sadefs/encode_value.go:71-90 @ v1.31.0`).
#[test]
fn a_string_is_read_as_gos_json_reads_it() {
    use tokeira_types::SearchAttrValue as V;
    let raw = |data: &[u8]| proto_common::Payload {
        metadata: BTreeMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
        data: data.to_vec(),
        ..Default::default()
    };
    let cases: [(&[u8], &str); 7] = [
        // One U+FFFD for each invalid byte.
        (b"\"a\xffb\"", "a\u{fffd}b"),
        (b"\"\xe2\x82\"", "\u{fffd}\u{fffd}"),
        (b"\"\xc0\xaf\"", "\u{fffd}\u{fffd}"),
        // A surrogate escape without its pair.
        (br#""\ud800""#, "\u{fffd}"),
        (br#""\udc00x""#, "\u{fffd}x"),
        (br#""\ud800\u0041""#, "\u{fffd}A"),
        // A pair is one character, and an escaped backslash is no escape.
        (br#""\ud83d\ude00 \\ud800""#, "\u{1f600} \\ud800"),
    ];
    for (data, text) in cases {
        assert_eq!(
            stored_one(SearchAttrType::Keyword, raw(data)),
            Some(V::Keyword(text.to_owned())),
            "{data:?}"
        );
        assert_eq!(
            stored_one(SearchAttrType::Text, raw(data)),
            Some(V::Text(text.to_owned())),
            "{data:?}"
        );
        let list = [b"[".as_slice(), data, b"]"].concat();
        assert_eq!(
            stored_one(SearchAttrType::KeywordList, raw(&list)),
            Some(V::KeywordList(vec![text.to_owned()])),
            "{data:?}"
        );
    }
    // Outside a string an invalid byte is a syntax error.
    assert!(check_one(SearchAttrType::Keyword, raw(b"\xff\"a\"")).is_err());
    assert!(check_one(SearchAttrType::Int, raw(b"7\xff")).is_err());
}

/// The `json/protobuf` encoding holding exactly `null` is a nil value for
/// every type; holding anything else it decodes as no search attribute type
/// (go.temporal.io/sdk v1.41.1
/// converter/proto_json_payload_converter.go:136-166).
#[test]
fn a_proto_json_null_is_a_nil_value() {
    let proto_json = |data: &str| proto_common::Payload {
        metadata: BTreeMap::from([("encoding".to_owned(), b"json/protobuf".to_vec())]),
        data: data.as_bytes().to_vec(),
        ..Default::default()
    };
    for attr_type in [
        SearchAttrType::Bool,
        SearchAttrType::Datetime,
        SearchAttrType::Double,
        SearchAttrType::Int,
        SearchAttrType::Keyword,
        SearchAttrType::Text,
        SearchAttrType::KeywordList,
    ] {
        assert_eq!(
            stored_one(attr_type, proto_json("null")),
            None,
            "{attr_type:?}"
        );
        for data in ["\"a\"", " null", "null ", "[]", "{}", "7", ""] {
            assert!(
                check_one(attr_type, proto_json(data)).is_err(),
                "{attr_type:?} {data:?}"
            );
        }
    }
}

/// A deployment without a registry knows no custom key's type, so a custom
/// value is typed by its payload's own metadata, as before; a standard
/// attribute is still read as its own type.
#[test]
fn without_a_registry_a_custom_value_is_typed_by_its_payload() {
    use tokeira_types::SearchAttrValue as V;
    let attributes = attributes(&[
        ("Typed", typed("\"a\"", "Text")),
        ("TypedList", typed("[7]", "Int")),
        ("Untyped", json("\"b\"")),
        ("Nil", nil()),
    ]);
    let lookup = SearchAttributeLookup::Unavailable;
    assert_eq!(validate("ns", &attributes, &lookup), Ok(()));
    let stored = to_stored(&attributes, &lookup).unwrap().0;
    assert_eq!(stored.get("Typed"), Some(&V::Text("a".to_owned())));
    assert_eq!(stored.get("TypedList"), Some(&V::Int(7)));
    assert_eq!(stored.get("Untyped"), Some(&V::Keyword("b".to_owned())));
    assert_eq!(stored.get("Nil"), None);
}

#[test]
fn nul_is_refused_in_decoded_search_strings_only() {
    for (kind, data) in [
        (SearchAttrType::Keyword, r#""x\u0000y""#),
        (SearchAttrType::Text, r#"["\u0000"]"#),
        (SearchAttrType::KeywordList, r#"["ok","a\u0000"]"#),
        (SearchAttrType::KeywordList, r#"[["\u0000","ok"]]"#),
    ] {
        let expected = format!(
            "invalid value for search attribute Custom of type {}: value must not contain the NUL character (U+0000).",
            type_name(kind)
        );
        assert_eq!(check_one(kind, json(data)), Err(expected.clone()));
        let sent = attributes(&[("Custom", typed(data, type_name(kind)))]);
        assert_eq!(
            validate("ns", &sent, &SearchAttributeLookup::Unavailable),
            Err(expected.clone())
        );
        assert_eq!(check_text_fields("ns", Some(&sent)), Err(expected));
    }
    for data in [r#""a\\u0000""#, r#""\u0001日本語\ufffd""#] {
        check_one(SearchAttrType::Text, json(data)).unwrap();
    }
    let bad = attributes(&[("Custom\0", nil())]);
    assert_eq!(
        check_text_fields("ns", Some(&bad)).unwrap_err(),
        "Namespace ns has no mapping defined for search attribute Custom\0"
    );
}
