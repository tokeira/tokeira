use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use time::OffsetDateTime;
use tokeira_storage::{ProjectionContext, ProjectionRecord};
use tokeira_types::{
    ArchetypeId, ExecutionStatus, Memo, NamespaceId, RunId, RunKey, SearchAttrValue,
    SearchAttributes, TaskQueueName, TransitionSeq, VisibilityLifecycleState, WorkflowId,
    WorkflowType,
};
use uuid::Uuid;

use super::*;
use crate::{
    memory::InMemoryVisibilityStore,
    sink::ProjectionSink,
    system_attrs::seed_predefined_search_attributes,
    types::{PageBounds, SortOrder},
    visibility_sink::VisibilitySink,
};

const CUSTOM: &[(&str, SearchAttrType)] = &[
    ("CustomKeywordField", SearchAttrType::Keyword),
    ("CustomKeywordListField", SearchAttrType::KeywordList),
    ("CustomTextField", SearchAttrType::Text),
    ("CustomIntField", SearchAttrType::Int),
    ("CustomDoubleField", SearchAttrType::Double),
    ("CustomBoolField", SearchAttrType::Bool),
    ("CustomDatetimeField", SearchAttrType::Datetime),
];

fn ns() -> NamespaceId {
    NamespaceId(Uuid::from_u128(1))
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

async fn seeded_store(extra: &[&str]) -> InMemoryVisibilityStore {
    let store = InMemoryVisibilityStore::default();
    seed_predefined_search_attributes(&store, ns())
        .await
        .unwrap();
    for (name, kind) in CUSTOM {
        store
            .register_attr(ns(), (*name).to_owned(), *kind)
            .await
            .unwrap();
    }
    for name in extra {
        store
            .register_attr(ns(), (*name).to_owned(), SearchAttrType::Keyword)
            .await
            .unwrap();
    }
    store
}

async fn compile_on(
    store: &InMemoryVisibilityStore,
    surface: QuerySurface,
    query: &str,
) -> std::result::Result<CompiledQuery, String> {
    compile_query(Some(query), ns(), store, surface)
        .await
        .map_err(|error| {
            error
                .downcast::<QueryRefusal>()
                .expect("an in-memory registry never fails, so every error is a refusal")
                .0
        })
}

async fn workflow(query: &str) -> std::result::Result<CompiledQuery, String> {
    compile_on(&seeded_store(&[]).await, QuerySurface::Workflow, query).await
}

async fn refused(query: &str) -> String {
    workflow(query).await.expect_err(query)
}

async fn compiled_expr(query: &str) -> FilterExpr {
    user_predicate(
        workflow(query)
            .await
            .expect(query)
            .filter
            .expr
            .expect("a filter"),
    )
}

fn user_predicate(expr: FilterExpr) -> FilterExpr {
    match expr {
        FilterExpr::And(default, user) => {
            assert!(matches!(*default, FilterExpr::IsNull {
                field: FieldRef::Custom { ref name, .. }
            } if name == "TemporalNamespaceDivision"));
            *user
        }
        other => other,
    }
}

#[tokio::test]
async fn text_treats_raw_and_escaped_nul_as_word_separators() {
    let store = seeded_store(&[]).await;
    let sink = VisibilitySink::new(store.clone());
    let mut all = BTreeSet::new();
    for (id, value) in [(1, "a b"), (2, "a x b"), (3, "a 0b"), (4, "a\0b")] {
        let attrs = SearchAttributes(
            [(
                "CustomTextField".into(),
                SearchAttrValue::Text(value.into()),
            )]
            .into(),
        );
        let image = record(id, attrs, None);
        sink.apply(&image, 0).await.unwrap();
        all.insert(image.run_key);
    }
    for (literal, ids) in [
        ("'a\0b'", vec![1, 4]),
        (r"'a\0b'", vec![1, 4]),
        (r#""\0""#, vec![]),
        ("'\0'", vec![]),
        (r"'a\\0b'", vec![3]),
    ] {
        let matches = ids
            .into_iter()
            .map(|id| RunKey(Uuid::from_u128(id)))
            .collect();
        for (op, expected) in [("!=", &all - &matches), ("=", matches)] {
            let query = format!("CustomTextField {op} {literal}");
            assert_eq!(listed(&store, &query).await, expected, "{query:?}");
        }
    }
}

#[tokio::test]
async fn is_checks_the_immediate_operand_before_the_suffix() {
    for (predicate, node) in [
        ("WorkflowId IS NULL IS NULL", "IsExpr"),
        ("WorkflowId = 'a' IS TRUE", "ComparisonExpr"),
        ("WorkflowId IN ('a') IS FALSE", "ComparisonExpr"),
        ("WorkflowId LIKE 'x' IS NOT NULL", "ComparisonExpr"),
        ("WorkflowId BETWEEN 'a' AND 'b' IS NULL", "RangeCond"),
        ("EXISTS (SELECT 1) IS NULL", "ExistsExpr"),
        ("DEFAULT IS NULL IS NULL", "IsExpr"),
        ("NOT WorkflowId IS NULL IS TRUE", "IsExpr"),
    ] {
        assert_eq!(
            refused(predicate).await,
            format!("invalid expression: must be a column name but was *sqlparser.{node}"),
            "{predicate}",
        );
    }
}

#[tokio::test]
async fn depth_refusal_precedes_is_conversion_and_limit_validation() {
    let chain = |n| format!("WorkflowId{}", " IS NULL".repeat(n));
    assert_eq!(
        refused(&chain(995)).await,
        "invalid expression: must be a column name but was *sqlparser.IsExpr"
    );
    for query in [chain(996), format!("{} LIMIT 1", chain(996))] {
        assert_eq!(
            refused(&query).await,
            "malformed SQL query: max ast depth reached"
        );
    }
}

#[tokio::test]
async fn refusal_texts_match_the_v1_32_0_examples() {
    for (query, expected) in [
        (
            "GROUP BY WorkflowType",
            "operation is not supported: 'GROUP BY' clause is not supported for search attribute WorkflowType",
        ),
        (
            "WorkflowType = 'a' AND Bogus = 1 GROUP BY TaskQueue",
            "invalid search attribute: Bogus",
        ),
        (
            "workflowtype = 'a'",
            "invalid search attribute: workflowtype",
        ),
        (
            "WorkflowId = 'a' LIMIT 5",
            "operation is not supported: 'LIMIT' clause",
        ),
        ("now()", "operation is not supported: function expression"),
        ("WorkflowId", "invalid expression: incomplete expression"),
        (
            "'a'",
            "operation is not supported: expression of type *sqlparser.SQLVal",
        ),
        (
            "'a' = WorkflowId",
            "invalid expression: must be a column name but was *sqlparser.SQLVal",
        ),
        (
            "CustomBoolField IS TRUE",
            "invalid expression: 'IS' operator can only be used as 'IS NULL' or 'IS NOT NULL'",
        ),
        ("ActivityId = 'a'", "invalid search attribute: ActivityId"),
        ("archetype = 0", "invalid search attribute: archetype"),
        (
            "CustomTextField STARTS_WITH 'a'",
            "operation is not supported: operator 'STARTS_WITH' not supported for Text type search attribute 'CustomTextField'",
        ),
        (
            "WorkflowId LIKE 'a%'",
            "operation is not supported: operator 'LIKE' not supported for Keyword type search attribute 'WorkflowId'",
        ),
        (
            "CustomBoolField BETWEEN true AND false",
            "invalid expression: cannot do range condition on search attribute 'CustomBoolField' of type Bool",
        ),
        (
            "WorkflowId STARTS_WITH ('a', 'b')",
            "invalid expression: right-hand side of \"starts_with\" operator must be a literal string (got: [a b])",
        ),
        (
            "WorkflowId not starts_with ('a', 'b')",
            "invalid expression: right-hand side of \"not starts_with\" operator must be a literal string (got: [a b])",
        ),
        (
            "WorkflowType = Foo",
            "operation is not supported: column name on the right side of comparison expression (did you forget to quote \"Foo\"?)",
        ),
        (
            "CustomIntField > -'5'",
            "invalid expression: unary operator not supported in \"-'5'\"",
        ),
        (
            "WorkflowId = 123",
            "invalid expression: invalid value type for search attribute WorkflowId of type Keyword: 123 (type: int64)",
        ),
        (
            "CustomKeywordField = true",
            "invalid expression: invalid value type for search attribute CustomKeywordField of type Keyword: true (type: bool)",
        ),
        (
            "StartTime = 'yesterday'",
            "invalid expression: unable to parse datetime 'yesterday'",
        ),
        (
            "CustomTextField = '  '",
            "invalid expression: no tokens found filtering on Text type search attribute CustomTextField",
        ),
        (
            "ExecutionStatus = 'Done'",
            "invalid expression: invalid ExecutionStatus value 'Done'",
        ),
        (
            "ExecutionStatus = 99",
            "invalid expression: invalid ExecutionStatus value 99",
        ),
        (
            "ExecutionStatus = 1.5",
            "invalid expression: unexpected value type float64 for search attribute ExecutionStatus",
        ),
        (
            "ExecutionStatus = true",
            "invalid expression: invalid value type for search attribute ExecutionStatus of type Keyword: true (type: bool)",
        ),
        (
            "ExecutionDuration > 'soon'",
            "invalid expression: invalid duration value for search attribute ExecutionDuration: soon",
        ),
        (
            "ExecutionDuration > 1.5",
            "invalid expression: unexpected value type float64 for search attribute ExecutionDuration",
        ),
        (
            "CustomIntField IN (1, 'a')",
            "invalid expression: invalid value type for search attribute CustomIntField of type Int: \"a\" (type: string)",
        ),
        (
            "CustomIntField BETWEEN 1 AND 'z'",
            "invalid expression: invalid value type for search attribute CustomIntField of type Int: \"z\" (type: string)",
        ),
        (
            "GROUP BY ExecutionStatus, WorkflowType",
            "operation is not supported: 'GROUP BY' clause supports only a single field",
        ),
        (
            "ORDER BY StartTime DESC",
            "operation is not supported: 'ORDER BY' clause",
        ),
        (
            "ORDER BY CustomTextField",
            "operation is not supported: unable to sort by search attribute type Text",
        ),
        ("ORDER BY Bogus", "invalid search attribute: Bogus"),
        (
            "ORDER BY StartTime, Bogus",
            "invalid search attribute: Bogus",
        ),
        (
            "ORDER BY StartTime, CustomTextField, Bogus",
            "operation is not supported: unable to sort by search attribute type Text",
        ),
        (
            "GROUP BY TemporalWorkflowType ORDER BY Bogus",
            "operation is not supported: 'GROUP BY' clause is not supported for search attribute TemporalWorkflowType",
        ),
    ] {
        assert_eq!(refused(query).await, expected, "{query}");
    }
    let malformed = refused("WorkflowType = ").await;
    assert!(
        malformed.starts_with("malformed SQL query: syntax error at position "),
        "{malformed}"
    );
}

#[tokio::test]
async fn accepted_forms_compile_to_the_stored_meaning() {
    let workflow_id = FieldRef::System(SystemField::WorkflowId);
    assert_eq!(
        compiled_expr("`WorkflowType` = \"a\"").await,
        FilterExpr::Compare {
            field: FieldRef::System(SystemField::WorkflowType),
            op: CompareOp::Eq,
            value: FilterValue::String("a".into()),
        }
    );
    for query in ["ScheduleId = 'nightly'", "TemporalScheduleId = 'nightly'"] {
        assert_eq!(
            compiled_expr(query).await,
            FilterExpr::Compare {
                field: workflow_id.clone(),
                op: CompareOp::Eq,
                value: FilterValue::String("nightly".into()),
            },
            "{query}"
        );
    }
    assert!(matches!(
        compiled_expr("CustomIntField > -5").await,
        FilterExpr::Compare {
            value: FilterValue::Int(-5),
            ..
        }
    ));
    assert!(matches!(
        compiled_expr("CustomDoubleField = 3").await,
        FilterExpr::Compare { value: FilterValue::Float(value), .. } if value == 3.0
    ));
    assert!(matches!(
        compiled_expr("CustomIntField = 2.5").await,
        FilterExpr::Compare { value: FilterValue::Float(value), .. } if value == 2.5
    ));
    for query in [
        "ExecutionStatus = 5",
        "ExecutionStatus = 'Terminated'",
        "ExecutionStatus = 'WORKFLOW_EXECUTION_STATUS_TERMINATED'",
    ] {
        assert!(
            matches!(
                compiled_expr(query).await,
                FilterExpr::Compare { value: FilterValue::String(status), .. } if status == "Terminated"
            ),
            "{query}"
        );
    }
    assert!(matches!(
        compiled_expr("ExecutionDuration > '1h'").await,
        FilterExpr::Compare {
            value: FilterValue::Int(3_600_000_000_000),
            ..
        }
    ));
    assert!(matches!(
        compiled_expr("WorkflowId <> 'a'").await,
        FilterExpr::Compare {
            op: CompareOp::Ne,
            ..
        }
    ));
    assert!(matches!(
        compiled_expr("TemporalWorkerDeployment = 'x'").await,
        FilterExpr::Compare { field: FieldRef::Custom { name, .. }, .. } if name == "TemporalWorkerDeployment"
    ));
    assert!(matches!(
        compiled_expr("TemporalNamespaceDivision IS NOT NULL").await,
        FilterExpr::Not(inner) if matches!(*inner, FilterExpr::IsNull { field: FieldRef::Custom { ref name, .. } } if name == "TemporalNamespaceDivision")
    ));
    // A list query may carry a valid `GROUP BY`; it validates and resolves.
    let grouped = workflow("WorkflowType = 'a' GROUP BY ExecutionStatus")
        .await
        .unwrap();
    assert_eq!(
        grouped.group_by,
        Some(GroupByField::System(SystemField::ExecutionStatus))
    );
    for query in ["", "   ", "GROUP BY ExecutionStatus"] {
        assert!(matches!(workflow(query).await.unwrap().filter.expr,
            Some(FilterExpr::IsNull {field: FieldRef::Custom {name, ..}}) if name == "TemporalNamespaceDivision"));
    }
    for query in [
        "GROUP BY TemporalNamespaceDivision",
        "group by `NamespaceDivision`",
    ] {
        let compiled = workflow(query).await.unwrap();
        assert!(
            matches!(compiled.group_by, Some(GroupByField::Custom { name, .. }) if name == "TemporalNamespaceDivision")
        );
        assert!(compiled.filter.expr.is_none());
    }
}

#[tokio::test]
async fn activity_and_component_surfaces_keep_their_own_names() {
    let store = seeded_store(&[]).await;
    let activity = QuerySurface::Activity(ArchetypeId(7));
    let compiled = compile_on(&store, activity, "ActivityId = 'a' AND ActivityType = 'T'")
        .await
        .unwrap();
    let Some(FilterExpr::And(id, kind)) = compiled.filter.expr else {
        panic!("conjunction")
    };
    assert!(matches!(
        *id,
        FilterExpr::Compare {
            field: FieldRef::System(SystemField::WorkflowId),
            ..
        }
    ));
    assert!(matches!(
        *kind,
        FilterExpr::Compare {
            field: FieldRef::System(SystemField::WorkflowType),
            ..
        }
    ));
    // The activity status alias reads plain keywords, not workflow statuses.
    assert!(
        compile_on(&store, activity, "ExecutionStatus = 'Scheduled'")
            .await
            .is_ok()
    );
    for query in [
        "archetype = 'workflow'",
        "TemporalNamespaceDivision = 'workflow'",
    ] {
        let compiled = compile_on(&store, QuerySurface::Component, query)
            .await
            .unwrap();
        assert_eq!(
            compiled.filter.expr,
            Some(FilterExpr::Compare {
                field: FieldRef::System(SystemField::Archetype),
                op: CompareOp::Eq,
                value: FilterValue::Int(0),
            }),
            "{query}"
        );
    }
}

/// `1.32.0`'s nanosecond values for duration strings
/// (`ParseExecutionDurationStr`, `query/util.go:137-151 @ v1.32.0`).
const DURATION_ORACLE: &[(&str, Option<i64>)] = &[
    ("123", Some(123)),
    ("-7", Some(-7)),
    ("0", Some(0)),
    ("300ms", Some(300_000_000)),
    ("2h45m", Some(9_900_000_000_000)),
    ("1h30m15s", Some(5_415_000_000_000)),
    ("1.5h", Some(5_400_000_000_000)),
    ("-1.5h", Some(-5_400_000_000_000)),
    ("+2m", Some(120_000_000_000)),
    (".5s", Some(500_000_000)),
    ("7ns", Some(7)),
    ("10us", Some(10_000)),
    ("10\u{b5}s", Some(10_000)),
    ("10\u{3bc}s", Some(10_000)),
    ("1d", Some(86_400_000_000_000)),
    ("1.5d", Some(129_600_000_000_000)),
    ("1d12h", Some(129_600_000_000_000)),
    ("01:02:03", Some(3_723_000_000_000)),
    ("100:00:00", Some(360_000_000_000_000)),
    ("2562047h", Some(9_223_369_200_000_000_000)),
    ("2562048h", None),
    ("", None),
    ("h", None),
    ("1", Some(1)),
    ("1x", None),
    ("1.2.3s", None),
    ("1:60:00", None),
    ("-1:00:00", None),
    ("soon", None),
];

#[test]
fn execution_duration_strings_match_the_oracle() {
    for (text, expected) in DURATION_ORACLE {
        assert_eq!(parse_execution_duration(text), *expected, "{text:?}");
    }
}

#[test]
fn go_formatting_matches_fmt() {
    for (value, expected) in [
        (1.5, "1.5"),
        (0.25, "0.25"),
        (100.0, "100"),
        (1e21, "1e+21"),
        (123_456_789.0, "1.23456789e+08"),
        (0.00001, "1e-05"),
        (0.0001, "0.0001"),
        (-2.5, "-2.5"),
    ] {
        assert_eq!(go_float(value), expected, "{value}");
    }
    assert_eq!(go_quote("a\"b\\c\n"), "\"a\\\"b\\\\c\\n\"");
}

// Feature: v132-visibility-query-converter, Property 1: the converter is total and refusals have one shape
fn arb_token_soup() -> impl Strategy<Value = String> {
    let alphabet = prop_oneof![
        Just("WorkflowId"),
        Just("CustomIntField"),
        Just("Bogus"),
        Just("'a'"),
        Just("\"b\""),
        Just("`x`"),
        Just("5"),
        Just("-"),
        Just("+"),
        Just("1.5"),
        Just("true"),
        Just("null"),
        Just("("),
        Just(")"),
        Just(","),
        Just("="),
        Just("<>"),
        Just("!="),
        Just("<=>"),
        Just("<"),
        Just(">="),
        Just("AND"),
        Just("or"),
        Just("NOT"),
        Just("IN"),
        Just("BETWEEN"),
        Just("IS"),
        Just("STARTS_WITH"),
        Just("LIKE"),
        Just("GROUP BY"),
        Just("ORDER BY"),
        Just("LIMIT"),
        Just("f("),
        Just(";"),
        Just("'"),
        Just("\u{b5}"),
    ];
    prop::collection::vec(alphabet, 0..24).prop_map(|tokens| tokens.join(" "))
}

fn arb_nested() -> impl Strategy<Value = String> {
    (0usize..420, prop_oneof![Just("("), Just("NOT "), Just("-")]).prop_map(|(depth, opener)| {
        let close = if opener == "(" { ")" } else { "" };
        format!(
            "{}WorkflowId = 'a'{}",
            opener.repeat(depth),
            close.repeat(depth)
        )
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]
    #[test]
    fn prop_converter_is_total_and_refusals_have_one_shape(
        query in prop_oneof![
            any::<String>(), arb_token_soup(), arb_nested(),
            (any::<u16>(), any::<u16>()).prop_map(|(a,b)| format!("HistoryLength = ({a},{b})")),
        ],
    ) {
        let outcome = block_on(async {
            let store = seeded_store(&[]).await;
            compile_query(Some(&query), ns(), &store, QuerySurface::Workflow).await
        });
        if let Err(error) = outcome {
            if let Some(failure) = error.downcast_ref::<SqlFailure>() {
                match failure.cause {
                    SqlFailureCause::ScalarTuple { .. } => prop_assert!(error.to_string().ends_with(" record (SQLSTATE 42883)")),
                }
                return Ok(());
            }
            let QueryRefusal(message) = error.downcast::<QueryRefusal>().expect("in-memory registry");
            prop_assert!(
                [
                    "malformed SQL query",
                    "operation is not supported",
                    "invalid expression",
                    "invalid search attribute",
                ]
                .iter()
                .any(|prefix| message.starts_with(prefix)),
                "{query:?} → {message}"
            );
        }
    }
}

// Feature: v132-visibility-query-converter, Property 2: operator acceptance matches the type table
const OPERATORS: &[&str] = &[
    "=",
    "!=",
    "<>",
    "<",
    ">",
    "<=",
    ">=",
    "<=>",
    "IN",
    "NOT IN",
    "LIKE",
    "NOT LIKE",
    "REGEXP",
    "NOT REGEXP",
    "STARTS_WITH",
    "NOT STARTS_WITH",
];

/// The operator table transcribed from `converter.go:93-127 @ v1.32.0`, keyed by the
/// operator as `sqlparser` stores it.
fn reference_operator_allowed(kind: SearchAttrType, op: &str) -> bool {
    let comparison = ["=", "!=", "<", ">", "<=", ">=", "in", "not in"];
    match kind {
        SearchAttrType::Keyword => {
            comparison.contains(&op) || ["starts_with", "not starts_with"].contains(&op)
        }
        SearchAttrType::KeywordList => ["=", "!=", "in", "not in"].contains(&op),
        SearchAttrType::Text => ["=", "!="].contains(&op),
        _ => comparison.contains(&op),
    }
}

fn valid_literal(kind: SearchAttrType) -> &'static str {
    match kind {
        SearchAttrType::Keyword | SearchAttrType::KeywordList | SearchAttrType::Text => "'abc'",
        SearchAttrType::Int => "5",
        SearchAttrType::Double => "1.5",
        SearchAttrType::Bool => "true",
        SearchAttrType::Datetime => "'2026-01-02T03:04:05Z'",
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_operator_acceptance_matches_the_type_table(
        field in 0..CUSTOM.len(),
        op in prop::sample::select(OPERATORS),
        negated_range in any::<bool>(),
    ) {
        let (name, kind) = CUSTOM[field];
        let literal = valid_literal(kind);
        let right = if op.ends_with("IN") { format!("({literal})") } else { literal.to_owned() };
        let stored = if op == "<>" { "!=".to_owned() } else { op.to_lowercase() };
        let outcome = block_on(workflow(&format!("{name} {op} {right}")));
        if reference_operator_allowed(kind, &stored) {
            prop_assert!(outcome.is_ok(), "{name} {op}: {outcome:?}");
        } else {
            prop_assert_eq!(
                outcome.unwrap_err(),
                format!(
                    "operation is not supported: operator '{}' not supported for {} type search attribute '{name}'",
                    stored.to_uppercase(),
                    type_name(kind)
                )
            );
        }
        let between = if negated_range { "NOT BETWEEN" } else { "BETWEEN" };
        let outcome = block_on(workflow(&format!("{name} {between} {literal} AND {literal}")));
        if matches!(
            kind,
            SearchAttrType::Datetime | SearchAttrType::Double | SearchAttrType::Int | SearchAttrType::Keyword
        ) {
            prop_assert!(outcome.is_ok(), "{name} {between}: {outcome:?}");
        } else {
            prop_assert_eq!(
                outcome.unwrap_err(),
                format!(
                    "invalid expression: cannot do range condition on search attribute '{name}' of type {}",
                    type_name(kind)
                )
            );
        }
    }
}

// Feature: v132-visibility-query-converter, Property 3: value typing matches validateValueType
#[derive(Clone, Debug)]
enum Literal {
    Str(&'static str),
    Int(i64),
    /// A double as written, and as Go's `%#v` prints it.
    Float(&'static str, &'static str),
    Bool(bool),
    NegFloat(&'static str, &'static str),
    Word,
}

fn arb_literal() -> impl Strategy<Value = Literal> {
    prop_oneof![
        prop::sample::select(
            &[
                "abc",
                "",
                "  ",
                "2026-01-02T03:04:05Z",
                "2026-01-02T03:04:05.5+02:00",
                "x y"
            ][..]
        )
        .prop_map(Literal::Str),
        any::<i64>().prop_map(Literal::Int),
        prop::sample::select(
            &[
                ("1.5", "1.5"),
                ("100.0", "100"),
                ("1e21", "1e+21"),
                ("0.00001", "1e-05")
            ][..]
        )
        .prop_map(|(text, go)| Literal::Float(text, go)),
        any::<bool>().prop_map(Literal::Bool),
        prop::sample::select(&[("2.5", "2.5"), ("1e7", "1e+07")][..])
            .prop_map(|(text, go)| Literal::NegFloat(text, go)),
        Just(Literal::Word),
    ]
}

impl Literal {
    fn written(&self) -> String {
        match self {
            Self::Str(text) => format!("'{text}'"),
            Self::Int(value) => value.to_string(),
            Self::Float(text, _) => (*text).to_owned(),
            Self::Bool(value) => value.to_string(),
            Self::NegFloat(text, _) => format!("-{text}"),
            Self::Word => "Foo".to_owned(),
        }
    }
}

/// `validateValueType` written from `converter.go:650-721 @ v1.32.0`, and the unary
/// and column rules from `converter.go:544-590`.
fn reference_value(
    name: &str,
    kind: SearchAttrType,
    literal: &Literal,
) -> std::result::Result<(), String> {
    let type_error = |go: String, go_type: &str| {
        Err(format!(
            "invalid expression: invalid value type for search attribute {name} of type {}: {go} (type: {go_type})",
            type_name(kind)
        ))
    };
    match literal {
        Literal::Word => Err("operation is not supported: column name on the right side of comparison expression (did you forget to quote \"Foo\"?)".to_owned()),
        Literal::Str(text) => match kind {
            SearchAttrType::Keyword | SearchAttrType::KeywordList => Ok(()),
            SearchAttrType::Text if text.trim().is_empty() => Err(format!(
                "invalid expression: no tokens found filtering on Text type search attribute {name}"
            )),
            SearchAttrType::Text => Ok(()),
            SearchAttrType::Datetime if text.starts_with("2026") => Ok(()),
            SearchAttrType::Datetime => Err(format!("invalid expression: unable to parse datetime '{text}'")),
            _ => type_error(format!("{text:?}"), "string"),
        },
        Literal::Int(value) => match kind {
            SearchAttrType::Int | SearchAttrType::Double | SearchAttrType::Datetime => Ok(()),
            _ => type_error(value.to_string(), "int64"),
        },
        Literal::Float(_, go) | Literal::NegFloat(_, go) => match kind {
            SearchAttrType::Int | SearchAttrType::Double => Ok(()),
            // The sign is applied after the value is read, so the refusal prints the
            // unsigned value.
            _ => type_error((*go).to_owned(), "float64"),
        },
        Literal::Bool(value) => match kind {
            SearchAttrType::Bool => Ok(()),
            _ => type_error(value.to_string(), "bool"),
        },
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn prop_value_typing_matches_validate_value_type(
        field in 0..CUSTOM.len(),
        literal in arb_literal(),
        in_list in any::<bool>(),
    ) {
        let (name, kind) = CUSTOM[field];
        let written = literal.written();
        let query = if in_list && kind != SearchAttrType::Text {
            format!("{name} IN ({}, {written})", valid_literal(kind))
        } else {
            format!("{name} = {written}")
        };
        let outcome = block_on(workflow(&query)).map(|_| ());
        prop_assert_eq!(outcome, reference_value(name, kind, &literal), "{}", query);
    }
}

#[tokio::test]
async fn cross_kind_numbers_match_their_numeric_equals() {
    let store = seeded_store(&[]).await;
    let sink = VisibilitySink::new(store.clone());
    let mut attributes = SearchAttributes::default();
    attributes
        .0
        .insert("CustomDoubleField".into(), SearchAttrValue::Double(3.0));
    attributes
        .0
        .insert("CustomIntField".into(), SearchAttrValue::Int(3));
    sink.apply(&record(1, attributes, None), 0).await.unwrap();
    for query in [
        "CustomDoubleField = 3",
        "CustomIntField = 3.0",
        "CustomIntField < 3.5",
    ] {
        assert_eq!(listed(&store, query).await.len(), 1, "{query}");
    }
    assert!(listed(&store, "CustomIntField > 3.5").await.is_empty());
}

// Feature: v132-visibility-query-converter, Property 4: resolution order
const NAME_POOL: &[&str] = &[
    "Foo",
    "WorkflowId",
    "TemporalWorkflowId",
    "workflowid",
    "ExecutionStatus",
    "ActivityId",
    "ActivityType",
    "ScheduleId",
    "TemporalScheduleId",
    "WorkflowVersioningBehavior",
    "TemporalWorkflowVersioningBehavior",
    "TemporalNamespaceDivision",
    "NamespaceDivision",
    "archetype",
    "ChangeVersion",
];

const CUSTOM_POOL: &[&str] = &[
    "Foo",
    "ActivityType",
    "WorkflowVersioningBehavior",
    "ScheduleId",
    "NamespaceDivision",
];

/// What `ResolveSearchAttributeAlias` (`resolve.go:13-85 @ v1.32.0`) resolves `name`
/// to, as the field the store reads.
fn reference_resolution(
    name: &str,
    custom: &BTreeSet<&str>,
    surface: QuerySurface,
) -> Option<String> {
    if surface == QuerySurface::Component
        && matches!(name, "archetype" | "TemporalNamespaceDivision")
    {
        return Some("system:Archetype".into());
    }
    let lookup = |name: &str| -> Option<String> {
        if matches!(surface, QuerySurface::Activity(_)) && name == "TemporalNamespaceDivision" {
            return Some("system:ActivityDivision".into());
        }
        let attr = STANDARD_SEARCH_ATTRIBUTES
            .iter()
            .find(|attr| attr.name == name)?;
        Some(match attr.category {
            StandardSearchAttrCategory::System => format!("system:{name}"),
            StandardSearchAttrCategory::Predefined => format!("custom:{name}"),
        })
    };
    let standard = lookup(name).is_some();
    if !standard && custom.contains(name) {
        return Some(format!("custom:{name}"));
    }
    if matches!(surface, QuerySurface::Activity(_)) {
        match name {
            "ActivityId" => return Some("system:WorkflowId".into()),
            "ActivityType" => return Some("system:WorkflowType".into()),
            "ExecutionStatus" => return Some("system:ExecutionStatus".into()),
            _ => {}
        }
    }
    if standard {
        return lookup(name);
    }
    let toggled = if name.trim_start_matches("Temporal") == "ScheduleId" {
        "WorkflowId".to_owned()
    } else if let Some(stripped) = name.strip_prefix("Temporal") {
        stripped.to_owned()
    } else {
        format!("Temporal{name}")
    };
    lookup(&toggled)
}

fn describe(field: &FieldRef) -> String {
    match field {
        FieldRef::System(field) => {
            let name = format!("{field:?}");
            format!("system:{name}")
        }
        FieldRef::Custom { name, .. } => format!("custom:{name}"),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_resolution_order(
        custom in prop::sample::subsequence(CUSTOM_POOL, 0..=CUSTOM_POOL.len()),
        name in prop::sample::select(NAME_POOL),
        surface in prop_oneof![
            Just(QuerySurface::Workflow),
            Just(QuerySurface::Activity(ArchetypeId(7))),
            Just(QuerySurface::Component),
        ],
    ) {
        let outcome = block_on(async {
            let store = seeded_store(&custom).await;
            compile_on(&store, surface, &format!("{name} IS NULL")).await
        });
        let custom: BTreeSet<&str> = custom.into_iter().collect();
        match reference_resolution(name, &custom, surface) {
            Some(expected) => {
                let compiled = outcome.expect("resolves");
                let Some(FilterExpr::IsNull { field }) = compiled.filter.expr.map(user_predicate) else {
                    panic!("IS NULL compiles to IsNull");
                };
                prop_assert_eq!(describe(&field), expected);
            }
            None => prop_assert_eq!(
                outcome.unwrap_err(),
                format!("invalid search attribute: {name}")
            ),
        }
    }
}

// Feature: v132-visibility-query-converter, Property 7: refusal precedence
const WHERE_ATOMS: &[(&str, Option<&str>)] = &[
    ("WorkflowId = 'a'", None),
    ("CustomIntField > 1", None),
    ("Bogus1 = 1", Some("invalid search attribute: Bogus1")),
    (
        "WorkflowId = 5",
        Some(
            "invalid expression: invalid value type for search attribute WorkflowId of type Keyword: 5 (type: int64)",
        ),
    ),
    (
        "CustomTextField STARTS_WITH 'a'",
        Some(
            "operation is not supported: operator 'STARTS_WITH' not supported for Text type search attribute 'CustomTextField'",
        ),
    ),
    (
        "CustomBoolField BETWEEN true AND false",
        Some(
            "invalid expression: cannot do range condition on search attribute 'CustomBoolField' of type Bool",
        ),
    ),
];

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn prop_refusal_precedence(
        atoms in prop::collection::vec(0..WHERE_ATOMS.len(), 1..4),
        group in 0..4usize,
        order in 0..3usize,
        limit in any::<bool>(),
        malformed in any::<bool>(),
        too_deep in any::<bool>(),
    ) {
        let mut query = atoms
            .iter()
            .map(|index| WHERE_ATOMS[*index].0)
            .collect::<Vec<_>>()
            .join(" AND ");
        if too_deep {
            query.push_str(" AND WorkflowId");
            query.push_str(&" IS NULL".repeat(996));
        }
        query.push_str(match group {
            0 => "",
            1 => " GROUP BY ExecutionStatus",
            2 => " GROUP BY WorkflowType",
            _ => " GROUP BY ExecutionStatus, WorkflowType",
        });
        query.push_str(match order {
            0 => "",
            1 => " ORDER BY Bogus2",
            _ => " ORDER BY StartTime",
        });
        if limit {
            query.push_str(" LIMIT 5");
        }
        if malformed {
            query.push_str(" )");
        }
        let where_failure = atoms.iter().find_map(|index| WHERE_ATOMS[*index].1);
        let expected = if malformed {
            None
        } else if too_deep {
            Some("malformed SQL query: max ast depth reached")
        } else if limit {
            Some("operation is not supported: 'LIMIT' clause")
        } else if let Some(failure) = where_failure {
            Some(failure)
        } else if group == 3 {
            Some("operation is not supported: 'GROUP BY' clause supports only a single field")
        } else if group == 2 {
            Some("operation is not supported: 'GROUP BY' clause is not supported for search attribute WorkflowType")
        } else if order == 1 {
            Some("invalid search attribute: Bogus2")
        } else if order == 2 {
            Some("operation is not supported: 'ORDER BY' clause")
        } else {
            Some("")
        };
        let outcome = block_on(workflow(&query));
        match expected {
            None => prop_assert!(
                outcome.as_ref().is_err_and(|message| message.starts_with("malformed SQL query: syntax error at position ")),
                "{query}: {outcome:?}"
            ),
            Some("") => prop_assert!(outcome.is_ok(), "{query}: {outcome:?}"),
            Some(message) => prop_assert_eq!(outcome.unwrap_err(), message, "{}", query),
        }
    }
}

// Feature: v132-visibility-query-converter, Property 8: three-valued negation
#[derive(Clone, Debug)]
struct Row {
    keyword: Option<&'static str>,
    list: Option<Vec<&'static str>>,
    int: Option<i64>,
    closed: Option<i64>,
}

fn arb_row() -> impl Strategy<Value = Row> {
    (
        prop::option::of(prop::sample::select(&["a", "ab", "b"][..])),
        prop::option::of(prop::sample::subsequence(&["a", "b", "c"][..], 1..=2)),
        prop::option::of(1i64..=3),
        prop::option::of(1i64..=3),
    )
        .prop_map(|(keyword, list, int, closed)| Row {
            keyword,
            list,
            int,
            closed,
        })
}

/// A comparison, written as a query and evaluated by the three-valued reference:
/// `None` when the row has no value for the field.
#[derive(Clone, Copy, Debug)]
enum Atom {
    KeywordEq,
    KeywordNe,
    KeywordLt,
    KeywordStartsWith,
    KeywordNotStartsWith,
    KeywordIn,
    KeywordNotIn,
    KeywordBetween,
    KeywordNotBetween,
    KeywordIsNull,
    ListEq,
    ListNe,
    ListIn,
    ListNotIn,
    IntEq,
    IntNe,
    IntGt,
    IntNotIn,
    IntNotBetween,
    ClosedNe,
    ClosedGt,
    ClosedIsNull,
}

const ATOMS: &[Atom] = &[
    Atom::KeywordEq,
    Atom::KeywordNe,
    Atom::KeywordLt,
    Atom::KeywordStartsWith,
    Atom::KeywordNotStartsWith,
    Atom::KeywordIn,
    Atom::KeywordNotIn,
    Atom::KeywordBetween,
    Atom::KeywordNotBetween,
    Atom::KeywordIsNull,
    Atom::ListEq,
    Atom::ListNe,
    Atom::ListIn,
    Atom::ListNotIn,
    Atom::IntEq,
    Atom::IntNe,
    Atom::IntGt,
    Atom::IntNotIn,
    Atom::IntNotBetween,
    Atom::ClosedNe,
    Atom::ClosedGt,
    Atom::ClosedIsNull,
];

fn closed_at(seconds: i64) -> String {
    format!(
        "'{}'",
        OffsetDateTime::from_unix_timestamp(seconds)
            .unwrap()
            .format(&Rfc3339)
            .unwrap()
    )
}

impl Atom {
    fn query(self) -> String {
        match self {
            Self::KeywordEq => "CustomKeywordField = 'a'".into(),
            Self::KeywordNe => "CustomKeywordField != 'a'".into(),
            Self::KeywordLt => "CustomKeywordField < 'ab'".into(),
            Self::KeywordStartsWith => "CustomKeywordField STARTS_WITH 'a'".into(),
            Self::KeywordNotStartsWith => "CustomKeywordField NOT STARTS_WITH 'a'".into(),
            Self::KeywordIn => "CustomKeywordField IN ('a', 'b')".into(),
            Self::KeywordNotIn => "CustomKeywordField NOT IN ('b')".into(),
            Self::KeywordBetween => "CustomKeywordField BETWEEN 'a' AND 'ab'".into(),
            Self::KeywordNotBetween => "CustomKeywordField NOT BETWEEN 'a' AND 'ab'".into(),
            Self::KeywordIsNull => "CustomKeywordField IS NULL".into(),
            Self::ListEq => "CustomKeywordListField = 'a'".into(),
            Self::ListNe => "CustomKeywordListField != 'a'".into(),
            Self::ListIn => "CustomKeywordListField IN ('a', 'c')".into(),
            Self::ListNotIn => "CustomKeywordListField NOT IN ('b')".into(),
            Self::IntEq => "CustomIntField = 2".into(),
            Self::IntNe => "CustomIntField != 2".into(),
            Self::IntGt => "CustomIntField > 1".into(),
            Self::IntNotIn => "CustomIntField NOT IN (1, 3)".into(),
            Self::IntNotBetween => "CustomIntField NOT BETWEEN 2 AND 3".into(),
            Self::ClosedNe => format!("CloseTime != {}", closed_at(2)),
            Self::ClosedGt => format!("CloseTime > {}", closed_at(1)),
            Self::ClosedIsNull => "CloseTime IS NULL".into(),
        }
    }

    fn eval(self, row: &Row) -> Option<bool> {
        let keyword = row.keyword;
        let list = row.list.as_ref();
        match self {
            Self::KeywordEq => keyword.map(|v| v == "a"),
            Self::KeywordNe => keyword.map(|v| v != "a"),
            Self::KeywordLt => keyword.map(|v| v < "ab"),
            Self::KeywordStartsWith => keyword.map(|v| v.starts_with('a')),
            Self::KeywordNotStartsWith => keyword.map(|v| !v.starts_with('a')),
            Self::KeywordIn => keyword.map(|v| ["a", "b"].contains(&v)),
            Self::KeywordNotIn => keyword.map(|v| v != "b"),
            Self::KeywordBetween => keyword.map(|v| ("a"..="ab").contains(&v)),
            Self::KeywordNotBetween => keyword.map(|v| !("a"..="ab").contains(&v)),
            Self::KeywordIsNull => Some(keyword.is_none()),
            Self::ListEq => list.map(|v| v.contains(&"a")),
            Self::ListNe => list.map(|v| !v.contains(&"a")),
            Self::ListIn => list.map(|v| v.contains(&"a") || v.contains(&"c")),
            Self::ListNotIn => list.map(|v| !v.contains(&"b")),
            Self::IntEq => row.int.map(|v| v == 2),
            Self::IntNe => row.int.map(|v| v != 2),
            Self::IntGt => row.int.map(|v| v > 1),
            Self::IntNotIn => row.int.map(|v| v != 1 && v != 3),
            Self::IntNotBetween => row.int.map(|v| !(2..=3).contains(&v)),
            Self::ClosedNe => row.closed.map(|v| v != 2),
            Self::ClosedGt => row.closed.map(|v| v > 1),
            Self::ClosedIsNull => Some(row.closed.is_none()),
        }
    }
}

#[derive(Clone, Debug)]
enum TestExpr {
    Atom(Atom),
    Not(Box<TestExpr>),
    And(Box<TestExpr>, Box<TestExpr>),
    Or(Box<TestExpr>, Box<TestExpr>),
}

impl TestExpr {
    fn query(&self) -> String {
        match self {
            Self::Atom(atom) => atom.query(),
            Self::Not(inner) => format!("NOT ({})", inner.query()),
            Self::And(left, right) => format!("({}) AND ({})", left.query(), right.query()),
            Self::Or(left, right) => format!("({}) OR ({})", left.query(), right.query()),
        }
    }

    /// SQL's three-valued (Kleene) logic.
    fn eval(&self, row: &Row) -> Option<bool> {
        match self {
            Self::Atom(atom) => atom.eval(row),
            Self::Not(inner) => inner.eval(row).map(|value| !value),
            Self::And(left, right) => match (left.eval(row), right.eval(row)) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            },
            Self::Or(left, right) => match (left.eval(row), right.eval(row)) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            },
        }
    }
}

fn arb_three_valued_query() -> impl Strategy<Value = (String, TestExprHandle)> {
    let leaf = prop::sample::select(ATOMS).prop_map(TestExpr::Atom);
    leaf.prop_recursive(4, 24, 2, |inner| {
        prop_oneof![
            inner.clone().prop_map(|e| TestExpr::Not(Box::new(e))),
            (inner.clone(), inner.clone())
                .prop_map(|(l, r)| TestExpr::And(Box::new(l), Box::new(r))),
            (inner.clone(), inner).prop_map(|(l, r)| TestExpr::Or(Box::new(l), Box::new(r))),
        ]
    })
    .prop_map(|expr| (expr.query(), TestExprHandle(expr)))
}

/// Keeps the generated tree opaque outside this module.
#[derive(Clone, Debug)]
struct TestExprHandle(TestExpr);

fn context(row: &Row) -> ProjectionContext {
    let start_time = OffsetDateTime::from_unix_timestamp(0).unwrap();
    ProjectionContext {
        archetype_id: ArchetypeId::WORKFLOW,
        namespace_id: ns(),
        business_id: "wf".into(),
        authority_epoch: 0,
        status_keyword: "Running".into(),
        lifecycle_state: VisibilityLifecycleState::Open,
        workflow_id: WorkflowId("wf".into()),
        run_id: RunId(Uuid::new_v4()),
        workflow_type: WorkflowType("T".into()),
        task_queue: TaskQueueName("q".into()),
        execution_status: ExecutionStatus::Running,
        start_time,
        update_time: start_time,
        execution_time: None,
        close_time: row
            .closed
            .map(|seconds| OffsetDateTime::from_unix_timestamp(seconds).unwrap()),
        history_length: 1,
        execution_duration: None,
        state_transition_count: 1,
        transition_count: 1,
        history_size_bytes: 0,
        parent_workflow_id: None,
        parent_run_id: None,
        root_workflow_id: None,
        root_run_id: None,
        search_attr_generation: 0,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
    }
}

fn record(index: u128, attributes: SearchAttributes, row: Option<&Row>) -> ProjectionRecord {
    let empty = Row {
        keyword: None,
        list: None,
        int: None,
        closed: None,
    };
    let mut context = context(row.unwrap_or(&empty));
    context.search_attributes = attributes;
    ProjectionRecord {
        partition_id: 0,
        fanout: 1,
        run_key: RunKey(Uuid::from_u128(index)),
        transition_seq: TransitionSeq(1),
        context,
    }
}

fn attributes(row: &Row) -> SearchAttributes {
    let mut out = BTreeMap::new();
    if let Some(value) = row.keyword {
        out.insert(
            "CustomKeywordField".to_owned(),
            SearchAttrValue::Keyword(value.into()),
        );
    }
    if let Some(values) = &row.list {
        out.insert(
            "CustomKeywordListField".to_owned(),
            SearchAttrValue::KeywordList(values.iter().map(|v| (*v).to_owned()).collect()),
        );
    }
    if let Some(value) = row.int {
        out.insert("CustomIntField".to_owned(), SearchAttrValue::Int(value));
    }
    SearchAttributes(out)
}

async fn listed(store: &InMemoryVisibilityStore, query: &str) -> BTreeSet<RunKey> {
    let compiled = compile_on(store, QuerySurface::Workflow, query)
        .await
        .expect(query);
    store
        .list_executions(
            ns(),
            &compiled.filter,
            SortOrder::Default,
            &PageBounds {
                limit: 1000,
                after: None,
            },
        )
        .await
        .unwrap()
        .rows
        .into_iter()
        .map(|row| row.run_key)
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn prop_three_valued_negation_in_memory(
        rows in prop::collection::vec(arb_row(), 1..8),
        (query, expr) in arb_three_valued_query(),
    ) {
        let returned = block_on(async {
            let store = seeded_store(&[]).await;
            let sink = VisibilitySink::new(store.clone());
            for (index, row) in rows.iter().enumerate() {
                let index = u128::try_from(index).unwrap() + 1;
                sink.apply(&record(index, attributes(row), Some(row)), 0)
                    .await
                    .unwrap();
            }
            listed(&store, &query).await
        });
        let expected: BTreeSet<RunKey> = rows
            .iter()
            .enumerate()
            .filter(|(_, row)| expr.0.eval(row) == Some(true))
            .map(|(index, _)| RunKey(Uuid::from_u128(u128::try_from(index).unwrap() + 1)))
            .collect();
        prop_assert_eq!(returned, expected, "{}", query);
    }
}

#[tokio::test]
async fn keyword_list_membership_agrees_for_workflows_and_schedules() {
    let store = seeded_store(&[]).await;
    let sink = VisibilitySink::new(store.clone());
    let row = Row {
        keyword: None,
        list: Some(vec!["b", "c"]),
        int: None,
        closed: None,
    };
    let attrs = attributes(&row);
    sink.apply(&record(1, attrs.clone(), Some(&row)), 0)
        .await
        .unwrap();
    let query = "CustomKeywordListField IN ('a', 'c')";
    assert_eq!(
        listed(&store, query).await,
        BTreeSet::from([RunKey(Uuid::from_u128(1))])
    );
    assert!(
        crate::filter::compile_schedule_filter(query)
            .unwrap()
            .matches(&crate::filter::ScheduleFilterTarget {
                schedule_id: "schedule",
                paused: false,
                search_attributes: &attrs,
            })
    );
}

#[tokio::test]
async fn negation_never_returns_a_run_without_the_field() {
    let store = seeded_store(&[]).await;
    let sink = VisibilitySink::new(store.clone());
    let absent = Row {
        keyword: None,
        list: None,
        int: None,
        closed: None,
    };
    sink.apply(&record(1, attributes(&absent), Some(&absent)), 0)
        .await
        .unwrap();
    let with_y = Row {
        keyword: Some("b"),
        ..absent.clone()
    };
    sink.apply(&record(2, attributes(&with_y), Some(&with_y)), 0)
        .await
        .unwrap();
    for query in [
        "CustomKeywordField != 'x'",
        "NOT CustomKeywordField = 'x'",
        "CustomKeywordField NOT STARTS_WITH 'x'",
        "CustomKeywordField NOT IN ('x')",
        "CustomKeywordField NOT BETWEEN 'x' AND 'y'",
    ] {
        assert_eq!(
            listed(&store, query).await,
            BTreeSet::from([RunKey(Uuid::from_u128(2))]),
            "{query}"
        );
    }
    // The `AND` is false on run 2 (its keyword is not `x`), not unknown, so its
    // negation is true even though run 2 has no `CustomIntField`.
    assert!(
        listed(
            &store,
            "NOT (CustomIntField = 1 AND CustomKeywordField = 'x')"
        )
        .await
        .contains(&RunKey(Uuid::from_u128(2)))
    );
    for query in [
        "CustomKeywordListField != 'a'",
        "CustomKeywordListField NOT IN ('a')",
    ] {
        assert!(listed(&store, query).await.is_empty(), "{query}");
    }
}

#[tokio::test]
async fn a_start_requests_division_is_stored_and_queryable() {
    let store = seeded_store(&[]).await;
    let descriptor = store
        .resolve_attr(ns(), "TemporalNamespaceDivision")
        .await
        .unwrap()
        .expect("the division is a seeded predefined attribute");
    assert_eq!(descriptor.attr_type, SearchAttrType::Keyword);
    let sink = VisibilitySink::new(store.clone());
    let mut divided = SearchAttributes::default();
    divided.0.insert(
        "TemporalNamespaceDivision".into(),
        SearchAttrValue::Keyword("d".into()),
    );
    sink.apply(&record(1, divided, None), 0).await.unwrap();
    sink.apply(&record(2, SearchAttributes::default(), None), 0)
        .await
        .unwrap();
    assert_eq!(
        listed(&store, "TemporalNamespaceDivision = 'd'").await,
        BTreeSet::from([RunKey(Uuid::from_u128(1))])
    );
    assert_eq!(
        listed(&store, "TemporalNamespaceDivision IS NULL").await,
        BTreeSet::from([RunKey(Uuid::from_u128(2))])
    );
}

#[tokio::test]
async fn unsupported_sql_preserves_the_node_and_its_position() {
    for (query, expected) in [
        (
            "1 + 2",
            "operation is not supported: expression of type *sqlparser.BinaryExpr",
        ),
        (
            "HistoryLength + 1 = 3",
            "invalid expression: must be a column name but was *sqlparser.BinaryExpr",
        ),
        (
            "HistoryLength = 1 + 2 * 3",
            "invalid expression: unexpected value type *sqlparser.BinaryExpr",
        ),
        (
            "HistoryLength > (1 + 2)",
            "invalid expression: unexpected value type *sqlparser.ParenExpr",
        ),
        (
            "HistoryLength = 1 DIV 2",
            "invalid expression: unexpected value type *sqlparser.BinaryExpr",
        ),
        (
            "HistoryLength = 2 << 3",
            "invalid expression: unexpected value type *sqlparser.BinaryExpr",
        ),
        (
            "HistoryLength = 1 +",
            "malformed SQL query: syntax error at position 47",
        ),
        (
            "WorkflowId = 'a' HAVING",
            "malformed SQL query: syntax error at position 51",
        ),
        (
            "WorkflowId LIKE 'a%' ESCAPE '!'",
            "operation is not supported: operator 'LIKE' not supported for Keyword type search attribute 'WorkflowId'",
        ),
        (
            "WorkflowId NOT LIKE 'a%' ESCAPE '!'",
            "operation is not supported: operator 'NOT LIKE' not supported for Keyword type search attribute 'WorkflowId'",
        ),
        (
            "WorkflowId LIKE 'a%' ESCAPE",
            "malformed SQL query: syntax error at position 55",
        ),
        (
            "WorkflowId = COUNT(t.*)",
            "operation is not supported: nested func",
        ),
        (
            "WorkflowId = CAST('x' AS VARCHAR)",
            "malformed SQL query: syntax error at position 60 near 'varchar'",
        ),
        (
            "WorkflowId = CASE WHEN 1 THEN 2 END",
            "invalid expression: unexpected value type *sqlparser.CaseExpr",
        ),
        (
            "WorkflowId = 'a' COLLATE utf8mb4_bin",
            "invalid expression: unexpected value type *sqlparser.CollateExpr",
        ),
        (
            "(1) COLLATE x",
            "operation is not supported: expression of type *sqlparser.CollateExpr",
        ),
        (
            "(WorkflowId) cOlLaTe x = 'a'",
            "invalid expression: must be a column name but was *sqlparser.CollateExpr",
        ),
        (
            "WorkflowId = INTERVAL 1 DAY",
            "invalid expression: unexpected value type *sqlparser.IntervalExpr",
        ),
        (
            "WorkflowId IN (SELECT 1 UNION SELECT 2)",
            "invalid expression: unexpected value type *sqlparser.Subquery",
        ),
        (
            "WorkflowId = (SELECT 1 FROM (SELECT 1) AS d)",
            "invalid expression: unexpected value type *sqlparser.Subquery",
        ),
        (
            "WorkflowId = (SELECT 1 FROM t JOIN u)",
            "invalid expression: unexpected value type *sqlparser.Subquery",
        ),
        (
            "WorkflowId = (SELECT 1 FOR UPDATE)",
            "invalid expression: unexpected value type *sqlparser.Subquery",
        ),
        (
            "WorkflowId = (SELECT WorkflowId FROM runs)",
            "invalid expression: unexpected value type *sqlparser.Subquery",
        ),
        (
            "WorkflowId IN (SELECT 'x')",
            "invalid expression: unexpected value type *sqlparser.Subquery",
        ),
        (
            "WorkflowId IN (SELECT FROM runs)",
            "malformed SQL query: syntax error at position 54 near 'from'",
        ),
        (
            "EXISTS (SELECT 1)",
            "operation is not supported: expression of type *sqlparser.ExistsExpr",
        ),
        (
            "(SELECT 'a') = 'a'",
            "invalid expression: must be a column name but was *sqlparser.Subquery",
        ),
        (
            "!WorkflowId = 'a'",
            "invalid expression: must be a column name but was *sqlparser.UnaryExpr",
        ),
        (
            "!(WorkflowId = 'a')",
            "operation is not supported: expression of type *sqlparser.UnaryExpr",
        ),
        (
            "WorkflowId = !true",
            r#"operation is not supported: unary operator "!""#,
        ),
        (
            "WorkflowId = ~1",
            r#"operation is not supported: unary operator "~""#,
        ),
        (
            "WorkflowId = CURRENT_TIMESTAMP",
            "operation is not supported: nested func",
        ),
        (
            "WorkflowId = CURRENT_TIMESTAMP(3)",
            "malformed SQL query: syntax error at position 60 near '3'",
        ),
        (
            "WorkflowId = LEFT()",
            "malformed SQL query: syntax error at position 47",
        ),
        (
            "LEFT(WorkflowId, 2) = 'ab'",
            "invalid expression: must be a column name but was *sqlparser.FuncExpr",
        ),
        (
            "WorkflowId = SUBSTR(WorkflowId, 1)",
            "invalid expression: unexpected value type *sqlparser.SubstrExpr",
        ),
        (
            "WorkflowId = SUBSTR('foo', 1)",
            "malformed SQL query: syntax error at position 53 near 'foo'",
        ),
        (
            "WorkflowId = CAST('x' AS CHAR)",
            "invalid expression: unexpected value type *sqlparser.ConvertExpr",
        ),
        (
            "WorkflowId = GROUP_CONCAT(WorkflowType)",
            "operation is not supported: 'group_concat'",
        ),
        (
            "WorkflowId = IF(1=1, 'x', 'y')",
            "operation is not supported: nested func",
        ),
        (
            "WorkflowId = DATABASE()",
            "operation is not supported: nested func",
        ),
        (
            "WorkflowId = VALUES(WorkflowId)",
            "invalid expression: unexpected value type *sqlparser.ValuesFuncExpr",
        ),
        (
            "WorkflowId = COUNT(*)",
            "operation is not supported: nested func",
        ),
    ] {
        assert_eq!(refused(query).await, expected, "{query}");
    }
    for (query, base) in [
        ("WorkflowId = 'a' HAVING Bogus = 'b'", "WorkflowId = 'a'"),
        (
            "GROUP BY ExecutionStatus HAVING count(*) > 1",
            "GROUP BY ExecutionStatus",
        ),
        (
            "WorkflowId = 'a' HAVING TemporalNamespaceDivision = 'z'",
            "WorkflowId = 'a'",
        ),
    ] {
        assert_eq!(
            workflow(query).await.unwrap(),
            workflow(base).await.unwrap()
        );
    }
}

#[tokio::test]
async fn locks_are_ignored_only_in_the_final_clause() {
    for condition in ["WorkflowId = 'a'", "GROUP BY ExecutionStatus"] {
        let base = workflow(condition).await.unwrap();
        for lock in ["FOR UPDATE", "lock IN Share Mode"] {
            assert_eq!(
                workflow(&format!("{condition} {lock}")).await.unwrap(),
                base
            );
        }
    }
    for (query, error) in [
        ("WorkflowId = 'a' LOCK IN SHARE", "58"),
        ("WorkflowId = 'a' FOR UPDATE LIMIT 1", "61 near 'limit'"),
        (
            "WorkflowId = 'a' LOCK IN SHARE MODE FOR UPDATE",
            "67 near 'for'",
        ),
        ("WorkflowId = 'a' UNION SELECT 1", "50 near 'union'"),
    ] {
        assert_eq!(
            refused(query).await,
            format!("malformed SQL query: syntax error at position {error}"),
            "{query}"
        );
    }
    assert_eq!(
        refused("WorkflowId = 'a' LIMIT 1 FOR UPDATE").await,
        "operation is not supported: 'LIMIT' clause"
    );
}

#[tokio::test]
async fn column_diagnostics_preserve_sql_quoting_only_on_the_right() {
    for (query, expected) in [
        ("Share = 'x'", "invalid search attribute: share"),
        ("`Share` = 'x'", "invalid search attribute: Share"),
        ("t.SELECT = 'x'", "invalid search attribute: t.select"),
        (
            "WorkflowId = t.SELECT",
            r#"operation is not supported: column name on the right side of comparison expression (did you forget to quote "t.`select`"?)"#,
        ),
        (
            "WorkflowId = -(SELECT NEXT foo FROM t)",
            "malformed SQL query: expecting value after next at position 58 near 'foo'",
        ),
        (
            "WorkflowId = DEFAULT",
            "malformed SQL query: syntax error at position 48 near 'default'",
        ),
    ] {
        assert_eq!(refused(query).await, expected, "{query}");
    }
}

#[tokio::test]
async fn subquery_grammar_selects_the_converter_error() {
    for body in [
        "SELECT 1 FROM t PARTITION (p)",
        "SELECT NEXT VALUE FOR t",
        "SELECT NEXT VALUE FROM t UNION SELECT 1",
        "(SELECT 1) UNION ((SELECT 2) UNION SELECT 3)",
        "SELECT 1 FROM t NATURAL JOIN u",
        "SELECT 1 FROM t NATURAL LEFT OUTER JOIN u",
        "SELECT 1 FROM t NATURAL RIGHT JOIN u",
        "SELECT 1 FROM t STRAIGHT_JOIN u",
        "SELECT 1 FROM t STRAIGHT_JOIN u ON a",
        "SELECT 1 FROM t LEFT JOIN u JOIN v ON a ON b",
        "SELECT 1 FROM t JOIN u USING (a, b)",
        "SELECT 1 FROM t USE INDEX (i)",
        "SELECT 1 FROM t FORCE INDEX (i,j) JOIN u IGNORE INDEX (k)",
        "SELECT 1 FROM (t, u)",
        "SELECT 1 FROM (t JOIN u)",
        "SELECT 1 FROM ((SELECT 1) d JOIN u)",
        "SELECT 1 LOCK IN SHARE MODE",
        "SELECT SQL_CACHE DISTINCT STRAIGHT_JOIN t.* FROM t a IGNORE INDEX (i,j)",
        "SELECT SQL_NO_CACHE 1",
        "(SELECT 1) UNION (SELECT 2)",
        "((SELECT 1) UNION SELECT 2) UNION ALL SELECT 3",
        "SELECT 1 UNION ALL (SELECT 2 FOR UPDATE) LIMIT 1 LOCK IN SHARE MODE",
    ] {
        let query = format!("WorkflowId IN ({body})");
        assert_eq!(
            refused(&query).await,
            "invalid expression: unexpected value type *sqlparser.Subquery",
            "{query}"
        );
    }
    for (query, error) in [
        ("WorkflowId IN (SELECT ALL 1)", "53 near 'all'"),
        (
            "WorkflowId IN (SELECT 1 FROM t NATURAL INNER JOIN u)",
            "72 near 'inner'",
        ),
        (
            "WorkflowId IN (SELECT 1 FROM t NATURAL JOIN u ON 1)",
            "76 near 'on'",
        ),
        (
            "WorkflowId IN (SELECT 1 FROM t STRAIGHT_JOIN u USING (a))",
            "80 near 'using'",
        ),
        ("WorkflowId IN (SELECT 1 FROM t FORCE INDEX ())", "73"),
        ("WorkflowId IN (SELECT 1 FROM (t) d)", "62 near 'd'"),
        (
            "WorkflowId IN (((SELECT 1)) UNION (SELECT 2))",
            "61 near 'union'",
        ),
        (
            "WorkflowId IN (((SELECT 1) + 1) UNION (SELECT 2))",
            "65 near 'union'",
        ),
        ("WorkflowId IN ((1) UNION SELECT 2)", "52 near 'union'"),
        (
            "WorkflowId = CAST('x' AS CHAR CHARACTER SET 'utf8')",
            "78 near 'utf8'",
        ),
        ("WorkflowId = x->y", "45 near 'y'"),
        ("WorkflowId = 1->'$.a'", "44"),
        ("WorkflowId = x->'a'->'b'", "49"),
    ] {
        assert_eq!(
            refused(query).await,
            format!("malformed SQL query: syntax error at position {error}"),
            "{query}"
        );
    }
    for (value, node) in [
        ("x->'$.a'", "BinaryExpr"),
        ("x->>'$.a'", "BinaryExpr"),
        ("CAST('x' AS CHAR CHARACTER SET utf8)", "ConvertExpr"),
        ("CAST(1 AS CHAR(10) latin1)", "ConvertExpr"),
    ] {
        assert_eq!(
            refused(&format!("WorkflowId = {value}")).await,
            format!("invalid expression: unexpected value type *sqlparser.{node}"),
            "{value}"
        );
    }
    let query = format!(
        "WorkflowId = {}CAST(1 AS CHAR(10)){}",
        "(".repeat(198),
        ")".repeat(198)
    );
    assert_eq!(
        refused(&query).await,
        "invalid expression: unexpected value type *sqlparser.ParenExpr"
    );
}

#[tokio::test]
async fn rejected_signs_quote_the_complete_sql_operand() {
    for (operand, sql) in [
        ("(SELECT 1)", "(select 1 from dual)"),
        ("(SELECT /* hi */ 1)", "(select /* hi */ 1 from dual)"),
        (
            "((SELECT 1) UNION (SELECT 2))",
            "((select 1 from dual) union (select 2 from dual))",
        ),
        (
            "(SELECT DISTINCT f(1) foo FROM t AS s INNER JOIN u USING (a,b) ORDER BY col LIMIT 5 OFFSET 1 FOR UPDATE)",
            "(select distinct f(1) as foo from t as s join u using (a, b) order by col asc limit 1, 5 for update)",
        ),
        (
            "(SELECT SQL_NO_CACHE 1 LOCK IN SHARE MODE)",
            "(select sql_no_cache 1 from dual lock in share mode)",
        ),
        ("f(1)", "f(1)"),
        ("db.f(1)", "db.f(1)"),
        ("t.Select(1)", "t.select(1)"),
        ("db.t.SELECT", "db.t.`select`"),
        (
            "(SELECT 1 FROM t PARTITION (p,q) d)",
            "(select 1 from t partition (p, q) as d)",
        ),
        (
            "(SELECT offset LIMIT 1 OFFSET offset)",
            "(select `offset` from dual limit `offset`, 1)",
        ),
        ("(1 = 1 IS NULL)", "(1 = 1 is null)"),
        ("(DEFAULT IS NULL IS NULL)", "(default is null is null)"),
        ("(DEFAULT)", "(default)"),
        ("(DEFAULT(x) IS NOT NULL)", "(default(x) is not null)"),
        ("(DEFAULT(`a b`))", "(default(a b))"),
        ("(SELECT NEXT VALUE FOR t)", "(select next 1 values from t)"),
        (
            "(SELECT NEXT 5 VALUES FROM t)",
            "(select next 5 values from t)",
        ),
        (
            "(SELECT NEXT :v VALUES FOR t)",
            "(select next :v values from t)",
        ),
        (
            "(SELECT 1 FROM t ORDER BY db.rand(), db.RAND() DESC, rand.f())",
            "(select 1 from t order by db.rand(), db.RAND(), rand.f() asc)",
        ),
        ("@@`version`", "@@`version`"),
        ("`@@a.b`", "@@a.b"),
        ("`𐁁`", "𐁁"),
        (
            "CAST(1 AS CHAR CHARACTER SET `utf-8`)",
            "convert(1, char character set utf-8)",
        ),
        ("CONVERT(1, CHAR `date`)", "convert(1, char date)"),
        ("'a\u{200b}b'", r"'a\u200bb'"),
        ("'a\u{10fffd}b'", r"'a\U0010fffdb'"),
        ("'a\u{301}b'", "'a\u{301}b'"),
        ("f(`key`, `a b`, `a`, date)", "f(`key`, `a b`, a, `date`)"),
        ("f(-1,- -2,+3,-4.5)", "f(-1, 2, 3, -4.5)"),
        ("CAST(1 AS CHAR)", "convert(1, char)"),
        ("CAST(1 AS SIGNED INTEGER)", "convert(1, signed)"),
        (
            "CAST('x' AS CHAR(10) CHARACTER SET BINARY)",
            "convert('x', char(10) character set binary)",
        ),
        ("CONVERT(1 USING utf8)", "convert(1 using utf8)"),
        ("INTERVAL 1 DAY", "interval 1 DAY"),
        ("(1+2)", "(1 + 2)"),
        ("(1 = 2 AND 3 <> 4)", "(1 = 2 and 3 != 4)"),
        ("'a' COLLATE x", "'a' collate x"),
        ("1 COLLATE 'x'", "1 collate x"),
        ("CURRENT_TIMESTAMP", "current_timestamp()"),
        ("GROUP_CONCAT(a)", "group_concat(a)"),
        (
            "GROUP_CONCAT(DISTINCT a ORDER BY b SEPARATOR ',')",
            "group_concat(distinct a order by b asc separator ',')",
        ),
        (
            "GROUP_CONCAT(1 ORDER BY 1 BETWEEN 0 AND 1)",
            "group_concat(1 order by 1 between 0 and 1 asc)",
        ),
        ("MATCH(a) AGAINST ('x')", "match(a) against ('x')"),
        (
            "MATCH(a) AGAINST ('x' IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION)",
            "match(a) against ('x' in natural language mode with query expansion)",
        ),
        (
            "CASE WorkflowId WHEN 'a' THEN 'b' ELSE 'c' END",
            "case WorkflowId when 'a' then 'b' else 'c' end",
        ),
        (
            "CASE WHEN a=1 THEN SUBSTRING(b FROM 1 FOR 2) ELSE CAST(c AS DECIMAL(3,2)) END",
            "case when a = 1 then substr(b, 1, 2) else convert(c, decimal(3, 2)) end",
        ),
        ("VALUES(a)", "values(a)"),
        ("SUBSTR(a, 1)", "substr(a, 1)"),
        ("x->'$.a'", "x -> '$.a'"),
        ("- f(2)", " -f(2)"),
    ] {
        for sign in ["-", "+"] {
            let query = format!("WorkflowId = {sign} {operand}");
            assert_eq!(
                refused(&query).await,
                format!(r#"invalid expression: unary operator not supported in "{sign}{sql}""#),
                "{query}"
            );
        }
    }
}

#[tokio::test]
async fn sql_literals_keep_the_parser_value_and_error_spelling() {
    for (query, expected) in [
        (
            "WorkflowId = ?",
            r#"invalid expression: unable to parse value ":v1""#,
        ),
        (
            "WorkflowId = :name",
            r#"invalid expression: unable to parse value ":name""#,
        ),
        (
            "WorkflowId IN ::ids",
            "invalid expression: unexpected value type sqlparser.ListArg",
        ),
        (
            "WorkflowId = ::ids",
            "malformed SQL query: syntax error at position 46 near '::ids'",
        ),
        (
            "WorkflowId = 0xAB",
            r#"invalid expression: unable to parse value "0xAB""#,
        ),
        (
            "WorkflowId = x'AB'",
            r#"invalid expression: unable to parse value "X'AB'""#,
        ),
        (
            "WorkflowId = x'F'",
            "malformed SQL query: syntax error at position 45 near 'F'",
        ),
        (
            "WorkflowId = x'0g'",
            "malformed SQL query: syntax error at position 44 near '0'",
        ),
        (
            "WorkflowId = b'12'",
            "malformed SQL query: syntax error at position 44 near '1'",
        ),
        (
            "WorkflowId = B'101'",
            "invalid expression: invalid value type for search attribute WorkflowId of type Keyword: 101 (type: int64)",
        ),
        (
            "HistoryLength = 1e",
            r#"invalid expression: unable to parse value "1e""#,
        ),
        (
            "HistoryLength = 1E+",
            r#"invalid expression: unable to parse value "1E+""#,
        ),
        (
            "HistoryLength = .1e-",
            r#"invalid expression: unable to parse value ".1e-""#,
        ),
        (
            "HistoryLength = 1ex",
            "malformed SQL query: syntax error at position 46 near '1e'",
        ),
    ] {
        assert_eq!(refused(query).await, expected, "{query}");
    }
    for (literal, decimal) in [("x'10'", "10"), ("b'11'", "11")] {
        assert_eq!(
            compiled_expr(&format!("HistoryLength = {literal}")).await,
            compiled_expr(&format!("HistoryLength = {decimal}")).await
        );
    }
}

#[tokio::test]
async fn scalar_tuple_does_not_mask_conversion_failures() {
    for (query, expected) in [
        (
            "WorkflowId IN (('x'))",
            "invalid expression: unexpected value type *sqlparser.ParenExpr",
        ),
        (
            "HistoryLength = (1,2) AND Bad = 1",
            "invalid search attribute: Bad",
        ),
        (
            "HistoryLength = (1,2) ORDER BY WorkflowId",
            "operation is not supported: 'ORDER BY' clause",
        ),
        (
            "HistoryLength BETWEEN (1,2) AND 'x'",
            r#"invalid expression: invalid value type for search attribute HistoryLength of type Int: "x" (type: string)"#,
        ),
        (
            "WorkflowId STARTS_WITH ('x','y')",
            r#"invalid expression: right-hand side of "starts_with" operator must be a literal string (got: [x y])"#,
        ),
        (
            "CustomTextField = ('x','y')",
            "invalid expression: unexpected value type (expected string, got ('x', 'y'))",
        ),
    ] {
        assert_eq!(refused(query).await, expected, "{query}");
    }
}

#[tokio::test]
async fn postgres_tuple_errors_name_the_physical_column_and_operator() {
    let store = seeded_store(&[]).await;
    for (query, comparison) in [
        ("RunId = ('x','y')", "character ="),
        ("ParentRunId != ('x','y')", "character varying <>"),
        (
            "CustomKeywordField IN ('a',('b','c'))",
            "character varying =",
        ),
        ("CustomBoolField = (true,false)", "boolean ="),
        ("CustomDoubleField >= (1.5,2)", "numeric >="),
        ("CustomIntField NOT IN ((1,2),3)", "bigint <>"),
        (
            "CustomDatetimeField < (1,2)",
            "timestamp without time zone <",
        ),
        (
            "StartTime BETWEEN 1 AND (2,3)",
            "timestamp without time zone <=",
        ),
        (
            "ExecutionDuration NOT BETWEEN ('1s','2s') AND '3s'",
            "bigint <",
        ),
        (
            "ExecutionStatus = ('Running','Completed') OR HistoryLength > (1,2)",
            "integer =",
        ),
    ] {
        let error = compile_query(Some(query), ns(), &store, QuerySurface::Workflow)
            .await
            .unwrap_err();
        assert!(error.is::<SqlFailure>(), "{query}: {error}");
        assert_eq!(
            error.to_string(),
            format!("ERROR: operator does not exist: {comparison} record (SQLSTATE 42883)"),
            "{query}"
        );
    }
}

#[tokio::test]
async fn keyword_list_records_cannot_match_strings_and_preserve_unknown() {
    let store = seeded_store(&[]).await;
    let sink = VisibilitySink::new(store.clone());
    for (id, value) in [(1, Some("x")), (2, Some("y")), (3, None)] {
        let mut attrs = SearchAttributes::default();
        if let Some(value) = value {
            attrs.0.insert(
                "CustomKeywordListField".into(),
                SearchAttrValue::KeywordList(vec![value.into()]),
            );
        }
        sink.apply(&record(id, attrs, None), 0).await.unwrap();
    }
    for (query, ids) in [
        ("CustomKeywordListField = ('x','y')", vec![]),
        ("CustomKeywordListField != ('x','y')", vec![1, 2]),
        ("NOT CustomKeywordListField = ('x','y')", vec![1, 2]),
        ("CustomKeywordListField IN ('x',('x','y'))", vec![1]),
        ("CustomKeywordListField NOT IN ('x',('x','y'))", vec![2]),
        ("CustomKeywordListField NOT IN (('x','y'))", vec![1, 2]),
    ] {
        let expected = ids
            .into_iter()
            .map(|id| RunKey(Uuid::from_u128(id)))
            .collect::<BTreeSet<_>>();
        assert_eq!(listed(&store, query).await, expected, "{query}");
    }
}

// Feature: v132-visibility-query-converter, Property 10
// Equality selects a present text containing any consecutive phrase, inequality its present complement.
proptest! {
    #[test]
    fn prop_text_matches_any_query_term(
        stored in prop::collection::vec(0u8..6, 0..8),
        sought in prop::collection::vec(prop::collection::vec(0u8..6,1..4), 1..8),
    ) {
        let words = |tokens: &[u8]| tokens.iter().map(|n| format!("word{n}")).collect::<Vec<_>>().join(" ");
        let intersects = sought.iter().any(|term| stored.windows(term.len()).any(|w| w==term));
        let literal = sought.iter().map(|term| words(term).replace(' ', "-")).collect::<Vec<_>>().join(" ");
        block_on(async {
            let store = seeded_store(&[]).await;
            let sink = VisibilitySink::new(store.clone());
            let attributes = SearchAttributes([("CustomTextField".into(), SearchAttrValue::Text(words(&stored)))].into());
            sink.apply(&record(1, attributes, None), 0).await.unwrap();
            sink.apply(&record(2, SearchAttributes::default(), None), 0).await.unwrap();
            for (op, matches) in [("=", intersects), ("!=", !intersects)] {
                let q = format!("CustomTextField {op} '{}'", literal);
                let expected = if matches { BTreeSet::from([RunKey(Uuid::from_u128(1))]) } else { BTreeSet::new() };
                assert_eq!(listed(&store,&q).await, expected, "{q}");
            }
        });
    }
}

#[test]
fn deeply_nested_visibility_queries_convert_on_a_small_stack() {
    std::thread::Builder::new()
        .stack_size(1024 * 1024)
        .spawn(|| {
            block_on(async {
                let store = seeded_store(&[]).await;
                let n = 199;
                let query = format!(
                    "WorkflowId = {}1{}",
                    "(SELECT 1 FROM t WHERE ".repeat(n),
                    ")".repeat(n)
                );
                let error = compile_on(&store, QuerySurface::Workflow, &query)
                    .await
                    .unwrap_err();
                assert_eq!(
                    error,
                    "invalid expression: unexpected value type *sqlparser.Subquery"
                );
                let query = format!(
                    "{}WorkflowId = 'x'{}",
                    "(WorkflowId = 'y' OR ".repeat(n),
                    ")".repeat(n)
                );
                assert!(listed(&store, &query).await.is_empty());
                for open in [
                    "GROUP_CONCAT(DISTINCT 1 BETWEEN 0 AND ",
                    "GROUP_CONCAT(1 ORDER BY 1 BETWEEN 0 AND ",
                    "(SELECT 1 ORDER BY 1 BETWEEN 0 AND ",
                ] {
                    let query = format!("WorkflowId = {}1{}", open.repeat(n), ")".repeat(n));
                    let error = compile_on(&store, QuerySurface::Workflow, &query)
                        .await
                        .unwrap_err();
                    assert!(
                        error.ends_with("'group_concat'") || error.ends_with("*sqlparser.Subquery"),
                        "{error}"
                    );
                }
                let tuple = format!("HistoryLength = {}1{}", "(1,".repeat(n), ")".repeat(n));
                let error = compile_query(Some(&tuple), ns(), &store, QuerySurface::Workflow)
                    .await
                    .unwrap_err();
                assert!(error.is::<SqlFailure>());
            })
        })
        .unwrap()
        .join()
        .unwrap();
}

// The SQLite fixture omits absent values from negative results and treats
// quotes as separators even when FTS5 would parse them as syntax.
#[tokio::test]
async fn text_literal_probes_match_in_memory_and_in_framed_patterns() {
    type Probes = (BTreeMap<String, Option<String>>, Vec<[String; 3]>);
    let (mut values, queries): Probes =
        serde_json::from_str(include_str!("../../text/probes.json")).unwrap();
    let expand = |s: &str| match s {
        "qqqqq...a" | "qqqqq...b" => format!("{}{}", "q".repeat(32768), &s[8..]),
        "aaaaa...界" | "aaaaa...男" => format!("{}{}", "a".repeat(32767), &s[8..]),
        _ => s.to_owned(),
    };
    let store = seeded_store(&[]).await;
    let sink = VisibilitySink::new(store.clone());
    let mut frames = BTreeMap::new();
    for (i, (name, value)) in values.iter_mut().enumerate() {
        let attrs = if let Some(value) = value {
            *value = expand(value);
            frames.insert(name.clone(), crate::text::sequence(value));
            SearchAttributes(
                [(
                    "CustomTextField".into(),
                    SearchAttrValue::Text(value.clone()),
                )]
                .into(),
            )
        } else {
            SearchAttributes::default()
        };
        sink.apply(&record(i as u128, attrs, None), 0)
            .await
            .unwrap();
    }
    let names = values.keys().collect::<Vec<_>>();
    for [literal, positive, negative] in queries {
        let literal = expand(&literal);
        let quoted = literal.replace('\\', "\\\\").replace('\'', "''");
        let patterns = crate::text::patterns(&literal);
        for (op, expected) in [("=", positive), ("!=", negative)] {
            let query = format!("CustomTextField {op} '{quoted}'");
            if expected == "I" {
                assert!(
                    compile_on(&store, QuerySurface::Workflow, &query)
                        .await
                        .unwrap_err()
                        .contains("no tokens found")
                );
                continue;
            }
            let expected = if expected == "∅" {
                String::new()
            } else {
                expected
            };
            let actual = listed(&store, &query)
                .await
                .into_iter()
                .map(|id| names[id.0.as_u128() as usize].as_str())
                .collect::<Vec<_>>()
                .join(",");
            assert_eq!(actual, expected, "{query}");
            let framed = frames
                .iter()
                .filter(|(_, f)| {
                    patterns.iter().any(|p| f.contains(&p[1..p.len() - 1])) == (op == "=")
                })
                .map(|(k, _)| k.as_str())
                .collect::<Vec<_>>()
                .join(",");
            assert_eq!(framed, expected, "{query}");
        }
    }
}

#[tokio::test]
async fn keyword_nul_excludes_only_impossible_members_and_preserves_unknown() {
    let store = seeded_store(&[]).await;
    let sink = VisibilitySink::new(store.clone());
    for (id, value) in [(1, Some("x")), (2, Some("y")), (3, None)] {
        let mut attrs = SearchAttributes::default();
        if let Some(value) = value {
            attrs.0.insert(
                "CustomKeywordField".into(),
                SearchAttrValue::Keyword(value.into()),
            );
            attrs.0.insert(
                "CustomKeywordListField".into(),
                SearchAttrValue::KeywordList(vec![value.into()]),
            );
        }
        sink.apply(&record(id, attrs, None), 0).await.unwrap();
    }
    for field in ["CustomKeywordField", "CustomKeywordListField"] {
        for (predicate, ids) in [
            ("= 'a\0b'", vec![]),
            (r"!= 'a\0b'", vec![1, 2]),
            (r"IN ('x','y\0')", vec![1]),
            (r"NOT IN ('x','y\0')", vec![2]),
            (r"NOT IN ('\0','y\0')", vec![1, 2]),
        ] {
            let query = format!("{field} {predicate}");
            let expected = ids
                .into_iter()
                .map(|id| RunKey(Uuid::from_u128(id)))
                .collect();
            assert_eq!(listed(&store, &query).await, expected, "{query}");
        }
    }
    for (predicate, ids) in [
        (r"> 'a\0'", vec![1, 2]),
        (r">= 'x\0z'", vec![2]),
        ("< 'x\0'", vec![1]),
        (r"<= 'x\0'", vec![1]),
        (r"STARTS_WITH 'x\0'", vec![]),
        (r"BETWEEN 'a' AND 'z\0'", vec![1, 2]),
        (r"BETWEEN 'x\0' AND 'y'", vec![2]),
        (r"BETWEEN '\0' AND 'x\0z'", vec![1]),
        (r"NOT BETWEEN 'x\0' AND 'y\0'", vec![1]),
    ] {
        let query = format!("CustomKeywordField {predicate}");
        let keys = |matching| {
            (1..=2)
                .filter(|id| ids.contains(id) == matching)
                .map(|id| RunKey(Uuid::from_u128(id)))
                .collect()
        };
        assert_eq!(listed(&store, &query).await, keys(true), "{query}");
        assert_eq!(
            listed(&store, &format!("NOT ({query})")).await,
            keys(false),
            "{query}"
        );
    }
}
