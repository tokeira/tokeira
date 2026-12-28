//! Text matching before and after the change-over. The compiled SQL is judged by reading
//! it over one run's cells, so the tests cover the statement and not a model of it. A
//! live test checks both readers against DSQL.

use std::{
    cell::Cell as Counter,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::Duration,
};

use proptest::prelude::*;
use tokio::{sync::oneshot, time::advance};

use super::{text_match::WordTest, *};

const NOTES: AttrId = AttrId(9);

/// What a run's rows hold for the attribute: nothing at all when it's absent.
type Cells = Vec<(String, Option<String>)>;

/// 0.9.1's half, copied so that a change to the code under test can't move both sides.
mod previous {
    use std::collections::BTreeSet;

    use super::*;

    /// `text_search_tokens` (`v0.9.1:crates/tokeira-projection/src/types.rs`).
    pub(super) fn words(text: &str) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        let mut token = String::new();
        for ch in text.chars() {
            if ch.is_ascii_alphanumeric() {
                token.push(ch.to_ascii_lowercase());
            } else if !token.is_empty() {
                out.insert(std::mem::take(&mut token));
            }
        }
        if !token.is_empty() {
            out.insert(token);
        }
        out
    }

    /// `attr_cells` and `stored_attr_cells` without `preserve_empty`, as a workflow's
    /// publication calls them (`v0.9.1:crates/tokeira-projection/src/dsql_store.rs`).
    pub(super) fn cells(value: Option<&str>) -> Cells {
        value
            .map(words)
            .unwrap_or_default()
            .into_iter()
            .map(|word| (word.clone(), Some(word)))
            .collect()
    }

    /// `compile_expr`, `compile_is_null`, `compile_custom_compare` and
    /// `compile_multi_value_compare` (the same file), read over one run's rows.
    pub(super) fn matches(expr: &FilterExpr, cells: &Cells) -> bool {
        match expr {
            FilterExpr::And(lhs, rhs) => matches(lhs, cells) && matches(rhs, cells),
            FilterExpr::Or(lhs, rhs) => matches(lhs, cells) || matches(rhs, cells),
            FilterExpr::Not(expr) => !matches(expr, cells),
            FilterExpr::IsNull { .. } => cells.is_empty(),
            FilterExpr::Compare { op, value, .. } => {
                let FilterValue::String(literal) = value else {
                    unreachable!("the cases compare strings")
                };
                let mut found = words(literal).into_iter();
                match (found.next(), found.next()) {
                    (Some(word), None) => {
                        let has = cells.iter().any(|(_, token)| token.as_ref() == Some(&word));
                        has == (*op == CompareOp::Eq)
                    }
                    _ => *op == CompareOp::Ne,
                }
            }
            other => unreachable!("the cases have no {other:?}"),
        }
    }
}

/// The rows this release's projector writes for a value.
fn current_cells(value: Option<&str>) -> Cells {
    let Some(text) = value else {
        return Cells::new();
    };
    let attr = AttrDescriptor {
        attr_id: AttrId(7),
        attr_type: SearchAttrType::Text,
    };
    let value = SearchAttrValue::Text(text.to_owned());
    let image = ImageAttributes::build(&[(attr, value.clone())]).unwrap();
    assert_eq!(image.values.len(), 1);
    assert_eq!(image.values[0].value_data, codec::encode(&value).unwrap());
    image
        .cells
        .into_iter()
        .map(|row| (row.cell.discriminator, row.cell.text_token))
        .collect()
}

/// Judges one run by the compiled SQL. It knows exactly the forms that Text compiles
/// to, and panics on any other.
struct Reader<'a> {
    sql: &'a str,
    values: &'a [SqlValue],
    cells: &'a Cells,
}

impl Reader<'_> {
    fn take(&mut self, literal: &str) -> bool {
        let rest = self.sql.strip_prefix(literal);
        self.sql = rest.unwrap_or(self.sql);
        rest.is_some()
    }

    fn expect(&mut self, literal: &str) {
        assert!(self.take(literal), "expected {literal:?} at {:?}", self.sql);
    }

    fn param(&mut self) -> &SqlValue {
        self.expect("$");
        let digits = self
            .sql
            .find(|ch: char| !ch.is_ascii_digit())
            .unwrap_or(self.sql.len());
        let (number, rest) = self.sql.split_at(digits);
        self.sql = rest;
        // The filter's binds start at $2. $1 is the namespace.
        &self.values[number.parse::<usize>().unwrap() - 2]
    }

    fn attribute(&mut self) {
        assert_eq!(self.param(), &SqlValue::Int(9));
    }

    fn has_word(&mut self) -> bool {
        let SqlValue::Text(word) = self.param().clone() else {
            panic!("a word is bound as text")
        };
        self.cells
            .iter()
            .any(|(_, token)| token.as_ref() == Some(&word))
    }

    fn predicate(&mut self) -> bool {
        let has = format!(
            "{ROW_AT_VERSION} IN (SELECT {CELL_VERSION_COLUMNS} FROM {ATTR_CELL_TABLE} WHERE namespace_id = $1 AND attr_id = "
        );
        let of_run = format!(
            "EXISTS (SELECT 1 FROM {ATTR_CELL_TABLE} idx WHERE {CELL_AT_ROW_VERSION} AND idx.attr_id = "
        );
        if self.take("FALSE") {
            return false;
        }
        if self.take("TRUE") {
            return true;
        }
        if self.take(&has) {
            self.attribute();
            self.expect(" AND attr_type = 6 AND text_token = ");
            let found = self.has_word();
            self.expect(")");
            return found;
        }
        let negated = self.take("NOT ");
        if self.take(&of_run) {
            self.attribute();
            self.expect(" AND idx.attr_type = 6");
            let found = if self.take(" AND idx.text_token = ") {
                self.has_word()
            } else if self
                .take(" AND idx.value_discriminator = '~u1' AND (idx.text_token LIKE ANY(")
            {
                self.ordered()
            } else {
                !self.cells.is_empty()
            };
            self.expect(")");
            return found != negated;
        }
        assert!(!negated, "no other form is negated: {:?}", self.sql);
        self.expect("(");
        let lhs = self.predicate();
        let conjunction = self.take(" AND ");
        if !conjunction {
            self.expect(" OR ");
        }
        let rhs = self.predicate();
        self.expect(")");
        if conjunction { lhs && rhs } else { lhs || rhs }
    }

    fn ordered(&mut self) -> bool {
        let SqlValue::Strings(patterns) = self.param().clone() else {
            panic!("the phrases are bound as an array")
        };
        self.expect("::text[])) = ");
        let wanted = self.take("TRUE");
        if !wanted {
            self.expect("FALSE");
        }
        self.cells
            .iter()
            .filter(|(discriminator, _)| discriminator == "~u1")
            .any(|(_, words)| {
                let words = words.as_deref().expect("ordered words are never NULL");
                patterns
                    .iter()
                    .any(|pattern| words.contains(pattern.trim_matches('%')))
                    == wanted
            })
    }
}

fn filter(expr: FilterExpr) -> CompiledFilter {
    CompiledFilter {
        archetype: None,
        expr: Some(expr),
    }
}

/// Whether the statement compiled for `text` returns a run with these rows.
fn returns(expr: &FilterExpr, text: TextMatch, cells: &Cells) -> bool {
    let (sql, values, next) = compile_filter(&filter(expr.clone()), text, 2).unwrap();
    assert_eq!(next, values.len() + 2);
    let mut reader = Reader {
        sql: sql.strip_prefix("AND ").expect("a filter continues WHERE"),
        values: &values,
        cells,
    };
    let found = reader.predicate();
    assert_eq!(reader.sql, "", "the reader stopped early");
    found
}

fn notes() -> FieldRef {
    FieldRef::Custom {
        name: "Notes".to_owned(),
        attr_id: NOTES,
        attr_type: SearchAttrType::Text,
    }
}

fn compare(op: CompareOp, literal: &str) -> FilterExpr {
    FilterExpr::Compare {
        field: notes(),
        op,
        value: FilterValue::String(literal.to_owned()),
    }
}

fn not(expr: FilterExpr) -> FilterExpr {
    FilterExpr::Not(Box::new(expr))
}

fn checks_presence(expr: &FilterExpr) -> bool {
    match expr {
        FilterExpr::And(lhs, rhs) | FilterExpr::Or(lhs, rhs) => {
            checks_presence(lhs) || checks_presence(rhs)
        }
        FilterExpr::Not(expr) => checks_presence(expr),
        FilterExpr::IsNull { .. } => true,
        _ => false,
    }
}

/// Few words, so that literals and values often share one, and separators that only one
/// of the two rules sees.
fn arb_text() -> impl Strategy<Value = String> {
    let word = prop::sample::select(vec![
        "hello", "Hello", "world", "a1", "café", "cafe", "caf", "Über", "東京", "東", "!", "",
    ]);
    let gap = prop::sample::select(vec![" ", "-", "_", "、", "\u{301}", "\n", "\0"]);
    prop_oneof![
        6 => prop::collection::vec((word, gap), 0..5).prop_map(|parts| {
            let mut text: String = parts.iter().flat_map(|(word, gap)| [*word, *gap]).collect();
            // Half the values end in a word and half in what separates words.
            if parts.len() % 2 == 1 {
                text.pop();
            }
            text
        }),
        1 => any::<String>(),
    ]
}

fn arb_expr() -> impl Strategy<Value = FilterExpr> {
    let leaf = prop_oneof![
        3 => arb_text().prop_map(|literal| compare(CompareOp::Eq, &literal)),
        3 => arb_text().prop_map(|literal| compare(CompareOp::Ne, &literal)),
        1 => Just(FilterExpr::IsNull { field: notes() }),
    ];
    leaf.prop_recursive(4, 16, 2, |inner| {
        prop_oneof![
            inner.clone().prop_map(not),
            (inner.clone(), inner.clone())
                .prop_map(|(lhs, rhs)| FilterExpr::And(Box::new(lhs), Box::new(rhs))),
            (inner.clone(), inner)
                .prop_map(|(lhs, rhs)| FilterExpr::Or(Box::new(lhs), Box::new(rhs))),
        ]
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    // Feature: online-upgrades, Property 13
    // Until the marker is complete, Text matches as 0.9.1 does, whichever release
    // published the run.
    #[test]
    fn text_matches_as_the_previous_release_until_the_rebuild_is_over(
        expr in arb_expr(),
        value in prop::option::of(arb_text()),
    ) {
        let value = value.as_deref();
        let (before, now) = (previous::cells(value), current_cells(value));
        for cells in [&before, &now] {
            prop_assert_eq!(
                returns(&expr, TextMatch::OneWord, cells),
                previous::matches(&expr, cells),
                "{:?} over {:?}", expr, cells
            );
        }
        // Only presence depends on who published: 0.9.1 stores nothing for a value
        // without a word.
        if !checks_presence(&expr) || before.is_empty() == now.is_empty() {
            prop_assert_eq!(
                returns(&expr, TextMatch::OneWord, &before),
                returns(&expr, TextMatch::OneWord, &now)
            );
        }
        if let Some(value) = value {
            let ordered: Vec<_> = now.iter().filter(|(name, _)| name == "~u1").collect();
            prop_assert_eq!(ordered.len(), 1);
            prop_assert_eq!(&ordered[0].1, &Some(crate::text::sequence(value)));
        }
    }
}

#[test]
fn only_a_literal_of_one_ascii_word_is_looked_up() {
    let word = |word: &str| word.to_owned();
    for (literal, equal, unequal) in [
        (
            "Hello",
            WordTest::Has(word("hello")),
            WordTest::Lacks(word("hello")),
        ),
        (
            "!a1!",
            WordTest::Has(word("a1")),
            WordTest::Lacks(word("a1")),
        ),
        // The accent splits the word for 0.9.1, which leaves one ASCII word.
        (
            "café",
            WordTest::Has(word("caf")),
            WordTest::Lacks(word("caf")),
        ),
        (
            "hello hello",
            WordTest::Has(word("hello")),
            WordTest::Lacks(word("hello")),
        ),
        ("hello world", WordTest::Never, WordTest::Always),
        ("東京", WordTest::Never, WordTest::Always),
        ("", WordTest::Never, WordTest::Always),
    ] {
        assert_eq!(WordTest::new(CompareOp::Eq, literal), equal, "{literal}");
        assert_eq!(WordTest::new(CompareOp::Ne, literal), unequal, "{literal}");
    }
}

#[test]
fn each_answer_of_the_previous_release_has_its_own_sql() {
    let word = vec![SqlValue::Int(9), SqlValue::Text("hello".to_owned())];
    for (op, literal, sql, values) in [
        (
            CompareOp::Eq,
            "Hello",
            "AND (run_key, authority_epoch, source_transition_seq) IN (SELECT run_key, \
             authority_epoch, source_transition_seq FROM execution_visibility_attr_cell WHERE \
             namespace_id = $1 AND attr_id = $2 AND attr_type = 6 AND text_token = $3)",
            word.clone(),
        ),
        (
            CompareOp::Ne,
            "Hello",
            "AND NOT EXISTS (SELECT 1 FROM execution_visibility_attr_cell idx WHERE \
             idx.namespace_id = execution_visibility_current.namespace_id AND \
             idx.run_key = execution_visibility_current.run_key AND \
             idx.authority_epoch = execution_visibility_current.authority_epoch AND \
             idx.source_transition_seq = execution_visibility_current.source_transition_seq AND \
             idx.attr_id = $2 AND idx.attr_type = 6 AND idx.text_token = $3)",
            word,
        ),
        (CompareOp::Eq, "hello world", "AND FALSE", vec![]),
        (CompareOp::Ne, "hello world", "AND TRUE", vec![]),
    ] {
        let compiled =
            compile_filter(&filter(compare(op, literal)), TextMatch::OneWord, 2).unwrap();
        let next = values.len() + 2;
        assert_eq!(compiled, (sql.to_owned(), values, next));
    }
}

#[test]
fn a_list_and_every_count_take_the_one_choice() {
    let filter = filter(FilterExpr::Or(
        Box::new(compare(CompareOp::Eq, "hello")),
        Box::new(not(compare(CompareOp::Eq, "world"))),
    ));
    let page = PageBounds {
        limit: 10,
        after: None,
    };
    for (text, words, ordered) in [(TextMatch::OneWord, 2, 0), (TextMatch::Ordered, 0, 2)] {
        for sql in [
            list_query(&filter, text, SortOrder::Default, &page)
                .unwrap()
                .sql,
            count_sql(&filter, text).unwrap().0,
            custom_group_sql(&filter, text, AttrId(7), SearchAttrType::Keyword)
                .unwrap()
                .0,
        ] {
            assert_eq!(sql.matches("text_token = $").count(), words, "{sql}");
            assert_eq!(
                sql.matches("text_token LIKE ANY(").count(),
                ordered,
                "{sql}"
            );
        }
    }
}

/// A marker that counts how often it is read.
#[derive(Default)]
struct Marker {
    complete: AtomicBool,
    reads: AtomicUsize,
}

impl Marker {
    async fn read(&self) -> Result<bool> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(self.complete.load(Ordering::SeqCst))
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

#[tokio::test(start_paused = true)]
async fn the_first_text_query_after_two_seconds_changes_over_for_good() {
    let (switch, marker) = (TextSwitch::default(), Marker::default());
    let text = filter(not(not(compare(CompareOp::Eq, "hello"))));
    assert_eq!(
        switch.choose(&text, marker.read()).await.unwrap(),
        TextMatch::OneWord
    );
    marker.complete.store(true, Ordering::SeqCst);
    advance(Duration::from_millis(1_999)).await;
    assert_eq!(
        switch.choose(&text, marker.read()).await.unwrap(),
        TextMatch::OneWord
    );
    assert_eq!(marker.reads(), 1);
    advance(Duration::from_millis(1)).await;
    assert_eq!(
        switch.choose(&text, marker.read()).await.unwrap(),
        TextMatch::Ordered
    );
    assert_eq!(marker.reads(), 2);
    // Even a marker that somehow went back isn't read again.
    marker.complete.store(false, Ordering::SeqCst);
    advance(Duration::from_secs(3_600)).await;
    assert_eq!(
        switch.choose(&text, marker.read()).await.unwrap(),
        TextMatch::Ordered
    );
    assert_eq!(marker.reads(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_query_that_compares_no_text_never_reads_the_marker() {
    let (switch, marker) = (TextSwitch::default(), Marker::default());
    let keyword = FilterExpr::Compare {
        field: FieldRef::Custom {
            name: "Team".to_owned(),
            attr_id: AttrId(3),
            attr_type: SearchAttrType::Keyword,
        },
        op: CompareOp::Eq,
        value: FilterValue::String("hello".to_owned()),
    };
    for filter in [
        CompiledFilter::default(),
        filter(keyword.clone()),
        filter(not(FilterExpr::IsNull { field: notes() })),
    ] {
        switch.choose(&filter, marker.read()).await.unwrap();
        advance(Duration::from_secs(10)).await;
    }
    assert_eq!(marker.reads(), 0);
    let nested = filter(FilterExpr::And(
        Box::new(keyword),
        Box::new(not(compare(CompareOp::Ne, "hello"))),
    ));
    switch.choose(&nested, marker.read()).await.unwrap();
    assert_eq!(marker.reads(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_failed_read_fails_its_query_and_is_not_remembered() {
    let (switch, marker) = (TextSwitch::default(), Marker::default());
    let text = filter(compare(CompareOp::Eq, "hello"));
    let error = switch
        .choose(&text, async { bail!("the store is away") })
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "the store is away");
    // No time passes. The next query must read for itself.
    marker.complete.store(true, Ordering::SeqCst);
    assert_eq!(
        switch.choose(&text, marker.read()).await.unwrap(),
        TextMatch::Ordered
    );
}

#[tokio::test(start_paused = true)]
async fn the_marker_and_the_rows_share_one_read_budget() {
    for (marker_refusals, row_refusals, expected) in [(1, 0, 2), (5, 0, 5), (2, 3, 5)] {
        let switch = TextSwitch::default();
        let text = filter(compare(CompareOp::Eq, "hello"));
        let attempts = Counter::new(0);
        let refused = || {
            tokeira_storage::test_hooks::repository::backend_fault::<bool>(
                tokeira_storage::test_hooks::StoreFault::SerializationConflict,
            )
        };
        let rows = Counter::new(0);
        let result = read_with_text(
            &switch,
            &text,
            || async {
                attempts.set(attempts.get() + 1);
                if attempts.get() <= marker_refusals {
                    refused()
                } else {
                    Ok(true)
                }
            },
            |_| async {
                rows.set(rows.get() + 1);
                if rows.get() <= row_refusals {
                    refused()
                } else {
                    Ok(true)
                }
            },
        )
        .await;
        assert_eq!(rows.get(), expected - marker_refusals);
        assert_eq!(attempts.get(), (marker_refusals + 1).min(expected));
        if expected == READ_ATTEMPTS {
            assert!(tokeira_storage::ConflictsExhausted::in_chain(
                &result.unwrap_err()
            ));
        } else {
            assert!(result.unwrap());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_older_read_that_answers_last_does_not_undo_the_change() {
    let (switch, marker) = (TextSwitch::default(), Marker::default());
    marker.complete.store(true, Ordering::SeqCst);
    let text = filter(compare(CompareOp::Eq, "hello"));
    let (answer, answered) = oneshot::channel();
    let polled = Counter::new(false);
    let slow = switch.choose(&text, async {
        polled.set(true);
        Ok(answered.await?)
    });
    let fast = async {
        assert!(polled.get(), "the slow read began first");
        let chosen = switch.choose(&text, marker.read()).await;
        answer.send(false).unwrap();
        chosen
    };
    let (slow, fast) = tokio::join!(biased; slow, fast);
    assert_eq!(fast.unwrap(), TextMatch::Ordered);
    assert_eq!(slow.unwrap(), TextMatch::Ordered);
    assert_eq!(
        switch.choose(&text, marker.read()).await.unwrap(),
        TextMatch::Ordered
    );
    assert_eq!(marker.reads(), 1);
}

// 0.9.1 returns a run without the attribute for `!=` and v1.32.0 doesn't. The query
// alone can't tell, so the answer changes with the marker.
#[tokio::test(start_paused = true)]
async fn unequal_stops_matching_a_run_without_the_attribute_at_the_change() {
    let (switch, marker) = (TextSwitch::default(), Marker::default());
    let absent = current_cells(None);
    let other = current_cells(Some("something else"));
    for expr in [
        compare(CompareOp::Ne, "hello"),
        not(compare(CompareOp::Eq, "hello")),
        compare(CompareOp::Ne, "hello world"),
    ] {
        let text = switch
            .choose(&filter(expr.clone()), marker.read())
            .await
            .unwrap();
        assert!(returns(&expr, text, &absent), "{expr:?}");
        assert!(returns(&expr, text, &other), "{expr:?}");
    }
    marker.complete.store(true, Ordering::SeqCst);
    advance(Duration::from_secs(2)).await;
    for expr in [
        compare(CompareOp::Ne, "hello"),
        not(compare(CompareOp::Eq, "hello")),
        compare(CompareOp::Ne, "hello world"),
    ] {
        let text = switch
            .choose(&filter(expr.clone()), marker.read())
            .await
            .unwrap();
        assert!(!returns(&expr, text, &absent), "{expr:?}");
        assert!(returns(&expr, text, &other), "{expr:?}");
    }
}

#[cfg(feature = "dsql-integration")]
mod live {
    use anyhow::ensure;

    use super::*;
    use crate::dsql_store::bounded_apply_tests::Live;

    /// The clause 0.9.1 compiles (`v0.9.1:crates/tokeira-projection/src/dsql_store.rs`,
    /// the functions that [`previous::matches`] names), its binds written in place.
    /// Every word is ASCII letters and digits, so none needs quoting.
    fn previous_clause(expr: &FilterExpr, attr: i64) -> String {
        let of_run = format!(
            "NOT EXISTS (SELECT 1 FROM execution_visibility_attr_cell idx WHERE {CELL_AT_ROW_VERSION} AND idx.attr_id = {attr}"
        );
        match expr {
            FilterExpr::And(lhs, rhs) => format!(
                "({} AND {})",
                previous_clause(lhs, attr),
                previous_clause(rhs, attr)
            ),
            FilterExpr::Or(lhs, rhs) => format!(
                "({} OR {})",
                previous_clause(lhs, attr),
                previous_clause(rhs, attr)
            ),
            FilterExpr::Not(expr) => format!("NOT ({})", previous_clause(expr, attr)),
            FilterExpr::IsNull { .. } => format!("{of_run})"),
            FilterExpr::Compare { op, value, .. } => {
                let FilterValue::String(literal) = value else {
                    unreachable!("the cases compare strings")
                };
                let words: Vec<_> = previous::words(literal).into_iter().collect();
                match (words.as_slice(), op) {
                    ([word], CompareOp::Ne) => {
                        format!("{of_run} AND idx.attr_type = 6 AND idx.text_token = '{word}')")
                    }
                    ([word], _) => format!(
                        "(run_key, authority_epoch, source_transition_seq) IN (SELECT run_key, authority_epoch, source_transition_seq FROM execution_visibility_attr_cell WHERE namespace_id = $1 AND attr_id = {attr} AND attr_type = 6 AND text_token = '{word}')"
                    ),
                    (_, CompareOp::Ne) => "TRUE".to_owned(),
                    _ => "FALSE".to_owned(),
                }
            }
            other => unreachable!("the cases have no {other:?}"),
        }
    }

    #[tokio::test]
    async fn dsql_text_matches_as_the_previous_release_over_the_same_rows() -> Result<()> {
        let Some(live) = Live::connect().await? else {
            return Ok(());
        };
        let checked = check(&live).await;
        live.finish().await?;
        checked
    }

    async fn check(live: &Live) -> Result<()> {
        let attrs = live.register_text("Notes", 1).await?;
        let (name, descriptor) = &attrs[0];
        let attr = i64_from_u64(descriptor.attr_id.0, "search attribute id")?;
        let values = [
            None,
            Some(""),
            Some("!"),
            Some("東京"),
            Some("Hello world"),
            Some("hello hello"),
            Some("café"),
            Some("say hello, world"),
        ];
        let mut runs: Vec<(RunKey, Cells)> = Vec::new();
        for value in values {
            for previous_release in [false, true] {
                let key = RunKey(Uuid::new_v4());
                let attributes = value
                    .map(|text| (name.clone(), SearchAttrValue::Text(text.to_owned())))
                    .into_iter()
                    .collect();
                live.visibility
                    .apply(&live.image(key, 1, attributes), 0)
                    .await?;
                if previous_release {
                    // 0.9.1 writes neither the ordered words nor a row for a value
                    // without a word.
                    sqlx::query(
                        "DELETE FROM execution_visibility_attr_cell
                         WHERE namespace_id = $1 AND run_key = $2
                           AND (value_discriminator = '~u1' OR text_token IS NULL)",
                    )
                    .bind(live.namespace_id.0)
                    .bind(key.0)
                    .execute(&live.pool)
                    .await?;
                }
                let cells = if previous_release {
                    previous::cells(value)
                } else {
                    current_cells(value)
                };
                runs.push((key, cells));
            }
        }
        for expr in cases(name, descriptor.attr_id) {
            let page = PageBounds {
                limit: 100,
                after: None,
            };
            let previous = format!(
                "SELECT run_key FROM execution_visibility_current WHERE namespace_id = $1 AND lifecycle_state <> 2 AND {}",
                previous_clause(&expr, attr)
            );
            // SQL safety: the clause holds fixed identifiers, an integer and ASCII words.
            let mut expected: Vec<Uuid> = sqlx::query_scalar(AssertSqlSafe(previous))
                .bind(live.namespace_id.0)
                .fetch_all(&live.pool)
                .await?;
            expected.sort_unstable();
            let mut modelled: Vec<_> = runs
                .iter()
                .filter(|(_, cells)| previous::matches(&expr, cells))
                .map(|(key, _)| key.0)
                .collect();
            modelled.sort_unstable();
            ensure!(expected == modelled, "the frozen copy differs on {expr:?}");
            for text in [TextMatch::OneWord, TextMatch::Ordered] {
                let filter = filter(expr.clone());
                let mut tx = live.pool.begin().await?;
                let (_, rows) = list_rows(
                    &mut tx,
                    live.namespace_id,
                    &filter,
                    text,
                    SortOrder::Default,
                    &page,
                )
                .await?;
                let (sql, values) = count_sql(&filter, text)?;
                // SQL safety: the compiler's own output, as in `count_without_group`.
                let count: i64 = bind_sql_values(
                    sqlx::query(AssertSqlSafe(sql)).bind(live.namespace_id.0),
                    &values,
                )
                .fetch_one(&mut *tx)
                .await?
                .try_get("total_count")?;
                tx.commit().await?;
                let mut found: Vec<Uuid> = rows
                    .iter()
                    .map(|row| row.try_get("run_key"))
                    .collect::<Result<_, _>>()?;
                found.sort_unstable();
                let mut read: Vec<_> = runs
                    .iter()
                    .filter(|(_, cells)| returns(&renamed(&expr), text, cells))
                    .map(|(key, _)| key.0)
                    .collect();
                read.sort_unstable();
                ensure!(found == read, "{text:?} differs from its SQL on {expr:?}");
                ensure!(count == i64::try_from(found.len())?, "{text:?} on {expr:?}");
                ensure!(
                    text == TextMatch::Ordered || found == expected,
                    "0.9.1 answers {expr:?} otherwise"
                );
            }
        }
        Ok(())
    }

    fn on(expr: FilterExpr, field: &FieldRef) -> FilterExpr {
        let on = |expr: Box<FilterExpr>| Box::new(on(*expr, field));
        match expr {
            FilterExpr::And(lhs, rhs) => FilterExpr::And(on(lhs), on(rhs)),
            FilterExpr::Or(lhs, rhs) => FilterExpr::Or(on(lhs), on(rhs)),
            FilterExpr::Not(expr) => FilterExpr::Not(on(expr)),
            FilterExpr::IsNull { .. } => FilterExpr::IsNull {
                field: field.clone(),
            },
            FilterExpr::Compare { op, value, .. } => FilterExpr::Compare {
                field: field.clone(),
                op,
                value,
            },
            other => unreachable!("the cases have no {other:?}"),
        }
    }

    /// The same expression on the fixed attribute that [`Reader`] checks.
    fn renamed(expr: &FilterExpr) -> FilterExpr {
        on(expr.clone(), &notes())
    }

    fn cases(name: &str, attr_id: AttrId) -> Vec<FilterExpr> {
        let field = FieldRef::Custom {
            name: name.to_owned(),
            attr_id,
            attr_type: SearchAttrType::Text,
        };
        let mut cases = vec![FilterExpr::IsNull { field: notes() }];
        for literal in ["hello", "WORLD", "hello world", "caf", "café", "東京", "!"] {
            for op in [CompareOp::Eq, CompareOp::Ne] {
                cases.push(compare(op, literal));
            }
        }
        cases.extend([
            FilterExpr::And(
                Box::new(compare(CompareOp::Eq, "hello")),
                Box::new(compare(CompareOp::Ne, "world")),
            ),
            FilterExpr::Or(
                Box::new(compare(CompareOp::Eq, "caf")),
                Box::new(FilterExpr::IsNull { field: notes() }),
            ),
        ]);
        let negated: Vec<_> = cases.iter().cloned().map(not).collect();
        cases.extend(negated);
        cases.into_iter().map(|expr| on(expr, &field)).collect()
    }
}
