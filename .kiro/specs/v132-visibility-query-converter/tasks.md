# Implementation Plan

The work lands as two reviewable PRs on `compat/temporal-1.32`, in order, after this
spec is approved. Every task cites the requirements it implements; every design property
has a required property-based test task. Corpus checkpoints run the named suites on
`tokeira/conformance-v1.32.0` three times against `tokeirad` built with
`--features conformance`.

- [x] 1. Group 1 — the parser and the converter rules
  - [x] 1.1 Confirm the division is stored
    - Show, with a projection test, that a start request's `TemporalNamespaceDivision`
      lands as a predefined `Keyword` attribute row readable by `resolve_attr`. If it
      does not, stop and report: storing it is a storage change outside this spec.
    - DONE. `a_start_requests_division_is_stored_and_queryable` pins the seeded predefined
      `Keyword` descriptor and a start's division read back by equality and `IS NULL`.
    - _Requirements: 8.1_
  - [x] 1.2 `query_parser.rs`: tokenizer and recursive-descent parser
    - The grammar of requirements Requirement 2; `<>` read as `!=`; keywords
      case-insensitive; backquoted names; single- and double-quoted strings; signed
      numbers; `GROUP BY`, `ORDER BY` and `LIMIT` clauses; function calls kept as a
      node so the compiler refuses them; nesting bounded at sqlparser's level with its
      text; malformed input refused with the `syntax error at position <n> near
      '<token>'` shape counted over the prefixed statement.
    - DONE. `crates/tokeira-projection/src/query_parser.rs`; its unit tests pin precedence,
      `<>`, quoting and escapes, sign folding, clause order, the error position over the
      prefixed statement and the 200-level nesting bound.
      `lexical_forms_are_accepted_and_refused_as_sqlparser_does` pins comments, `&&` and
      `||`, reserved words, name characters, blanks and the token a refusal names
      against `sqlparser.Parse`'s answers.
    - _Requirements: 2.1–2.8_
  - [x] 1.3 Property test: Property 1 — the converter is total and refusals have one shape
    - Generators: arbitrary strings, token soups from the grammar's alphabet, and
      parentheses nested past the bound.
    - Tag: `// Feature: v132-visibility-query-converter, Property 1: the converter is total and refusals have one shape`
    - DONE. `prop_converter_is_total_and_refusals_have_one_shape`.
    - _Requirements: 1.2, 1.4, 2.4_
  - [x] 1.4 `compile_query` with `QuerySurface` and `CompiledQuery`
    - Replace `compile_filter`'s splitter with the parser; the stage order of
      requirements Requirement 1.5; within a comparison, field then value then
      operator; `InvalidVisibilityQuery` keeps refusals apart from registry
      unavailability.
    - DONE. `compile_query` in `crates/tokeira-projection/src/filter/query.rs`; field names
      resolve before the walk so registry faults stay `AttributeLookupError`;
      `refusal_texts_match_the_v1_32_0_examples` pins the stage order example.
    - _Requirements: 1.1, 1.5_
  - [x] 1.5 Field resolution per surface
    - The five-step order; activity aliases taken from the activity archetype's
      registered mapper and offered only on `QuerySurface::Activity`; `ScheduleId` and
      `TemporalScheduleId` → `WorkflowId` with the value unchanged; `archetype` and the
      division → archetype-column mapping only on `QuerySurface::Component`; the
      `invalid search attribute: <name>` refusal.
    - DONE. `activity_and_component_surfaces_keep_their_own_names` and
      `accepted_forms_compile_to_the_stored_meaning` pin the aliases, `ScheduleId` and the
      component reading.
    - _Requirements: 3.1–3.5, 9.1_
  - [x] 1.6 Property test: Property 4 — resolution order
    - Tag: `// Feature: v132-visibility-query-converter, Property 4: resolution order`
    - DONE. `prop_resolution_order`.
    - _Requirements: 3.1–3.5, 9.1_
  - [x] 1.7 Operators by type
    - The operator table; the upper-cased operator refusal; `BETWEEN`/`NOT BETWEEN`
      type check; `STARTS_WITH` literal-string check; `KeywordList` `IN` tuple check.
    - DONE. `refusal_texts_match_the_v1_32_0_examples` pins the operator, range and
      `STARTS_WITH` texts.
    - _Requirements: 4.1–4.5_
  - [x] 1.8 Property test: Property 2 — operator acceptance matches the type table
    - Reference model: the table transcribed from `converter.go:93-136 @ v1.32.0`.
    - Tag: `// Feature: v132-visibility-query-converter, Property 2: operator acceptance matches the type table`
    - DONE. `prop_operator_acceptance_matches_the_type_table`.
    - _Requirements: 4.1–4.3_
  - [x] 1.9 Values and coercion
    - `validateValueType`'s rules with Go `%#v` and type names in the refusal; unquoted
      words refused as right-side column names; signs on numbers only; `Int`/`Double`
      cross-kind values; `ExecutionStatus` short name, full name or number compiled to
      the short name; `ExecutionDuration` integer or duration string (`ns us µs ms s m
      h d`, signed, fractional, `hh:mm:ss`) compiled to nanoseconds; empty `Text`
      refused; every `IN` item and both `BETWEEN` ends checked.
    - DONE. `refusal_texts_match_the_v1_32_0_examples`,
      `accepted_forms_compile_to_the_stored_meaning`,
      `execution_duration_strings_match_the_oracle` and
      `cross_kind_numbers_match_their_numeric_equals`.
    - _Requirements: 5.1–5.10_
  - [x] 1.10 Property test: Property 3 — value typing matches `validateValueType`
    - Reference model written from `converter.go:518-790 @ v1.32.0` and
      `query/util.go:137-151 @ v1.32.0`; the duration oracle is a table of strings
      with their `1.32.0` nanosecond values.
    - Tag: `// Feature: v132-visibility-query-converter, Property 3: value typing matches validateValueType`
    - DONE. `prop_value_typing_matches_validate_value_type`, with the duration oracle in
      `execution_duration_strings_match_the_oracle`.
    - _Requirements: 5.1–5.10_
  - [x] 1.11 Three-valued negation in both stores
    - Both stores move to SQL's three-valued logic. The in-memory evaluator
      (`crates/tokeira-projection/src/memory.rs:570,601-607`) evaluates to
      true / false / unknown and returns only true. The DSQL compiler stops wrapping a
      two-valued match in `NOT (…)` (`dsql_store.rs:1455`) and stops compiling
      `KeywordList`/`Text` `!=` as `NOT EXISTS` (`dsql_store.rs:1579-1587`). One
      way that gives SQL's answer: push each `NOT` down to the comparisons
      (De Morgan), and let a negated comparison also require the field to be present.
    - This changes answers Tokeira gives today to queries it already accepts: `NOT
      STARTS_WITH` on a custom attribute, `!=` on `KeywordList` and `Text`, and `NOT`
      over nullable system columns in the in-memory store no longer return runs that
      lack the field. The group's PR carries a `fixed` changelog fragment that says so.
    - DONE. The in-memory evaluator returns true / false / unknown; the DSQL compiler pushes
      `NOT` down to the comparisons and compiles each negated comparison inside the
      attribute's cells. `negation_never_returns_a_run_without_the_field`,
      `negated_comparisons_require_the_field_and_never_negate_a_two_valued_match`,
      `negated_system_comparisons_stay_null_aware_columns` and
      `not_is_pushed_through_and_and_or` pin it.
    - _Requirements: 4.6_
  - [x] 1.12 Property test: Property 8 — three-valued negation
    - Differential: DSQL-compiled predicate vs in-memory evaluator vs a three-valued
      reference, over generated rows with absent fields.
    - Tag: `// Feature: v132-visibility-query-converter, Property 8: three-valued negation`
    - DONE. `prop_three_valued_negation_in_memory` (in-memory store against the reference),
      `prop_three_valued_negation_compiles_without_two_valued_not` (DSQL SQL), and the
      live-cluster differentials
      `negated_comparisons_answer_as_the_in_memory_store_does` and
      `a_workflows_tokenless_text_is_a_value_negation_returns` behind
      `dsql-integration`. A workflow's `Text` with no tokens (such as `""`) keeps a
      value and a cell no token matches, so `TextField != 'a'` returns it as
      `1.32.0`'s empty `tsvector` does; pinned by
      `a_workflows_tokenless_text_keeps_a_value_no_token_can_match`.
    - _Requirements: 4.6_
  - [x] 1.13 Refusal texts reach the wire
    - `InvalidVisibilityQuery` displays `invalid query: {0}`; the edge's `BadRequest`
      mapping is unchanged; `ComponentQueryError::InvalidQuery` carries the new text.
    - DONE. `visibility_query_refusal_reaches_the_wire_with_the_invalid_query_prefix` in
      `crates/tokeira-edge/src/errors.rs`. `ComponentQueryError::InvalidQuery` displays
      its text as is, `invalid query: …`, with no second prefix; pinned in
      `component_query/tests.rs`.
    - _Requirements: 1.2, 9.2_
  - [x] 1.14 Property test: Property 7 — refusal precedence
    - Tag: `// Feature: v132-visibility-query-converter, Property 7: refusal precedence`
    - DONE. `prop_refusal_precedence`.
    - _Requirements: 1.5, 7.1–7.3_
  - [x] 1.15 Checkpoint: crate tests and clippy green for `tokeira-projection` and
    `tokeira-edge`; `TestWorkflowVisibilityTestSuite` and
    `TestWorkflowAliasSearchAttributeTestSuite` clean three times; Ledger rows 4.23 and
    4.26 updated.
    - DONE. The bar passed on Linux (rustfmt check; all `--locked`: `cargo lint` with
      no warnings, which covers clippy for `tokeira-projection` and `tokeira-edge`,
      `cargo check --workspace`, nextest 5,680 passed and 11 skipped, doctests, rustdoc
      with `-D warnings`). Three fresh-process runs each against `tokeirad` built with
      `--features conformance`: `TestWorkflowVisibilityTestSuite` 1 / 0 / 0 and
      `TestWorkflowAliasSearchAttributeTestSuite` 2 / 0 / 0, both clean and unchanged
      from the recorded `1.32.0` run. Ledger rows under "Query converter checkpoint" in
      `docs/readiness/conformance.md`; rows 4.23 and 4.26 link to it.
    - _Requirements: 12.1_

- [ ] 2. Group 2 — `GROUP BY`, `ORDER BY` and the division
  - [ ] 2.1 `GROUP BY` and `ORDER BY` in the converter
    - Single-field check; allowlist `ExecutionStatus`, `TemporalNamespaceDivision`,
      `TemporalLowCardinalityKeyword*`; refusal naming the field as written; `ORDER BY`
      resolved, `Text` refused, then the clause refused; List and Scan validate and
      ignore the group.
    - _Requirements: 6.1–6.4, 6.8, 7.1–7.4_
  - [ ] 2.2 Remove the edge's `GROUP BY` parsing
    - Delete `split_count_group_by`; pass the query unchanged from
      `count_request_to_edge` and `count_activity_request_to_edge`; drop `group_by` from
      the projection count requests; delete `parse_group_by`.
    - _Requirements: 6.9_
  - [ ] 2.3 The default division condition
    - Conjoin `TemporalNamespaceDivision IS NULL` on the workflow surface when the
      query names no division; the activity surface compares a division against the
      archetype id written in decimal; forced scopes unchanged. Answer the unfiltered
      workflow `GROUP BY ExecutionStatus` count as the rollup minus the grouped count
      of runs with a division (design, "Query service"); measure on DSQL the list and
      count paths with the condition present, and report the numbers in the PR.
    - Fallback, decided by the owner at review of this group's PR from the measured
      numbers: if the absence test's cost on the DSQL list path is material, take the
      narrower reading instead. Keep the stored division attribute and `GROUP BY
      TemporalNamespaceDivision`, drop the `IS NULL` default and the rollup
      subtraction, amend Requirement 8 and Property 5 to match, and record as a
      difference that remains that a run started with a caller-set division appears
      in queries that do not name the division. The corpus passes either way.
    - _Requirements: 1.3, 8.1–8.6_
  - [ ] 2.4 Property test: Property 5 — the default division condition
    - Tag: `// Feature: v132-visibility-query-converter, Property 5: the default division condition`
    - _Requirements: 8.1–8.4, 1.3_
  - [ ] 2.5 Grouped counts
    - Division groups bucket absent values under `""`; status groups ordered by number,
      other groups by value in byte order; `count` is the sum of the groups.
    - _Requirements: 6.5–6.7_
  - [ ] 2.6 Property test: Property 6 — grouped counts
    - Tag: `// Feature: v132-visibility-query-converter, Property 6: grouped counts`
    - _Requirements: 6.1–6.7_
  - [ ] 2.7 Configuration record
    - Record the switch's flip to `true` in
      `docs/conformance/v1.32.0/tokeira-configuration.md` with its `1.32.0` citation;
      the classification row stays a pinned behavioural constant with no override.
    - _Requirements: 10.1, 10.2, 12.3_
  - [ ] 2.8 Checkpoint: crate tests and clippy green; `TestAdvancedVisibilitySuite` and
    `TestAdvancedVisibilitySuiteLegacy` clean three times, the legacy entrypoint
    running with its converter override labelled as not honoured;
    `TestWorkflowVisibilityTestSuite` and `TestWorkflowAliasSearchAttributeTestSuite`
    still clean; Ledger row 4.24 updated; the batch `…/VisibilityQuery` leaves and
    `TestScheduleCountsVisibility`, `TestScheduleNextActionTimeVisibility` re-run once
    with outcomes reported to their owning specs.
    - _Requirements: 11.1–11.3, 12.1, 12.2_
