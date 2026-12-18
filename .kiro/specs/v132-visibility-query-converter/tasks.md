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

- [x] 2. Group 2 — `GROUP BY`, `ORDER BY` and the division
  - [x] 2.1 `GROUP BY` and `ORDER BY` in the converter
    - Single-field check; allowlist `ExecutionStatus`, `TemporalNamespaceDivision`,
      `TemporalLowCardinalityKeyword*`; refusal naming the field as written; `ORDER BY`
      resolved, `Text` refused, then the clause refused; List and Scan validate and
      ignore the group.
    - DONE. `refusal_texts_match_the_v1_32_0_examples` and `prop_refusal_precedence`
      pin clause validation. `workflow_pages_put_open_runs_first_and_break_ties_by_run_id`
      and `workflow_cursor_seeks_past_tied_open_and_closed_runs` pin listing and pagination.
    - _Requirements: 6.1–6.4, 6.8, 7.1–7.4_
  - [x] 2.2 Remove the edge's `GROUP BY` parsing
    - Delete `split_count_group_by`; pass the query unchanged from
      `count_request_to_edge` and `count_activity_request_to_edge`; drop `group_by` from
      the projection count requests; delete `parse_group_by`.
    - DONE. `count_requests_preserve_the_whole_query` covers both translations,
      including a quoted `GROUP BY`. `count_workflows_supports_total_and_grouping`
      exercises the converter's field through the query service.
    - _Requirements: 6.9_
  - [x] 2.3 The default division condition
    - Conjoin `TemporalNamespaceDivision IS NULL` on the workflow surface when the
      query names no division; the activity surface compares a division against the
      archetype id written in decimal; forced scopes unchanged. Answer the unfiltered
      workflow `GROUP BY ExecutionStatus` count as the rollup minus the grouped count
      of runs with a division (design, "Query service"); measure on DSQL the list and
      count paths with the condition present, and report the numbers in the PR.
    - On DSQL with 8,000 runs and three keyword attributes per run, adding the
      condition costs 2–4% on a list and 9–12% on a count. The status count also
      subtracts runs with a division from each status total. Its extra cost grows
      from 21% with no divided runs to 73% with 80. The full rule stands.
    - DONE. `workflow_division_sql_uses_only_the_current_version`,
      `status_counts_subtract_divided_runs_and_use_api_names` and
      `activity_division_is_the_decimal_archetype_keyword` pin the full rule.
      The ignored `measure_workflow_division_queries` reports DSQL timings and plans
      with and without the condition.
    - _Requirements: 1.3, 8.1–8.6_
  - [x] 2.4 Property test: Property 5 — the default division condition
    - Tag: `// Feature: v132-visibility-query-converter, Property 5: the default division condition`
    - DONE. `prop_default_division_condition` compares lists and counts against
      the expected workflow set in a namespace shared with an activity.
    - _Requirements: 8.1–8.4, 1.3_
  - [x] 2.5 Grouped counts
    - Division groups keep a missing division apart from `""`, print it as `""` and put
      it last; status groups ordered by number, other groups by value in byte order;
      `count` is the sum of the groups.
    - DONE. `status_counts_subtract_divided_runs_and_use_api_names` and
      `dsql_status_counts_exclude_divided_and_deleted_runs` keep the missing division
      last and separate from `""`. `workflow_count_preserves_the_empty_division_keyword`
      pins the Keyword payload.
    - _Requirements: 6.5–6.7_
  - [x] 2.6 Property test: Property 6 — grouped counts
    - Tag: `// Feature: v132-visibility-query-converter, Property 6: grouped counts`
    - DONE. `prop_grouped_counts` partitions runs by the optional division, including
      a stored `""`, and checks order, counts, totals and exact refusals.
    - _Requirements: 6.1–6.7_
  - [x] 2.7 Configuration record
    - Record the switch's flip to `true` in
      `docs/conformance/v1.32.0/tokeira-configuration.md` with its `1.32.0` citation;
      the classification row stays a pinned behavioural constant with no override.
    - DONE. The configuration record cites `common/dynamicconfig/constants.go:96-101
      @ v1.32.0`. The ledger covered by `classification_ledger_exactness` pins
      `true` with no override.
    - _Requirements: 10.1, 10.2, 12.3_
  - [x] 2.8 Page tokens
    - Every list the stores answer, workflow and activity, in DSQL and in memory,
      returns a next-page token when the page holds page-size executions; the call with
      that token returns an empty page and no token.
    - A token that does not decode, or that was issued for another list order, is
      refused with `INVALID_ARGUMENT` (design, "Data Models"); a changelog fragment
      tells operators that a listing paged across the upgrade restarts from its first
      page.
    - The closed-list status filter writes the status name the converter reads
      (`Canceled`).
    - DONE. `dsql_workflow_pages_cover_tied_open_and_closed_runs` covers full pages
      and the empty last read. `lists_reject_malformed_and_wrong_order_tokens` and
      `visibility_page_token_refusal_tells_the_client_to_restart` pin the refusal.
      `legacy_closed_visibility_maps_status_filter_to_closed_query` pins `Canceled`.
    - _Requirements: 5.8, 7.5_
  - [x] 2.9 Property test: Property 9 — pages cover the list once
    - Tag: `// Feature: v132-visibility-query-converter, Property 9: pages cover the list once`
    - DONE. `prop_pages_cover_the_list_once` follows workflow and activity pages
      in memory, checking every row in order and a token exactly on full pages.
    - _Requirements: 7.4, 7.5_
  - [x] 2.10 Default page size
    - `ListWorkflowExecutions` with a page size of zero, below zero or above the
      maximum lists with the maximum page size, read from the same setting the
      activity list uses; a test lists 3 runs with no page size and gets all 3 in
      one page with no token.
    - DONE. `workflow_list_without_page_size_returns_three_runs_and_no_token` checks
      the response. `visibility_list_page_size_defaults_and_caps_at_the_maximum` and
      `visibility_list_page_size_reads_conformance_override_live` check both endpoints.
    - _Requirements: 7.6_
  - [x] 2.11 Derive the division's attribute id
    - Workflow-surface queries add the default division condition and the
      status-count subtraction from the derived id, with no registry read; a test
      pins that compiling a query that names no attribute reads no registry.
    - DONE. `workflow_defaults_compile_without_registry_reads` counts store calls.
      `default_lists_and_counts_agree_before_and_after_division_registration`
      checks lists, totals and status counts with and without a registered division.
    - _Requirements: 8.1_
  - [x] 2.12 Checkpoint: crate tests and clippy green; the `dsql-integration` tests of
    `tokeira-projection` green against an ephemeral DSQL cluster; `TestAdvancedVisibilitySuite` and
    `TestAdvancedVisibilitySuiteLegacy` clean three times, the legacy entrypoint
    running with its converter override labelled as not honoured;
    `TestWorkflowVisibilityTestSuite` and `TestWorkflowAliasSearchAttributeTestSuite`
    still clean; Ledger row 4.24 updated; the batch `…/VisibilityQuery` leaves and
    `TestScheduleCountsVisibility`, `TestScheduleNextActionTimeVisibility` re-run once
    with outcomes reported to their owning specs.
    - DONE. The grouping change passed the crate tests and Clippy for
      `tokeira-projection` and `tokeira-edge` (`cargo lint` without warnings,
      workspace nextest 5,709 passed and 11 skipped). All 190 projection
      tests with `dsql-integration` passed on each of two ephemeral DSQL
      clusters, including `dsql_cancelled_visibility_start_preserves_next_write`.
    - On `52a5b45e` with fork `af21f04b`, each of three runs gave 21 / 0 / 1
      for each advanced entrypoint, 1 / 0 / 0 for workflow visibility and
      2 / 0 / 0 for aliases. Only the Elasticsearch order test skipped.
      The harness labelled the legacy `false` override
      `TOKEIRA_CONFIG_TEST_UNHONOURED` on all 22 tests each time.
      Ledger rows 4.23, 4.24 and 4.26 link to the
      [query converter checkpoint](../../../docs/readiness/conformance.md#query-converter-after-the-merge-of-main).
    - [Workflow batches](../v132-batch-operations-and-workers/tasks.md) record
      all six public query cases passing and the separate, internal AdminService
      query case failing. [Standalone activities](../v132-standalone-activities/tasks.md)
      record the registry exclusions. [Schedules](../v132-lifecycle-fidelity/tasks.md)
      record one pass each for the counts and next-action filters.
    - _Requirements: 11.1–11.3, 12.1, 12.2_

- [x] 3. Match SQL parsing, execution errors and indexed comparisons
  - [x] 3.1 Distinguish syntax failures from conversion failures.
    - DONE. `unsupported_sql_preserves_the_node_and_its_position` checks the
      SQL node, clause handling and error position. `sql_literals_keep_the_parser_value_and_error_spelling`
      checks bind variables, numeric literals and malformed input.
      `unsupported_expressions_share_the_nesting_limit` checks both sides of the bound.
    - _Requirements: 13.1–13.5_
  - [x] 3.2 Report scalar tuple errors after conversion.
    - DONE. `scalar_tuple_does_not_mask_conversion_failures` checks precedence.
      Workflow and activity tests check operation names. The edge test
      `visibility_sql_execution_failure_reaches_the_wire_unchanged` checks the
      status and message.
    - _Requirements: 13.6–13.7_
  - [x] 3.3 Check Text and KeywordList matching in both stores.
    - DONE. `text_comparison_matches_any_phrase_and_negates_the_entire_match`
      checks both SQL polarities. `text_literal_probes_match_in_memory_and_in_framed_patterns`
      covers NUL in a stored value and a query, other control characters,
      quotes and wordless literals. The live List and
      Count cases include a late match in 70,000 alternatives.
    - DONE. `text_treats_raw_and_escaped_nul_as_word_separators` checks both
      operators, a wordless literal and a literal backslash. List and Count
      check both stores with raw and escaped NUL.
    - _Requirements: 4.6, 13.8–13.9_
  - [x] 3.4 Property test for Text comparisons.
    - DONE. `prop_text_matches_any_query_term` checks consecutive phrases,
      duplicate words, whole-match negation and absence.
    - _Requirements: 4.6, 13.8_

  - [x] 3.5 Keep SQL parsing and conversion within the worker stack.
    - DONE. `deepest_expressions_fit_a_small_debug_stack` and
      `deeply_nested_visibility_queries_convert_on_a_small_stack` exercise
      the nesting bound. `case_bodies_preserve_syntax_and_enclosing_nesting`
      checks nested CASE syntax. The converter tests cover qualified stars,
      COLLATE, INTERVAL, CAST and subqueries with joins, derived tables,
      UNION and FOR UPDATE.
    - _Requirements: 13.1, 13.4, 13.13_
  - [x] 3.6 Match PostgreSQL record comparisons and error ordering.
    - DONE. `postgres_tuple_errors_name_the_physical_column_and_operator`
      checks pgx messages. `keyword_list_records_cannot_match_strings_and_preserve_unknown`
      checks containment. `lists_convert_before_decoding_then_execute` and
      `component_queries_separate_conversion_cursor_and_sql_failures`
      cover token precedence and the embedder's store error.
    - _Requirements: 13.6–13.7, 13.9–13.11_
  - [x] 3.7 Keep membership parameter counts independent of list length.
    - DONE. `large_memberships_bind_the_candidates_that_match_in_memory`
      checks 70,000 terms against memory and SQLx encoding.
      `mixed_numeric_membership_preserves_exact_integers` checks mixed types.
    - _Requirements: 13.8–13.9, 13.12_
  - [x] 3.8 Match lock clauses, subquery forms, nesting and signed SQL diagnostics.
    - DONE. `locks_are_ignored_only_in_the_final_clause` covers both lock forms
      and the top-level UNION decision. `subquery_grammar_selects_the_converter_error`
      checks joins, hints, union arms, casts and extraction.
      `rejected_signs_quote_the_complete_sql_operand` checks both signs.
      `type_lengths_and_join_columns_do_not_consume_nesting` and the 1 MiB
      parser and conversion tests cover the nesting boundary.
    - _Requirements: 13.1, 13.4, 13.13–13.16_
  - [x] 3.9 Recognize subquery and identifier forms and quote rejected operands.
    - DONE. `subquery_grammar_selects_the_converter_error` covers UNION arms.
      `only_unquoted_keyword_names_and_dual_fold_case` checks each spelling.
      `rejected_signs_quote_the_complete_sql_operand` covers character sets,
      qualified functions, system variables, DEFAULT and SELECT NEXT.
      The parser shares one expression frame across both Boolean operators.
    - _Requirements: 3.5, 13.13, 13.15, 13.17–13.18_
  - [x] 3.10 Preserve SQL error status on workflow and activity visibility reads.
    - DONE. `keyword_nul_is_valid_for_lists_and_counts`
      checks both attribute types. `lists_convert_before_decoding_then_execute`
      checks precedence. The `visibility_reads_` tests exercise List, Count,
      Scan and archived List through gRPC. A failing store covers both
      activity reads, both grouped count paths, persistence limits and
      typed and unclassified registry failures. The batch list test checks
      capacity through the registry wrapper.
    - _Requirements: 13.7, 13.10, 13.19–13.20_
  - [x] 3.11 Check each IS operand and the complete signed expression.
    - DONE. `is_checks_the_immediate_operand_before_the_suffix` covers the
      node types. The sign tests include a comparison and repeated IS on
      DEFAULT. The runtime compares Go printability for every scalar.
    - _Requirements: 2.7–2.8, 13.15, 13.21_
  - [x] 3.12 Isolate failed applies from the rest of a partition.
    - DONE. [Projection passes](../projection-passes/tasks.md) covers timing,
      the failure threshold, a later correction, overflow and manual passes.
    - _Requirements: 13.22_
  - [x] 3.13 Check the original SQL statement depth after syntax validation.
    - DONE. Boundary tests cover both parser entry points, precedence,
      nested statements and deferred CASE bodies. `prop_refusal_precedence`
      combines depth failures with malformed syntax and conversion errors.
      Both stack tests exercise the parser on 1 MiB threads.
    - _Requirements: 1.5, 2.9, 13.13_
  - [x] 3.14 Check outer UNION arms and parenthesised COLLATE operands and
    preserve the batch parser's error text.
    - DONE. Tests cover both arms at the depth boundary, syntax precedence,
      the converter's COLLATE diagnostics and exact batch validation errors.
    - _Requirements: 2.4, 2.9–2.10, 13.4, 13.16_

  - [x] 3.15 Refuse NUL in incoming DSQL text and preserve query semantics.
    - DONE. The edge checks direct calls and nested starts, and each command
      is checked after the last check v1.32.0 makes on it. The history codec
      and replay test preserve accepted strings. Query tests cover absence,
      negation, mixed lists, batch selectors and DSQL parameters. Ordered
      comparisons and both range bounds preserve byte order. Tests check
      each SQL operator with its bound value, authorization before lookup,
      request checks before target lookup, the task match before the command
      order and a completion's own NUL text, the command order before any
      target, the declared command type, an earlier command's failure before
      a missing target, a recorded deleted target, target run IDs and signal
      names, run IDs in each form `Validate` takes with the frontend's or
      history's refusal, on standalone activity, operator, update poll,
      batch and `DescribeMutableState` calls, a first execution run ID
      compared as sent, a missing or
      closed run, an expired heartbeat, a query held under either token
      encoding, schedule aliases before stored text, command priorities, NUL
      after each command's last check, a NUL target or timer behind its
      limit or duplicate check, from the wire command through the kernel,
      size and limit checks before a NUL search value or a duplicate ID,
      queue text in errors, activity queues, one count per answer, one
      completion outcome per call, a forward with no answer, task failure
      and delivery of the replacement. An ignored live test checks the DSQL
      text restriction.
    - _Requirements: 13.20, 13.23–13.25_

  - [x] 3.16 Fail the workflow task for commands the run's state refuses.
    - DONE. A reused timer or activity ID, an empty timer ID, an activity
      cancel with no scheduled event ID or no pending activity, and a Nexus
      cancel of no pending operation or a second cancel fail the task with
      v1.32.0's cause and text, and the completion call answers
      `InvalidArgument`. A cancel of an operation whose finish is buffered
      records the request only. Kernel tests check each cause and text,
      the duplicate activity after its pending limit, and both Nexus
      cases. An edge test sends each command over the wire and checks the
      call's answer and the recorded failure.
    - _Requirements: 13.24, 13.26_

  - [x] 3.17 Act on the run a terminate, cancel, pause or unpause names.
    - DONE. The edge picks the named run, closed or not, or the current run
      when the ID is empty or a first execution run ID is sent, and passes
      that ID as sent. The kernel compares it after the closed-run check
      and, for a cancel, before the already-requested no-op. Kernel tests
      cover a match and a mismatch on an open and a closed run for both
      calls, an earlier cancel request and a run stored without a first
      run ID. Wire tests name an older, closed run by run ID and by first
      execution run ID, a run ID no run has, and the current chain's own
      first run ID, and check the current run is untouched until it is
      named. A wire test pauses and unpauses by run ID the same way.
      Describe and query of a run ID no run has give the same `NotFound`
      text as the other calls, and a wire test covers both.
    - _Requirements: 13.27_

  - [x] 3.18 Record a child start whose workflow ID a pending child holds.
    - DONE. The kernel records the initiated event, keeps the start out of
      the pending children, counts it toward the child limit and refuses a
      cancel of the ID for the rest of the batch, and records the
      `WORKFLOW_ALREADY_EXISTS` failure after the completion's other events,
      whatever the start's reuse policy. Replay and a reset's reapply match
      a child's events by initiated event ID and workflow ID. Replay waits
      for the holder's outcome before promoting another start for the ID.
      A reset reapplies a failure only to a pending child or an unanswered
      refusal in the prefix. It records `WORKFLOW_ALREADY_EXISTS` after
      scheduling the new task for each refusal still unanswered.
      `NONE` still reapplies child events. Excluding every type
      skips the tail and later runs but keeps eligible child events and
      options updates flushed when the reset terminates the base.
      Kernel tests cover two starts in one completion, the limit, the
      same-batch cancel, a completion that closes the run, a
      `TERMINATE_IF_RUNNING` start, a failure buffered beside an
      inline task with resets to that task and to the one before, replay of
      a child started again beside its holder's buffered outcome, a reset's
      reapply of each child event kind by initiated event, a failure from a
      later run of the chain, and two refused starts for one ID through
      the fork. Runtime tests cover `NONE`, buffered events with every type
      excluded, and stopping before the next run when the base is older.
    - _Requirements: 13.24, 13.26_

  - [x] 3.19 Follow a change of current run while acquiring the workflow.
    - DONE. Closed observations check the pointer and reservation together.
      Wire tests cover publication, two moves, eight attempts, expiration,
      the call deadline, pinned requests, duplicate signals and reset fences.
      They exercise cancel, terminate, signal, describe, update, update
      polling, pause, activity pause, options, delete, reset, the admin
      read and both combined starts. A shorter client delay can fit after
      the history handler stops at the deadline.
    - _Requirements: 13.28_
  - [x] 3.20 Resolve the run and its reservation in one read.
    - DONE. Wire tests hold back publication for query, both directions
      of history and activity completion by ID. They follow an explicit
      successor ID and count reads for empty, known and missing IDs.
      The DSQL test checks both lookup plans and publication.
    - _Requirements: 13.29, 13.31_
  - [x] 3.21 Resolve a combined start again if the selected run finishes.
    - DONE. Wire tests finish the run before submission and verify the
      new run alone receives the signal or update.
    - _Requirements: 13.30_
