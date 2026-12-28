# Implementation plan for pending child workflow IDs

**Estimate: 75 hours.** Parent totals include the indented work.
The [design](design.md) names the test cases and the
[requirements](requirements.md) define their expected results.

- [x] 1. Prepare the stored representation and keep it readable by release 0.9.1 (10 h)
  - DONE. A run keeps the envelope of release 0.9.1. What that release can't read follows in sections that it skips.
  - [x] 1.1 Add the checked child pair adapter and the separate five-field Describe copy. Keep the TKW4 envelope, write the younger children of a repeated active ID in section 19 and the copy in section 18, measure the exact bytes, validate rows and preserve legacy reads (4 h). _Requirements: 4.7–4.9, 6.1–6.3, 6.5–6.7_
    - DONE. The checked pair adapter preserves sorted legacy bytes. Sections 19 and 18 of the TKW4 envelope hold the younger children of a repeated active ID and the separate five Describe fields. Release 0.9.1 reads the run and skips both. Measurement uses the writer’s layout.
  - [x] 1.2 Include the copy in the same snapshot 10 change as the map. Check retained sources, version selection and trailer handling. Keep explicit 8 and 9 readers and writers (4 h). _Requirements: 4.7–4.9, 6.4–6.5_
    - DONE. Snapshot 10 carries the close projection and checks live and retained sources. Versions 8 and 9 keep their own layouts.
  - [x] 1.3 Read stored runs with release 0.9.1's own decoder. Check that it finds the oldest child of each repeated workflow ID and no other, finds no child in a closed run, and derives the same workflow and activity work as this release (2 h). _Requirements: 6.2, 6.8–6.9_
    - DONE. `the_oldest_child_stays_visible_to_the_previous_release` and `a_closed_run_is_readable_by_the_previous_release` check the two cases. `the_previous_release_reads_every_run` generates runs and compares the work that both releases derive. Only the start of a younger child may be missing on the older side.
  - _Requirements: 4.7–4.9, 6.1–6.10_

- [x] 2. Change the in-memory key and all consumers together (12 h)
  - DONE. The kernel, storage, runtime, engine and edge use the initiation key.
  - [x] 2.1 Key entries by initiation. Update construction sites, fixtures, start dispatch, limits, batch-local cancel checks, confirmation, result and close selection. Adapt storage, runtime, engine and edge lookups and fixtures in the same compiling change (6 h). _Requirements: 1.1–1.6, 2.1, 3.1–3.5, 3.8, 4.5–4.6_
    - DONE. Every start counts and dispatches independently. Only cancellation checks the IDs initiated in the same completion.
  - [x] 2.2 Rewire buffered and inline delivery, replay and reset reapply. Remove refusal bookkeeping and promotion. Update the [kernel cases](design.md#testing-strategy) and generated tests (4 h). _Requirements: 3.3–3.9, 5.1–5.3_
    - DONE. Buffered answers, replay and reset use each initiation’s own Started event. Reset leaves unanswered starts pending.
    - Rename and rewrite `a_start_for_a_pending_childs_workflow_id_fails_after_the_completion` and `terminate_if_running_still_fails_a_start_for_a_pending_childs_workflow_id` to check separate dispatches and apply the corresponding confirmations. Keep the limit and same-completion cancel checks.
  - [x] 2.3 Capture the pending rows on every live close and reconstruct them on replay of a close. Clear the active map, preserve the copy on later writes and keep it out of successor state, recovery, reset, delivery and close work (2 h). _Requirements: 4.5–4.9, 5.1, 6.8_
    - DONE. Live close and replay freeze pending rows in initiation order and clear active children. Reset termination also captures the rows.
  - _Requirements: 1.1–1.6, 2.1, 3.1–3.9, 4.5–4.9, 5.1–5.3, 6.8_

- [x] 3. Implement Property 4 in storage codec and memory snapshot tests (3 h)
  - DONE. Generated codec and snapshot cases cover format selection, malformed input, retained sources, frozen bytes and restored operations.
  - Use `proptest` for at least 100 cases. Compare frozen bytes, measured lengths, retained-only selection, malformed pairs and copies, downgraded headers, previous-reader refusal and derived rows. Include absent, empty, single and repeated-ID Describe rows.
  - Tag `// Feature: v132-child-workflow-ids, Property 4`.
  - _Requirements: 6.1–6.5, 6.8_

- [x] 4. Implement Property 2 in the kernel replay and buffering tests (3 h)
  - DONE. Generated ordinary and inline deliveries check replay with the durable buffer, retries, terminal links, release proofs and restored work.
  - Use `proptest` for at least 100 cases. Compare each live prefix with replay, including pending and flushed answers. Check restored work in storage with the same private metadata.
  - Tag `// Feature: v132-child-workflow-ids, Property 2`.
  - _Requirements: 2.5, 3.1–3.9, 5.1, 6.8_

- [x] 5. Checkpoint for the state and kernel changes (1 h)
  - DONE. All targets compile and lint. The frozen layouts and child workflow cases pass.
  - Compile all affected crates, lint all targets with warnings denied and run their tests under nextest. Require the frozen byte fixtures and altered kernel cases to pass.
  - _Requirements: 1.1–1.6, 3.1–3.9, 4.5–4.9, 5.1–5.3, 6.1–6.10_

- [x] 6. Connect independent delivery and close work (6 h)
  - DONE. Delivery and close work use the initiating event even when two starts name one workflow.
  - [x] 6.1 Carry the initiating event and its policy through operation derivation, seed selection, local and remote delivery, replacement, verification, confirmation and first-task release. Keep bounded retries off the parent lane (3 h). _Requirements: 2.1–2.7, 3.1–3.2, 3.8–3.9_
    - DONE. Retries verify a committed creation before applying reuse. Confirmation and first-task release check the chosen child and initiation.
  - [x] 6.2 Fold close events and intents by initiation, verify the first and final runs, follow reset redirects and retire only the applied key. Cover recovery, deletion and the size fallback (3 h). _Requirements: 3.3–3.5, 4.5–4.6, 6.8_
    - DONE. Close delivery verifies the actual initiation and chain at both ends. Tests cover recovery, deletion and replacement after a size refusal.
  - _Requirements: 2.1–2.7, 3.1–3.5, 3.8–3.9, 4.5–4.6, 6.8_

- [x] 7. Regenerate reset work (5 h)
  - DONE. Reset regenerates unanswered starts and rejects contradictory answers before making any writes.
  - [x] 7.1 Distinguish copied unanswered starts from fresh commands. Reconnect by parent workflow and original lineage before applying ordinary reuse (2 h). _Requirements: 5.1–5.5_
    - DONE. A bounded history lookup distinguishes copied starts. A related chain reconnects under every reuse policy, including when closed.
  - [x] 7.2 Separate reconnection from release and result authorization. Check the original initiation at every redirect in the publisher and destination, including without a seed. Cover two matching initiations, repeated resets, closed chains and delayed replies (3 h). _Requirements: 3.4, 3.8–3.9, 5.4–5.9_
    - DONE. Reconnection retires an unused seed. Only a continuous copy of the actual initiation can release the gate or receive the outcome.
  - _Requirements: 3.4, 3.8–3.9, 5.1–5.9_

- [x] 8. Preserve external targeting and Describe fields (15 h)
  - DONE. Signals and cancels preserve their targeting rules. Describe keeps one row per initiation across parent close.
  - [x] 8.1 Carry the child-only flag through both commands, two initiation variants, sizing, frozen fixtures, wire output, replay, repair and both delivery paths. Verify the parent at the destination and preserve closed-target precedence (5 h). _Requirements: 1.5–1.6, 4.1–4.3, 6.4, 6.6–6.7_
    - DONE. A true flag selects an event of its own, which is stored as the ordinary one with the flag beside it. Sizing, replay, repair, snapshots and wire output preserve both forms. Local and peer delivery verify the parent on the selected run and respect closed outcomes.
  - [x] 8.2 Return all five fields from active entries or the closed parent's copy through the engine and edge. Update the Describe and history fixtures (2 h). _Requirements: 4.4, 4.7–4.9_
    - DONE. The engine and edge return all five fields from active entries or the closed copy, including a known empty list.
  - [x] 8.3 For a closed parent without a copy, fold paged history through close in Describe only. Test page boundaries, missing events and the absence of writes (2 h). _Requirements: 4.8–4.9, 6.1, 6.6_
    - DONE. Only Describe reads older closed histories. Tests check page boundaries, the first close, incomplete history and read-only access.
  - [x] 8.4 Preserve the external cancel reason on the command, initiation and target. Check empty and nonempty reasons, both child-only values, both delivery routes, replay, repair and frozen bytes (6 h). _Requirements: 4.10–4.11, 6.4, 6.6–6.7_
    - DONE. A nonempty reason uses one event for either restriction, stored in the same way. Both delivery routes use the stored text, including an empty reason. History, snapshot, replay and repair tests cover these layouts.
  - _Requirements: 1.5–1.6, 4.1–4.4, 4.7–4.11, 6.1, 6.4, 6.6–6.7_

- [x] 9. Implement Property 1 in kernel and runtime outbound tests (3 h)
  - DONE. Generated batches check command order, namespaces and limits. Target deliveries check every reuse policy against status, age, delivery order and the exact termination fields.
  - Use `proptest` for at least 100 cases crossing the full policy table, command order, namespace, controlled time, independent closures, termination attributes and limit boundaries.
  - Tag `// Feature: v132-child-workflow-ids, Property 1`.
  - _Requirements: 1.1–1.6, 2.1–2.4, 3.1–3.2_

- [x] 10. Implement Property 3 in kernel and runtime reset tests (3 h)
  - DONE. Generated cases compare reapply with an independent fold and exercise real reset redirects, fresh starts, closed chains and gate ownership.
  - Use `proptest` for at least 100 cases against an independent prefix and reapply model. Vary fork position, exclusions, status, lineage, missing answers and gate ownership. Redirect an unseeded result to both a copied initiation and a new start with the same event number and ID.
  - Tag `// Feature: v132-child-workflow-ids, Property 3`.
  - _Requirements: 3.4, 3.8–3.9, 5.1–5.9_

- [x] 11. Implement Property 5 in storage, runtime, engine and edge tests (4 h)
  - DONE. Generated cases check pinned and current targets, both flags, all close policies and all six parent closes. Independent event folds verify the five fields. Retirement, restore, redelivery and reset leave the copy independent of work.
  - Use `proptest` for at least 100 cases covering all close policies, target selection, child-only history round-trips, empty and nonempty cancel reasons on both routes, closed targets, mixed types, pending lists and repeated intent delivery.
  - Compare all five Describe fields by initiation with an independent fold through each close path. Retire intents, restore the store and prove the same rows remain without recreating work. Vary the copy alone and compare recovery and reset results.
  - Tag `// Feature: v132-child-workflow-ids, Property 5`.
  - _Requirements: 2.7, 4.1–4.11, 6.8_

- [ ] 12. Implement Property 6 in runtime and storage upgrade tests (3 h)
  - Use `proptest` for at least 100 cases with a controlled clock and delivery barriers. Let an owner with release 0.9.1's decoder and derivation hold some child shards, and move those shards at any point. Check the older child's result, the wait and the single start of each younger child, unrelated progress meanwhile, replay, takeover, ambiguous commits and parent closure.
  - Tag `// Feature: v132-child-workflow-ids, Property 6`.
  - _Requirements: 2.5–2.7, 3.8, 6.6–6.10_

- [x] 13. Add workflow service integration cases (5 h)
  - DONE. The manual workflow service drives real child starts, replacement retries and close delivery with a controlled clock.
  - [x] 13.1 Add `two_pending_starts_for_one_child_id` with a held delivery and both Describe rows. Exercise a real conflict and finish the winning child (2 h). _Requirements: 1.1–1.3, 2.1–2.2, 3.1–3.5, 4.4_
    - DONE. Both starts appear before delivery. A running winner causes a failure for the second initiation, and completion names the winner’s own Started event.
  - [x] 13.2 Add `replace_pending_child_within_one_second` with both orders, exact termination fields, lost replies and parent close during retry. Retain the independent-incumbent regressions (2 h). _Requirements: 2.2–2.7, 3.1–3.9_
    - DONE. Replacement after 100 ms preserves termination details and both links in either order. A lost reply creates one replacement. Unrelated work progresses before the parent closes during retry.
  - [x] 13.3 Add `describe_closed_parent_keeps_pending_children` for one started and one unconfirmed entry with the same ID. Verify the exact closed response, the abandoned child and no revived work after restore (1 h). _Requirements: 4.4–4.9, 6.8_
    - DONE. The closed response retains both entries after intent retirement and restore. The abandoned child stays open and no child work returns.
  - _Requirements: 1.1–1.3, 2.1–2.7, 3.1–3.9, 4.4–4.9, 6.8_

- [x] 14. Checkpoint for delivery, compatibility and integration (1 h)
  - DONE. Workspace formatting, lint, compilation, doctests and documentation with warnings denied passed. Nextest reported 6,832 passed and 11 skipped. All socket tests passed. The following tests passed on live DSQL.
    - `external_live_local_retries_after_current_run_moves`, `external_live_peer_retries_after_current_run_moves` and `outbound_live_current_operation_serializes_external_delivery` for delivery and retry.
    - `dsql_history_event_external_tags_survive_reset` and `child_describe_live_folds_across_closing_batch_pages` for stored history and Describe. For child state, `outbound_live_repeated_children_and_close_copy_keep_their_envelope` has still to run on live DSQL with sections 18 and 19.
    - `child_replacement_live_race_reselects_independent_incumbent`, `child_replacement_live_retry_after_deletion_and_child_close`, `child_replacement_live_source_close_conflicts_with_guard_read` and `child_replacement_live_takeover_fences_both_writes` for replacement races.
    - `child_replacement_live_all_or_nothing`, `child_replacement_live_duplicate` and `child_replacement_live_moved_pointer` for atomic replacement, retries and changes to the current run.
    - `dsql_history_event_lookup_plan`, `dsql_history_event_read_from_batches_of_any_size`, `dsql_history_event_read_from_a_reset_successors_copied_batches` and `dsql_history_event_sequence_across_reset` for locating the transition that wrote an initiation.
    - `outbound_live_child_start_refused_after_parent_close`, `outbound_live_child_start_survives_unrelated_parent_commit`, `outbound_live_close_at_pending_child_limit_commits` and `outbound_live_close_batch_expands_within_budget` for child starts and parent close.
    - `child_release_live_intent_after_cancel_retires`, `child_release_live_survives_parent_deletion`, `outbound_live_owed_release_survives_parent_deletion` and `outbound_live_future_child_result_retains_deleted_parent` for first-task release and result delivery.
    - `outbound_live_original_fences_and_retained_destination_proof`, `outbound_live_reset_conflict_preserves_all_participants` and `outbound_live_successor_reservation_and_interrupted_publication` for ownership checks, reset and successor publication.
    - `outbound_live_concurrent_empty_database_preparation`, `outbound_live_marker_committed_before_insert` and `outbound_live_interrupted_large_legacy_cutover` for concurrent startup and recovery.
  - Compile, lint all targets and run nextest for kernel, storage, runtime, engine and edge. Verify the mandatory properties and local and remote delivery tests, including DSQL coverage in its supported environment.
  - _Requirements: 1.1–1.6, 2.1–2.7, 3.1–3.9, 4.1–4.11, 5.1–5.9, 6.1–6.10_

- [x] 15. Sweep deferrals and comments (1 h)
  - DONE. The comments distinguish the test retry model from production delivery and explain current execution fencing and history selection. No obsolete child deferral remains.
  - Verify the Describe read path in `crates/tokeira-engine/src/lib.rs:6020-6027`. Describe reads history only for pending children on a closed run without a copy. Statistics always come from state and the stats read.
  - Search for `v132-child-workflow-ids`, these task numbers, `pending_child`, `refused_child_starts`, `waiting_children`, `reset_child_relationship`, `YOUNGER_CHILDREN_SECTION`, `CHILDREN_AT_CLOSE_SECTION`, snapshot versions, `TODO`, “lands with”, “deferred to”, “until”, “once … lands” and “later change”. Explain actual selection and fencing, remove obsolete deferrals, name dependencies for any remaining ones and list uncovered gaps under Notes.
  - _Requirements: 1.1–1.6, 2.1–2.7, 3.1–3.9, 4.1–4.11, 5.1–5.9, 6.1–6.10_

## Task Dependency Graph

Each number maps to its direct prerequisites. Complete indented work in order.

```json
{
  "1": [], "2": [1], "3": [2], "4": [2], "5": [3, 4],
  "6": [5], "7": [6], "8": [7], "9": [8], "10": [7],
  "11": [8], "12": [8], "13": [9, 10, 11, 12],
  "14": [13], "15": [14]
}
```

## Notes

Moving the shards of a store in use is the work of
`.kiro/specs/online-upgrades/`. Until a parent's shard has moved, a node of
release 0.9.1 handles its commands and rejects a repeated pending ID.
Such a node reads a signal or a cancel for children only as an ordinary one.
So the sender checks the relation itself before it leaves the rest to that node.

The local checkpoint covers the in-memory workflow service and both
delivery routes. Socket-based tests require loopback access. A live DSQL
cluster is required to verify the history lookup plan and reset sequence,
current execution fencing, replacement races, close and release work,
history decoding and the closed Describe read across a page boundary.
