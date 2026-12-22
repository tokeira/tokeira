# Implementation Plan

## Overview

Measure what each command of a workflow task completion carries at the edge, check it in the kernel where v1.31.0 checks it, and terminate the workflow for a payload over its limit as v1.31.0 does. Check query results at the edge.

## Tasks

- [x] 1. Limits and measurement
  - [x] 1.1 Move v1.31.0's blob, memo, search attribute and pending Nexus values into `tokeira_kernel::limits`, add them to `WorkflowTaskCompletionLimits`, resolve them in the runtime, and use them in the edge's `payload_limits`
    - _Requirements: 2.13_
  - [x] 1.2 Add `CommandPayloadSizes` and `payload_size.rs`, the size arithmetic for the run's stored payloads, memo and search attributes
    - _Requirements: 2.12_
  - [x] 1.3 Measure each proto command in `respond_completed_request_to_edge`, keep its sizes with it through the leftover-message splice, and pass them through the runtime to the kernel
    - _Requirements: 2.12, 2.13_
  - [x] 1.4 Append the four missing causes to `WorkflowTaskFailedCause`, with their names, proto mapping and history serialization
    - _Requirements: 2.14_
  - [x] 1.5 Write property tests for Property 3
    - **Property 3: Sizes match v1.31.0's measurements**
    - **Validates: Requirement 2.12**

- [x] 2. Checks in the kernel
  - [x] 2.1 Check each command's payload where v1.31.0 does, with `Reject::CommandExceedsLimit`
    - _Requirements: 2.1, 2.9_
  - [x] 2.2 Check ContinueAsNewWorkflowExecution's and StartChildWorkflowExecution's memo and search attribute sizes after the input
    - _Requirements: 2.2_
  - [x] 2.3 Check an upsert's and ModifyWorkflowProperties' upserted fields, then the merged search attributes or memo
    - _Requirements: 2.3, 2.4_
  - [x] 2.4 Check the search attribute count after name mapping on upserts, ContinueAsNewWorkflowExecution and StartChildWorkflowExecution
    - DONE. Engine tests check the mapping and count errors for 101 keys and unchanged history after an oversized retry.
    - _Requirements: 2.5_
  - [x] 2.5 Check each protocol message's body before it is applied
    - _Requirements: 2.6_
  - [x] 2.6 Check pending Nexus operations
    - _Requirements: 2.7_
  - [x] 2.7 Write property tests for Property 1, and unit tests for each command at and one byte over each limit
    - **Property 1: Command limits match v1.31.0's**
    - **Validates: Requirements 2.1-2.7, 2.9**

- [x] 3. Termination
  - [x] 3.1 Add `terminate_reason` to `WorkflowTaskFailedRequest`: record the failure, flush the buffered events and terminate the run
    - _Requirements: 2.8_
  - [x] 3.2 Handle `CommandExceedsLimit` in the runtime's invalid-command seam, with the drop on later attempts
    - _Requirements: 2.8, 2.10_
  - [x] 3.3 Write property tests for Property 2
    - **Property 2: A terminating failure is recorded as v1.31.0 records it**
    - **Validates: Requirements 2.8, 2.10**

- [x] 4. Query results
  - [x] 4.1 Fail a query whose answer in a completion is over the blob size limit with `InvalidArgument` (`QueryResultDto::ResultTooLarge`, `QueryResult::ResultTooLarge`), and replace RespondQueryTaskCompleted's oversized result with a failed result
    - _Requirements: 2.11_
  - [x] 4.2 Write unit tests for both paths at the limit and one byte over
    - _Requirements: 2.11_

- [x] 5. Wire `component.nexusoperations.limit.operation.concurrency` for the Temporal functional harness, as `conformance-config-override`'s key table records: the harness's override in the runtime's limits, `Wired` in its key registry, and the compatibility ledger
  - _Harness only: `conformance-config-override`_

- [x] 6. Checkpoint: the full bar of root `AGENTS.md` §10.4

- [x] 7. Refuse a ModifyWorkflowProperties command that names no field
  - DONE. `an_empty_memo_upsert_fails_the_workflow_task` covers both messages through gRPC, `a_nil_memo_field_deletes_its_key` covers a deletion, and `property_workflow_command_roundtrip` covers the translation.
  - _Requirements: 2.15_

- [x] 8. Translate nothing after a refused command
  - DONE. `is_refused` ends the loop in `translate_checked_completion`. One gRPC test for each kind of refusal compares the answer with the one that the command gets alone, while a later command names a message that can't be decoded and while no command names it.
  - _Requirements: 2.16_

- [x] 9. Refuse a message that can't be read when it is reached
  - DONE. `protocol_message_command` turns the message into a command that the kernel refuses at its place. `a_refusal_that_is_found_late_stops_the_completion` covers a refusal from the namespace's registered names and one from the run. `an_unreadable_message_fails_the_task_only_if_it_names_a_protocol` covers each kind of body, and `an_unreadable_message_fails_the_task_after_the_total_limit` covers the kernel.
  - _Requirements: 2.17_

- [x] 10. Refuse a message of an update type that no worker sends
  - DONE. `update_message_body` names the type and the kernel looks the update up before it refuses. `an_update_message_that_no_worker_sends_fails_the_task` covers the answers through gRPC, and `a_message_that_no_worker_sends_is_refused_after_its_update_is_looked_up` covers a known update, an unknown one and the total update limit.
  - _Requirements: 2.18_

- [x] 11. Process the messages that no command names after every command, a close included
  - DONE. The edge appends them to the commands, and the kernel lets nothing else follow a close. `a_message_after_the_close_records_nothing` covers each kind of message and what is refused, `a_message_without_a_protocol_after_the_close_refuses_the_call` and `an_unreadable_message_fails_the_task_only_if_it_names_a_protocol` cover a message that can't be read, and `a_message_after_the_close_decides_the_updates_answer` covers what the update's caller learns.
  - _Requirements: 2.19_

- [x] 12. Refuse a rejection of an unknown update that lacks the update's request
  - DONE. `UpdateProtocolBody::Rejected` says whether the rejection carries the request. In the kernel and through gRPC, `a_rejection_of_an_unknown_update_needs_its_request` covers both forms, for a normal and a speculative task and with a close.
  - _Requirements: 2.19_

## Notes

- Property tests use `proptest`, tagged `// Feature: workflow-task-command-limits, Property N: <title>`.
- The edge measures the proto completion before converting it. The kernel measures only the run's stored values.
