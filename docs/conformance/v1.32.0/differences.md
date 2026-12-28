# Where Tokeira differs on purpose

> Part of [the v1.32.0 conformance definition](./README.md). Tokeira matches the observable behaviour of
> Temporal server v1.32.0. This page lists the decided differences that a client or an operator is likely to
> notice. The last section is different: it names something that is missing. Features outside the surface are
> in [`excluded.md`](./excluded.md).

## Load and limits

- **Load decides what is refused.** By default, Tokeira has no limit on the rate of requests or on the number
  of waiting polls. v1.32.0 has both, for example 2,400 requests a second for one namespace on each frontend.
  When an overload lasts, Tokeira refuses some of the client calls that would create a new run, with
  `RESOURCE_EXHAUSTED` and the cause `SYSTEM_OVERLOADED`, which SDKs retry. `emergency.start_admission` in
  the [configuration](./tokeira-configuration.md) turns this off.
- **Batch operations have no limit on their number.** v1.32.0 allows one at a time in a namespace by default
  and refuses the next with `RESOURCE_EXHAUSTED`. In Tokeira they run side by side, each at v1.32.0's pace of
  50 attempts a second. While a node is overloaded, all its batches share that pace.
- **The limits of Nexus endpoints have a ceiling.** However high you set them, an endpoint's URL, its
  description and the name of its task queue never get more than 983,040 bytes each. v1.32.0 has no ceiling.
  The default limits, the same in both, are far lower.

## Schedules and cron

- **Each local time runs once when the clocks change.** A time that the clock shows twice runs at its first
  occurrence. A time that the clock skips runs later by the length of the gap: a daily 01:30 in London runs
  at 02:30 on the day the clocks go forward. v1.32.0 runs a repeated time at both occurrences and leaves a
  skipped one out. The rule holds for a schedule's calendars and cron strings and for a workflow's own cron.
  An interval counts elapsed time, as in v1.32.0.
- **A scheduled start whose answer was lost is looked for.** If the last attempt ends without an answer,
  Tokeira looks once more for the workflow. If it finds it, the schedule counts the action and keeps to its
  overlap policy. v1.32.0 records the start as failed and doesn't follow the workflow.
- **An outdated update is refused.** If the schedule has changed since its `conflict_token` was read,
  `UpdateSchedule` answers `FAILED_PRECONDITION`. v1.32.0 answers success and then drops the update.

## Answers to a client

- **Version.** `GetClusterInfo` gives Tokeira's own version. `GetSystemInfo` gives the Temporal version that
  Tokeira matches, because clients go by it.
- **Reachability of a deployment version.** An enhanced `DescribeTaskQueue` leaves it unspecified. v1.32.0
  looks the version up as an old-style build ID, and can call a version unreachable that is current and has
  open workflows. The drainage status in `DescribeWorkerDeploymentVersion` says when the workers of a version
  are no longer needed.
- **Clearing a priority.** An options update or a reset whose mask names `priority` without a value removes
  the workflow's priority, and later tasks are dispatched without it. v1.32.0 reports that there is none, but
  goes on dispatching with the old one. The history event can't show the removal.
- **A query that no worker can answer** fails at once in two cases where v1.32.0 lets the caller wait until
  its deadline. In one, the query is already waiting when the workflow times out or is terminated before its
  first workflow task completes. In the other, the workflow is pinned to a drained version without workers,
  while workers of other versions poll the task queue.
- **Update-with-start.** If another call takes the workflow ID first, Tokeira tries again, up to eight times
  in all, and then answers `UNAVAILABLE`. v1.32.0 can answer `UNKNOWN` at the first loss.
- **`UNION` in a visibility query** is refused with `INVALID_ARGUMENT` and its position. v1.32.0 answers
  `INTERNAL`.
- **The NUL character (U+0000)** is refused with `INVALID_ARGUMENT` in values that the database stores as
  text, such as IDs, names of task queues and search attributes. In a command of a workflow, it fails the
  workflow task. v1.32.0 has no such check.
- **Payloads over the HTTP API.** A `json/protobuf` payload whose message type isn't valid UTF-8 comes in its
  full form, with base64. The body that v1.32.0 sends for it isn't valid JSON.

## Operations

- **There are no system workflows.** Schedules, batch operations and Worker Deployments are records in the
  database, so there is no `temporal-sys-scheduler` workflow to list, inspect or terminate. Their own RPCs
  show and change them.
- **A task queue has one partition**, and `ListTaskQueuePartitions` gives one for each type. v1.32.0 splits a
  queue into four by default.
- **An operation from before the upgrade waits for a missing Nexus endpoint.** If it was scheduled before the
  upgrade from 0.9.x had finished, it goes on once you
  [create the endpoint again](../../operations/upgrades.md#create-the-nexus-endpoints-again). In v1.32.0 a
  missing endpoint fails the operation for good, as it does in Tokeira for one that is scheduled later.
- **A changed Nexus endpoint can take two seconds to reach every node.** For that long, a node can go on
  calling an endpoint that was changed or deleted through another node. After that it asks the database again,
  and without an answer it can't use the endpoint. v1.32.0 follows the list of endpoints as it changes, and
  goes on with the last one it read while it gets no newer one.
- **A damaged run keeps versions draining.** While a run can't be read, every draining version in its
  namespace stays `DRAINING`, because the run could be open and pinned to it. The log names the run. v1.32.0
  counts the pinned workflows in its visibility store and doesn't read the runs. See
  [what to do](../../operations/upgrades.md#if-something-looks-wrong).
- **The HTTP API is served on the gRPC port.** v1.32.0 has a port of its own for it, `httpPort`.
- **A JWT must come from a configured issuer.** Each issuer has its own keys, and the token's `iss` must equal
  the `issuer` of one of them, character for character. Any other JWT is refused with `Request unauthorized.`
  v1.32.0 puts the keys of all its sources together and doesn't compare the issuer.
- **An interrupted deletion isn't finished later.** `DeleteWorkflowExecution` terminates an open workflow and
  then removes it. If the server stops in between, or can't write to its database, the workflow stays,
  terminated. Delete it again with its run ID. A warning in the log names the run, unless the server was
  killed. v1.32.0 finishes such a deletion by itself.
- **With several nodes, deleting a namespace can stop halfway.** It doesn't finish while another node owns
  workflows of the namespace. Until then the namespace stays in the state `DELETED`. Its name is free at once,
  as in v1.32.0, which deletes the workflows on whichever host has them.
- **Deleting a large namespace takes long.** Its workflows are deleted one after another. v1.32.0 deletes up
  to 400 a second by default.

## Missing: deletion after the retention period

A namespace's retention period is stored and reported, but closed workflows aren't deleted when it passes.
A closed workflow stays in the database, with its history, until a client deletes it, with
`DeleteWorkflowExecution` or a batch operation, or its namespace is deleted. The same holds for a closed
standalone activity and `DeleteActivityExecution`.
