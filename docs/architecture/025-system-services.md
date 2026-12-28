# 025 System Services

**Status:** describes the services Tokeira runs on `main`  
**Related docs:** [000-overview](000-overview.md), [010-history-as-authority](010-history-as-authority.md), [035-placement-and-membership](035-placement-and-membership.md), [045-autoscaling-on-ecs-ec2](045-autoscaling-on-ecs-ec2.md), [070-projection-plane](070-projection-plane.md), [075-archival-to-s3](075-archival-to-s3.md), [090-failover-and-recovery](090-failover-and-recovery.md)

## Purpose

A durable execution engine does work that no caller waits for. It fires schedules, works through batch operations, reclaims deleted namespaces, tracks worker deployments, and carries out a closing parent's policy for its children.

Temporal hosts this background processing on its Worker Service.[^temporal-server] Much of it runs there as system workflows: ordinary workflows such as `temporal-sys-delete-namespace-workflow` (`service/worker/deletenamespace/workflow.go @ v1.32.0`).

Tokeira runs no system workflows. This page says where each kind of background work runs instead, where its state lives, and what Tokeira does not provide.

## The rule

Background state lives in one of three places, chosen by what the work belongs to.

1. **A run's committed state.** Some work follows from a run's transition: a timer firing, a timeout, a child start, a signal to another workflow, a closing parent's policy. Its state is derived from the run's committed state, or kept as an intent row committed with the run's close. After a crash, the next owner finds the work again in storage. History stays the authority.
2. **One durable record, changed by compare-and-set.** Other work belongs to no single run: a schedule, a batch operation, a worker deployment, a namespace being deleted, the routing map. Its state is one record in storage. Every change loads the record with its revision or conflict token, decides with a pure function, and commits only if the revision hasn't moved. A change that loses the race reloads and decides again. Work that touches many runs goes through them a page at a time from such a record. `crates/tokeira-runtime/src/deployment_registry.rs` is the pattern.
3. **Process memory**, only for state that can be rebuilt or carries no correctness weight: brokers, deadline trackers, drain flags, membership views.

## Why not system workflows

History is the authority for every user run ([010-history-as-authority](010-history-as-authority.md)). A system workflow keeps control-plane state in the history of a synthetic run. The platform's own decisions would then share the transition log, storage, admission and failure modes of tenant work, and the engine would depend on its own workflow execution to stay healthy.

A compare-and-set record keeps each control-plane decision small, readable in one place, and independent of workflow execution. The public behaviour still matches v1.32.0; only the mechanism differs.

## Services beside the engine

### Placement controller (`tokeira-controller`)

A plain service, built as `apps/tokeira-controller`. It:

- tracks live membership from runtime heartbeats,
- computes placement and publishes the routing map as a generation committed by compare-and-set (`crates/tokeira-controller/src/generation.rs`),
- records drain intent and each node's reported drain state, so the autoscaler can wait for a node's own safe-to-terminate verdict.

It owns no correctness. Every commit is fenced by its shard's DSQL lease ([035-placement-and-membership](035-placement-and-membership.md)).

### Autoscaler (`tokeira-autoscaler`)

A plain service with three control loops: replica scaling, runtime scale-out, and runtime retirement. One instance leads at a time. Leadership is a shard lease on a bundle reserved for the autoscaler, the same lease mechanism that fences runtime shards ([045-autoscaling-on-ecs-ec2](045-autoscaling-on-ecs-ec2.md)).

## Work inside every runtime node

Each `tokeirad` runs these background tasks. None of them keeps state that only memory knows: after a crash, the next owner finds the work again in storage.

| Work | Where its state lives | Code |
|---|---|---|
| Shard recovery and lease renewal | The transition log; derived delivery and timeout state is rebuilt from it when a node takes a shard | `crates/tokeira-runtime/src/recovery.rs` |
| Timers | Due timers in storage, read in fire-time order | `crates/tokeira-runtime/src/scanner.rs` |
| Workflow-task, activity and Nexus timeouts | The runs' committed state; in-memory deadline indexes are rebuilt from it at takeover | `crates/tokeira-runtime/src/wft_timeout.rs`, `activity_timeout.rs`, `nexus.rs` |
| Child starts, external signals and cancels, Nexus operations, completion callbacks, parent close | The source run's committed state and close intent; executors deliver each effect and retire it on a definitive outcome | `crates/tokeira-runtime/src/publisher.rs`, `publisher/outbound/` |
| Completion callbacks of standalone activities | The activity's outbox, which a scan reads at the start and every 30 seconds | `crates/tokeira-runtime/src/chasm/callback_sender.rs` |
| Purging deleted runs | A bulk-write record for each run being purged | `crates/tokeira-runtime/src/purge.rs` |
| Visibility projection | The projection log; one projector per partition | `crates/tokeira-projection/src/projector.rs` |

**Parent close.** Temporal hands a close with many children (at least `ParentClosePolicyThreshold`) to the `parentclosepolicy` system workflow (`service/history/transfer_queue_active_task_executor.go:1867-1908 @ v1.32.0`). Tokeira commits the close's obligation to each child as intent with the close. The close executor works through those obligations in bounded batches, and each is retired only on a definitive outcome (`crates/tokeira-runtime/src/publisher/outbound/close.rs`).

**Workflow deletion.** `DeleteWorkflowExecution`'s first transaction makes the run unreachable and records it for purging. The purger then removes the remaining rows table by table, in transactions small enough for DSQL. Every step is safe to repeat. A node that takes over a shard hands every record it finds back to its purger.

## Control-plane services

### Worker deployments

Temporal runs Worker Deployments as system workflows (`service/worker/workerdeployment/workflow.go @ v1.32.0`).

Tokeira keeps each deployment as one record in `WorkerDeploymentRepository`, owned by `DeploymentRegistry` (`crates/tokeira-runtime/src/deployment_registry.rs`). Every mutation loads the record with its conflict token, checks every precondition against that exact snapshot, and commits only if the token still matches. A lost race reloads and checks again, so a request that the fresher record would refuse never leaves a partial change.

Version drainage needs no background loop. A describe or list that reads a deployment whose drainage refresh is due recomputes it and commits the result through the same compare-and-set.

### Namespace deletion

Temporal runs `temporal-sys-delete-namespace-workflow` and its reclaim child (`service/worker/deletenamespace/ @ v1.32.0`).

In Tokeira, `DeleteNamespace` marks and renames the namespace, and writes a deletion onto the namespace record, conditioned on the revision it read. The deletion holds the requested delay and, once chosen, the removal deadline. The RPC answers at that point.

A background task then:

1. lists the namespace's workflow runs, and then its standalone activities and other component executions, and deletes each one, with all that is stored of it, before the next, until a pass finds none;
2. commits the removal deadline, once, by revision check;
3. waits for the deadline, and for at least 4 seconds, because another node accepts starts in the namespace until it next reads the namespaces;
4. deletes what was started meanwhile, and removes the record.

Several nodes may work on the same deletion at once. Run deletion and record removal are idempotent, and only a successful revision check chooses the deadline. A node that starts with background work resumes every namespace record that still carries a deletion (`crates/tokeira-edge/src/operator_service.rs`).

### Search attributes

Temporal can run `temporal-sys-add-search-attributes-workflow` for `AddSearchAttributes` (`service/worker/addsearchattributes/workflow.go @ v1.32.0`).

In Tokeira, `AddSearchAttributes` registers the attribute with the visibility store inside the request, then adds it to the catalog. No background job is involved. The compatibility matrix (`crates/tokeira-compatibility/src/matrix.rs`) records search-attribute administration as experimental.

### Schedules

The schedule and batch descriptions below apply to nodes of this release. During an
[upgrade](../operations/upgrades.md), a node of 0.9.1 answers from its own memory.
It can accept a second job or schedule with the same ID. Wait for the last old node
to stop before creating either on the new nodes.

Tokeira's schedule engine is native (`crates/tokeira-runtime/src/schedule.rs`). There is no `temporal-sys-scheduler` workflow to signal or inspect. In v1.32.0 each schedule is a workflow of its own in the user's namespace.

A schedule is one record: a row in `tokeira_schedule` with its definition, its counts, the starts in flight, the requests not yet applied and what a list shows (`crates/tokeira-storage/src/schedule.rs`).

Any node answers any request. It writes a change into the row and returns, without waiting for the node that drives the schedule, and every later describe shows an accepted pause or update. The row also says when any node may take the schedule next. Each node looks for due schedules, and for requests on those it drives, once a second through two indexes, so a schedule that waits for its next time costs nothing, however many there are (`crates/tokeira-runtime/src/schedule/driver.rs`). One exception is a schedule with calendar times in a named zone, whose next time is more than a day away. A node looks at it once a day, because newer time zone data can move that time forward, and each look costs a claim and a release of the row.

The node that finds a due schedule takes a lease of 30 seconds and renews it every 10 while there is something to do. It stores each decision before it sends a start, with the start's request ID. If it dies, another node goes on within about 31 seconds, finds what was sent by those IDs and sends the rest. Only the node that owns a workflow can write it, so the driving node asks that one for each start, cancel and terminate. The call only names what the row has in flight, and the owner reads the rest from the row (`crates/tokeira-runtime/src/schedule/forward.rs`).

The row also says how the time zone data in use reads the clock, so a release with newer data searches again and knows which local times are over (`crates/tokeira-runtime/src/schedule/turns.rs`). So each scheduled local time runs exactly once, through clock changes, new time zone data, restarts and any gap that is shorter than the schedule's catchup window, which is a year unless the schedule sets another. The [lifecycle specification](../../.kiro/specs/v132-lifecycle-fidelity/requirements.md) has the details in Requirement 31.

### Batch operations

A batch operation is one record: a row in DSQL with the request that started it, its counts and the place where its next page of targets begins (`crates/tokeira-storage/src/batch_operation.rs`). Every node can start, stop, describe and list batches, because each of these reads or writes that row.

One node at a time works a batch, under a lease of 30 seconds that it renews every 10 (`crates/tokeira-edge/src/batch_engine/`). It lists up to 1,000 matching runs, applies the operation to each as an ordinary fenced transition, on the node that owns the run, and then records the page in one write. If the node dies, another one finds the lapsed lease within a second and lists that page again.

A target of that page may then get the operation a second time, with the request ID it had before. What happens then is what happens in Temporal:

- **Signal.** Each run applies it once, because the run knows the ID.
- **Reset.** The repeated reset is recognised as long as the run that the first one made is still the workflow's current one. A batch that resets by query can also find runs that its own resets made, and it resets those too. This happens when the batch changes hands in its first page, or when such a run has closed before a later page is listed.
- **Terminate, cancel, delete.** For a target with a run ID there is nothing left to do.
- **A target without a run ID** means the workflow's current run, so a repeated call reaches a run that was started in between.
- **Changes to a workflow's options or to its activities** are carried out again. The options end up the same, but an activity that somebody paused in between is unpaused, and one that was reset goes back to its first attempt again.

A batch starts at most 50 attempts a second. While a node is overloaded, all the batches it works share that one pace. A finished batch is deleted after its namespace's retention. The [batch specification](../../.kiro/specs/v132-batch-operations-and-workers/design.md#durable-batches-requirement-17) has the details. The compatibility matrix records batch operations as experimental.

## Not provided

- **Archival.** No service exports closed runs to object storage. [075-archival-to-s3](075-archival-to-s3.md) is a proposal, and [005-decisions-and-boundaries](005-decisions-and-boundaries.md) lists archival as deferred.
- **Retention.** A namespace's retention period is stored and reported, but nothing deletes a closed run when it passes. A closed run stays until `DeleteWorkflowExecution` removes it ([task types](../conformance/task-types.md)).
- **Scanners.** Nothing corresponds to Temporal's scanner workflows, which scavenge task queues, history and executions (`service/worker/scanner/ @ v1.32.0`). Derived rows are rebuilt from the transition log when a node takes a shard.
- **Replication and its DLQ.** Multi-cluster replication is out of scope ([005-decisions-and-boundaries](005-decisions-and-boundaries.md)).

## Availability

What stops answering, and for how long:

- **Namespace deletion** holds no request. `DeleteNamespace` answers once the record is marked. Reclaiming the runs afterwards takes time that grows with the namespace's workflow runs and standalone activities, in a background task, and a node resumes unfinished deletions in the background after it starts.
- **Schedules and batch operations** hold no request, because any node answers for them. When a node is stopped, it gives up those it works, and another node goes on within about a second. When a node dies, its leases of 30 seconds lapse first, so it takes about 31 seconds. It takes as long if the store doesn't answer within the five seconds that a stopping `tokeirad` has for this. After a `tokeirad` without a controller, the next process goes on with them once it has tried each of its shards. A stop without open calls can take those five seconds as well, if a batch's attempt is slow or the store doesn't answer, and with a single `tokeirad` nobody serves meanwhile. These waits don't grow with the schedules stored or with the size of a batch. When very many schedules come due together, the other nodes claim at most 256 in one look, and look again as soon as they have claimed those.
- **Shard takeover** holds serving. A shard refuses work until its recovery sweep has re-read the runs that might hold a timeout and rewritten their derived rows. That wait grows with the data the shard holds. The [durable deadlines and immediate serving](../../.kiro/specs/durable-deadlines-immediate-serving/requirements.md) specification covers this wait.

## References

[^temporal-server]: Temporal Server, official docs: https://docs.temporal.io/temporal-service/temporal-server
