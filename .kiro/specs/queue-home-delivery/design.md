# Design Document

## Approved outbound-recovery refinement

[Outbound dispatch recovery](../outbound-dispatch-recovery/design.md) reuses the
protected cluster peer material and validated bootstrap mode for a separate,
reference-only delivery RPC. Its exact audience is
`urn:tokeira:outbound-delivery:<cluster-uuid>`; workflow-offer credentials cannot
authorize it, and outbound credentials cannot authorize offers. Public credentials
authorize neither route. The receiver validates bounded references before runtime
hydration and validates both original ownership fences at the destination commit.
No-peer startup modes install neither remote delivery route nor sender. The existing
offer protocol and worker-start authorization contract below remain unchanged.

## Overview and dependencies

Scheduling commits durable intent before publication. Publication submits a bounded hint to the queue home, which
acknowledges admission without starting the task. The worker's poll still supplies the credentials for the existing
remote start. The execution owner validates and commits that start under its own current fence.

The dependencies are [workflow-dispatch](../workflow-dispatch/design.md), including its completed acquisition fence,
and [bundle-lease-fence](../bundle-lease-fence/design.md). A publisher's identity or epoch is not write authority.
The no-peer DSQL daemon mode relies on the separately owned [single-node claim](../single-node-claim/design.md)
contract; this specification consumes that ownership decision and does not implement the claim.
Source evidence and Temporal v1.31.0 anchors are in [bugfix.md](bugfix.md). No upstream Temporal proto changes,
authoritative state-format changes, pair-commit changes, or speculative/activity delivery changes are required.

```mermaid
flowchart LR
    C[Committed pending normal task] --> P[Bounded publication work]
    P --> S{Sticky eligible?}
    S -->|sticky| H[Sticky queue home]
    S -->|normal or version fallback| N[Normal queue home]
    H -->|StickyUnavailable| N
    H --> O[Volatile offer and worker poll]
    N --> O
    O --> V[Execution-owner validation and fenced start]
    D[Normal queue discovery] --> N
    R[Execution-home sticky recovery sweep] --> P
    C -. derived workflow_dispatch row .-> D
    C -. sticky rows .-> R
```

These are two recovery readers of the existing intent, not two durable queues. Normal discovery continues to read
non-sticky rows; the new sweep reads sticky rows whether or not their previous offer used the normal queue.

## Components and interfaces

Names below specify responsibility; implementation may follow local naming conventions without changing contracts.

| Component | Contract and location |
| --- | --- |
| `WorkflowOfferHint` | Storage/runtime dispatch envelope extended with execution home and immutable schedule order, plus optional sticky origin. Carries no worker credentials, input, history, updates or queries. |
| `WorkflowOfferSender::try_enqueue(hint, acquisition)` | Runtime-owned bounded publication queue. Returns immediately with queued/coalesced/refused. The lane never waits for remote I/O or a worker. |
| `RemoteWorkflowOfferSink::offer(hint, destination)` | Provider-agnostic async runtime trait; edge implements the internal RPC using routing and pooled channels. |
| `admit_workflow_offer(hint, current_home)` | Shared broker path for local publication, push and discovery. Ownership/generation validation and deduplication are serialized with retirement. |
| `list_sticky_workflow_dispatch(home, after_run_key, limit)` | Read-only repository page operation in both stores; returns candidates, last examined key and exhaustion. |
| Sticky recovery scheduler | Runtime task per active execution-home acquisition, coordinated under node-wide limits and cancelled with that acquisition. |
| `PreparedWorkflowStart` | Owner-local, non-serializable validation context from one state/statistics load, used by edge policy/envelope checks and runtime target resolution. Not an alternate commit API. |
| Peer dispatch credential/verifier adapters | Edge/auth boundary, with server configuration owned by `tokeira-config`; local token signing and verification are independent of the request-local public poll context. |
| Peer credential generator | `tokeirad peer-credential generate --out <path>` creates an operator-supplied protected file with fresh ES256 material and its public profile; prints only path configuration. Provisioning belongs to deployment tooling outside this repository. |

The kernel stays pure. Local publication derives hints and fallback targets from committed state without a run
reload or a second deployment lookup. The sender may reload off the lane to resolve a later fallback; its run load
is attributed to `publication-fallback`, separately from start-path loads. Neither path changes state to reflect
delivery. Existing placement determines queue and
execution homes; this design neither changes placement counts nor permits currently rejected unequal counts.

### Publication, admission and acknowledgement

1. After a successful scheduling commit, enqueue the normal task hint with the execution acquisition's token. Local
   delivery uses the same admission rules without a network hop. Remote I/O runs outside the publishing lane.
2. Resolve current queue-home placement. A receiver derives the queue home from the full queue identity and checks
   that the addressed home is locally serving. It captures its own acquisition generation; no caller-provided
   generation authorizes admission. Recheck that generation and cancellation under the broker's admission lock.
3. At the sticky home, check recent poller availability before deployment routing. No recent poller is unavailable
   even if routing data cannot be read; with a poller present, a routing lookup failure is transient. Immediate local
   publication reuses the publisher's deployment decision and normal target from committed state, checking only the
   poller. Pushed offers and later sender attempts recheck deployment policy using the receiver's registry view.
4. A positive acknowledgement means only that the hint is retained or already known in this acquisition. It must
   not await a poll, a start RPC or a lane message. A polling task may independently start immediately afterwards.
5. If the queue home moved, return `NotHome`; the sender refreshes placement once from its trusted routing source.
   Never follow a peer-supplied arbitrary endpoint. There is no server-side forwarding chain.

Use `(home, acquisition_generation, run_key, logical_seq)` as the deduplication scope. Within that scope there is one
ready/in-flight retention record. Local and discovered offers use the same scope. Across acquisitions or different
homes there may be two hints; the start transaction resolves that race. In particular, a normal fallback must not
be suppressed by an unrelated sticky-home record merely because both homes reside in the same process.

When a current routing/availability decision retargets an existing incarnation to another queue on the **same**
home, atomically replace its hint/revision rather than answering `Known` for the obsolete destination. Superseding
an in-flight hint cancels that local attempt and guards its late result by revision; cancellation cannot undo an
already committed start. The one retained record remains bounded. Do not retarget merely on arrival order of old
peer hints, or let an obsolete sticky offer suppress a valid normal fallback until the deadline.

An entry expires at the earlier of its existing retention/offer lease and any absolute sticky deadline. `Known`
does not extend either limit. Late start results retire only their original entry revision. Repeated admission after
expiry is legitimate; do not implement permanent deduplication or claim global exactly-once delivery.

### Internal RPC and field policy

Add `OfferWorkflowTask` to the existing `WorkflowTaskDispatch` service in
[dispatch.proto](../../../proto/tokeira/internal/runtime/v1/dispatch.proto). It is a hint-admission method only.
Existing `StartWorkflowTask` request/response behaviour and limits remain unchanged.

| Request field/group | Validation and interpretation | Failure / persistence impact |
| --- | --- | --- |
| `run_key`, `logical_seq` | UUID and valid durable incarnation; validate shape on admission, current identity again at start. | `InvalidArgument` for malformed shape; no durable write. |
| `execution_home` | Home ID carried from publication/dispatch row; route directly, then owner compares with the home derived from loaded authority. | Invalid shape rejected; stale/wrong hint cannot authorize a start. |
| `destination_home` | Expected queue-home ID, recomputed from queue placement by the receiver. | `NotHome` on mismatch or non-serving acquisition. |
| `namespace_id`, selected queue name, queue kind | Full coordinates, workflow tasks only; no digest-only identity check. | `InvalidArgument` for malformed/unknown kind; final namespace/queue binding at start. |
| Routing mode, deployment/build coordinates and version directive | Preserve absent versus present values; carry the source directive for deployment fallback. Redirect and compatible-set conditions are unreachable under the [worker-versioning decision](../worker-deployments/reference/v1-v2-conformance-decision.md). Re-resolve live policy; never freeze it in durable intent. | Malformed/inconsistent combinations rejected; lookup errors are transient. |
| `workflow_id`, `use_ramping_version` | Non-empty workflow identity and the source initial ramping choice; re-evaluate the same current/ramping selection as Tokeira's start path at the receiver using these inputs. | Malformed identity rejected; no durable write. |
| Original `scheduled_at`, priority | Preserve committed scheduling order and existing priority semantics; bounded serialization. | Malformed value rejected; no new schedule time on retry. |
| Optional `sticky_origin` | Original sticky queue, original normal queue, worker identity and original absolute deadline. Required for sticky delivery and retained on its normal fallback. Selected normal delivery clears sticky preference, not this origin/deadline. | Missing/inconsistent origin rejected; elapsed deadline returns `Expired`. |

No publisher lease epoch, worker authorization headers, history, updates, queries or arbitrary command fields are
accepted. Unknown protobuf fields use normal protobuf compatibility rules; unknown enum variants and invalid field
combinations are rejected. A peer-authenticated hint still cannot bypass worker authorization at start.

| Response/outcome | Sender action |
| --- | --- |
| `Admitted`, `Known` | Finish this volatile attempt; durable intent remains until an authoritative transition changes it. |
| `StickyUnavailable(reason)` | Resolve the original normal queue under current version routing and attempt normal delivery, retaining the deadline. Reasons distinguish recent-poller absence and deployment change. Wire reasons 3 and 4 remain reserved and are not produced. |
| `NotHome` | Refresh trusted placement and retry once within the overall attempt budget. |
| `Full` | Drop the acceleration attempt; durable recovery will retry. |
| `Expired` | Drop this hint; the execution owner's existing timeout machinery performs the transition. |
| RPC failure/timeout or lost acknowledgement | Treat admission as uncertain; bounded retries/rediscovery are safe, and no durable acknowledgement is written. |

The normal fallback is a second destination, not a receiver recursively calling the normal home while holding
broker locks. The sender performs it through the same bounded work scheduler.

### Peer authorization and limits

Determine whether a peer can exist from the startup/ownership mode before installing peer delivery. Owning a home
is not sufficient evidence that a peer can exist, and an empty membership view is not evidence that it cannot.

| Startup mode | Offer push components and credentials |
| --- | --- |
| Single node without a placement controller | Under the [single-node claim contract](../single-node-claim/design.md), it owns every home and has no runtime peer. Install no `OfferWorkflowTask` endpoint or remote offer sender; require no peer credential, including for a directly started `tokeirad`. Preserve its existing ownership/startup safeguards. |
| Embedded engine, in-memory or durable | Its local/exclusive [ownership contract](../managed-embedded-dsql/design.md) permits no runtime peer. Install no offer push endpoint or remote sender and require no peer credential. An optional [public listener](../embedded-engine-listener/requirements.md) exposes clients/workers, not another execution owner, so the exemption still applies. |
| Controller-managed or another peer-capable runtime mode | Load and validate the operator-supplied credential file before readiness and install the authenticated push endpoint/sender. One current replica, no discovered peers, or temporary controller unavailability does not enable the exemption. |

Reuse the authoritative startup-mode decision; do not add an independent authentication-disable flag. Unknown or
ambiguous peer capability must not silently select the exemption. A no-peer path constructs no peer credential
loader, token-renewal work or outbound offer client, and its router exposes no offer push endpoint. This affects
the new offer method only, not existing public APIs or other internal methods. Local publication, discovery and
sticky fallback continue in-process.
Changing to a mode that permits peers requires a valid credential file before starting in that
mode; this spec does not add live mode switching or modify the separately owned single-node claim.

Background work has no `ForwardedPoll`. Peer-capable nodes load a **cluster peer signing key** from an
operator-supplied protected file and mint short-lived workload JWTs locally for **only** `OfferWorkflowTask`.
`tokeirad peer-credential generate --out <path>` generates the document; no external identity provider or token
sidecar is required. Reuse existing JWT/JWKS primitives without changing public authentication semantics.

Each versioned JSON document contains a cryptographically generated ES256 private key as base64url PKCS#8 DER,
its public JWKS, `kid` and public-key fingerprint, and a random cluster UUID. Derive an exact issuer
`urn:tokeira:peer:<cluster-uuid>`, audience `urn:tokeira:workflow-offers:<cluster-uuid>` and one allowed subject
`tokeira-runtime-peer`. Replicas share this capability; it authenticates cluster membership, not a unique process
or current lease owner. Do not reuse repository signing keys or public worker credentials. Explicit generation
of a replacement file creates a new cluster UUID and key; ordinary startup never generates or rewrites material.

| Peer configuration field | Validation / effect |
| --- | --- |
| `infrastructure.peer.path` | Absolute path to a protected regular file. Reject symlinks in every path component and group/world file access; read at most 64 KiB plus one byte to detect overflow. Only this path enters server TOML. |
| Embedded public profile | Validate the cluster UUID, derived issuer/audience, exact peer subject, public JWKS, `kid` and fingerprint against the private key before readiness. No separate sidecar or profile configuration is needed. |

Server configuration rejects unknown fields. Mechanical concurrency, retry and page-size constants remain runtime
implementation settings, not new TOML or environment overrides.

Require a verified ES256 signature and allowed key, exact issuer/audience/subject, numeric `iat` and `exp`,
non-future issuance, unexpired validity, and valid `nbf` when present. Require `exp > iat` and bound lifetime to one
hour with at most 30 seconds of clock leeway.
Do not use the public mapper's optional-expiry or optional-audience policy for this endpoint. Public Worker/Admin
grants, custom worker scope claims and anonymous mode do not authorize peer offers. Missing peer configuration
fails closed for this method **and prevents a peer-capable server from becoming ready**. This is not a switch that
quietly leaves a peer-capable deployment on discovery-only delivery. The no-peer modes above, including real
single-node and embedded deployments rather than only fixtures, remain ready without these credentials. They
cannot install the push endpoint or sender. No ownership-claim or controller policy changes are involved.

After validating the protected material at startup, each node signs five-minute tokens in memory and reuses one
only while at least one minute of validity remains. Renewal needs no network call or external process, and stays
inside the attempt's bound. Bound an encoded token to 8 KiB and loaded credential/JWKS documents to 64 KiB each;
discard malformed or oversized material without echoing it. Never put a key or token in a hint, durable run state,
tracing event, error, command line or generic deployment-state value. Tests generate ephemeral material rather
than committing keys. The receiver grants peers permission to submit hints, not to poll, read history or write a
run. Worker starts still use request-local worker credentials and existing policy checks.

### Operator-supplied credential lifecycle

Provisioning belongs to deployment tooling outside this repository. Shared runtime/auth code loads only a
protected file and has no provider credential-loader seam.

1. **Generate:** run `tokeirad peer-credential generate --out <path>` in an existing protected directory. Create a
   new mode-0600 file without following symlinks or overwriting an existing destination. Generate a fresh cluster
   identity and ES256 key, validate signing, and print only the non-secret `[infrastructure.peer]` path setting.
2. **Install:** stop every node, securely install the same file on every controller-managed node with private
   permissions, and set each node's path before starting any node. Validate the key/profile and actual signing
   adapter before readiness. One current replica still requires the file.
3. **Restart:** read and validate the same file without rewriting it. Missing or inconsistent material is an error,
   never permission for a node to invent a new key or disable push. A running node renews tokens in memory without
   reading the file again. Normal token expiration requires no operator action.
4. **Rotate:** explicitly generate a new file at a new path, stop every node, install the replacement on all
   peer-capable nodes and update their paths, then restart. Trust only the replacement key; old tokens fail after
   cutover. No rolling or mixed-key rotation is claimed.

Tests use real protected files and signing adapters to prove create-only mode-0600 generation, load/verify,
restart stability, local renewal and explicit rotation. Direct single-node and all embedded modes remain ready
without files and expose no offer endpoint/sender, including with an embedded public listener. The negative
control is a controller-managed node with one replica: it fails readiness without a valid file. The upgrade test
supplies a generated file before successful bootstrap, without changing ownership safeguards.

The existing peer channel uses the shared public listener over plaintext. This policy authenticates possession of
a credential; it does not provide confidentiality or resist a network observer replaying that credential within
its validity. That transport risk remains explicit; a separate listener and mutual TLS are deferred. Do not claim
that peer authentication fences the publisher or gives exactly-once processing.

Initial implementation constants, subject to evidence-backed spec amendment rather than silent enlargement:

| Resource | Bound |
| --- | --- |
| Serialized offer request / response | 64 KiB / 4 KiB; enforce request size before full decode. Existing start limits are unchanged. |
| Offer authentication metadata | 8 KiB; reject excessive metadata before verification. Tokens must fit within this bound including their authorization framing. |
| Outbound queue | 1,024 entries and 16 MiB retained hint bytes per node, with incarnation coalescing. |
| Outbound concurrent RPCs | 32 per node, at most 8 per destination; fair scheduling between homes and publication/recovery. |
| Incoming offer handlers | 64 per node; reject overload without an unbounded waiter queue. |
| Retained offers | Existing 256 per queue and 8,192 per home, plus a node-wide 64 MiB serialized-hint budget; release reservations on every exit. |
| One attempt | 500 ms including credentials, routing and RPC, also enforced at the handler; at most one placement refresh, with all attempts and fallback bounded to 1 s total. |
| Sticky recovery | 64 rows per page, at most one page per home per second and 8 queries per node concurrently, with fair home scheduling. |

Bounded jittered retry is cancellation-aware and occurs outside the lane. No queue capacity waits are held inside
commit hooks. Ordinary recovery continues after a volatile attempt exhausts its budget. Oversized hints produce
diagnostics and use recovery; local normal discovery is not constrained by the RPC message cap. A sticky hint
that cannot travel still has its unchanged authoritative timeout transition as a recovery path. Memory admission
budgets count all sources, including discovered/local hints, and clean up dropped reservations.

## Sticky delivery and durable recovery

Recent availability is a physical sticky-queue observation at its home, including recently completed polls, not
just an outstanding long poll. Preserve worker shutdown handling and use the ten-second Temporal window. Version
checks use current registry data and the task's directive, with the same current/ramping selection as Tokeira's
start path. Check the poller first (`AddWorkflowTask`, `service/matching/matching_engine.go @ v1.31.0`), then the
deployment when a poller is present. Test both causes independently and together:

1. Missing partition or no recent poller.
2. The current/ramping target deployment exists and differs from the directive's deployment, unless the task is
   pinned or its directive has an assigned build (`getPhysicalQueuesForAdd`,
   `service/matching/task_queue_partition_manager.go @ v1.31.0`).

Redirect and compatible-set default changes cannot arise under the
[worker-versioning decision](../worker-deployments/reference/v1-v2-conformance-decision.md).
Wire reasons 3 and 4 remain reserved; neither is produced.

The original normal queue is carried with the sticky origin, not substituted from an unrelated poll. On fallback,
re-resolve that queue's current version target and route to **its** home, including when execution, sticky and normal
homes all differ. Preserve the pending absolute deadline even in the publisher's existing deployment-change
branch. A network timeout, wrong home, authentication failure or full broker is not `StickyUnavailable`.

The absolute deadline caps volatile retention and worker selection. Only the existing execution-owner timeout
transition changes pending state; a hint cannot clear affinity or schedule a replacement. If a start and timeout
race, existing incarnation/CAS checks decide the winner. A normal poll can consume a normal fallback at the normal
home; a sticky poll cannot bypass ownership by reaching into a different home's local normal queue.

### Sticky sweep and index

Use a separate execution-home sticky sweep rather than widening normal demand ranges. This avoids a new durable
fallback flag, queue-name hash column, or dependency on poll registration. Add one migration at the next free
number, without modifying any merged migration:

```sql
CREATE INDEX ASYNC IF NOT EXISTS idx_workflow_dispatch_sticky_home
ON workflow_dispatch (shard_id, run_key)
WHERE sticky = true;
```

This uses the existing row shape and atomic maintenance. DSQL supports asynchronous partial indexes
([CREATE INDEX](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/create-index-syntax-support.html)); migration
readiness must wait for completion, as for the existing indexes
([asynchronous index lifecycle](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-create-index-async.html)).
These documents establish syntax/lifecycle, not the plan of our query: live `EXPLAIN` of the actual repository
first-page and continuation SQL is required during implementation.

Select an index-covered page of keys with `shard_id = $home AND sticky = true`, adding `run_key > $cursor` on
continuation, ordered by `run_key`, limit 64. Fetch only that page's payloads in the same read snapshot, following
the existing materialized-candidate pattern. Verify the continuation is an index bound, not a filtered prefix
rescan. The memory implementation must have identical candidate, cursor and exhaustion semantics.

Start only after this execution acquisition is Active and repair is complete. For each candidate, verify ownership
and cancellation, hydrate current state/routing, and compare the derived incarnation/intent before enqueueing.
Stale rows are skipped. Rows whose deadline has passed, or which were scheduled less than the sender's total
budget ago, are skipped before hydration; the next pass revisits the recent ones. This read path performs no
repairs or cross-home writes. Advance after each examined row, including skipped/refused rows. On an incomplete
read, retain the exclusive cursor before the failing row and retry that row with backoff without repeating the
completed prefix. After the last row use the page's last examined key; exhaustion wraps to the beginning on the
next scheduled pass. New rows behind the cursor are found on that next traversal.

Do not persist a sweep cursor or a successful-delivery bit. A new acquisition restarts from the beginning. A lost
sticky push leaves its sticky row; a lost normal-fallback push also leaves that row. Both are revisited through the
same routing/availability decision. If affinity has already been cleared and the row becomes non-sticky, normal
queue discovery covers it instead. At deadline, existing timeout processing covers replacement with a new normal
incarnation. Recovery has bounded work, not a claim that every backlog fits within one sticky timeout.

## Ownership, retirement and failures

Each admission and dequeue checks the local home generation, cancellation and admission deadline. Connect cleanup
directly to the acquisition lifecycle, waking it on cancellation/loss rather than waiting for discovery's timer.
Serialize removal with admission; remove only entries, reservations and work belonging to that generation. A
dequeue guard makes cancellation effective even before asynchronous cleanup has freed the memory.

Cancel queued outbound work and sticky sweeps when their execution acquisition ends. Already transmitted hints
cannot be recalled and need not be rejected just because their publisher is now old. The receiving home may admit
one, but the current execution owner must validate its incarnation and commit under its own fence. Queue-home
loss similarly cancels in-flight delivery attempts; if a valid owner start has already committed, do not attempt
to undo it. A lost response has the existing timeout/retry semantics.

| Failure | Internal outcome / external mapping | Safety and recovery |
| --- | --- | --- |
| Malformed hint or inconsistent fields | `InvalidArgument` | No admission or state change. |
| Missing/invalid/expired peer credential | `Unauthenticated` | No admission; bounded credential diagnostic. Missing/inconsistent bootstrap material also prevents runtime readiness. |
| Verified identity outside peer policy | `PermissionDenied` | No admission; public grants do not substitute. |
| Oversized request/metadata or handler limit | `ResourceExhausted` | No unbounded allocation/queue; durable retry. |
| Full offer budget | `Full` typed response | No durable loss; release reservation. |
| Queue movement or cancelled generation | `NotHome` | Placement refresh; late cleanup cannot touch replacement. |
| Routing/signing/transport unavailable, deadline elapsed in RPC | `Unavailable` / `DeadlineExceeded` | Uncertain admission; no automatic sticky fallback from this alone. |
| Sticky semantic unavailability | `StickyUnavailable(reason)` | Normal-home attempt with original deadline. |
| Execution owner loses lease or incarnation changes | Existing start rejection/status mapping | Existing fenced transaction commits nothing for a stale writer/task. |

Record counters by delivery source/outcome, sticky fallback reason, queue/byte saturation, retirement reason,
sweep examined/enqueued/skipped counts, run-load phase and OCC retry count. Metrics have no run-key or credential
labels. Rate-limited structured diagnostics may name a run/home and check failure to aid investigation.

## Reducing start-path reads

Carry `execution_home` on all normal offers, including discovery and fallback. The queue home routes directly from
that hint and never fetches state just to find the execution owner. A stale hint is refused by the owner; current
placement refresh and rediscovery recover it. Preserve the existing handling of failed polls and withdrawn starts.

At the owner, authenticate the poll and resolve its namespace, then load state and history-size statistics once.
Use that same owner-local `PreparedWorkflowStart` for immutable namespace/normal-queue binding, sticky policy
binding, target/version resolution and metadata sizing. Repeat worker authorization against the authoritative
normal queue before a sticky start. Freeze update/query attachments and check the full response envelope before
committing, preserving the existing waiter ownership and attachment semantics.

Pass only the resulting validated context through the existing start path; it is not a client-supplied snapshot.
The execution component still validates its current incarnation, queue/version eligibility, serving state and
fence. If lane state differs from the prepared version, invalidate or revalidate affected decisions; never use
preflight state to force-overwrite fresher state. OCC retry reloads remain mandatory. Do not refactor generic
pair-commit, successor or update-admission logic to achieve a lower counter.

### Counting method and provisional target

Count logical repository run-state loads from offer dequeue through the start result, with a test-only correlated
start-attempt ID across nodes. `load_run_with_stats` counts once, not once for state and again for statistics.
Also report physical SQL statements and their purpose; combining statistics does not hide multiple statements.
Record queue-home and execution-owner loads separately, including admission caches, lane cache misses, preparation
refreshes and OCC reloads. Cache hits count zero. Exclude history/registry reads, publication hydration and discovery
hydration from the start metric, but report them separately so work moved outside the span remains visible.
Off-lane fallback reloads use the `publication-fallback` scope; immediate local publication performs no run reload.

| Remote start | Static baseline before lane misses/retries | Provisional conflict-free target |
| --- | --- | --- |
| Normal | At least 3 explicit run loads | Queue home 0; execution owner at most 1 warm / 2 cold |
| Sticky | At least 4 explicit run loads | Queue home 0; execution owner at most 1 warm / 2 cold |

Warm means all execution/admission caches used by this path are primed with the current version; cold means a new
execution cache over existing persisted state. Measure both normal and sticky paths before changing code, with
concurrent state changes as a separate series. Measure every RPC attempt and the total successful logical poll;
do not hide failed attempts. For each injected OCC conflict, show the required fresh reload and any revalidation
separately. The target is not permission to skip correctness reads: if the measured architecture requires more,
explain and revise the target before the fix, while still eliminating duplicate reads of the same preflight state.

The foundations measurement is recorded in [implementation-evidence.md](implementation-evidence.md). The
conflict-free memory and live DSQL baseline is 3/4 logical loads for warm/cold normal starts and 4/5 for warm/cold
sticky starts; the evidence also records inline and split-state SQL counts.
One rejected commit adds one fresh lane reload. Keep the provisional target: owner metadata, sticky authorization
and target resolution can share preparation, while a cold execution cache and an OCC retry still need their
independent authoritative load. These measurements do not authorize removing any of those checks.

Prompt-publication tests pause discovery only for the assertion that a successful push does not depend on a tick.
Loss-recovery tests independently drive normal discovery for non-sticky intent and the execution-home sticky
sweep for sticky intent, including a sticky offer previously retargeted to the normal queue. They must not leave
every recovery reader paused while asserting eventual delivery.

## Direct workflow queries

The worker that polls the queue can answer an idle workflow even when a different node owns the run. For example, A resolves the run, B holds its normal queue and C holds the worker’s cache. A tries C first. If C has no recent matching worker, A asks B at once. B sends the answer back on that same call. This follows `service/history/api/queryworkflow/api.go:338-410`, `client/matching/client.go:291-302,322-329` and `service/matching/matching_engine.go:1116-1168 @ v1.32.0`.

### Which node decides

The owner applies rejection once before readiness. Direct queries to closed runs and queries released by the lane take the same path. A released query uses the committed state that freed it, so its minimum event is at least the admission barrier. A released query keeps the worker answer or the original peer error. The home marks a refusal in private status metadata (`x-tokeira-query-refusal`) so the sender can distinguish a registry error from a connection failure with the same status. The sender removes the marker before returning the error. A workflow task carrying queries still returns those answers to the run owner (`service/history/api/queryworkflow/api.go:88-119,211-260 @ v1.32.0`).

The owner sends one `DispatchQueryTask` to the home selected by the namespace and the exact workflow queue partition. It shares placement, credentials and connections with `DispatchNexusTask`. Each method has its own handler places before decoding. A local home calls the broker directly. A lone server and an embedded engine need no peer, credential, additional store read or network delay. A receiving home never forwards.

| Input | Decision at the home |
| --- | --- |
| Protocol, namespace, queue name, bundle and epoch | Reject unknown versions. Derive the bundle as for a workflow poll and require an active acquisition at the stated epoch. |
| Run key and barrier | Load that exact run and verify the namespace and queue. Retry a lagging read or store outage. Return the error if the run is missing or unreadable. A normal poll reads attributed history from the first event and checks the last event again. A lagging read cannot reach the worker. |
| Sticky and time remaining | A duration avoids comparing node clocks. Only the named cache worker can take the sticky offer. A version change or no recent poll ends that attempt immediately. |
| Handler and arguments | Preserve the payloads. Take the workflow type, priority, normal queue and version directive from the run. A sticky poll gets empty history and the workflow type from state. |
| Worker answer | Carry either payloads or the worker’s error message and structured failure. A drained pin, retry or missing sticky worker is a separate outcome. |

Worker selection follows [broker routing](../runtime-broker-tiered-delivery/design.md). A claim competes with withdrawal under one lock. Scoped authorization uses the final version and normal queue. The opaque token names the actual poll queue, including the sticky name, and a fresh ID. A node with the waiter handles the reply. Otherwise, after worker admission, it forwards the original call once with the Nexus reply marker. The receiving service checks the worker and token again. One token consumes one waiter (`service/matching/matching_engine.go:734-761,866-887,1137-1168 @ v1.32.0`).

### Decisions and availability

- A running workflow loses its affinity if the sticky worker is unavailable at admission or the matching deadline expires. For example, after a worker takes a query and never replies, the next query goes straight to the normal queue once the reset commits. The owner uses the same reset as `ResetStickyTaskQueue`. It adds no history event. Temporal clears the current cache under the workflow lock and gives reset five seconds of its own (`service/history/api/queryworkflow/api.go:362-398`, `service/history/api/resetstickytaskqueue/api.go:26-44`, `service/history/api/update_workflow_util.go:70-77 @ v1.32.0`).
- Tokeira submits the fenced reset alongside normal delivery. A slow store cannot spend the worker's remaining time. The reset waits up to five seconds for the lane. An admitted write may finish later. The lane compares the recorded task start and the affinity on every attempt. A later recorded workflow task protects a renewed affinity. A discarded speculative task or a late completion can renew the same affinity without advancing that number, so the reset can still clear it. Temporal compares neither value (`service/history/api/resetstickytaskqueue/api.go:34-44 @ v1.32.0`). A closed run needs no reset. If the write fails, a later query may try that cache again.
- The sticky attempt keeps its own window and its place in the limits after the caller leaves (`common/rpc/context.go:35-38`, `service/history/api/queryworkflow/api.go:362-398 @ v1.32.0`). A reply in that window preserves the affinity. A missing home, a refusal or an older release also leaves it alone. A silent address can spend the whole window and trigger a reset. Shutdown cancels the attempt immediately. No normal offer follows a departed caller.
- A drained pin without workers fails immediately at the normal home. Its local polls and peer observations cover workers the run owner cannot see. This keeps a caller from waiting on a version that cannot serve the run.
- The owner tries a sticky home once. A missing, full, lost or older home sends the query straight to the normal queue, which can replay the full history. On the normal queue a lost acquisition or broken call withdraws the offer and permits a new attempt after one second. A worker that already took a task may evaluate the read again after a move. A fresh token isolates the new answer. Evaluating the handler writes no history. Placement can have a gap while a lease expires, so retries continue to the original deadline. A normal home on 0.9.1 answers `UNIMPLEMENTED` and gets the same retry. An owner on 0.9.1 continues to offer locally.
- Each method admits 8,192 open calls. The home can hold 4,096 relayed queries and 4,096 waiting Nexus tasks, with 256 MiB of encoded requests of each kind at once. The other half of the Nexus handlers can accept tasks for waiting workers. Neither service can fill the other’s pool. Each request and answer fits the internal 128 MiB limit. A query keeps its charge until its answer because rerouting may need the arguments. A full home refuses with `RESOURCE_EXHAUSTED` and “namespace concurrent poller limit exceeded”, the concurrent call refusal for queries (`service/frontend/configs/quotas.go:49-51`, `common/rpc/interceptor/concurrent_request_limit.go:38-42 @ v1.32.0`). The owner retries normal delivery and skips a full sticky home. These bounds protect memory without a configurable rate.
- A refused request that cannot succeed on retry returns the error to the caller. For example, a request over the message limit ends immediately. A missing connection or a full handler can recover, so normal delivery retries those within the same deadline. `tokeira_runtime_query_dispatch_calls_total` counts remote attempts by outcome. The sender logs a transient failure at debug level and a lasting refusal as a warning.
- A permanent read failure ends the query even when the home first reads the run to offer it. For example, if a run disappears during a move, the new home reports its absence and the owner supplies the workflow and run IDs chosen at admission. The peer request carries only the run key. The owner never resolves the current run again (`common/persistence/execution_manager.go:474-481 @ v1.32.0`). At claim, a deleted run or undecodable state or history ends the query and the worker receives an empty poll (`service/matching/matching_engine.go:734-755,1150-1156 @ v1.32.0`). The home distinguishes this failure from an outage before masking a decode error as “internal history service error” (`common/rpc/interceptor/frontend_service_error.go:43-44 @ v1.32.0`). It marks the failure on the peer call so even a sticky claim ends the query. Tokeira retries a moved shard, an unavailable store or a lagging normal read because a new owner or a different snapshot can answer without exposing stale history. Temporal passes a failed read to the caller.
- The home checks for a [recent poll](../edge-query-update-transport/design.md#query-deadlines) while the offer waits. A home on 0.9.1 cannot report a missing poller, so the caller can still reach `DEADLINE_EXCEEDED`.
- Only calls to an unresponsive home wait, at most until their own deadline. There is no startup scan, schema change, conversion, extra lease work or additional restart gap. A fleet keeps serving and a single process has only its usual restart gap.

## Correctness properties

Every property is a required generated test in [tasks.md](tasks.md), tagged `Feature: queue-home-delivery, Property N`.
Use generated finite schedules with explicit fairness suffixes for liveness, and barriers/injected clocks rather
than sleeps. Preserve shrunk counterexamples and distinguish model tests from real runtime/storage coverage.

### Property 1: Prompt push and eventual delivery

For any eligible normal task with split homes, draining a successful publication attempt SHALL admit at the
selected home without a discovery tick. For any finite fault prefix followed by the stated stable, fair recovery
conditions, a pending task SHALL eventually become offered/startable by push or the appropriate recovery reader.

**Validates: Requirements 2.1, 2.8, 2.9, 2.15.**

### Property 2: Bounded deduplication

For any interleaving of local publication, push, discovery, expiry and start results, each acquisition SHALL retain
at most one offer per incarnation within retention and respect every count/byte bound. Expiry SHALL permit later
admission; a late result SHALL not remove a replacement entry, including on a different colocated home. Retargeting
within one home SHALL replace the old destination without retaining a second entry or suppressing valid fallback.

**Validates: Requirements 2.2, 2.3, 2.14.**

### Property 3: Only a current writer and incarnation start

For any duplicate/old hint and takeover schedule, at most one start SHALL commit per incarnation; no obsolete
incarnation or stale fenced execution owner SHALL commit. A delayed old publisher's hint for a current incarnation
SHALL remain usable by a current writer. Offer admission SHALL confer no write authority.

**Validates: Requirements 2.3, 2.4, 3.2.**

### Property 4: Sticky routing and deadline preservation

For any poll history, version policy and delivery fault schedule, fallback SHALL agree with the two reachable
Temporal conditions (no recent poller and changed deployment), retain the original deadline/affinity, and reach
the normal home when selected. Pinned directives and assigned builds SHALL NOT trigger deployment fallback.
A lost sticky or fallback push SHALL remain recoverable from durable state. The excluded conditions follow the
[worker-versioning decision](../worker-deployments/reference/v1-v2-conformance-decision.md).

**Validates: Requirements 2.5, 2.6, 2.7, 2.8, 3.4.**

### Property 5: Acquisition retirement is immediate and isolated

For any loss, deadline expiry, replacement and late completion schedule, a retired generation SHALL admit/dequeue
no offers, even with discovery paused, and cleanup SHALL preserve the replacement generation's work.

**Validates: Requirements 2.10, 3.5.**

### Property 6: Fewer reads without weakened start checks

For any generated normal/sticky conflict-free start under the defined cache conditions, counts SHALL meet the
confirmed target. For forged bindings, policy changes, oversized attachments and OCC retries, consolidation SHALL
preserve rejection, pre-commit sizing and fresh reloads, as well as the existing worker-visible response.

**Validates: Requirements 2.11, 2.12, 3.1, 3.3.**

### Property 7: Authorized, bounded and non-blocking hints

For any generated credentials, message sizes, saturation and cancellation schedule, only allowed peer identities
SHALL admit remote hints, bounds SHALL hold, and an acknowledgement SHALL never depend on a publishing lane's
start. Failure SHALL leave durable intent unchanged and emit only the permitted diagnostics.

**Validates: Requirements 2.13, 2.14, 2.16, 3.2.**

### Property 8: Complete bounded sticky traversal

For any finite set of sticky/non-sticky rows across homes, page traversal SHALL visit exactly the eligible sticky
keys of its home in key order at a fixed snapshot, with bounded pages and strict continuation. Across mutations,
wrapping and restarting SHALL revisit still-pending rows without a persisted delivery bit. Cancelled acquisitions
SHALL not install work in a replacement; the memory and DSQL repositories SHALL agree.

**Validates: Requirements 2.8, 2.9, 2.15, 3.2, 3.5.**

### Property 9: Preservation outside the defect

For any generated trace using existing local, eager/reserved, speculative, query and completion/failure paths,
worker-visible outcomes SHALL remain unchanged except for the documented delivery/fallback fixes. Durable state
SHALL never depend on offer delivery or observation; existing repair/timeout semantics SHALL remain intact.

**Validates: Requirements 2.19, 3.1, 3.2, 3.3, 3.4.**

### Property 10: Credential files are stable across restarts and rotation is explicit

For any generated credential file and sequence of node restarts, the file bytes and peer trust SHALL remain
unchanged; token renewal SHALL continue past initial expiry without rewriting the file. Only explicitly generating
and installing a new file while all nodes are stopped SHALL replace trust, and the replacement SHALL reject old
tokens. Generator output and diagnostics SHALL disclose no key or token material.

**Validates: Requirements 2.13, 2.14, 2.16, 2.17, 2.18.**

## Testing, rollout and risks

First execute failing bug-condition exploration properties against the unfixed code, including normal/sticky
split-home reproduction and read attribution. An unexpected pass requires investigation before implementation.
Then implement the smallest components in dependency order, with properties beside runtime/broker/auth/storage
code and end-to-end tests over real internal gRPC. Use at least two runtimes; use three for distinct execution,
sticky and normal homes. Pause discovery to prove push, lose each push/ack in turn to prove recovery, and pause
the publishing lane to prove that admission acknowledgement cannot deadlock on a start.

Live DSQL validation follows [the suite runbook](../../../docs/testing/dsql-live-suites.md) on an ephemeral Aurora
DSQL cluster, including real statement plans, recovery pages and fenced competing-start/takeover cases. PostgreSQL
is not substitute evidence. Isolate or clean suite fixtures, respect placement-before-leases ordering, and verify
the URL gate actually executed the test. Publish outcomes only; keep cluster identifiers, live-run dates/times and
Region out of committed evidence. No live validation is claimed by this specification PR.

The implementation must align the affected portions of workflow-dispatch (the sticky backup and offer lifecycle),
schema contracts, peer configuration and operator documentation and the live-suite runbook. This spec PR changes
only its own documents and an internal fragment. No mixed-version compatibility path is introduced.

Upgrade with every node stopped.

For an existing controller-managed cluster, generate a peer credential file, stop every node, securely install
the same file on each node and configure its path, then restart. Missing and inconsistent material fail readiness
with distinct redacted diagnostics naming the generator, same-file installation and stopped-node restart remedy.
No-peer single-node and embedded upgrades require no file; their existing ownership/schema/startup rules apply.

The implementation's changelog must retain the existing stopped-node line and add a separate plain sentence:

Controller-managed clusters need a peer credential file on every node: generate one with tokeirad, stop every node, and set it in each node's configuration before restarting.

Known risks: peer tokens traverse the existing plaintext transport, and a stolen cluster signing key allows peer
impersonation until explicit rotation; the shared key does not provide per-node identity. Bootstrap depends on the
protected credential source, though routine token renewal is local. The sticky sweep adds bounded read and
hydration work and may take multiple periods on a backlog; the new partial index adds write/index cost; a bounded
push may be refused, making recovery latency visible; liveness depends on fair capacity and working credentials;
read targets remain provisional until measured. Existing start request-ID retry limitations and the explicitly
deferred activity/speculative paths remain outside this fix.
