# Production Observability

Tokeira defines the telemetry exposed by its processes; each deployment
platform owns how that telemetry is collected, stored, queried, and presented.
There is no platform-independent requirement to deploy Alloy, Mimir, Loki,
Grafana, or any other observability stack. A platform may declare those
components, choose different ones, or expose only the process endpoints.

The same boundary governs operator checks. A platform may declare an
observability-check capability alongside its other operational capabilities.
The platform owns the check's categories and evidence because only it knows
which observability resources belong to the deployment.

## Process Endpoints

Each production process exposes:

- `/metrics`: Prometheus exposition for process metrics.
- `/healthz`: liveness only. This endpoint does not check external dependencies.
- `/readyz`: readiness as JSON. It returns HTTP 200 when all checks are
  ready, and 503 otherwise. A stopping `tokeirad` returns 503 with
  `this node is stopping` in its `runtime` check. It stops accepting
  connections, ends waiting polls and gives other open calls five seconds.
  It ends once it has given back what it holds of the store. Some load
  balancers cut the open connections to a target that answers 503, and
  the calls on them end with an error.

**Read the message as well as the status.** A fleet node can be ready
before its first shard moves. A standalone successor can be ready while
it still refuses calls. For the order in which to replace processes, see
[Upgrading Tokeira](../operations/upgrades.md).

Projectors currently run embedded in `tokeirad`, so projection metrics
are exposed through the `tokeirad` endpoint and are identified by the
`tokeira_projection_*` metric prefix. A standalone projection process can add
its own endpoint later without changing metric names.

## Reading upgrade messages

The `upgrade` check reports what this node knows. The guide's table
[If something looks wrong](../operations/upgrades.md#if-something-looks-wrong)
says what each problem costs.

A few words come back in these messages. Tokeira splits its workflows
into **shards**, and one process at a time serves each shard. The
examples use 32. A process **takes** a shard and **recovers** it before
it answers calls for it. A **fleet** is several nodes with a placement
controller, which tells each node what to take. A server without a
controller runs alone and takes every shard. It then holds a **claim**
on the store, which keeps every other process out. An **old** node or
controller belongs to the release before, and a **new** one to this
release. A new node **records** the migrations when it writes to the
store that this release has begun. No older release can start on the
store after that.

A message can name several shards and give a reason for each. An error
that looks as if it contains a secret appears as `[redacted]`. Look for
it in the log then.

### Starting and waiting for the store

| Message | What to do |
| --- | --- |
| `component is still starting` | Allow time to connect, check the schema and build the server. If it stays, the log says why. If the log says `waiting for a DSQL connection to check the schema`, check connectivity. A node first opens connections for up to 30 seconds, and then the check waits up to 80 seconds for one. So a node that can't connect ends after about 110 seconds. |
| `waiting for the process that holds tokeirad-owner to stop: <owner>` | Check which process holds the store. Stop it if it runs 0.9.1 or if this node belongs to a fleet. A process of this release hands over to a successor by itself. In place of `tokeirad-owner` the message can name `embedded-owner`, the claim of an engine inside another program. If the process has crashed, a fleet's wait ends by itself, at most five minutes after the claim expires. |
| `waiting until <time>: the process that held tokeirad-owner ended without releasing it` | Wait. A process running alone waits here for the last possible write of the one before it, and that time can't be shortened. The claim can also be `embedded-owner`. |

An ordinary server without a controller returns 503 while it waits. It
tries a busy claim every five seconds for up to 80 seconds, and then
ends with an error. A [successor](#a-successor) returns 200 as soon as
it listens, and it waits without a limit. A server with its store in
memory waits for nothing and is ready as soon as it listens.

### A fleet

A node with a placement controller returns 503 while it waits for a
controller of this release, for its first look at the store, for enough
new nodes, or for the end of a process running alone. It returns 200
while the old nodes still serve and the new nodes are ready for the move.

**Once the node knows the migrations are recorded, the upgrade check
stays ready**, even with no shard or only old controllers. Removing the
new nodes then could leave no release able to start. A node that started
before recording, has served no shard and cannot read the store can
still return 503 until it learns of the recording.

| HTTP | Message | What to do |
| --- | --- | --- |
| 503 | `waiting for controllers of this release` | Replace the controllers. This node takes no shard from an older one. |
| 503 | `waiting for the first look at the upgrade` | If this lasts more than a few seconds, check the log for a failed store read. |
| 503 | `waiting for nodes: 1 of 3 on this release` | Start enough new nodes to match the old ones. If they already run, check their connections to the controllers. |
| 200 | `waiting for nodes: 1 of 3 on this release; older releases can no longer start on this store` | Keep the new nodes and correct the shortage. The same ending can follow the message naming a claim holder. |
| 200 | `controllers of an older release answer and give this node no shard; replace them with controllers of this release` | Replace the controllers at once. New nodes keep serving the shards that they hold. If one of them stops, its shards answer nothing until the controllers are replaced. |
| 200 | `the upgrade can't be read from the store yet` | If this persists, check the log. The node knows the migrations are recorded but lacks a first report on the move. |
| 200 | `moving: 12 of 32 shards on this release` | Keep the old nodes running. They serve the shards that haven't moved. |
| 200 | `moving: 0 of 32 shards on this release; its migrations can't be recorded: <error>` | Repair what the error names. The node tries again after its next read, and the old nodes serve every shard meanwhile. |
| 200 | `moving: 12 of 32 shards on this release; shard 7 answers nothing: node <id> is recovering it` | The shard has been silent for a minute. Check recovery on that node. More open runs can make it take longer. |
| 200 | `moving: 12 of 32 shards on this release; shard 7 answers nothing: node <id> failed to take it: <error>` | Repair what the error names. The controllers keep trying to place the shard. |
| 200 | `moving: 12 of 32 shards on this release; shard 7 answers nothing: no take of it has failed` | Check that the controllers and new nodes can reach one another. |
| 200 | `stalled: 30 of 32 shards on this release; shards 3 and 7 stay on node <id>, which no controller of this release hears` | No shard has moved for a minute. That old node still serves these two. Stop the older controller that it is connected to, and it connects to a new one. If there is none, stop the node. Its shards then answer nothing for 30 seconds and until a new node has recovered them. |
| 200 | `stalled: 30 of 32 shards on this release; shards 3 and 7 stay on node <id>, which a controller of this release hears` | No shard has moved for a minute, although a controller can ask that node for them. Leave the old nodes running. Check that the new nodes run and have room for more shards. |
| 200 | `no shard can go back to an older node; 2 shards have no live owner` | Check that new nodes and controllers run. These two shards answer nothing until a new node has taken and recovered them. |
| 200 | `no shard can go back to an older node; the older nodes can be removed` | Remove the old nodes. This message doesn't promise that every shard answers. A new node that has just failed can count as an owner for up to 30 seconds. |
| 200 | `no shard can go back to an older node; the older nodes can be removed. The upgrade waits for an older node whose controller has not confirmed its departure, last heard 300 s ago` | Check that no old node still runs. A controller stopped or was lost before it could note that this node had gone. The upgrade then ends by itself, at most 20 minutes after the node was last heard. |

A node reads the store every five seconds until it sees the migrations
recorded, then every two seconds until it sees the finish. If a read
fails, the node keeps its last answer. If the store answers each read
within two seconds, then:

- the [calls that were held back](../operations/upgrades.md#while-releases-are-mixed)
  work within five seconds of the end, without a restart
- signals and other work that waited for a shard are usually tried again
  within five seconds of its move

When the upgrade finishes, the message clears. Only an older controller
that answers a node without a shard brings one back.

Each node and each controller also reports the move in three metrics.
Every one of them reports the totals of the whole store, so don't add
them up:

- `tokeira_store_upgrade_shard_count`: the shards of the store
- `tokeira_store_upgrade_moved_shard_count`: those that have moved
- `tokeira_store_upgrade_is_finished`: 1 when the upgrade is finished

The log warns when a recording fails, when the move stalls and when a
shard stays silent. It repeats a warning only when there is news, such
as another error. Each node logs these two lines once:

- `older releases can no longer start on this store`
- `the upgrade is finished; shared data now has its new form`

The messages that begin with `no shard can go back to an older node`
appear in the log again when the number of shards without an owner
changes, or after a warning about a silent shard. So
`the older nodes can be removed` can come more than once.

### A process without a placement controller

An ordinary DSQL server that runs alone opens its addresses for gRPC and
for Nexus completions after it has recorded the migrations. Until then
both refuse every connection, and its start can still fail. It takes up
to ten shards at once. Each shard answers as soon as it recovers. A call
for another shard gets `UNAVAILABLE`, and clients try again.

`/healthz` returns 200 from the beginning. `/readyz` returns 503 until
each shard has been tried once.

| Message | What to do |
| --- | --- |
| `taking shards: 12 of 32 answer` | Wait. If the number doesn't grow, the log names the shards that can't be taken, and why. If it stays at zero, check the log for a failed read of the shards' leases. A successor also shows zero while it builds its parts or records the migrations. |
| `31 of 32 shards answer` | Nothing yet. Each shard has been tried once. The server tries the missing one again every five seconds. |
| `31 of 32 shards answer; shard 7 answers nothing: <error>` | The shard has failed for a minute. Repair what the error names. The server goes on trying. |

After the first try of every shard, `/readyz` returns 200 until the
server stops or hands over, even when a shard fails. A platform that
restarted the server for one shard would silence all the others. When
every shard answers, the message clears, and only then can the server
record the end of the upgrade. If that write fails, it logs the reason
and tries again after five seconds. When it has succeeded, the server
logs `the upgrade is finished; shared data now has its new form`, and
the [calls that were held back](../operations/upgrades.md#while-releases-are-mixed)
work.

#### A successor

A successor is a server that is started while another one still serves
the store alone, and that takes over when the other one stops. The
setting for it is
[`runtime.successor`](../provisioning/deployment-configuration.md#one-server-on-dsql).
Many platforms stop the old server only when the new one is ready. So a
successor listens on its gRPC address, and `/readyz` returns 200, as
soon as it has prepared the schema. It stays ready until it stops or
hands over, even while it waits or when a shard fails.

Until it has recorded the migrations, calls to its gRPC services get
`UNAVAILABLE` and ordinary HTTP requests get 503. A load balancer
already sends it a share of the calls. They fail, and clients try them
again until the old server has stopped serving. A health check that
calls a gRPC service that Tokeira doesn't have gets `UNIMPLEMENTED`,
before the change and after it.

If the holder that it finds first reports an older release, the
successor asks it to hand over. Its log then says
`asked <owner> of release <release> to hand over`. If the log says only
`waiting for <owner> to stop`, that holder hasn't been asked. Tokeira
0.9.1 reports no release, so stop it yourself.

These two messages come with 200, besides those above:

| Message | What to do |
| --- | --- |
| `waiting until <time>: this process's own last hold on tokeirad-owner ended without a release` | Leave the successor running. It lost its hold on the store before it could serve, or got no answer when it released the claim. The log says why. |
| `the store can't be reached; trying again: <error>` | Leave the successor running, and restore access to the store. The successor keeps trying and repeats the error in the log every minute. |

#### When the server hands over

The holder logs `handing over to <owner>`. Its `runtime` check says
`handed over to <owner>` and `/readyz` returns 503 before it closes its
listener. Its `/healthz` still returns 200. Wait for the new server to
answer calls and for the old server to log
`<owner> has taken over; this process can be removed`. The owner can
appear as `a newer release` if the store has a newer data version.
The old server then stays idle until stopped.

If nobody holds the store ten seconds after the old server has released
it, the old server listens again and takes the store back. Keep its
address free. While another program has the address, the old server logs
`the listener address is still in use; checking the claims before trying again`
once a minute. As soon as it listens, its `runtime` check says
`nobody took over; taking the store back`. `/readyz` returns 503 until it
has tried every shard again. The successor's log says why that one didn't
take over. A slow successor can ask again and cause a second
interruption. If the old server exits after it has logged
`no attempt to release the owner claim succeeded; leaving it to expire`,
the next server waits until the claim has expired, and then five minutes
more.

#### Reading the startup times

A server that runs alone logs `each shard has been tried once`. That
line says in milliseconds how long each part of its start took. The line
`tokeirad gRPC server listening on <address>` comes after it, so some
shards may have answered before.

| Field | Interval |
| --- | --- |
| `prepare_ms` | From startup to the first request for the claim |
| `claim_wait_ms` | From that request until the process had the claim, including starts that it gave up |
| `noticed_ms` | Only for a successor that waited: from its last look that still found the holder until the request that got the claim. The holder released the claim in between |
| `quiescence_ms` | The wait after a process that ended without releasing its claim |
| `build_ms` | From the end of that wait until the server was ready to record the migrations |
| `record_ms` | Time to record the migrations, including any wait for the claim of an engine inside another program |
| `first_shard_ms`, `last_shard_ms` | From the recording until the first and the last of these shards answered |

**How long nothing answered.** For an ordinary start, add all the parts
up to `record_ms`, and `first_shard_ms` or `last_shard_ms`. For a
successor, leave out `prepare_ms` and `claim_wait_ms`, because the old
server served meanwhile, and count `noticed_ms` in their place. In both
cases add the time that the old server took to stop. Its own log shows
that, from `shutdown signal received` or `handing over to <owner>` to
`released the DSQL owner claim`. If you started the new server only
after that, add the time in between too. The sum is an upper bound,
because `noticed_ms` begins just before the release.

If a successor loses its claim or the store before it can serve, it
gives that start up and begins another one. Nothing may answer
meanwhile, and the sum above leaves that time out: it is a part of
`claim_wait_ms`. The log then has this warning, with the cause in
`error`:

```text
this process lost its claim or the store before it could serve; it takes the claim and builds again as soon as it can
```

## Metrics

Every application metric must be declared in a manifest before it is used by a
dashboard or alert. The manifest records the metric type, unit, owner,
description, labels, and label cardinality classification.

Metric names follow these conventions:

- Counters end in `_total`.
- Duration histograms end in `_seconds`.
- Ratio gauges end in `_ratio` unless explicitly exempted.
- Existing emitted metric names are authoritative. Do not rename production
  metrics without updating dashboards, alerts, autoscaler queries, and smoke
  tests in the same change.

Metric labels must be bounded. Use enum-backed helpers where possible.
Configuration-bounded labels such as `namespace`, `task_queue`, `partition_id`,
`shard_id`, and `lane_id` are allowed only when their bounds are documented.
Never use workflow IDs, run IDs, request IDs, trace IDs, raw SQL, raw error
messages, node endpoints, or ECS task ARNs as metric labels. Those values belong
in structured logs or spans.

[Nexus tasks between nodes](../architecture/040-delivery-broker.md#nexus-tasks-between-nodes)
lists the metrics that show whether Nexus tasks reach workers at another node.

## Logs

Production logs are JSON. Local development may continue to use text logs.
Production JSON records include service, cluster, deployment, and node/task
identity where available. Span-scoped logs include trace correlation fields when
the tracing layer is active.

Sensitive fields are redacted before they are exposed through logs or config
snapshots. Treat passwords, tokens, credentials, private keys, authorization
headers, and credential-bearing connection strings as sensitive by default.

## Traces

HTTP/gRPC boundaries use W3C TraceContext. Runtime lane dispatch is channel
based, so it uses correlation attributes instead of holding a parent span across
an async boundary. The dispatch envelope carries `origin_trace_id` and
`origin_span_id`; the lane processing span records those values as attributes.
This avoids the span lifecycle coupling that previously caused panics under
high-concurrency cancellation.

Hot or cancellable paths should use explicit manual spans around stable
boundaries. Avoid broad `#[instrument]` on storage commit paths, lane execution,
and other high-throughput async futures unless the span lifecycle has been
audited.

OTLP trace export is configurable. Metrics are exposed in Prometheus format;
the selected platform decides whether and how to collect them.

## Compose Deployment

The Compose platform chooses Mimir, Loki, Grafana, and Alloy. Its generated
configuration includes:

- Alloy scrape jobs for Tokeira processes and infrastructure services.
- Loki forwarding for logs.
- Grafana dashboard provisioning.
- Mimir alert rule provisioning.

Dashboard JSON lives under `platforms/compose/observability/dashboards/`. Alert
rules live under `platforms/compose/observability/alerts/`. The Compose
generator discovers these
artifacts and renders them into the managed observability config tree.

## ECS Deployment

The ECS definition exposes process observability endpoints inside the private
network. Each task gets observability environment values for service, cluster,
deployment, metrics bind address, and JSON logging. Alloy uses task-scoped Docker
discovery for log collection and local metrics scrape configuration for each service.

Dashboard and alert artifacts are included in the ECS observability provisioning
resources so Grafana and Mimir can be hydrated without public endpoints.

## Smoke Check

Use:

```bash
tkr observability check
```

For a definition-backed deployment, `tkr` forwards this read-only command to
the deployment's bound `tkp`. The provisioner admits the recorded definition,
realizes its desired resources in memory, and delegates the entire check to the
capability in that platform's `PlatformDeclaration`. The framework prescribes
neither an observability stack nor common check categories. A platform that
does not declare the capability reports the command as not applicable.

The framework does not acquire the operation lock, invoke provisioner gates,
contact providers, or write deployment files while dispatching the check. Each
platform implementation must likewise remain read-only.

The current Compose capability validates Compose's own rendered Alloy scrape
jobs, Grafana dashboards, and Mimir alert rules. Those checks describe Compose,
not a requirement on other platforms. Local `deployment.toml` deployments use
the Local in-process check.

To validate one Grafana dashboard without selecting a deployment or assuming
a platform stack, select Grafana-only mode and pass the dashboard JSON file
itself:

```bash
tkr observability check --grafana --path /path/to/dashboard.json
```

This explicit mode is independent of any selected platform. It runs
`DashboardValidator` over that file and reports a single
`grafana-dashboard` `PASS` result. It does not run the Alloy or alert-rule
checks, report live-backend reachability, or admit a deployment. `--grafana`
and `--path` require each other; `--path` is not a generic rendered-stack input.

Per-deployment checks complement platform-owned unit tests. A platform can use
unit tests to validate its shipped sources and its declared capability to
validate the deployment-specific realized result.

## Grafana Dashboards

These conventions apply only when a platform chooses Grafana or when an
operator explicitly uses `--grafana`. They are not a requirement to deploy
Grafana.

The dashboards currently shipped by Compose cover:

- Broker/runtime health.
- gRPC edge health.
- Storage/projection health.
- DSQL connection health.
- OCC contention.
- Placement controller.
- Autoscaler.
- Projection workers.
- Infrastructure health.

Dashboards must use declared metric names, smooth line interpolation, explicit
units, descriptions, meaningful legends, and the `$datasource` template
variable. Do not put high-cardinality labels in legends.

## Compose Alerts

Alert rules are stored in
`platforms/compose/observability/alerts/observability-alerts.yaml`. Each alert
includes bounded severity and service labels plus a summary and description.
Runbook URLs are intentionally not emitted until the production-observability
surface defines a stable public documentation home.

## Implementer Notes

- Add every new metric to a manifest before using it.
- Keep labels bounded; never add workflow/run/request/trace identifiers as
  metric labels.
- Use typed label enums instead of ad-hoc strings on hot paths.
- Use manual spans on hot or cancellable async paths.
- When a platform ships dashboards or alerts, keep its validation tests beside
  that platform's content and declare any deployment-specific check through
  `PlatformDeclaration`.
- Keep platform defaults private-network friendly. Public observability
  endpoints are not required by the process telemetry contract.
