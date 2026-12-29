# Deployment configuration and the `tkr` command surface

`tkr` manages named deployments under its application state directory. On macOS this is
`~/Library/Application Support/tokeira/tkr/`; on other systems the location follows the
platform application-state convention selected by the `directories` crate.

The architectural deployment shape is a custom `definition.tkd` vocabulary married to
the platform-specific, provenance-bound `tkp` that defines and realizes it. Local alone
retains an in-process development shape. A deployment records identity and selection
metadata, desired configuration, server runtime configuration, and deployment-engine
state. Compose and ECS use definition sets with deployment-local engines. EKS does not
yet provide a complete operator shape.

## Create and select a deployment

```bash
# Zero-dependency default: local plus in-memory storage
tkr deployment create --name dev

# Definition-backed Compose deployment
tkr deployment create \
  --name compose-dev \
  --platform compose \
  --storage in-memory

# Definition-backed ECS deployment using the native development engine path
tkr deployment create \
  --name production \
  --platform ecs \
  --dev-engine

tkr deployment list
tkr deployment use compose-dev
```

Without `--deployment NAME`, commands use the `.latest` selection written by create or
`deployment use`. Names are normalized to lowercase filesystem-safe entries.

Definition-backed deployments can place all authoritative provisioner state in one
pre-existing S3 prefix:

```bash
tkr deployment create \
  --name compose-dev \
  --platform compose \
  --state-bucket company-tokeira-state \
  --state-region eu-west-2 \
  --state-prefix deployments/compose-dev \
  --dev-engine
```

`--state-bucket`, `--state-region`, and `--state-prefix` must be supplied together;
omitting all three selects local state. The selection covers the envelope,
infrastructure state, runtime state, and renewable operation lease, and is recorded in
both `metadata.json` and the signed Deployment Claim so `deployment fetch` reconnects a
second seat to the same state. It does not move workflow history or DSQL storage.

The bucket is an operator-owned prerequisite. Tokeira neither changes its bucket policy
or lifecycle nor deletes the deployment prefix on destroy; the destroy path captures
the retained S3 URI before removing the local locator and reports it after teardown
succeeds. See
[State and convergence](../iac/state-and-convergence.md#remote-placement) for the object
layout, permissions, multi-seat verification, and retention contract.

`tkr deployment lock [NAME]` adds a separate mis-apply guard: mutating commands refuse a
different deployment until `tkr deployment unlock --yes` clears it. This registry lock
is distinct from TKP's renewable operation lock and from state-store CAS.

## Two directory shapes

### In-process: Local

```text
<registry>/<name>/
├── deployment.toml
├── metadata.json
├── state/
└── tokeirad.toml
```

`deployment.toml` contains platform desired configuration. `tkr` loads it into the
platform's typed config and runs command handlers in-process.

### Forwarded: Compose and ECS

```text
<registry>/<name>/
├── definition.tkd
├── metadata.json
├── tkp
├── tokeirad.toml
└── state/
```

`definition.tkd` is desired deployment data interpreted by the provisioner. `tkp` is the
provisioner married to this deployment. `tkr` detects this path by the definition file's
presence and forwards the lifecycle operations documented in
[`tkr` and `tkp`](tkr-and-tkp.md).

A forwarded deployment intentionally has no `deployment.toml`. An in-process-only
handler fails with a domain error rather than reporting a confusing missing file.

## File ownership

| Entry | Primary writer | Meaning |
|---|---|---|
| `metadata.json` | `tkr` | Registry identity, platform and storage labels, status, and timestamps. |
| `.latest` in the registry root | `tkr` | Name selected when no global `--deployment` is supplied. |
| `deployment.toml` | `tkr` template, then operator | Desired platform config for an in-process deployment. |
| `definition.tkd` | `tkr` template, then operator | Desired config and structure for a forwarded deployment. |
| `tokeirad.toml` | `tkr` template and command paths that explicitly persist derived server config | Runtime config consumed by `tokeirad`; it is not deployment-engine state. |
| `tkp` | `tkr` create/upgrade/rollback launcher | Deployment-local provisioner executable. |
| `state/` | Provisioner and convergence engines | Envelope, operation lock, retained config, infrastructure state, runtime state, and retained binaries as applicable. |

Infrastructure outputs can hydrate an in-memory platform config and can produce derived
writeback values. Persistence is a host-command responsibility; a calculated writeback
is not itself proof of provider convergence.

## Review before action

The operator contract is **plan → review → apply**:

```bash
tkr infra plan
tkr infra apply
```

For a forwarded deployment, those commands become `tkp infra plan` and `tkp infra apply`
against the same directory. Apply without `--yes` performs a plan pass and refuses only
when it finds destructive changes. Pass `--yes` after review to authorize deletes or
replacements and avoid the extra plan pass.

Full deployment teardown is one ordered operation:

```bash
tkr deployment destroy --name compose-dev --yes
```

`deployment destroy` removes workloads first, infrastructure second, and the local
deployment records last. A failure retains the directory and its state so the operation
can be retried without orphaning whatever remains.

The two live planes can also be removed independently while retaining the deployment:

```bash
tkr --deployment compose-dev deploy destroy --yes
tkr --deployment compose-dev infra destroy --yes
```

## Routing by platform

| Platform | Desired source | Lifecycle executor | Available through `tkr deployment create` |
|---|---|---|---:|
| Local | `deployment.toml` | `tkr` in-process handlers | Yes |
| Compose | `definition.tkd` | Deployment-local Compose `tkp` | Yes |
| ECS | `definition.tkd` or `definition.tkdp` | Deployment-local ECS `tkp` | Yes |
| EKS implementation components | No complete operator deployment source | No complete TKP route | No |

The EKS crate's TKD bridge and kinds do not add an EKS value to `tkr`'s current
`--platform` enum and do not provide a `ProvisionerPlatform` or `tkp` target.

## Forwarded and in-process commands

Some command names are deliberately shared while their executor differs:

| `tkr` surface | In-process behavior | Forwarded behavior |
|---|---|---|
| `definition check` | Refuses because `deployment.toml` is configured, not interpreted. | Launches TKP definition check. `--path` can check a definition without a deployment. |
| `infra plan/apply/destroy` | Runs platform infrastructure handlers. | Launches matching TKP infra verb. |
| `infra status` | Runs in-process status. | Launches TKP describe. |
| `deploy plan/apply/destroy` | Runs workload engine handlers. | Launches the matching TKP deploy verb. |
| `deploy status` | Runs in-process status. | Launches TKP describe. |
| `scale up/down` | Runs platform operations. | Launches TKP scale; Compose returns `NotApplicable`. |
| `scale status` | Runs platform status. | Launches TKP describe. |
| `deployment describe/apply/upgrade/rollback` | These provisioner lifecycle verbs expect a forwarded directory. | Launches the trust-aware TKP flow. |
| `logs`, `port-forward` | Runs typed Local handlers. | Launches the corresponding TKP capability. |
| `schema` | Runs the Local DSQL handler. | No TKP forwarding path. |

The global `--deployment NAME` selects the target. `--json` and `--detail` control
operator reports and cross into forwarded read-only commands. `--explanation PATH` can
persist a standalone explanation model for plan/apply where supported.

## Representative command tree

The concise tree below emphasizes deployment operation. `tkr --help` and each
subcommand's help are authoritative for flags and additional developer, CI,
compatibility, diagnostics, image, and observability commands.

```text
tkr [--deployment NAME] [--json] [--detail]
├── deployment
│   ├── create [--name NAME] [--platform local|compose|ecs]
│   │          [--storage in-memory|dsql] [--region REGION]
│   │          [--bundle --build-image IMAGE@sha256:DIGEST]
│   │          [--state-bucket BUCKET --state-region REGION --state-prefix PREFIX]
│   ├── list
│   ├── use NAME
│   ├── lock [NAME]
│   ├── unlock --yes
│   ├── destroy --name NAME --yes
│   ├── describe
│   ├── apply [--yes]
│   ├── upgrade
│   └── rollback
├── definition
│   └── check [--path FILE_OR_DIRECTORY]
├── infra
│   ├── plan [--module NAME] [--explanation PATH]
│   ├── apply [--yes] [--module NAME] [--explanation PATH]
│   ├── destroy --yes [--module NAME]
│   └── status
├── deploy
│   ├── plan [--explanation PATH]
│   ├── apply [--yes] [--force] [--explanation PATH]
│   └── status
├── scale
│   └── up [SERVICE] [REPLICAS] | down [SERVICE] [REPLICAS] | status
├── logs SERVICE [--follow] [--tail N]
├── port-forward SERVICE
├── schema
│   └── setup --yes | status | validate
└── config
    └── show
```

`--module` and `--force` are in-process options. Forwarding preserves an option only when
the TKP command has the corresponding contract.

## Lifecycle examples

### Local

```bash
tkr deployment create --name local-dev
tkr deploy plan
tkr deploy apply
```

Local has no infrastructure stage. Its server process is managed by the in-process local
platform.

### Compose

```bash
tkr deployment create --name compose-dev --platform compose --storage in-memory
tkr definition check
tkr infra plan
tkr infra apply
tkr deployment describe
```

Creation has already realized the provisioner envelope and retained revision `0`; the
first apply only converges the interpreted definition. Compose workloads are
infrastructure resources, so deploy plan/apply are an
alternate namespace over the same realized universe rather than a separate runtime
store transition.

### ECS

```bash
tkr deployment create \
  --name production \
  --platform ecs \
  --dev-engine

tkr definition check
tkr infra plan
tkr infra apply --yes
tkr deploy plan
tkr deploy apply --yes
```

ECS desired state, image repositories, infrastructure, workloads, and state placement
are owned by the recorded definition and its bound provisioner. Provider choices are
edited in the staged definition before the first apply.

## Image and schema configuration

`tkr image build` remains deployment-independent and uses Dagger. Definition-backed
platforms declare their own image inventory and publication behavior; the in-process
Local platform has no image list, push, or mirror path. Runtime state recording of
`repository:tag` is not proof that an image was built or published.

Use `tkr schema setup --yes` to create the schema on an empty DSQL store before
starting a listener-backed node. Check the version with `tkr schema status` and the
migration files with `tkr schema validate`. These commands use the deployment's
`tokeirad.toml` when it selects `infrastructure.storage = "dsql"`.
A new store keeps the deployment's `infrastructure.placement.shard_count`, which is
32 when the file sets none. Choose it before setup, because the store refuses a
server that routes by another count.
See [DSQL storage](../architecture/050-dsql-storage.md).

### Starting on a served store

This section is for a store that an earlier release already serves.
Follow [Upgrading Tokeira](../operations/upgrades.md) for the backup, the
order in which to replace processes, and the way back.

A new release adds tables and columns to the store. It does that in two
steps. First a starting node **prepares** the changes, called migrations,
while the old release goes on serving. Later one node **records** them:
it writes to the store that they are complete, and from then on the
release before can't start on this store.

**Take the backup before you start as many new nodes as there are old
ones.** A new node can record the migrations while the old nodes still
run, before any shard moves. For a process that runs alone, take the
backup before you start the new one.

At its start a node opens its database connections for up to 30 seconds.
The schema check then waits up to 80 seconds for one. A node that never
gets one exits after about 110 seconds.
See [connection startup](../architecture/060-connection-management.md#startup).

| `infrastructure.dsql.migration_policy` | What happens at startup |
| --- | --- |
| Unset or `automatic` | A node prepares missing migrations before asking for the store or joining a controller. Other nodes can wait for that preparation. Tokeira 0.9.1 can serve and restart while the recorded version stays unchanged. |
| `validate_only` | The node checks without preparing. If migrations are missing, remove the setting or prepare them with `tkr schema setup --yes`. A fully prepared store passes this check even before recording. |

Bring a served store below V136 to Tokeira 0.9.1 first. Then let 0.10.0 serve
it, as every store of 0.9.x, until
[that upgrade is finished](../operations/upgrades.md#what-this-page-covers).
Both policies refuse a schema newer than the release can read.

When a node records the migrations:

- **In a fleet,** once the controllers have heard from at least as many
  new nodes as old ones for 30 seconds, and no process running alone
  holds the store. If an old node stops within those 30 seconds, and
  there are still enough new nodes, the recording doesn't wait for their
  end. If no old node is left, the node that takes the first shard
  records them.
- **A server running alone** records them just before it takes the
  shards.

Until the recording you can remove the new nodes, and 0.9.1 goes on and
can restart. A wrong setting or an address in use also ends a start before
the recording. There is one rare exception. A server that runs alone
opens its addresses right after the recording. If another program takes
one of them in that moment, the start ends, and the recording stays.

**After the recording, 0.9.1 cannot start on this store**, even if a
process has already passed the schema check and is waiting for the store.
Going back requires restoring the backup and loses the writes made since
it was taken. See
[prepared migrations](../architecture/050-dsql-storage.md#prepared-migrations).

### One server on DSQL

Without `infrastructure.placement.controller_endpoint`, a server takes
every shard of its store. Only one such server or one embedded engine, an
engine inside another program, can work on a store at a time. To keep the
others out, it holds a **claim**, a row in the table
`tokeira_control_lease`. A server's claim is `tokeirad-owner` and an
engine's is `embedded-owner`. Each checks both rows.

The claim lasts 60 seconds and is renewed every 20. If another owner
takes it or no renewal is confirmed for 40 seconds, the server stops
admitting work and exits with an error. The error contains
`this process lost its hold on the store` and says which of the two it
was.

What a server does while another process holds the store depends on
`runtime.successor`:

| `runtime.successor` | While another process holds the store |
| --- | --- |
| `false` (default) | The server tries again every five seconds for up to 80 seconds. It doesn't listen meanwhile. If the claim stays busy, it ends with an error that names the holder and the expiry. Stop the holder before you start the replacement. |
| `true` | The server prepares the schema, then listens on its gRPC address and reports ready. It looks at both claims every 250 milliseconds, without a time limit, and takes the store as soon as it is free. Until it can serve, it refuses each call as one to try again. |

An embedded engine tries once. If another process holds the store, its
start [returns an error](../crates/engine.md#replacing-an-embedded-engine-on-dsql).

A server that stops cleanly releases its claim, so the next one starts at
once. After a crash the claim stays for up to 60 seconds. The next server
then waits five minutes more, because a last write of the old one may
still be on its way. It logs whom it waits for and until when. If another
process takes the other claim meanwhile, the server waits up to 80
seconds for that one too. See
[recovery without a controller](../architecture/090-failover-and-recovery.md#a-process-running-alone).

**A successor asks an older server to hand over.** It asks the holder
that it finds first, if that one reports an older release, and repeats
the request every five seconds. A server of this release looks for a
request each time it renews its claim, after it has tried every shard
once. Tokeira 0.9.1 needs a manual stop. Until then the successor logs
the holder at once and every ten seconds, for example
`waiting for <owner> to stop`.

**What ends a successor's wait.** An error of the store doesn't. If the
store fails, or an embedded engine takes it, before the successor has
recorded the migrations, the successor gives up its claim and waits
again. A wrong setting ends the start, and so does a store that a later
release has already changed.

**Addresses.** When both servers run on one host, give each its own gRPC
address and its own `infrastructure.network.metrics_addr`. If one of them
is in use, the start ends before the server takes the claim. The successor
can have the `policy.nexus_completion.http_addr` of the old server, which
is free when that one stops. The successor tries for five seconds to get
it.

**The setting can stay in the configuration.** A server that finds no
holder starts at once. But it is ready before its shards answer. If you
start a second one by mistake, it waits too, and takes over when the
first one stops. If it is of a newer release, it asks the first one to
stop, and upgrades the store. A load balancer sends calls to a waiting
server as soon as it is ready, and they all fail. Read
[its message](../platforms/observability.md#a-successor) and not only its
status.

Use `runtime.successor` only for a server that runs alone on DSQL. The
start refuses it together with a controller endpoint, with an in-memory
store, and in the configuration of an embedded engine. If you return to
0.9.1, remove the `[runtime]` section, because that release refuses it.
See
[replacing a standalone server](../operations/upgrades.md#one-process-running-alone),
[automatic handover](../operations/upgrades.md#from-this-release-to-a-later-one)
and [replacing an embedded engine](../crates/engine.md#replacing-an-embedded-engine-on-dsql).

For controller-managed startup, see [runtime peer credentials](../operations/peer-credentials.md) for generation, installation and stopped-node rotation.

## Operating and inspecting

Use these read paths before mutation or when a gate refuses:

- `tkr deployment list` identifies registry entries and the selected deployment;
- `tkr config show` renders effective Local configuration;
- `tkr definition check` verifies a forwarded deployment source;
- `tkr infra plan` and `tkr deploy plan` show desired changes;
- `tkr deployment describe` reports the forwarded provisioner binding and state facts;
- `--detail` adds evidence; and
- `--json` emits the complete structured report where the command supports the output
  contract.

## Further reading

- [Provisioning overview](README.md) — `tkr`/`tkp`/`tkd` responsibilities.
- [`tkr` and `tkp`](tkr-and-tkp.md) — exact forwarding and launcher trust.
- [Deployment definition programming guide](deployment-definitions.md) — abstract
  authoring and interpreter mechanics.
- [Definition patterns and current practice](deployment-definition-patterns.md) —
  concrete source idioms and platform vocabulary assembly.
- [The provisioner](provisioner.md) — envelope, binding, locks, and revisions.
- [Platform support](../platforms/README.md) — environments and implementation status.
