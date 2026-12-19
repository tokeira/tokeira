# Upgrade visibility attributes

Before starting this release on an existing DSQL database, run
`tokeirad storage visibility-upgrade` for a fleet or use the
[embedded calls](#run-the-upgrade-from-an-embedded-host).
The upgrade restores Text values that earlier writers could
omit and indexes their words in order. For example, a workflow with
`Notes = '東京'` can be missing its entire Text index entry even though its
state still contains the value. The command can recover that value from
verified state.

Both embedded and listener-backed engines check completion before taking
ownership. An empty database establishes completion with fixed first-key
probes. Memory storage needs no visibility upgrade. For outbound recovery
from a snapshot, use `restore_maintenance_snapshot(&bytes)` as shown in
[Recover an in-memory snapshot](outbound-recovery-cutover.md#recover-an-in-memory-snapshot).

An embedded host gets `EmbeddedEngineStartError::VisibilityUpgradeRequired`
when the visibility upgrade is incomplete. If startup reports
`EmbeddedEngineStartError::OutboundRecoveryRequired`, follow the
[outbound recovery instructions](outbound-recovery-cutover.md) before retrying.

## Prepare the database

1. Take a compatible backup. Stop **every writer**, including embedded
   processes, projectors, maintenance processes and any older servers without
   leases. Keep them stopped through verification. Expired leases alone cannot
   establish that all writers have stopped.
2. Apply the release's forward schema migrations. Complete any required
   [outbound recovery preparation](outbound-recovery-cutover.md) first. It
   can advance workflow state beyond the published visibility version.
3. For a fleet, use an explicit DSQL server configuration and the usual credential
   provider. Both the command and `tokeira_engine::run_visibility_upgrade` use
   the fleet's DynamoDB connection ledger. Neither starts a runtime, claims a
   node or opens a listener.

The supported state formats start at v0.2.0. Raw v0.1.x databases require
recreation at the v0.2.0 boundary. Preserve the backup before any recreation.

## Review a plan

Planning is read-only. A fleet can inspect a plan in advance on a database
with the required schema. Generate a fresh plan after stopping writers and
finishing all other preparation. An embedded host must stop every engine
before opening the store, even to inspect a plan.

```sh
tokeirad storage visibility-upgrade --config file:maintenance.toml plan > visibility-plan.json
```

Read the JSON before applying. `examined` counts publication keys.
`case_counts` gives the full count for each case. `cases` shows the first
100 keys per case with published, source and pending versions. This includes
`deleted`, `no_registered_text` and each reason a key is unresolved. The
separate `unresolved` list shows the first 100 unresolved keys across all
reasons, so a key can appear in both lists. The digest covers every key,
including those outside the samples. Versions are pairs of authority epoch
and transition sequence. The report contains no attribute values or workflow
payloads. Keep the report private because it identifies executions.

| Step | Counts to review | Durable progress name |
| --- | --- | --- |
| Copy | `legacy_cells` and `legacy_values` | `visibility_attr_cell_copy` |
| Recover | `originals_missing` and the counts for restoring, publishing and deleting | `visibility_text_original_repair_v1` |
| Order words | `ordered_missing` and `ordered_reused`, including cells supplied by recovery | `visibility_text_unicode61_d2_v1` |

The `copy`, `repair` and `rebuild` estimates count logical reads and writes.
Allow extra time for multipart state, older accumulator seeds, secondary
indexes, rollups, cleanup, retries and progress updates. Existing rows can
reduce actual inserts. Verify that `live_leases` and `unresolved_count` are
both zero. Record the reviewed `digest`.

## Resolve a refusal

The plan shows the first 100 unresolved keys and the full count. Apply
refuses the entire plan while any remain. Check each key against a verified
backup from the same database.

| Finding | Action |
| --- | --- |
| A writer lease remains live | Stop the writer, wait for lease expiry and regenerate the plan. |
| State is older than visibility, a source is missing, or identities differ | Restore consistent state and publication data. A live workflow without state needs a newer matching pending deletion to establish removal. |
| An activity root is missing or older than visibility | Verify the root, execution identity, authority epoch and transition count against the backup. |
| Internal Text cells disagree with state | Check the original, distinct tokens and tokenless sentinel at the reported version. Restore consistent data from the backup. |
| An envelope, attribute or pending image cannot be decoded or disagrees with stored data | Check the source release and restore verified records. A blank or missing value cannot substitute for corrupt data. |
| The digest changed before apply | Check for active writers or other maintenance, then regenerate and review the plan. |
| An interrupted upgrade reports a different target inventory | Keep writers stopped. Restore the reviewed database from the compatible backup and repeat preparation and review. |

Never edit the progress rows or manufacture a deletion, original or token.
If the evidence cannot be restored, leave the database stopped for investigation.

## Apply and resume

Replace `REVIEWED_DIGEST` with the exact digest you reviewed.

```sh
tokeirad storage visibility-upgrade --config file:maintenance.toml apply \
  --plan-digest REVIEWED_DIGEST --confirm-stopped-writers
```

The copy resumes its own position and respects a completed copy. Recovery
compares registered Text with state. It restores missing values at the
published version. For newer workflow state it publishes a matching pending
image or builds a complete current image. A verified pending deletion can
retire a row whose state is gone. A published deletion stays deleted.

For a standalone activity, `restore_activity` restores missing values at
the same version. `publish_activity` publishes the complete newer root and
checks the result. For example, if visibility stops at (0, 7) but the root
reaches (0, 8), apply publishes (0, 8) before advancing progress. For other
components, `rebuild_component` uses the stored originals. The command
does not need the extension library.
The final step verifies or inserts one ordered cell per current Text value.

After an interruption, keep writers stopped and repeat the **same apply
command**. Completed work is durable. A repeated page reuses committed
values and guarded publications. If the upgrade already completed, repeating
apply reports completion without writing, even after servers take leases.

Check that apply reports `completed` as `true`. A subsequent plan also
reports completion. Start the new servers only then. Keep earlier writers
off the upgraded database. For rollback, stop all writers and restore the
compatible pre-upgrade backup with the corresponding release.

## Run the upgrade from an embedded host

Stop every engine **before planning** and complete any required outbound
recovery first. Use the same embedded configuration as startup. Keep all
writers stopped and run only one maintenance process. The opener uses a local
connection ledger without DynamoDB. A managed cluster needs its ready
descriptor. The opener checks the schema without migrating it and reports
`SchemaMigrationRequired` or `SchemaIncompatible` as at embedded startup.
It refuses live writer leases with `OutboundPreparationError::LiveLeases`.
Wait for expiry and retry. The opener never retires DSQL leases or takes
ownership, so keep other processes from starting during maintenance.

Call `upgrade(&config, None).await?` to inspect the plan. If incomplete, review
and save its digest. Only after confirming all writers are stopped, call
`upgrade(&config, Some(&digest)).await?`. Reuse that digest after interruption.
Start the engine only when the call returns `true`.

```rust,no_run
use tokeira_engine::{EmbeddedEngineConfig, embedded_maintenance_store, visibility_maintenance};

async fn upgrade(config: &EmbeddedEngineConfig, reviewed: Option<&str>)
    -> Result<bool, Box<dyn std::error::Error>>
{
    let store = embedded_maintenance_store(config).await?;
    let result = visibility_maintenance(&store, reviewed.map(|digest| (digest, true))).await;
    let shutdown = store.shutdown().await;
    let plan = result?;
    shutdown?;
    println!("{plan:#?}");
    Ok(plan.completed())
}
```
