# Upgrade visibility attributes

This release matches Text search attributes by their words in order, in any
script. Releases up to 0.9.1 stored only the separate ASCII words of a value, and
nothing at all for a value without one, such as `東京`. A DSQL database that such a
release wrote gets the missing rows from a **visibility pass** that runs in the
background while nodes serve. It needs no command and no stop.

A database that this release created is complete from the start. Memory storage
needs no pass.

## What the pass does

The pass starts by itself once the [upgrade](upgrades.md) of the store is finished,
which is usually about two minutes after the last older node has gone. Until then such a
node could still publish a run without the new rows. A process that runs alone finishes
the upgrade itself once all of its shards answer, and its pass starts then.

The pass runs on the node that holds shard 0. It visits every published run once, 256 at
a time:

- It restores a Text value that is missing. The value comes from the run's own
  state, from its newest publication that is still waiting, or from the stored
  root of a standalone activity. The pass never makes a value up.
- It writes the words of each Text value in order.
- It publishes a run whose state is ahead of what is published, as the
  projector is about to do.
- It records a run whose values it can't restore, and goes on.

The pass keeps its position in the database. When its node stops, the next one
goes on from there and repeats at most one page. Client calls, workflows and
publications go on throughout, and each run that is published meanwhile gets its
rows with that publication.

The pass uses the same connections as client calls. It works on at most eight runs at
once, and on no more than one for every four connections that its node holds. It begins
no run while another operation waits for a connection. On a node that is always short
of them it still begins one a second, so that it ends.

It costs about 10 round trips to the database for a run whose Text values lack only
their words in order, 15 for one that also lacks a value, 6 for a complete run and 5
where the namespace has no Text attribute. So a million runs that lack only the words
take about 10 million round trips. At 2 milliseconds a round trip and 12 a commit that
is about an hour with eight runs at once, and about eight hours with one at a time.
On a node that is short of connections without a break, one run a second makes it
about twelve days. These are estimates from the statements that it runs, not
measurements.

Until the pass has reached every run, Text matches as in 0.9.1:

- `=` finds a run by one ASCII word. It finds nothing for a phrase or for a word in
  another script.
- `!=` also holds for a run without the attribute.
- `IS NULL` holds for a Text attribute that 0.9.1 stored nothing for, until the pass
  has restored its value. A run with `Notes = '東京'` is an example.

Each node checks the marker on the first query that compares Text once its
last check is two seconds old. A query that compares no Text needn't wait for
that check. Once a node sees the marker complete, it keeps using ordered words.

## Watch it

```sh
tokeirad storage visibility-upgrade --config file:maintenance.toml status
```

Use an explicit DSQL server configuration and the usual credential provider. The
command only reads, and nodes may serve while it runs. It takes its connections
from the fleet's shared allowance, starts no runtime and opens no listener.

| Field | Meaning |
| --- | --- |
| `complete` | Whether the pass has reached every run. |
| `unresolved_count` | How many runs it couldn't restore. |
| `unresolved` | Each of those runs, with its published version and a `reason`. |

`complete` can be `true` while runs are unresolved. The report holds no attribute
values, but it identifies executions, so keep it private.

While `/readyz` still names older nodes, the pass hasn't started. The node that runs it
logs whether it starts at the first run or goes on from the stored position. It logs the
pass's counts every hundred pages and at the end:
`reached`, `restored`, `given_words`, `already_complete`, `moved`, `unresolved` and
`completed_later`. A run counts as `moved` when something else published it first. The
node also logs a warning for each run that it records and, unless it is stopping, for
each call that it has to repeat.

The pass repeats a failed call after 1 second, then after twice as long each time, up
to 30 seconds. It doesn't give up during an outage, and it blames no run for one: a run
whose calls keep failing is recorded as `read_failed` only while the database answers
other calls. Before the pass ends it looks at those runs once more. `completed_later`
counts the ones that it could complete then.

A start [refuses](upgrades.md#if-something-looks-wrong) a store whose search attributes
from before 0.7.0 were never copied. If the record of that copy is lost later, the pass
logs one warning and writes nothing. Restore the table `execution_visibility_attr_copy`
from a backup, then start the node again.

## What each reason means

An unresolved run stays in lists and counts, and every filter finds it except one on
its Text attributes, which can miss it. Workflow execution isn't affected. The run's
next publication stores every value and removes the record, so an open run usually
needs no repair.

| Reason | Meaning | What to restore |
| --- | --- | --- |
| `absent_without_newer_deletion` | The workflow run's state is gone, and no deletion of it waits to be published. | The run's state, from a backup. |
| `state_older_than_publication` | The workflow run's state is behind the version that was published from it. | The run's newest state. |
| `undecodable_state` | The workflow run's state is damaged. | The run's state. |
| `unsupported_state_envelope` | The workflow run's state has a form that this release doesn't read. | Nothing, if a newer release wrote it: run the repair with that release. Otherwise the run's state. |
| `undecodable_pending_image` | The publication that waits for the run is damaged. | The waiting publication. |
| `inconsistent_pending_image` | The run's state and the publication that waits at the same version hold different attributes. | Whichever of the two is wrong. |
| `missing_activity` | The standalone activity has no stored root. Usually a client has deleted the activity with a release up to 0.9.1, which left its entry in lists. | Nothing, if the activity was deleted: the record stays and does no harm. Otherwise the activity's nodes. |
| `activity_version_mismatch` | The activity's root is behind the version that was published from it. | The activity's newest nodes. |
| `undecodable_activity` | The activity's root is damaged. | The activity's nodes. |
| `identity_mismatch` | The run's data names another run, workflow or component than its publication. | The data or the publication, whichever is wrong. |
| `invalid_publication` | The published row's version or lifecycle isn't one that any release writes. | The published row. |
| `invalid_text_data` | A stored value or one of its words contradicts the run's own value. | The run's visibility rows at the published version. |
| `undecodable_registration` | The registration of one of the run's search attributes is damaged, so nothing says whether the attribute is Text. The node's log names the namespace and the attribute. | The attribute's row in `sa_registry`. |
| `read_failed` | Reading the run's data or writing its rows failed again and again, while the database answered other calls. | Usually nothing. Look for the cause in the node's log, then repair. A very large value that was imported from an earlier release is an exception. Its words are stored at about twice its size, which can pass the database's limit for a column. Then every repair ends in this reason again, nothing is to be restored, and a filter on the words can miss the run. |

Restore data only from a verified backup of the same database, and only for the
runs that are listed. Never edit the pass's position, and never write a value, a
word or a deletion by hand.

## Repair a run

A repair does for the listed runs what the pass does, after you have brought their
data back. It can't set, blank or force a value. Nodes may go on serving.

1. Print the status, and save the records that you want to repair as a JSON array in
   a file:

   ```sh
   tokeirad storage visibility-upgrade --config file:maintenance.toml status \
     | jq '[.unresolved[] | select(.reason == "undecodable_state")]' > runs.json
   ```

2. Restore the runs' data.
3. Plan the repair. This writes nothing:

   ```sh
   tokeirad storage visibility-upgrade --config file:maintenance.toml \
     repair plan --runs runs.json
   ```

   `found` is `restorable`, `moved`, or the reason why a run still can't be restored.
   `action` is what an apply would do: `restore_values`, `write_ordered_words`,
   `publish_newer_image`, `remove_record` or `none`.
4. Apply the plan with its `plan_digest`:

   ```sh
   tokeirad storage visibility-upgrade --config file:maintenance.toml \
     repair apply --runs runs.json --plan-digest REVIEWED_DIGEST
   ```

   The `result` of each run is `repaired`, `moved`, or the reason that is left.

`moved` means that the run was published again after its record was printed. That
publication stored every value, so nothing is left to do.

An apply writes nothing if the runs' data has changed since the plan. Make a new plan
then. An open run can change at any moment, and its next publication repairs it
anyway. Both commands refuse a run that has no record. After an interrupted apply,
print the status again: the runs that were repaired are no longer in it.

## From an embedded host

An embedded engine needs no command either. To print the status or to repair, stop
every engine that uses the database and wait until its leases have expired. The
opener can't count another process's connections, so it refuses live leases with
`tokeira_engine::LiveWriterLeases`. It checks the schema without migrating it,
and a managed cluster needs its ready descriptor.

Call `unresolved(&config).await?` for the status and
`repair(&config, &runs, None).await?` for a plan. After reviewing it, pass the
plan's digest in place of `None`.

```rust,no_run
use tokeira_engine::{
    EmbeddedEngineConfig, UnresolvedRun, VisibilityRepair, VisibilityStatus,
    embedded_maintenance_store, visibility_repair, visibility_status,
};

async fn unresolved(config: &EmbeddedEngineConfig)
    -> Result<VisibilityStatus, Box<dyn std::error::Error>>
{
    let store = embedded_maintenance_store(config).await?;
    let status = visibility_status(&store).await;
    store.shutdown().await?;
    Ok(status?)
}

async fn repair(config: &EmbeddedEngineConfig, runs: &[UnresolvedRun], reviewed: Option<&str>)
    -> Result<VisibilityRepair, Box<dyn std::error::Error>>
{
    let store = embedded_maintenance_store(config).await?;
    let repair = visibility_repair(&store, runs, reviewed).await;
    store.shutdown().await?;
    Ok(repair?)
}
```
