# Upgrading Tokeira

You upgrade Tokeira by deploying the new release. There is no upgrade command:
the new processes upgrade the store themselves. This page says what to do, in
which order, and what you see at each step.

- [What this page covers](#what-this-page-covers)
- [What doesn't survive](#what-doesnt-survive)
- [The backup and the way back](#the-backup-and-the-way-back)
- [A fleet, step by step](#a-fleet-step-by-step)
- [One process running alone](#one-process-running-alone)
- [From this release to a later one](#from-this-release-to-a-later-one)
- [While releases are mixed](#while-releases-are-mixed)
- [If something looks wrong](#if-something-looks-wrong)
- [How long it takes](#how-long-it-takes)

## What this page covers

The page covers the way from Tokeira 0.9.0 or 0.9.1, called 0.9.x here, to this
release, on a DSQL store. It leads through 0.10.0. There are two kinds of deployment, and
they differ in one important way:

- **A fleet** is several `tokeirad` nodes with a controller. It keeps answering
  during the upgrade. Some calls are held up for a moment while the first new node
  prepares the schema. Runs are divided into shards, 32 by default, and each
  shard moves once from an old node to a new one. A shard is silent only during
  its own move.
- **A process running alone** is a `tokeirad` without a controller, or an engine
  embedded in your own program. Only one such process can use a store. It has a claim
  on the store, and the next one waits for that. So **the whole service is silent**
  between the old process and the new one.

**Take the releases one at a time.** A release finishes only the upgrade from the one
before it, and the next release refuses a store on which that isn't finished. So a store
of 0.9.x goes to 0.10.0 first:

1. Upgrade to 0.10.0. Everything that this page says about an upgrade from 0.9.x is about
   this step, and "this release" and "the new release" are 0.10.0 in it.
2. Let 0.10.0 serve until that upgrade [is finished](#6-wait-for-the-end). A process
   running alone finishes it as soon as every shard answers.
3. Upgrade [from 0.10.0 to this release](#from-this-release-to-a-later-one).

A fleet keeps answering in both upgrades. A process running alone is silent in each of
them, for the time that its section names. If you start this release on a store of 0.9.x
all the same, it says so and ends. It writes nothing, and 0.9.x goes on serving.
`tkr schema setup` of this release says the same and prepares nothing.

Before you begin, know this:

- A store with an older schema than that of 0.9.0 is refused, and nothing is
  written to it. Upgrade it to 0.9.1 first, and then to 0.10.0.
- If every old process has stopped, a process running alone can
  upgrade the store at once. In a fleet with no old nodes, the first shard offer
  can trigger the upgrade. Take the backup before either start.
- A process running alone tries to take every shard of the store that you give
  it. Never start one on a fleet's store. It leaves live fleet leases in place,
  but the fleet takes no new shards while that process holds the store.
- When this release sets up a store that no process has served yet, with
  `tkr schema setup` or at the first start of an embedded engine, let no 0.9.x process
  start on that store, because one can pass its schema check before the setup ends and
  then serve beside this release.
- A Nexus handler that is busy when a server stops can run a second time, in an
  upgrade and at any other stop. A second start has the same request ID, so the
  handler can recognise it. A completion callback that waits for its receiver's
  answer at that moment is sent again too, with the same callback token.

## What doesn't survive

**Schedules and running batch operations end with the 0.9.x process that holds
them.** 0.9.x keeps both only in memory, so they are lost at every restart of
that process. No backup of the store holds them. Save the schedules before you
start, prepare a copy of them for this release, and create them again at the end.

**Nexus endpoints end with it too.** List them while the old process still runs, and
[create them again](#create-the-nexus-endpoints-again) on this release, which stores them.

**The address for the results of Nexus operations can end with it as well.** Operations that
0.9.x started go on using it after the upgrade. See
[Keep the old callback address](#keep-the-old-callback-address).

### Save the schedules

A 0.9.x node knows only the schedules that were created through it. So ask
**each old node by its own address**, not through the load balancer. The HTTP API
is on the same port as gRPC, 7233 by default.

This script saves every schedule of every namespace that one node holds. It
needs `bash`, `curl` and `jq`. If your clients use certificates or an
`Authorization` header, add the same to the `curl` command.

```bash
#!/usr/bin/env bash
# save-schedules.sh <address of one old node> <new directory for that node>
# Example: ./save-schedules.sh http://10.0.0.11:7233 schedules/node-1
set -euo pipefail
node=$1
dir=$2

get() {
  curl -fsS --retry 5 -G -H 'Accept: application/json+no-payload-shorthand' "$@"
}

# Calls a list, follows its pages, and prints one line for each entry.
list() {
  local token= page
  while :; do
    page=$(get "$node$1" --data-urlencode "nextPageToken=$token")
    jq -r "$2" <<<"$page"
    token=$(jq -r '.nextPageToken // empty' <<<"$page")
    [ -n "$token" ] || break
  done
}

list /api/v1/namespaces '.namespaces[]?.namespaceInfo.name | @uri' |
  while IFS= read -r namespace; do
    if [[ $namespace == *%2F* || $namespace == . || $namespace == .. ]]; then
      echo "NOT SAVED namespace $namespace"
      continue
    fi
    mkdir -p "$dir/$namespace"
    list "/api/v1/namespaces/$namespace/schedules" '.schedules[]?.scheduleId | @uri' |
      while IFS= read -r schedule; do
        if [[ $schedule == *%2F* || $schedule == . || $schedule == .. ]]; then
          echo "NOT SAVED $namespace/$schedule"
          continue
        fi
        file="$dir/$namespace/$schedule.json"
        if get "$node/api/v1/namespaces/$namespace/schedules/$schedule" > "$file"; then
          echo "saved     $namespace/$schedule"
        else
          rm -f "$file"
          echo "NOT SAVED $namespace/$schedule"
        fi
      done
  done
```

- Run it once for each old node, with a directory of its own.
- Look for `NOT SAVED`, and compare the number of files with what you expect. If
  you create or change a schedule after this, save it again and prepare its copy again.
- If the namespace or schedule ID contains a slash or equals `.` or `..`,
  the HTTP path can lead elsewhere. The script skips these names. Save and
  recreate those schedules with your SDK or the Temporal CLI.
- If the script stops with status 403, the node's `policy.http_api.allowed_hosts`
  doesn't allow its own address. Add `-H 'Host: <an allowed name>'` to the `curl`
  command.

### Prepare a copy for this release

This release reads the times of a schedule as Temporal does, and 0.9.x reads some of them
in another way. Without this step a schedule can be refused, or never start anything:

- A schedule that you gave as cron text comes back from 0.9.x with the years 1970 to 9999,
  which stand for every year. This release refuses years outside 2000 to 2100.
- If a calendar has no seconds, minutes, hours, days, months or weekdays, 0.9.x takes every
  one of them. Here such a calendar never matches, and such an exclusion excludes nothing.

This script writes a copy in which these times mean the same as on 0.9.x. It needs only
`bash` and `jq`, and asks no server. So run it while the old release still serves, and you
have time for corrections.

```bash
#!/usr/bin/env bash
# prepare-schedules.sh <directory of the saved schedules> <new directory for the copies>
# Example: ./prepare-schedules.sh schedules schedules-new
set -euo pipefail
from=$1
to=$2

change='
  # Each field of a calendar, with its lowest and its highest value.
  def fields: {second: [0, 59], minute: [0, 59], hour: [0, 23], dayOfMonth: [1, 31],
    month: [1, 12], dayOfWeek: [0, 6], year: [2000, 2100]};
  def calendars: .schedule.spec | .structuredCalendar[]?, .excludeStructuredCalendar[]?;

  calendars |= (
    if .year == [{start: 1970, end: 9999, step: 1}] then .year = [] else . end
    | reduce (fields | del(.year) | to_entries[]) as {$key, value: [$low, $high]} (.;
        if (.[$key] | length) == 0 then .[$key] = [{start: $low, end: $high, step: 1}]
        else . end))
  | .,
    (calendars as $calendar
      | fields | to_entries[] as {$key, value: [$low, $high]}
      | $calendar[$key][]? | [.start // 0, .end // 0] | .[0], max
      | select(. < $low or . > $high)
      | error("\($key) \(.) is not from \($low) to \($high)"))'

mkdir "$to"
(cd "$from" && find . -name '*.json' | sed 's|^\./||') | sort | {
  status=0
  while IFS= read -r file; do
    mkdir -p "$(dirname "$to/$file")"
    if jq "$change" "$from/$file" > "$to/$file"; then
      echo "prepared $to/$file"
    else
      echo "CHECK    $to/$file"
      status=1
    fi
  done
  exit "$status"
}
```

The script ends with status 1 if it has printed `CHECK`. The line above says what this
release wouldn't take. Correct the copy, and not the saved file:

- **A year outside 2000 to 2100.** End the range at 2100 if it goes further, and begin it
  with the first of its years from 2000 on. Take a range that is over out of the list. If the
  list is empty then, remove the whole calendar, because an empty list stands for every year.
- **Another value outside its range.** For example, cron text with the weekdays `1-7` gives a
  range up to 7. On 0.9.x it never ran on a Sunday, which is 0. So `1` to `6` means the same.
- **A file that isn't complete.** Save the schedule again.

**Keep the saved files as they are.** If you go back to 0.9.x, you need them.

### Create them again

Do this **after the last 0.9.x process has stopped**, and not earlier. A 0.9.x
node goes on starting workflows from its own copy, so each start would come
twice.

```bash
#!/usr/bin/env bash
# create-schedules.sh <address of the new release> <directory, or one file>
# Example: ./create-schedules.sh http://tokeira.example:7233 schedules-new
set -euo pipefail
node=$1
from=$2

find "$from" -name '*.json' | sort | {
  status=0
  while IFS= read -r file; do
    schedule=$(basename "$file" .json)
    namespace=$(basename "$(dirname "$file")")
    if answer=$(jq --arg request "$(uuidgen)" \
        '{schedule, memo, searchAttributes, requestId: $request}' "$file" |
      curl --fail-with-body -sS --retry 5 -X POST --data-binary @- \
        -H 'Content-Type: application/json+no-payload-shorthand' \
        "$node/api/v1/namespaces/$namespace/schedules/$schedule"); then
      echo "created $namespace/$schedule"
    else
      echo "FAILED  $namespace/$schedule $answer"
      status=1
    fi
  done
  exit "$status"
}
```

This one also needs `uuidgen`, and `curl` 7.76 or later. Give this `curl` the same
credentials and allowed host as the first script.

**It ends with status 1 if a schedule wasn't created.** The line with `FAILED` says why.
Correct the copy, and give the script that one file. You can also run it again for all of
them. A schedule that exists already then fails with status 409, and stays as it is. If two
old nodes each held a schedule with the same ID, only the first is created. Compare the two
files and keep the right one.

Then compare the next times of each schedule. `temporal schedule describe` shows them. In the
saved file they are under `futureActionTimes`, as 0.9.x had worked them out.

What goes across, and what doesn't:

- The times, the workflow to start, the policies, the notes, the pause and the
  number of remaining actions go across, and so do the memo and the search
  attributes.
- The number of remaining actions is the one from the moment at which you saved the
  schedule. The old one goes on counting down, so the new one would run too often. Save
  a schedule with such a limit again just before its old node stops.
- A schedule that you gave as cron text comes back as calendar entries. In the
  [prepared copy](#prepare-a-copy-for-this-release) they mean the same.
- A schedule whose workflow has an invalid retry policy, for example with a maximum
  interval below the initial one, is created without an error, but each of its starts
  then fails and only the log says so. 0.9.x started these workflows with other values.
  Correct the policy in the prepared copy first.
- The history of the schedule doesn't go across: its counters, its recent
  actions, the result of its last run, and which of its workflows are still
  running. So with an overlap policy such as "skip", the new schedule can start a
  workflow beside one that the old schedule started.

### Catch up on missed times

Times that pass before a schedule exists again aren't caught up by themselves.
During a move, a 0.9.x node also can't start a scheduled workflow on a shard that
has moved, and that start is lost. Look at the workflows that ran, and start the
missing ones with a backfill. This one covers one schedule and two hours:

```bash
curl -fsS -X POST -H 'Content-Type: application/json' \
  http://tokeira.example:7233/api/v1/namespaces/default/schedules/hourly-report/patch \
  --data '{
    "requestId": "backfill-hourly-report-1",
    "patch": {
      "backfillRequest": [{
        "startTime": "2030-01-15T07:59:59Z",
        "endTime": "2030-01-15T10:00:00Z",
        "overlapPolicy": "SCHEDULE_OVERLAP_POLICY_BUFFER_ALL"
      }]
    }
  }'
```

Begin just before the first missed time. `BUFFER_ALL` runs the missed workflows
one after another.

### Batch operations

Wait for running batch operations to end, or stop them. One that is cut short
leaves the runs that it has reached changed. If you start it again, it can act on
those runs a second time. That matters for a signal, for example. Start new ones only
[after the last old node has gone](#while-releases-are-mixed).

### Create the Nexus endpoints again

Workflows call Nexus endpoints, but they aren't the only ones: a compute provider of a
worker deployment names an endpoint too, and other systems can send requests to one.

1. **List them while the old release still runs.** A 0.9.x node knows only the endpoints
   that were created through it, so ask each old node by its own address with
   `temporal operator nexus endpoint list --address <host>:7233 --output json`
   (use the node's gRPC port), and keep the output. If the list is empty on every old
   node, only the next step and [the old callback address](#keep-the-old-callback-address)
   can concern you.
2. **Look for redirects.** When this release starts an operation or sends a callback, it
   doesn't follow a redirect with status 307 or 308, just like Temporal. 0.9.x does. For
   example, an ingress may answer `http://handler.example` with a 308 to
   `https://handler.example`. The operation then never starts, or its result never
   arrives, however often the server repeats the request. Only a timeout of its own ends
   such an operation. So name the final address in three places:
   - the address of the endpoint, when you create it
   - `policy.nexus_completion.system_callback_url`
   - `policy.nexus_completion.callback_url_template`, which is new, and without which this
     release starts no operation at an external address
3. **Create them on this release** as soon as it answers. In a fleet, use the address of
   any new node. The others have them at once. The old nodes don't see them and need
   nothing from them. Begin with the endpoints of compute providers, because nothing waits
   for those.
4. The endpoints get new IDs. Change callers that have an endpoint's ID in a URL, such as
   `/nexus/endpoints/<id>/services`. Until then the new nodes refuse their requests.

**A compute provider starts no workers without its endpoint.** The calls to it fail and are
repeated, after a pause that doubles from a second up to an hour. So a call that already waits
can come up to an hour after you have created the endpoint. The result of the provider's last
check, which describing the worker deployment shows, can be up to 6 hours old.
`ValidateWorkerDeploymentVersionComputeConfig` without any change makes a new check at once.

**The operations of your workflows wait.** An operation that was scheduled before the
[upgrade is finished](#6-wait-for-the-end) waits on a new node until its endpoint is there,
whether it is to be started or to be cancelled. Describing the workflow shows it as blocked,
with the reason `endpoint not registered`. No attempt is counted. It goes on within about 30
seconds after you have created the endpoint. If thousands wait, the last ones take longer,
because a node makes only a few Nexus calls at a time. The operation's own timeouts go on
meanwhile, so one that has such a timeout can run out of time. An old node doesn't wait: if
it doesn't know the endpoint of an operation, the operation fails for good, as it always did
on 0.9.x.

If you forget an endpoint, its operations go on waiting, and those without a timeout wait
for ever. Creating it later still helps.

A workflow that schedules an operation at a missing endpoint fails its workflow task, which
is tried again until the endpoint is there. An operation that was scheduled after the end
of the upgrade doesn't wait: without its endpoint it fails for good. To tell the two apart,
the clocks of the old hosts have to be right to within a few seconds.

### Keep the old callback address

When 0.9.x starts a Nexus operation, it gives the workflow that handles it an address for the
result. That address stays the same for the life of this workflow, also after the upgrade. **So
it has to lead to a node of this release until every operation that 0.9.x started has ended.**
Any node will do, because it passes the result on to the one that needs it.

If nobody listens there, the result isn't lost, but it waits. The server sends it again after a
second, and then after pauses that double up to an hour. The caller waits for as long, or until
the operation's own timeout. Describing the workflow that handled the operation shows the last
error of its callback. The result arrives at the first attempt after the address answers again.
If you have set `policy.nexus_completion.retry_max_attempts`, the server gives up after that
many attempts, and then the result is lost. By default it never gives up.

The address is the host of `policy.nexus_completion.system_callback_url`, the port on which the
old node listened for results, and the path `/nexus/callback`. The port comes from
`policy.nexus_completion.http_addr` and replaces one that the URL names. The log of an old node
shows the address without the path, as `loopback` in the line
`nexus completion callback listener bound`.

- **With the default,** `http://127.0.0.1:7253`, each node sends the results to itself. Give
  the new nodes the same port. If they need another one, because they stand beside the old
  nodes on the same host, forward the old port to a new node once the old one has gone.
- **With an address of your own,** let it lead to the new nodes too before the last old one
  goes. One name in front of the whole fleet that stays the same in every upgrade is best.
  Whatever answers there has to listen on the port of the nodes.
- **If the address is behind a redirect** as above, answer there without the redirect.

An embedded engine takes the results in its own process. As long as another embedded engine
replaces it, it needs none of this.

### If you go back

0.9.x doesn't see schedules and Nexus endpoints that were created on this release. If
you take this release away again, create them on 0.9.x too, the schedules from the files
that you saved there and not from the prepared copies.

This release keeps its schedules and batch operations in the store. If it comes back
later, it goes on with them, and a schedule also starts what it missed meanwhile, as
far back as its catchup window reaches. So delete the schedules and stop the batch
operations of this release before you take it away.

## The backup and the way back

**Take a backup of the store before you start the new nodes.** There is a point
from which 0.9.x can't start on the store any more. One write makes it, and the
new release makes that write by itself:

- **In a fleet,** when the controller has seen at least as many live new nodes
  as old ones for 30 seconds. If the old count falls during that wait and
  there are still enough new nodes, the write can come sooner. With no old
  node left, a new node records the changes on its first shard offer.
- **For a process running alone,** just before it takes the shards.

| | Before that write | After it |
|---|---|---|
| To go back with a fleet | Remove the new nodes, then put the older controllers back. The old nodes that run carry on. If one has stopped or restarted, you may have to [free its shards](#the-shards-of-a-09x-node-that-has-stopped) | Restore the backup, as below. What was written since is lost |
| To go back with a process running alone | Remove the new process. The old one carries on, and can restart | Restore the backup, as below. What was written since is lost |
| 0.9.x nodes that are running | Serve | Go on serving the shards that they still hold |
| 0.9.x processes that you start | Start. In a fleet, a node gets only shards that are free | Refuse to start |

So make your last decision before you start as many new nodes as there are old
ones. Before you take the new release away, look at [what becomes of its schedules, batch
operations and Nexus endpoints](#if-you-go-back).

A fleet needs a controller at all times. Without one, no node is given a shard. So
keep the new controllers until the older ones are back. The new ones also give the
shards of a node that has stopped to another node. The older ones don't.

To see on which side you are, run `tkr schema status` from the new release.
For this upgrade, `Schema version: V136` means the write has yet to happen.
Once all the changes are prepared, you also see this line until the write:

```text
19 prepared migration(s) waiting for a new node to record them.
```

After the write the version is `V155`. The extra line can also be absent
before preparation starts, so always check the version. The
`tkr schema` commands on this page read the `tokeirad.toml` of a `tkr` deployment,
so they need one that names this store.

The process that makes the write logs this just before it. The line alone doesn't
prove that the write has worked:

```text
About to record this release's DSQL migrations. Older releases cannot start on this store after commit. Going back requires restoring a backup.
```

To go back after the write:

1. Stop every process of the new release and every 0.9.x process that still runs.
2. [Restore the backup](#restore-a-backup-of-a-dsql-cluster). That always makes a new
   cluster, so you also change an access rule and the configuration of every process.
3. Before anything starts on the new cluster:
   - If you use an embedded engine, [delete two
     rows](#an-embedded-engine-on-a-new-cluster) now.
   - If you run a fleet, [free all shards](#a-fleet-on-a-new-cluster) now. Without
     this step the fleet starts and serves nothing.
4. Start 0.9.x on the new cluster. In a fleet, start the controllers first.
5. Describe a few of the open workflows to see that it worked. The runs that were open
   when you took the backup are open again, and go on from there. A list of workflows
   proves nothing here, because it works without any shard. In a fleet, also
   [look at the shards](#a-fleet-on-a-new-cluster).
6. Create the schedules again on 0.9.x, from the files that you saved there. If you use
   Nexus, also create each endpoint again, on every node by its own address.

After the write, stop anything that starts 0.9.x nodes by itself, to scale or to
replace a lost one. They can't start. Don't put the older controllers back
either, unless you restore the backup. They give no shard to a new node, and
can't give one that has moved to an old node.

### Restore a backup of a DSQL cluster

AWS Backup never restores into the old cluster. It makes a new one with a new ID and
a new endpoint, and leaves the old one as it is.

1. Start the restore. Replace each `<...>` with your own value, and copy the rest as
   it is. The metadata is JSON with a string inside that holds JSON again:

   ```sh
   aws backup start-restore-job \
     --region <region> \
     --recovery-point-arn <ARN of the backup> \
     --iam-role-arn <ARN of a role that AWS Backup may restore with> \
     --copy-source-tags-to-restored-resource \
     --metadata '{"regionalConfig":"[{\"region\":\"<region>\",\"isDeletionProtectionEnabled\":true}]"}'
   ```

   - Don't use what `get-recovery-point-restore-metadata` returns. AWS refuses it.
   - If the cluster has a KMS key of its own, write
     `\"isDeletionProtectionEnabled\":true,\"kmsKeyId\":\"<ARN of the key>\"`.
   - The new cluster is protected against deletion, also if you leave that field out.
   - Without `--copy-source-tags-to-restored-resource` it has none of the old tags.
2. Ask with the job's ID until the answer says `COMPLETED`. If it says `FAILED` or
   `ABORTED`, the message beside it says why.

   ```sh
   aws backup describe-restore-job --region <region> --restore-job-id <ID of the job> \
     --query '[Status, StatusMessage, CreatedResourceArn]'
   ```

3. The answer also has the ARN of the new cluster. Its last part is the cluster's ID.
   Ask for the endpoint with it:

   ```sh
   aws dsql get-cluster --region <region> --identifier <ID of the new cluster> \
     --query '[status, endpoint]'
   ```

4. Allow the processes to use the new cluster. They need `dsql:DbConnectAdmin` on it, and
   an embedded engine also needs `dsql:GetCluster`. A policy that names the ARN of the old
   cluster has to name the new one as well.
5. Give the new endpoint to every process of 0.9.x, also to those that you start
   later:

   | Process | Setting |
   |---|---|
   | `tokeirad` | `infrastructure.dsql.endpoint` in `tokeirad.toml` |
   | A controller | `dsql_endpoint` in the controller's own file |
   | The autoscaler | `dsql_endpoint` in the autoscaler's own file |
   | An embedded engine | The ID, the ARN and the endpoint, [as below](#an-embedded-engine-on-a-new-cluster) |

   In a deployment of `tkr`, first make its definition name the new cluster.
   Otherwise the next `tkr infra apply` writes the old endpoint back.

The DynamoDB table that limits new connections isn't part of the backup. In the same
account and region there is nothing to do: 0.9.x goes on using the table, and makes
an entry for the new cluster by itself. Without the table 0.9.x runs as well, but it
opens its connections more slowly.

The old cluster stays, and AWS goes on charging for its storage. Delete it once you
are sure that you don't need it.

### An embedded engine on a new cluster

An embedded engine notes the ID and the ARN of its DSQL cluster in the store, and
refuses a store that names another cluster. So after a restore no embedded engine
starts on the new cluster, neither one of 0.9.x nor one of this release. The log of
0.9.x, or the error that this release returns to the host program, says
`control lease cluster identity does not match the target cluster`. Run this on the
new cluster, after the restore and before anything starts there:

```sql
DELETE FROM tokeira_control_lease
WHERE claim_name IN ('embedded-owner', 'schema-migration');
```

An engine writes these rows again when it needs them. Nothing else in the store
names the cluster. Then give the host program the ID, the ARN and the endpoint of the
new cluster, as `existing_dsql` storage. With `managed_dsql`, the engine would go
back to the old cluster, which its descriptor file names.

**Never run it while a process uses the store.** The row `embedded-owner` keeps a
second engine out. Without it, two engines can write to the same runs at once. If it
has happened all the same, stop every process that uses the store, wait five minutes,
and then start one. Within that time the last writes of the stopped ones have ended.

`tokeirad` doesn't need this step, because it doesn't note the cluster. If the backup
was taken while a `tokeirad` without a controller ran, the first one on the restored
store waits for the claim to expire (up to 60 seconds), then waits five
more minutes before it serves. A claim already released needs neither wait.

### A fleet on a new cluster

The table `shard_lease` has a row for each shard, which names the node that serves
it. A 0.9.x node has a new ID after every start, and an ordinary stop leaves its rows
as they are. The controllers of 0.9.x give a node only shards whose row names nobody.
So the backup of a fleet names a node for every shard, and after a restore no
controller of 0.9.x gives any of them out.

The nodes start all the same, their `/readyz` says that they are ready, and lists of
workflows work. But calls that start, signal or describe a workflow and the polls of
workers get UNAVAILABLE, with
``request routed to remote target `<address of the old node>` but forwarding is not wired yet``.
Run this on the new cluster, after the restore and before anything starts there:

```sql
UPDATE shard_lease SET owner = NULL, epoch = epoch + 1, node_endpoint = NULL
WHERE owner IS NOT NULL AND lease_expiry < now();
```

A node writes the same when it gives a shard up. If you run the autoscaler, it has a
row in this table too, and takes it again by itself.

**Never run it while a process uses the store.** The last condition protects only the
nodes of a fleet, which renew their leases every second. A 0.9.x process running alone
doesn't renew them, so its leases look expired while it serves. The statement would
free its shards, and a fleet could then serve the same workflows beside it.

Before you start anything, check for **all** remaining owners, including
leases that expired after the update:

```sql
SELECT owner, node_endpoint, count(*), max(lease_expiry), now() FROM shard_lease
WHERE owner IS NOT NULL
GROUP BY owner, node_endpoint;
```

If any row remains, check that every process is stopped. Wait for the
last lease to expire, run the update again and check for an empty result.

Then start the controllers, and after them all nodes at about the same time. A
controller of 0.9.x gives the free shards to the nodes that it knows, and never moves
one later. A shard answers when a node has taken it and checked its open runs, so the
time grows with their number. If the shards have many open runs, they can also [go silent
again in turns](#the-shards-of-a-09x-node-that-has-stopped) at first. This shows how the
shards are spread over the nodes:

```sql
SELECT owner, node_endpoint, count(*) FROM shard_lease
WHERE owner IS NOT NULL AND lease_expiry > now()
GROUP BY owner, node_endpoint;
```

Together the nodes must have as many as `infrastructure.placement.shard_count` says.
The row of the autoscaler has `autoscaler` as its endpoint and doesn't count.

A `tokeirad` without a controller and an embedded engine don't need this step. They
free every shard themselves when they start. This release doesn't need it either: its
controllers also give out a shard whose node hasn't renewed its lease for 30 seconds.

### The shards of a 0.9.x node that has stopped

This is for a fleet that goes back before the write, without a restore. While the
controllers of this release run, they give the shards of a stopped old node to other
old nodes after about 30 seconds, one after another. The controllers of 0.9.x leave them
where they are, also when you start the node again, because it then has a new ID. So once
the older controllers are back, the shards of a node that stops answer nothing until
you free them. The same is true of a node that stopped shortly before, if some of its
shards hadn't got another node yet. That can take minutes, so look in any case.

1. Find the ID of the node. The time is in the past for a node that has stopped. One
   that runs renews its leases every second, and its time is ahead of now:

   ```sql
   SELECT owner, node_endpoint, count(*), max(lease_expiry), now() FROM shard_lease
   WHERE owner IS NOT NULL
   GROUP BY owner, node_endpoint;
   ```

2. Confirm the node has stopped. An expired lease alone doesn't prove
   that. Free its shards. The other nodes can go on serving meanwhile.

   ```sql
   UPDATE shard_lease SET owner = NULL, epoch = epoch + 1, node_endpoint = NULL
   WHERE owner = '<ID of the node>' AND lease_expiry < now();
   ```

   Run the query again. If any rows remain for that node, wait for
   the last lease to expire and repeat the update.

Within a few seconds the controllers give these shards to the nodes that run. Each
one answers when its new node has checked its open runs.

**Stop or restart the next 0.9.x node only when every shard has an owner.** A 0.9.x node
takes shards one after another, and its controllers offer it each shard again every five
seconds until the shard has an owner. The node carries out every repeat. It checks the
shard's open runs once more, and the shard answers nothing meanwhile. So these shards can go
silent again in turns, after they have already answered. The other shards of the node go on
answering. The more shards the node gets at once, and the longer it needs for each, the
longer this lasts: with five shards of seven seconds each about two minutes, with ten about
eight. In a measurement one shard answered nothing for more than six minutes. If the node
takes all of them within five seconds, nothing is repeated.

This ends by itself. It is over when the query of step 1 lists an owner for every shard, and
`tokeira_storage_dsql_shard_operation_total{operation="try_acquire_bundle"}` no longer rises
on the node's metrics address. To shorten it, free only a few shards at a time, with
`AND shard_id IN ('<ID>', '<ID>')` at the end of the update, and wait in between. Don't
restart the node. All its shards, also those that answer, would then keep its old ID until
you free them.

The controllers of this release don't cause such repeats. They offer an old node one shard at
a time, and offer a shard again only if the node hasn't taken it.

## A fleet, step by step

You replace the controllers first, then start all the new nodes beside the old
ones. Wait for the message that the old nodes can be removed before you stop
them. Between step 3 and step 5 up to twice the nodes run.

Every new node tells you where the upgrade stands. Ask its `/readyz`, on the
metrics address, port 9090 by default. The texts below are in the check named
`upgrade`. The metrics `tokeira_store_upgrade_moved_shard_count` and
`tokeira_store_upgrade_shard_count` give the progress as numbers.

**Read the text, and not only the status.** Many platforms take a release back
when its nodes aren't ready. So the status depends on the
[write that closes the way back](#the-backup-and-the-way-back):

- **Before it,** a new node answers 503 as long as it waits for the new controllers,
  for enough new nodes, for its first look at the store, or for the end of a process
  running alone.
- **After it,** a new node stays ready, whatever is missing, also when the older
  controllers are put back and also when it has no shard. The text still says what
  is missing. There is one exception. A node that started before the write, has
  served no shard, and hasn't been able to read the store since, can't know of the
  write and may answer 503. Its log says why it can't read the store.
- **A node that stops** answers 503 with `this node is stopping` from the moment it
  begins to stop, before the write and after it. That goes for a node that you stop,
  and for one that stops by itself. This text is in the check named `runtime`. If you
  didn't stop the node, its log says why it stops.

### 1. Check what no program can check for you

- The backup is complete, you have its ARN, and you know [how to restore
  it](#restore-a-backup-of-a-dsql-cluster).
- The schedules and Nexus endpoint lists are saved from every old node, and the schedules
  are [prepared for this release](#prepare-a-copy-for-this-release) without a `CHECK`.
- Running batch operations have finished or been stopped.
- No process running alone uses this store.
- **The DynamoDB table that counts the connections exists, and every new process may use
  it:** the nodes, the controllers and the autoscaler. None of them connects to DSQL before
  it has read the table, and a node that can't connect ends after about two minutes. 0.9.x
  runs without the table too, and needs only `dynamodb:UpdateItem` on it. This release also
  needs `dynamodb:GetItem` and `dynamodb:BatchGetItem`. The table of 0.9.x can stay in use.
  See [what the engine needs where it
  runs](../architecture/060-connection-management.md#what-the-engine-needs-where-it-runs).
- Allow for the connections of both releases. The count in DynamoDB excludes
  the connections of 0.9.x. If the cluster is full, a new node may have to wait
  for a connection even when the count shows room.
- The autoscaler is stopped, if you run one. It can remove nodes, and it doesn't
  know that an upgrade is under way.
- If changes still need preparing, omit `infrastructure.dsql.migration_policy`
  on new nodes or set it to `automatic` on those nodes only. A 0.9.x
  `tokeirad` refuses `automatic`. To keep `validate_only` on every node,
  run `tkr schema setup --yes` from the new release first. That
  is safe while 0.9.x serves, but [some calls are held up for a
  moment](#3-start-the-new-nodes) then, and not in step 3.
- The controller and nodes agree on shard, bundle and partition counts.
  The new nodes have the
  [peer credential file](peer-credentials.md) of the old ones.
- `infrastructure.placement.reconnect_max_delay_ms` of the old nodes is at most
  30000, which is the default. After its connection has ended, an old node can wait
  that long before it calls a controller again. The new release takes a node that
  stays silent for gone, and it counts on no longer wait than that.
- `heartbeat_interval_secs` under `[membership]` in the file of a new controller says the
  same as `infrastructure.placement.heartbeat_interval_ms` of the old nodes. By default
  both are 5 seconds. A new controller leaves out a node that has missed three
  heartbeats until it hears from it again, so the shards of that node move late. The
  controllers of 0.9.x don't look at this.
- **If your workflows use Nexus,** the callback address that 0.9.x has given out will lead to a
  new node as soon as the last old one has gone. Otherwise the results of operations that
  0.9.x started don't arrive. See [Keep the old callback
  address](#keep-the-old-callback-address).
- **Clients and workers reach the nodes through a load balancer that spreads
  single calls,** not only connections. For example, a node that doesn't own a
  workflow's shard refuses a signal. A new node answers UNAVAILABLE. An old node
  can answer ABORTED. The client retries until the balancer sends it to the owner.
  A new node can forward a worker's task reply or heartbeat when it knows the
  owner. A client that sends all signals to one node still needs the balancer.
- The balancer asks `/readyz`, and counts a node in within 20 seconds of its
  first ready answer. Clients need to reach the new nodes before the first
  shards move. The usual 30 second wait can end early if an old node goes.
- The balancer stops sending calls to a node whose `/readyz` answers 503, and tries a call at
  another node if the connection is refused. A node that stops closes its port at once, so
  until the balancer's next check the calls that it still sends there are refused. See
  [Remove the old nodes](#5-remove-the-old-nodes).
- The balancer and any proxy leave a call without an answer open for at least
  70 seconds. An idle worker's poll lasts up to 60, as before. A client's wait for the
  outcome of a standalone activity now lasts up to 29, where 0.9.x ended it after 19
  without a change. So raise a shorter limit first.
- **Your schedule-to-start timeouts allow for a longer wait.** Only the node that hosts
  a task queue gives out its tasks, and the balancer chooses the node for each poll. Any
  other node refuses the poll, and the worker asks again after a pause that grows each time.
  So with several nodes a task can wait although a worker is free, on 0.9.x and on this
  release. While both fleets stand behind the balancer, a poll reaches the right node less
  often. If few workers poll, the first task of a new workflow can then wait, typically for up
  to a minute, and under load a task can wait for longer. No task is lost, and the wait gets
  shorter soon after the old nodes have left the balancer. More workers or more pollers
  shorten it too.

### 2. Replace the controllers

If you have one controller, keep the address in the nodes'
`infrastructure.placement.controller_endpoint`. Start the replacement
behind that address before stopping the old controller if you can. If
the controllers need the same port on one host, stop the old one first.
Leave all the nodes running. They reconnect when their controller ends.

Give the old controllers a stop timeout of **at most 120 seconds**. A 0.9.x
controller doesn't end the connections of its nodes when it is told to stop. It
runs until your platform kills it.

**Go on only when the last older controller has ended.**

- What you see: the old nodes connect to the new controllers.
- What stops answering: nothing. Each node keeps serving its shards. While no controller
  answers, no shard can be assigned. If a node stops in that time, its shards wait.

If an older controller stays, or stops later than after 120 seconds, a node that
only it hears is invisible to the new release. The shards of such a node don't
move. If it has no shard left, the new release can take the upgrade for finished
while that node is still running. The node may then fail to list namespaces, or
time out a delayed standalone activity too early. It can't change a workflow.

### 3. Start the new nodes

Start as many new nodes as there are old ones, beside them. On a shared host,
give each new node three ports of its own: for gRPC, for the metrics, and for the results of
Nexus operations, `policy.nexus_completion.http_addr`. A node takes the third one also if
your workflows don't use Nexus, and doesn't start if it is in use. If they do, [keep the old
callback address](#keep-the-old-callback-address). The first new node prepares the schema by
adding tables, columns and indexes that 0.9.x doesn't look at. The others wait for it.

- What you see first: while the schema is prepared, `/readyz` of a new node answers 503
  with `component is still starting`. In a measurement the preparation took 39 seconds on
  a busy store with 119,000 runs, and 9.5 seconds on an empty one. Most of the time DSQL
  builds three indexes. They are on new, empty tables, and no stored row is
  converted. So the time depends on how soon DSQL builds them, and not on the number
  of runs.
- What you see then: until there are as many new nodes as old ones, `/readyz` answers 503
  with `waiting for nodes: 1 of 3 on this release`. That is normal, however long the
  schema has been ready. In the measurement a new node answered 200 within 8 seconds of
  the start of the third one. `waiting for the first look at the upgrade` is normal for a
  few seconds after a start. `waiting for controllers of this release` means that the
  node hasn't found a new controller yet. If it stays, step 2 isn't complete.
- What stops answering: nothing for long. The old nodes serve every shard. While
  the tables and columns are added, some calls of clients and workers are held up for a
  moment. On the busy store these were about 190 calls. Their longest attempt took
  0.2 seconds, and no shard was silent for more than 0.6 seconds.

**Some of these calls may be answered INTERNAL.** On the busy store ten were, all
within a tenth of a second. The Go and Java SDKs don't repeat such a call, because
0.9.x announces with `internal_error_differentiation` that this answer is final. So
your application may see such an error.

If your platform replaces nodes one at a time, it stops after the first new
node, because that node isn't ready. Nothing is lost. Start the others.

If you stop a new node that is still starting, allow it at least 60 seconds
before your platform kills it. It finishes the changes to the schema that are under
way, index builds included, and then the next node goes on with the rest at once. If
they aren't done within 30 seconds, the node ends without them. Then, as after a kill,
the next node can wait for up to six minutes. One index took 29 seconds in the
measurement above, so stop a node at this point only if you have to.

**If your workflows use Nexus, [create the endpoints](#create-the-nexus-endpoints-again)
as soon as the first new node answers calls,** by its own address. Once a shard has moved, its
Nexus operations wait until their endpoints are there.

### 4. Wait while the shards move

When there are enough new nodes, all of them become ready. The write
that closes the way back normally comes 30 seconds later. It can come
[sooner if an old node stops](#the-backup-and-the-way-back). Then the
shards move. A new node first takes one shard, and then up to ten at a time.

**Leave the old nodes running.** If tasks wait too long meanwhile, you can take an old
node out of the load balancer as soon as it owns no shard. That is so when [this
query](#the-shards-of-a-09x-node-that-has-stopped) no longer lists it.

- What you see: `moving: 12 of 32 shards on this release`.
- What stops answering: each shard, during its own move. Nearly all calls for it are
  refused in a way that makes clients try again. The time grows with the number of open
  runs on the shard, because the new node checks each of them before it answers. See
  [How long it takes](#how-long-it-takes).
- A few calls that an old node has in hand when it gives a shard up can be answered
  INTERNAL. In a measurement with 32 shards these were seven. [Not every client repeats
  such a call](#3-start-the-new-nodes).
- A query can take longer or fail, because it needs a worker. A new node that serves the
  workflow tries the sticky queue once, which is that of the worker that had the workflow
  last. If no node hosts this queue, or a 0.9.x node does, it goes on to the normal task
  queue at once. If a 0.9.x node hosts that one, it tries again once a second until the queue
  has moved or the caller's time is up. A 0.9.x node can't say that no worker polls, so the
  caller can get `DEADLINE_EXCEEDED`. A new node that hosts the queue can: if no suitable
  worker waits there and none has begun to poll in the last twenty seconds, the caller gets
  `FAILED_PRECONDITION` one second before its deadline, or at once if less time is left. A
  0.9.x node that serves the workflow looks only for workers that poll it, so the query can
  time out if they poll another node.
- A schedule misses its start if the shard of the new workflow has moved already, because
  the schedule still runs on an old node. You [catch up on these](#catch-up-on-missed-times)
  after the move.

If no shard finishes its move for a minute, the text begins with `stalled:`. That
can happen when all is well, for example while a shard with many open runs moves.
The [table below](#if-something-looks-wrong) says when you have to do something.

### 5. Remove the old nodes

Wait for `no shard can go back to an older node; the older nodes can be removed`
in the upgrade check or log. Removing the old nodes then takes no shard out of
service. The message tells you which release can own the shards. A new node
can crash while its lease still looks live, so the message cannot guarantee that
every shard answers.

Once a lease expires, the check can say, for example,
`no shard can go back to an older node; 2 shards have no live owner`. Those
shards answer nothing until a new node has taken and recovered them. The other
shards keep answering. The upgrade waits for a full minute of uninterrupted service.

An old node takes its list of Nexus endpoints with it. So
[save the lists and create the endpoints](#create-the-nexus-endpoints-again) first, if you
haven't yet. It takes its schedules with it too. Just before you stop it, [save
again](#save-the-schedules) those that have changed and those with a limited number of
actions, and [prepare](#prepare-a-copy-for-this-release) their copies again.

**Take each old node out of the load balancer before you stop it.** A 0.9.x node goes on
answering 200 at `/readyz` while it stops, so the balancer can't learn it from there. Calls
that are under way aren't cut. But a call that begins after the node has closed its port, and
before the balancer notices, is refused. In a measurement that happened to 27 calls when three
old nodes stopped. Unless the balancer tries another node, the client gets the balancer's own
page with status 502. Clients that follow gRPC's rules take that for UNAVAILABLE and try
again. Others may take it for a lasting error. The [longer wait for
tasks](#1-check-what-no-program-can-check-for-you) also ends soon after the old nodes
have left the balancer.

A node of this release answers 503 as soon as it begins to stop, but closes its port at the
same time. So the same can happen when you restart one: in the measurement, to four calls.

An old node without shards stays ready, so no platform removes it by itself.
Remove all of them, and check that no 0.9.x process is left.

Some platforms remove the old nodes as soon as the new ones are ready. Prevent
that if you can. An old node that is stopped early waits for open calls
while its shards go on moving. A worker poll can take 60 seconds and
other calls can take longer. Each shard left on the stopped node waits
until 30 seconds after its last lease renewal, then for its own move. In a
measurement five such shards answered nothing for up to 93 seconds, 59 of them
while the node waited for open polls.

### 6. Wait for the end

About two minutes after the last old node has gone, the upgrade is finished. The new
release waits that long because an old node whose connection was cut looks the same at
first, and needs time to come back. It takes longer:

- if no new controller has been running for three minutes yet;
- while a shard answers nothing;
- if a controller stops or is lost together with an old node that was connected to it,
  or can't write to the store that the node has gone. Then it can take 20 minutes.

No call stops being answered in this step. But a schedule starts nothing from the moment at
which its old node stops until you have [created it again](#create-them-again). You can do
that as soon as the last old node has gone, before the upgrade is finished.

The text goes away from `/readyz`, and the
[calls that were held back](#while-releases-are-mixed) work. A new node logs
`the upgrade is finished; shared data now has its new form`.

### 7. Afterwards

- [Create the schedules again](#create-them-again) if you haven't yet, and [start the
  workflows that were missed](#catch-up-on-missed-times).
- List the Nexus endpoints, and
  [create what is missing](#create-the-nexus-endpoints-again).
- If you run the autoscaler, start the one of the new release.
- The new release now rebuilds the index of Text search attributes in the
  background. Until it is done, Text queries match as in 0.9.x. See
  [visibility attributes](visibility-upgrade.md).
- If you restart the nodes of the finished fleet one after another, the last one may own no
  shard afterwards. That isn't a fault, and the node is ready. The upgrade spreads the shards
  over the new nodes, but after it no shard moves for balance: a node that joins when every
  shard has an owner gets some only when another node gives them up or is lost.
- If a program of yours compares histories or descriptions with ones that it read from
  0.9.x, expect the differences below.

**A few answers about older runs read differently.** The upgrade changes no stored event. In a
measurement 2,796 runs of every kind were read before it on 0.9.1 and after it on this
release, and no event was missing or added. But this release writes some answers as Temporal
v1.32.0 does, where 0.9.x writes them in another way:

| Answer | On 0.9.x | On this release |
|---|---|---|
| An empty memo, or empty search attributes, in an event that starts a run, a child or the next run | There, and empty | Left out |
| A run timeout of zero in such an event | Left out | `0s` |
| The request ID in the event that schedules a Nexus operation | Empty | The operation's ID |
| The first run of the chain, in the description of a child workflow | Empty | The run's own ID, or that of the first run of its chain |

## One process running alone

**The whole service is silent while one process replaces another.** That goes for
a `tokeirad` without a controller and for an embedded engine. A fleet doesn't have
this gap. 0.9.x can't be asked to hand over, so the gap is the sum of these
parts:

| Part | How long |
|---|---|
| The old process waits for its open calls, waiting workers included | A worker poll can take 60 seconds. Other open calls can take longer. Stopping the workers usually shortens this wait |
| It finishes its work on the store and gives the store free | Usually a few seconds. It allows 30 seconds for admitted work to finish. A claim renewal or release can take another 10 seconds each. If the work doesn't finish or release fails, allow for an expired claim as after a kill |
| The new process notices, builds its services and makes the write that closes the way back | It checks every 250 milliseconds while the store answers promptly. An unanswered check takes five seconds. The rest took between 0.3 and 2.6 seconds in two [measurements](#how-long-it-takes). It grows with the number of standalone activities, because the start reads each activity ID once |
| It takes the shards, ten at a time | Each shard answers as soon as it is ready. The time grows with the number of open runs |

Plan for one to three minutes. With waiting workers and 119,000 runs in the store the gap was
61 seconds in a [measurement](#how-long-it-takes). For 60 of them the old process waited for
the workers' polls. Without waiting workers, on a small store, the last shard took a start 5.6
seconds after the old process was told to stop. Let a `tokeirad` of 0.9.x answer calls for at
least half a minute before you replace it, because it keeps each shard for 30 seconds after it
has taken it, also when you stop it. Otherwise some shards can stay silent for up to 35
seconds longer.

First [finish or stop batch operations](#batch-operations). If a schedule has a limited
number of actions, [save it again](#save-the-schedules) just before you stop the old process,
and [prepare its copy](#prepare-a-copy-for-this-release) again.
A schedule starts nothing from then on until you have created it again. Keep the store's
shard count. A new `tokeirad` needs the [table in DynamoDB and the rights on
it](#1-check-what-no-program-can-check-for-you), as a fleet does. An embedded engine
doesn't. For either way of replacing `tokeirad`, a new process with
`infrastructure.dsql.migration_policy = "validate_only"` needs the schema
prepared first. Run `tkr schema setup --yes` from the new release or omit
the setting on the new process so it can prepare the changes itself.

A proxy in front of the process has to leave a call without an answer open for at least
70 seconds, [as with a fleet](#1-check-what-no-program-can-check-for-you).

If your workflows use Nexus, [keep the old callback address](#keep-the-old-callback-address).
The simplest way is the same host and the same `policy.nexus_completion.http_addr`. A successor
on the same host can have the same one, because it takes the port only when the old process has
given the store free.

### With a successor

A successor is a new process that prepares itself while the old one still serves,
and then waits for it to stop. This keeps the gap as short as it can be.

1. Take the backup, save the schedules, [prepare their
   copies](#prepare-a-copy-for-this-release), and [list the Nexus
   endpoints](#create-the-nexus-endpoints-again).
2. Set this in the configuration of the new process:

   ```toml
   [runtime]
   successor = true
   ```

   On one host, the two processes need a gRPC port and a metrics port each.
3. Start the new process. It connects and prepares the schema, but takes nothing.
   Some calls to the old process [are held up for a
   moment](#3-start-the-new-nodes) meanwhile, and a few may be answered INTERNAL.
   Wait until the `/readyz` of the new process answers 200 with this text:
   `waiting for the process that holds tokeirad-owner to stop: <owner>`.
4. Stop your workers, if you can. That saves up to a minute.
5. Stop the old process. **Allow it at least 120 seconds to stop** and longer
   if you have calls that can outlast a worker poll. The gap begins
   here.
6. Watch the new process: `taking shards: 12 of 32 answer`. As soon as it answers calls,
   [create the Nexus endpoints](#create-the-nexus-endpoints-again), because the operations of
   your workflows wait for them. When every shard answers, the text goes away. Start the
   workers. If they and your clients name the address of the old process, give them the new
   one.

   The process then records the end of the upgrade. If that write fails, it logs a warning
   and retries after five seconds while the shards keep answering.
   Wait for `the upgrade is finished; shared data now has its new form`
   before relying on the [calls that were held back](#while-releases-are-mixed).
7. [Create the schedules again](#create-them-again), and [start the workflows that were
   missed](#catch-up-on-missed-times).

What to know about it:

- **A kill costs minutes.** If the old process is killed before it has given the
  store free, the new one waits up to 60 seconds for the old one's claim to
  expire, then five minutes, and then takes the shards. That is about 6 to 8
  minutes in all. In a measurement with a process of this release and 119,000 runs, the
  last shard was back after 5 minutes and 47 seconds. The new process shows this text:
  `waiting until <time>: the process that held tokeirad-owner ended without releasing it`.
  The five minutes can't be shortened: a write of the old process may still be on
  its way.
- **A new process that you stop while it still starts** needs up to 80 seconds to
  give the store free, and then a few more to end. Allow it at least 100 seconds. A
  kill before that can cost the next process the same minutes.
- **Keep the old process ready to start again** until the shards answer. Some faults
  of the new one show only when it has the store, for example a callback port that
  another program uses. It then gives the store free and ends. The old process can
  start again at once, unless the new one has already made the write that closes the
  way back.
- **If the store fails while the new process starts,** the process doesn't end. It
  stays ready and shows this text:
  `the store can't be reached; trying again: <error>`. Its log repeats the error every
  minute. The process takes the store again as soon as it can. If it has lost its claim
  on the store, it first waits for that claim to expire and five minutes more. Then
  the text is
  `waiting until <time>: this process's own last hold on tokeirad-owner ended without a release`.
- **Behind a load balancer,** the new process gets a share of the calls as soon as
  it is ready, before the gap begins. It answers them UNAVAILABLE, and the clients
  try again. A client repeats a call on the connection that it has. The new process
  therefore ends each connection after 3 seconds, and the next one can lead to the
  old process. Even so, all calls of some clients can fail while both run. Stop the
  old process soon after the new one is ready.
- **A load balancer that drains the old process** before it stops it makes the gap
  longer by that time. Meanwhile it sends new connections only to the new process,
  which can't answer yet. Set the time as short as you can.
- **Run one process only.** If two run with the setting, the second one waits for as
  long as the first one runs, and says that it is ready. A load balancer sends it a
  share of the calls, and they all fail.
- **End a second process of 0.9.x that waits for the store,** before you stop the one that
  serves, and see to it that no supervisor starts one again. It could get the store before
  the new process does. It would then serve instead, and the new process would go on waiting.
  Once the new process serves, one of 0.9.x can't get the store any more, and gives up after
  about 80 seconds.
- **Without the setting,** a second process retries a busy claim every
  five seconds over an 80 second window. If the first still holds it,
  the second refuses to start and names the first. An attempt can take up to
  30 seconds, including the wait for a connection.

### With only one port

1. Take the backup, save the schedules, [prepare their
   copies](#prepare-a-copy-for-this-release), and [list the Nexus
   endpoints](#create-the-nexus-endpoints-again).
2. Prepare the schema with `tkr schema setup --yes` from the new release, while the
   old process still serves. Some calls [are held up for a
   moment](#3-start-the-new-nodes) meanwhile, and a few may be answered INTERNAL.
   You can leave this step out. The new process then does it at its start, which
   makes the gap longer by [the time that this takes](#how-long-it-takes).
3. Stop your workers, if you can. That saves up to a minute.
4. Stop the old process. **Allow it at least 120 seconds to stop** and longer
   for calls that can outlast a worker poll. The gap begins when you
   ask it to stop. Wait until it has ended.
5. Start the new process, without `successor`. Its start adds to the gap.
6. Watch it as [above](#with-a-successor). As soon as it answers calls, [create the Nexus
   endpoints](#create-the-nexus-endpoints-again). When every shard answers, start the
   workers.
7. [Create the schedules again](#create-them-again), and [start the workflows that were
   missed](#catch-up-on-missed-times).

### An embedded engine

**First take the backup, and save your schedules.** The scripts above need the HTTP
API, which an embedded engine doesn't serve. List the schedules of each namespace and
describe each one with the SDK client that the host program uses, and keep the
answers. List the [Nexus endpoints](#create-the-nexus-endpoints-again) in the same way.
Create both again with the same client after step 3. First change each calendar and each
exclusion of a schedule as the [script for the copies](#prepare-a-copy-for-this-release)
does: an empty list of years in place of 1970 to 9999, and the full range in place of any
other empty list. Set every such list yourself, because an SDK can put a zero into an empty
list of seconds, minutes or hours. If you ever
[restore the backup](#restore-a-backup-of-a-dsql-cluster), [delete two
rows](#an-embedded-engine-on-a-new-cluster) before an engine starts there.

The host program then replaces the engine with three calls:

1. `Engine::prepare_successor` connects and prepares the schema while the old
   engine serves. It takes nothing from that one, and never creates a cluster. If the
   descriptor file of a managed cluster isn't where the configuration says, it
   returns an error that names the path. Some calls to the old engine [are held up for
   a moment](#3-start-the-new-nodes) meanwhile, and a few may be answered INTERNAL.
   With `DsqlMigrationPolicy::ValidateOnly` it prepares nothing, and returns an error as long
   as changes are missing. So give it `Automatic`, or first run `tkr schema setup --yes` from
   the new release.
2. `shutdown` on the old engine. If it returns an error, log that and go on with the
   next step all the same. The old engine has ended, and nothing else would answer. If
   the claim was left held, the next step waits up to 60 seconds for it to expire
   and then five more minutes.
3. `take_over` waits for the store, and returns the new engine before every shard
   answers. A call for a shard that isn't ready gets UNAVAILABLE, and the client
   tries again. If it returns an error, [read what may have
   happened](../crates/engine.md#replacing-an-embedded-engine-on-dsql) before you
   start 0.9.x again.

Call them in this order. `take_over` before `shutdown` waits forever for an engine
of 0.9.x. Connect your clients to the new engine afterwards. See
[tokeira-engine](../crates/engine.md).

## From this release to a later one

An upgrade from 0.10.0 goes like this too. Take a backup as before. You don't need to save
schedules and Nexus endpoints: 0.10.0 and later releases keep them, and their batch
operations, in the store.

**The next upgrade can begin only when the one before it is finished.** A process running
alone then logs `the upgrade is finished`. In a fleet a controller logs
`upgrade is finished`, and the text goes away from `/readyz`.

**A fleet:** follow the same steps.

**When a fleet replaces a process running alone,** don't kill that process, but stop it and
let it end by itself. It then gives its claim and its shards back, and the controllers offer
the shards at once. Each answers when a node has taken it and checked its open runs. After a
crash the controllers first wait up to 60 seconds for the claim to expire and five more
minutes for the last writes. That wait is the same on a store of any size. Shards that the
fleet already holds keep answering in both cases.

A shard that the process took in its last 30 seconds can wait for the rest of that time even
after an ordinary stop. A `tokeirad` of this release leaves such shards behind only if a call
stayed open for all of the 5 seconds that a stop gives it. The `tokeirad` of 0.9.x never gives
a shard back. So let it answer calls for half a minute before you stop it.

**A process running alone:** from this release on, the new process asks the running
one to hand over. The gap no longer includes the wait for idle workers. It is up to 5 seconds
for open calls and usually a second more until the store is free. Then the new process builds
its services, as in the [upgrade from 0.9.x](#one-process-running-alone), and takes the
shards, which [grows with their open runs](#how-long-it-takes).

1. Start the new process with `successor = true`. When it is prepared, it asks the
   running one to hand over.
2. The running process checks for the request when it renews its claim,
   normally every 20 seconds. Once it has tried every shard and sees the
   request, it stops taking calls. It finishes its work
   and gives the store free. Its `/readyz` then answers 503 with
   `handed over to <owner>`.
3. When it logs `<owner> has taken over; this process can be removed`, remove it.
   Not before: until then it may still have to serve again.

**If you stop a process of this release yourself,** it answers its waiting workers
at once and gives other open calls 5 seconds. In the same 5 seconds it gives back the
shards that it has taken in its last 30 seconds. Then it gives the store free, usually
within a second. Allow it at least 100 seconds all the same. It may have to wait 10
seconds for an answer that it has just asked for. A write that the store is still
working on gets 30 seconds, and a store that doesn't answer is asked again for up
to 40.

If a call stays open for all 5 seconds, `tokeirad` has no time left to give shards back. Those
that it has taken in its last 30 seconds then answer nothing at the next process for up to 35
seconds. A process that has had all its shards for longer than that leaves none.

**The old process never steps in again** once another process has taken over,
whatever becomes of that one. If the new process is lost later, start one
yourself. The old process takes the store back after 10 seconds only if
neither claim has changed hands since it released the store. Even a process
that took the store and released it between two checks counts. The old
process then logs that another process took over and stays idle.

An embedded engine doesn't stop by itself. `Engine::handover_requested` tells the
host about the request, and the host calls `shutdown`. If no other engine
follows, the host starts one again.

## While releases are mixed

Until the upgrade is finished, a few calls are held back, because an old node would
misread what they store. They answer UNAVAILABLE with
`the upgrade isn't finished, please retry later`. SDK clients retry that for a
while. These calls are:

- Setting a namespace to deprecated with `DeprecateNamespace`, or to deprecated or deleted
  with `UpdateNamespace`.
- Starting a standalone activity with a start delay.
- Removing a search attribute that exists.
- Creating a worker deployment version, or changing its metadata or its compute
  configuration, if the call brings payload metadata that isn't UTF-8 text.
- Moving the ramp of a worker deployment from unversioned workers to a version
  that doesn't serve every task queue of the current version. To get there anyway,
  end the ramp first, and then start the new one. Setting the current version
  isn't held back.

**Start batch operations and create schedules only after the last old node has
gone.** Nothing holds them back, but a 0.9.x node doesn't see those of this release,
and a load balancer can send any call to one. Asked to describe or stop one of them,
it answers NOT_FOUND, and its lists leave them out. It accepts a new one with the
same ID, and then both run.

**Delete no namespace until the last old node has gone, and don't repeat a deletion
before then either.** Nothing holds `DeleteNamespace` back, but an old node may work on the
deletion, and then:

- It removes the workflows and then the namespace. It leaves the standalone activities in the
  store, and also a workflow that another node starts just after the deletion. Nothing removes
  them later. The same is true of namespaces that you deleted with 0.9.x before the upgrade.
  `default` gets the same ID again, so they come back with it. Delete them, or `default`, once
  more after the upgrade.
- A second `DeleteNamespace` may not hold. The old node removes the namespace after the delay
  that it saw first, even if the second one asks for a longer delay or is still at work.

In a fleet, delete the workflows of a namespace before the namespace itself, also after the
upgrade. A node can delete only workflows whose shards it has. So the deletion of the
namespace doesn't finish while another node owns workflows of it, as on 0.9.x.

**Create, change and delete Nexus endpoints only on a new node,** by its own address. An old
node keeps such a change to itself and takes it along when it ends. Nor does it see what
happens on another node.

You may also notice the following, only as long as old nodes run:

- **Work between workflows** on different shards can be late: a child's start or
  result, a signal, a cancel. If an old node can't take it, it waits, and is done
  once the shard has moved. That includes work that would pass payload metadata that
  isn't UTF-8 text to another workflow. If such a payload is the result of a Nexus
  operation, describing the workflow that handled the operation shows its callback as
  blocked for that time. If a 0.9.x node started the operation, its result waits until
  [the upgrade is finished](#6-wait-for-the-end), so for as long as an old node runs or
  a shard answers nothing, and about two minutes more. A failure or cancellation of more
  than about 400 KB can wait as long, because 0.9.x can't take it. The operation's own
  timeouts go on meanwhile. If one of them passes first, the operation times out,
  although its work is done. A system Nexus call that an old node refused can wait for up
  to about an hour. To see what such work waits for, start the sending node
  with `log_filter = "info,tokeira_runtime::outbound=debug"` under
  `[infrastructure.observability]`. It then logs
  `outbound attempt did not settle; committed obligation retained` for each try,
  with the reason in `error`. The usual filter, `info`, leaves these lines out.
- **A workflow task of a versioned worker** can wait until its task queue or its
  workflow has moved, if the two releases would choose different versions for it.
- **An activity that waits for a worker with a certain build ID,** in a workflow
  without a worker deployment, can go to an unversioned worker or to one with another
  build ID, if an old node hands it out. The new release accepts that.
- **The reason of a cancelled Nexus operation** is lost for good if an old node receives the
  answer. The operation shows as cancelled, without the failure that says why. 0.9.x always
  does that. Such an answer isn't held back, because waiting could cost the operation its
  deadline.
- **A cancel from another workflow** that an old node receives doesn't have the
  sender's reason in the history. The node records a text of its own,
  `cancel requested by external workflow <workflow ID of the sender>`.
- **A child that an old node starts** has no `sourceVersionStamp` in its start event,
  and doesn't show the summary and details that its parent set for it. If an old node
  took the parent's command to start the child, no history has them, and the child
  doesn't show them whichever node starts it.
- **The history of a workflow that has moved** shows less on an old node. The store has
  all of it, and a new node shows it. For example, on an old node:
  - A cancelled Nexus operation can show as failed, with the same failure.
  - Callbacks attached to a workflow update show as a change of the workflow's
    options that changes nothing.
  - The summaries and details that a worker gives its commands are missing.
  - Payload metadata that isn't UTF-8 text is altered, as 0.9.x alters it in every
    payload that it receives. A worker that polls through an old node gets it like
    that too, and may be unable to decode the payload. If an activity fails for that
    reason until it has no retries left, it has failed for good.
- **The callback of a failed or cancelled Nexus operation** to an address of your own has
  the failure twice: as Temporal posts it, and in the member `failure` as 0.9.x did. This
  lasts until [the upgrade is finished](#6-wait-for-the-end). If you have a receiver that
  reads `failure`, change it to Temporal's form before then.
- **The callback of a standalone activity** can bring a result whose payload metadata
  is altered in the same way, and the receiver keeps it like that. While such a
  callback is pending, an old node sends it too, and a new node can't stop that. A
  failure of more than about 400 KB can be lost for the caller if an old node receives
  it. Both happen only if standalone activities and their callbacks are allowed, with
  `policy.compatibility.enable_standalone_activities` and
  `policy.compatibility.enable_standalone_activity_callbacks`. The second is off by default.
- **The ID of a standalone activity** that has closed with such a callback pending is
  free at once on a new node, and still taken on an old one. Once a new activity has the
  ID, an old node may still send those callbacks of the closed one that it already knew.
  All others come only from new nodes. If you go back to 0.9.x, the processes that you
  start don't know them, and they wait until this release runs again.
- **Memos with payload metadata that isn't UTF-8 text** can look altered in a
  workflow list, if an old node published the workflow. That ends when the workflow
  is published again. For a workflow that has closed, it stays. Describing a
  workflow that a new node started shows the exact value. A workflow that 0.9.x
  started never had it.

## If something looks wrong

| What you see | What to check |
|---|---|
| A 0.9.x node answers UNAVAILABLE with ``request routed to remote target `<address>` but forwarding is not wired yet`` | The node's route names another node. If that node is serving, retry through the load balancer. If it is gone and the error persists on 0.9.x, [free the stopped node's shards](#the-shards-of-a-09x-node-that-has-stopped). After a restore, [free all shards on the new cluster](#a-fleet-on-a-new-cluster) with every process stopped. Check the owner and expiry before changing any row. |

If a call returns `UNAVAILABLE` with `internal history service error`, it has met stored
data that can't be read. Look at the logs of the nodes:

- The call itself leaves a line that begins with `cannot decode stored`. The cause is in
  `error`.
- A node that passes over a damaged run in its own work logs `skipping a damaged run`. It
  names the run in `run_key`, and in `damaged` what can't be read, for example
  `workflow_hot.state_data` for the state of the run. A run that only a call has met may
  have no such line.

Check the data against a known good backup before planning a repair. The shard serves its
other runs and the upgrade can finish. After the upgrade,
[visibility status](visibility-upgrade.md) lists runs whose Text values could not be
restored. Repairing visibility alone doesn't repair a run. After the repair of a run,
restart the node that owns its shard, because a node learns the timeouts of a workflow
and of its waiting activities when it takes the shard, and until then these don't fire.

A run has rows for its work beside its state, and one of these can be damaged while the
state is sound. A node logs that once for each run and `operation` until it restarts, and
at most 1,000 times:

| `operation` in the log | `damaged` | What waits for the repair |
|---|---|---|
| `outbound operations` | `run_operation row` | A signal, child start, cancellation or Nexus call that the workflow has asked for. The workflow itself stands still too, because each of its steps reads the row. |
| `close intents` | `run_intent row` | What the workflow owes after its close: its result to its parent, the parent close policy for its children, the first task of a child, or its next run if that was too large to start with the close. |
| `published runs` | `run_preparation row` | Nothing as a rule. The row belongs to a new run that was stored in several steps, and that run goes on. If the node lost the answer to the last step, it doesn't know the run's timeouts, and they don't fire until you restart the node. |
| `waiting workflow tasks` | `workflow_dispatch row` | The workflow's next task. The backlog count of its task queue leaves the task out. |

The work of other workflows goes on. Once the row is repaired, the node finds it without
a restart. If the log also names the run with the operation `shard repair`, restart the
node after the repair, for the timeouts as above.

A worker deployment version that stays `DRAINING` although its workflows have closed
can be waiting for the repair of a damaged run. Any run of the namespace that can't be
read could be an open workflow pinned to that version. Each check then logs such a run
with the operation `drainage check`. Descriptions, lists and queries go on working.
Until such a run is repaired, it holds every draining version of its namespace, in all
deployments. A deployment with 100 versions, none of which can be removed, then refuses
workers with a new build. If the run can't be repaired, you can still delete a draining
version that no worker polls for, with `skip_drainage` in `DeleteWorkerDeploymentVersion`.
Do that only if you know that no open workflow is pinned to the version. Such a workflow
would be stuck until you move it to another version.

A refusal at startup appears in the log or in the error returned to an embedded
program. It changes none of your data. A start that is refused late leaves what every
start sets up first: added tables and columns, the `default` namespace if there was none,
and search attributes that the engine and its extensions declare. They do no harm, and
the next start uses them. A node of a fleet may also have started what a schedule had
due, as every node does. Never edit a marker by hand.

Where the table has you start 0.9.1 on a store, let 0.10.0 serve the store after it, until
that upgrade [is finished](#6-wait-for-the-end). Only then start this release.

| Startup refusal | What to do |
|---|---|
| The store is older than V136 | Upgrade the store to 0.9.1 first. |
| Unfinished placement | Stop all writers, including the autoscaler, and wait for every shard lease to expire. Start one 0.9.1 node with the store's shard count. In a fleet keep its controller available. After placement the node needs the controller's routing snapshot within ten seconds to start serving. Keep the other writers stopped until then. The whole service waits, and the time grows with the runs and timers. In a fleet, [check for shards left on stopped nodes](#the-shards-of-a-09x-node-that-has-stopped) before resuming the upgrade. |
| Unfinished outbound recovery | With runs and no marker, 0.9.1 also refuses to start. Stop all writers, including the autoscaler, and wait for live leases to expire. Pass the same DSQL configuration to both 0.9.1 commands. Without `--config` they use the default configuration. Run `tokeirad storage outbound-recovery --config file:maintenance.toml plan`. Review the plan, then run `tokeirad storage outbound-recovery --config file:maintenance.toml apply --plan-digest <digest> --confirm-stopped-writers` with its digest and the same repairs, if any. Resume an interrupted apply with its original digest. Writers stay stopped for the whole pass, which grows with the number of runs. Then start 0.9.1. |
| Unfinished CHASM backfill | Start 0.9.1 and let it finish building the current execution pointers. |
| Unfinished visibility copy | Start 0.9.1 in the deployment's usual mode. A fleet node runs the same copy as a process alone. Nodes starting together share the progress row. Each waits for the copy before serving, for longer with more attributes. The copy itself requires no stop of other 0.9.1 nodes. |
| A snapshot has unfinished placement | Finish placement on the snapshot with 0.9.1 and take a fresh snapshot. This release loads that one directly. |
| The preceding data upgrade isn't finished | 0.9.x served the store last, or 0.10.0 isn't done with it. Let 0.10.0 serve it until that upgrade [is finished](#6-wait-for-the-end), and then start this release. |
| The store and process have different shard counts | Set `infrastructure.placement.shard_count` to the count in the error for the store. |
| A later release has written to the store | Start that release or a newer one. |
| An embedded engine's store belongs to another cluster | Correct the cluster in the host program's configuration. If you restored a backup, [delete two rows](#an-embedded-engine-on-a-new-cluster). |

The remaining texts are those of `/readyz`. A fleet's new nodes are ready while shards move,
and after the write that closes the way back they stay ready whatever is wrong. So
read the text and not only the status. The exception is a node that stops. One stops
by itself when its shard or partition count contradicts its controller's, or, if it
runs alone, when it has lost its claim on the store. Where a text names
`tokeirad-owner`, it can also be `embedded-owner`. That is an engine inside another
program.

| What you see | What it means | What to do | What it costs |
|---|---|---|---|
| A new node ends within two minutes of its start | It can't use the store. For example, `validate_only` is set and changes to the schema are missing, the store is older than 0.9.0, or no connection to it opens | Its log says why. Repair that, and start it again | Nothing. It has recorded nothing, and the old nodes serve |
| `waiting for controllers of this release` | The node reaches only an older controller | Replace the controllers | Nothing. The old nodes serve |
| `controllers of an older release answer and give this node no shard; replace them with controllers of this release` | Somebody has put older controllers back after the write that closes the way back | Replace them again, at once | Nothing at first. Each node serves the shards that it has. If a new node stops, its shards answer nothing until the controllers are replaced |
| `waiting for the first look at the upgrade`, for longer than a few seconds | The node can't read the store | Its log says why. Repair that | Nothing. The other nodes serve |
| `the upgrade can't be read from the store yet`, for longer than a few seconds | The same, on a node that knows of the write that closes the way back | Its log says why. Repair that | Nothing, if the node has no shard. If it has some, they may answer nothing either |
| `waiting for nodes: 1 of 3 on this release` | There are fewer new nodes than old | Start more new nodes | Nothing |
| The same, ending with `; older releases can no longer start on this store` | A new node was lost after the write that closes the way back | Start new nodes. Don't go back to 0.9.x | Nothing. The old nodes serve |
| `waiting for the process that holds tokeirad-owner to stop: <owner>`, on a fleet's node | A process running alone uses this store | If it is there by mistake, stop it. If not, you have the wrong store | The fleet keeps its shards and takes no new ones. A crash costs up to six minutes of waiting for the claim. An orderly release costs none |
| `waiting until <time>: <owner> ended without releasing embedded-owner`, on a fleet's node | A process running alone ended without giving its claim back | Wait until the time shown for the last writes to end | The fleet keeps serving its shards. New offers wait up to five minutes after expiry |
| `moving: 0 of 32 shards on this release; its migrations can't be recorded: <error>` | The write that closes the way back fails | Repair what the error names. The node tries again by itself | Nothing. The old nodes serve |
| `stalled: 12 of 32 shards on this release; shards 3 and 7 stay on node <id>, which no controller of this release hears` | That old node is connected to an older controller, or cut off | Stop the older controller if there is one. The node then connects to a new one. Otherwise stop that node | The node serves its shards until then. If you stop it, they answer nothing for 30 seconds, and then for their own move |
| The same with `which a controller of this release hears` | The new nodes are still taking shards, or have no place free for more | **Leave the old nodes.** Check that the new nodes and the controllers run, and wait | Nothing. That node serves its shards |
| `moving: 12 of 32 shards on this release; shard 7 answers nothing: node <id> failed to take it: <error>` | No new node could take that shard | **Keep the old nodes.** Repair what the error names. It is tried again by itself, and the move then goes on | Shard 7 answers nothing. The others answer |
| The same with `no take of it has failed` | The shard is free, and no node has a place for it | Look for a new node or a controller that was lost, and start another | Shard 7 answers nothing. The others answer |
| The same with `node <id> is recovering it` | That node has the shard and has been checking its open runs for more than a minute | **Leave that node.** Wait, if the shard has many open runs. If the store stops answering, the node usually gives the shard up within a minute, and it is tried again | Shard 7 answers nothing. The others answer |
| `this node is stopping`, on a fleet's node that you didn't stop. Its log says `routing placement became incompatible; stopping node` | A controller was started with another shard or partition count than the node has | Give that controller the counts of the nodes, and start the node again | The node gives up its shards before it ends. Each answers nothing until another new node has taken it. Every node that this controller reaches stops like that |
| The same on a process running alone. Its log says `owner claim lost; draining` | Another process has taken the store, or this one couldn't reach it to renew its claim | If no other process has the store, repair what the log names, and start this one again | The service is silent until a process has the store |
| `no shard can go back to an older node; 2 shards have no live owner` | Every shard has moved, but two have no node now: the one that had them gave them up or was lost | Check that new nodes and controllers are running. Replace lost nodes | Those shards answer nothing until another new node has taken and recovered them. The others answer |
| `no shard can go back to an older node; the older nodes can be removed. The upgrade waits for an older node whose controller has not confirmed its departure, last heard 300 s ago` | Nobody hears an old node any more, but the store doesn't say yet that the last one has gone. Usually its controller stopped or was lost at the same time | Check that no old node still runs, and wait. The upgrade ends by itself, at most 20 minutes after that node was last heard | Nothing. The new nodes serve. The [calls that are held back](#while-releases-are-mixed) wait until then |
| A new node is lost during the move | Its shards go to the other new nodes | Start another one | Up to ten shards that were on their way to it wait longer, about one more move. Those that it had taken wait 30 seconds more |
| A controller is lost during the move | Its nodes connect to another one | Start another one | Up to ten shards for each new node connected to it wait about 15 to 20 seconds more |
| The whole host of a controller is lost during the move, and an old node was connected to it | By Linux's defaults, that old node doesn't notice for about 15 minutes. That time is worked out and not measured. Its shards don't move until then. Then it connects to another controller and they move, but it isn't told where the shards are that have moved since the loss | Start another controller, and stop that old node. If you wait until its own shards have moved, stopping it silences nothing | Until you stop it, it refuses nearly every call for a shard that has moved since the loss. Clients try again, and get their answer when they reach another node. If you stop it while it has shards, they answer nothing for 30 seconds, and then for their own move |
| The last new node is lost during the move | Old nodes can't take a shard that has moved | Start new nodes | The shards that have moved answer nothing until then |
| An old node was stopped too early | As after a crash | Nothing | Its shards answer nothing for 30 seconds, and then for their own move |
| A 0.9.x process doesn't start, or gives up waiting for the store. Its log says `a later release migrated it` or `held until 2200-01-01` | The way back is closed | Start this release, or restore the backup | |
| The same, but its log says `held until` with another date | Another process has the store | Nothing, if that one is meant to serve. Otherwise stop that one first | Nothing while the other process serves |
| `waiting until <time>: the process that held tokeirad-owner ended without releasing it` | The old process was killed | Wait | 60 seconds, 5 minutes, and the time to take the shards |
| `waiting until <time>: this process's own last hold on tokeirad-owner ended without a release` | A successor lost its claim on the store before it could serve, or got no answer when it gave the store free | Wait, and leave the process running. Its log says why. Another one would have to wait as long | Up to 60 seconds, 5 minutes, and the time to take the shards |
| `the store can't be reached; trying again: <error>` | A successor gets no answer from the store, or lost it before it could serve | Leave the process running. Repair what the error names. If it says `[redacted]`, look at the log. The process tries again by itself | Nothing while the old process serves. Otherwise the service is silent until the store is back. After an outage of more than about 40 seconds, up to 6 minutes come on top |
| `31 of 32 shards answer; shard 7 answers nothing: <error>`, on a process running alone | That shard can't be taken yet | It is tried again every 5 seconds. If the error is `its lease is held by <owner>`, wait 35 seconds after a restart. If that text stays, a node of a fleet uses this store, or the clock of this host is behind. Otherwise repair what the error names | Shard 7 answers nothing. The others answer |
| `handed over to <owner>` | This process stops serving for a newer one that has asked. If nobody takes the store, it serves again | **Leave this process** until it logs `<owner> has taken over; this process can be removed`. Then remove it | The service is silent until the newer process serves |
| `nobody took over; taking the store back` | No process had taken the store 10 seconds after this one gave it free | **Leave this process.** It serves again by itself. The log of the newer one says why that one didn't | The service is silent until this process has taken its shards again |

## How long it takes

| What | Time | Size of the store |
|---|---|---|
| Preparing the schema | 9.5 seconds | Empty |
| Preparing the schema while three 0.9.1 nodes serve under load | 39 seconds, 29 of them until the first index was built. Calls were held up for a moment only | 119,000 runs |
| From the end of an old node to the answers of its shards at other old nodes, before the move, under load | 33 to 109 seconds. The first 30 are the wait for its leases to end | 119,000 runs, about 25,000 of them open |
| From the start of the new controller to the first shard that had moved | 50 seconds. 30 of them are the wait for the write that closes the way back | The same |
| Moving 32 shards from three old nodes to three new ones, under load | 62 seconds in all. Each shard was silent for 1.0 to 2.3 seconds, typically for 2.0 | The same |
| From the end of the last old node to the end of the upgrade | 122 seconds | The same |
| Rebuilding the index of Text search attributes, under load | Just under seven minutes, in which nothing stops answering | 119,000 runs |
| Taking one shard | About 24 seconds | 4,700 open runs on the shard |
| Taking 32 shards, by one process beside its database | 77 seconds | 151,000 open runs in all |
| From the kill of an old node during the move to the answers of its shards at new nodes | 32 seconds. The first 30 are the wait for its leases to end | About 2,000 runs |
| Replacing a `tokeirad` of 0.9.1 that [runs alone](#one-process-running-alone), with a successor that is ready, waiting workers and load | 61 seconds from the stop until the last of 32 shards answered. The old process took 60 of them to end, and the new one then 1.5 | 119,000 runs |
| The same without a waiting worker | 5.6 seconds from the stop until the last of 32 shards took a start. The first one did after 4.5 seconds, and this release had the store after 0.5 | 20 finished runs and one open |
| From the kill of a process of this release that runs alone to the last of 32 shards at the next one | 5 minutes and 47 seconds | 119,000 runs |
| [Handing over](#from-this-release-to-a-later-one) from this release to a later one, under load | Each of 32 shards was silent for 0.8 to 1.4 seconds | The same |
| From the start of the last of three 0.9.1 nodes on a [restored backup](#a-fleet-on-a-new-cluster) to a node for every shard | 26 seconds | The same |

For the 5.6 seconds, the new process was built without optimization and didn't run beside its
database. The old one had answered calls for more than half a minute, so the new one didn't
have to wait for a shard. If you stop the old one sooner, the last shards can take up to 35
seconds longer. Waiting workers, open calls and more open runs [add to the
time](#one-process-running-alone).

Taking a shard grows with its open runs, and with the distance between the
process and its database. Rebuilding the index grows with the number of runs.
Preparing the schema converts no stored row and builds indexes on new, empty tables
only. Its time depends on how soon DSQL builds them, so allow for more than was
measured here.

In a test with three new nodes and 32 shards, one new node crashed during the
move. Its shards were silent for 32 to 32.5 seconds, including the 30 seconds
for their leases to expire. Shards only offered to it waited at most 2.24 seconds.
The test used a paused clock and an in-memory store that answered at once.
On DSQL, allow time for the store to answer and for each shard's open runs to
be checked.
