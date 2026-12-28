-------------------------------- MODULE 31_one_way_lease --------------------------------

(***************************************************************************
This module models how a shard moves to a new release once and never back,
while processes of 0.9.1 still run on the same store.

WHAT THIS MODULE MODELS
=======================

0.9.1 can't read everything that the new release stores. So once a node of
the new release has held a shard, no process of 0.9.1 may take the shard or
write to its runs again. 0.9.1 can't be changed, so the rows themselves have
to keep it out, and there are two kinds of process to keep out:

- A fleet node takes the shards that its controller offers. It takes a lease
  that has no owner or whose expiry has passed, and refreshes, renews and
  releases a lease only under its own name. Its writes to a run are fenced
  by the lease's owner and epoch.
- A process running alone takes every shard itself, and writes without a
  fence. When it starts, it releases every lease under the owner and epoch
  that it reads from the row. Only its ownership claim, a row of its own,
  keeps two such processes apart. It checks the schema ledger once, before
  it asks for the claim, and doesn't look again.

The protocol checked here, with the switches at their passing values:

- The new release writes a lease in a marked form: 0.9.1's column for the
  expiry holds a date that never passes, and the real expiry sits in a
  column that 0.9.1 doesn't read.
- A release leaves an owner name that no process has, writes the whole mark,
  and makes the lease free by the real expiry.
- A lease is marked only once the ledger shows the new release's migrations.
  From then on 0.9.1 refuses to start.
- The step that records the ledger marks both ownership claims too, so a
  process of 0.9.1 that passed its check earlier never gets one.
- That step is refused while another process holds a claim, and until a
  claim that expired without a release has settled.
- A process that takes over such a claim doesn't release its own while it
  waits for that. If it stops, it leaves the claim to expire, so that the next
  process waits as well.
- A renewal of a claim keeps the form that the row has when it is written.

What it checks:

- NoOldChangeOfMark: no process of 0.9.1 changes a marked lease or claim.
- NoOldWriteAfterMove: no write by a process of 0.9.1 lands on the run while
  its shard's lease is marked.
- LedgerBeforeMark: a mark means that the ledger is complete.
- NoOldStartAfterRecord: no process of 0.9.1 gets a claim once the ledger is
  complete, also one that passed its check before.
- MovedShardIsServed: a marked lease that is free or has lapsed is taken in
  the end, as long as one process of the new release keeps running.

Marking the lease alone isn't enough. A process of 0.9.1 that runs alone
releases a lease under the name that the row holds, whatever name that is,
and writes without looking at the lease. Its claim has to keep it out.

THE UPGRADE AFTER THAT
======================

With OldMarks the same rows move once more: the release before is then the one
that 0.9.1 was upgraded to. It writes the marked form itself, with a lower
version than the new release's, so the form says nothing any more about who
may take a row. The number does. That release takes a lease or a claim only if
its version is no higher than its own (RefuseHigher), and otherwise keeps to
the rules of the new release. Where the names above say 0.9.1, read the
release before.

HOW IT MAPS TO THE CODE
=======================

  lease           the shard_lease row (storage run_repository/leases.rs)
    expiry        lease_expiry, the one that 0.9.1 reads
    held          held_until, the real expiry of a lease in the marked form
    marked        data_version is the new release's
  claims          the rows tokeirad-owner and embedded-owner of
                  tokeira_control_lease (storage control_lease.rs), with
                  expires_at for expiry
    settled       5 minutes have passed since the claim expired
                  (EXPIRED_TAKEOVER_QUIESCENCE)
  ledger          schema_version has the new release's migrations
  uses            which of the two rows a process running alone takes: a
                  tokeirad without a controller the first, an embedded
                  engine the second. In 0.9.1 neither looks at the other's
  Old...          0.9.1's statements, and self_assign_dsql_shards for one
                  that runs alone (engine lib.rs), all at tag v0.9.1
  Marking...      the statements of the release before when it marks rows
                  itself: the same functions as for New..., with a lower
                  version

WHAT THIS MODULE DOES NOT MODEL
===============================

- How DSQL resolves conflicts, which is 30_bundle_lease's subject. Here a
  statement or transaction is one step, and a fenced write checks the fence
  in the step that lands it.
- What the new release writes to runs, and whether two processes of the new
  release write at once. A lease of a new process running alone lapses like
  any other here, since nothing says that such a process renews it.
- Which node a controller offers a shard to. A node may try to take the lease
  at any time.
- A claim row that is missing, which is the same as one without an owner: the
  insert that comes before a take leaves it in that state.
- Real time and clock skew. An expiry passes in a step of its own. So does
  settling: it assumes that a process of 0.9.1 running alone has nothing left
  to land 5 minutes after its claim expired.
- A lease or claim of a still newer release, and a store that the new release
  created. That store's ledger is complete from the start.

FINITE MODELING NOTE
====================

One shard, its two claims, and one process of each kind at a time. Nothing
else is bounded. Processes crash and start again without limit, and shards
are taken and released without limit:

- A process gets a new name at each start, so all that matters about a name
  whose process has ended is that nobody has it. All such names are Gone.
- A process only ever asks whether the epoch it remembers is still the
  lease's. The lease's epoch rises with every take and every release and
  never falls, so an epoch that is out of date stays so. The model keeps
  that answer for each process instead of the number.

Shards don't share rows, so one shard shows what each of them does. A step
of a process that has crashed can still land: its writes stay possible until
its claim settles, and its lease statements are those of a process that is
slow and stops renewing.

Two processes of any one kind break none of the invariants either. They
matter for MovedShardIsServed only if both are of the new release and run
alone, because just one of them can have the claim. If new ones keep starting
for ever, and each takes the claim and ends before it serves, the shard can
stay unserved while another one waits. The property holds with two as well
once such starts end.
***************************************************************************)

CONSTANTS
    OldNodes,       \* fleet nodes of 0.9.1
    OldAlone,       \* processes of 0.9.1 running alone
    NewNodes,       \* fleet nodes of the new release
    NewAlone,       \* processes of the new release running alone
    None,           \* no owner
    Released,       \* the owner name that a release leaves, which nobody has
    Gone,           \* the name of any process that has ended
    ReleaseName,    \* "nobody", or the negative controls "none" (a release
                    \* clears the owner) and "holder" (it keeps the name)
    LeaseExpiry,    \* what a marked lease shows 0.9.1: "far", or the negative
                    \* control "live", a time that passes
    LedgerFirst,    \* a lease is marked only once the ledger is complete
    MarkClaims,     \* recording the ledger marks both claims
    RefuseHeld,     \* recording waits while another process holds a claim
    WaitSettled,    \* recording waits until an expired claim has settled
    ReleaseSettled, \* the new release gives up a claim that it took over from
                    \* an expired one only once that one has settled
    RenewInForm,    \* a renewal keeps the form of the claim's row
    OldMarks,       \* the release before marks rows itself, with a lower
                    \* version. Otherwise it is 0.9.1
    RefuseHigher    \* such a release takes no row with a higher version

VARIABLES
    ledger,         \* the ledger shows the new release's migrations
    lease,          \* [owner, expiry, held, marked]
    claims,         \* [Rows -> [owner, expiry, held, marked, settled]]
    pc,             \* [Processes -> Phases]
    uses,           \* [Alone -> Rows \cup {"none"}]
    current,        \* [Processes -> BOOLEAN]: the epoch that the process
                    \* remembers is still the lease's
    landing,        \* [Rows -> BOOLEAN]: a process of 0.9.1 that held this
                    \* claim may still write to the run
    changedMark,    \* a process of 0.9.1 changed a marked row
    wroteMoved,     \* a write of 0.9.1 landed while the lease was marked
    lateClaim       \* a process of 0.9.1 got a claim after the record

vars == <<ledger, lease, claims, pc, uses, current, landing, changedMark,
          wroteMoved, lateClaim>>

(***************************************************************************
Domains

A fleet node is "down" or "up". A process of 0.9.1 running alone has
"checked" the ledger, waits until an expired claim has settled ("settling"),
frees and takes the leases ("starting"), and then is "serving". One of the
new release, or of any that marks rows, is "waiting" for its claim, "settling",
and then "holding" it.
***************************************************************************)

Alone == OldAlone \cup NewAlone

New == NewNodes \cup NewAlone

Processes == OldNodes \cup OldAlone \cup NewNodes \cup NewAlone

Rows == {"tokeirad", "embedded"}

Other(k) == IF k = "tokeirad" THEN "embedded" ELSE "tokeirad"

Phases == {"down", "up", "checked", "waiting", "settling", "starting",
           "serving", "holding"}

\* The phases in which a process running alone has its claim, or had it.
Claimed == {"settling", "starting", "serving", "holding"}

Owners == Processes \cup {None, Released, Gone}

\* 0.9.1's expiry column: in the future, passed, or a date that never passes.
Expiries == {"live", "passed", "far"}

\* The real expiry of a row in the marked form: in the future, passed, or the
\* one fixed past date that a release writes. "none" in 0.9.1's form.
Holds == {"none", "live", "passed", "free"}

ASSUME
    /\ OldNodes \cap OldAlone = {}
    /\ NewNodes \cap NewAlone = {}
    /\ (OldNodes \cup OldAlone) \cap (NewNodes \cup NewAlone) = {}
    /\ {None, Released, Gone} \cap Processes = {}
    /\ ReleaseName \in {"nobody", "none", "holder"}
    /\ LeaseExpiry \in {"far", "live"}
    /\ LedgerFirst \in BOOLEAN
    /\ MarkClaims \in BOOLEAN
    /\ RefuseHeld \in BOOLEAN
    /\ WaitSettled \in BOOLEAN
    /\ ReleaseSettled \in BOOLEAN
    /\ RenewInForm \in BOOLEAN
    /\ OldMarks \in BOOLEAN
    /\ RefuseHigher \in BOOLEAN

(***************************************************************************
How a release that marks rows reads one

0.9.1 looks at the owner and at its own expiry column only. Every later release
reads the real expiry, COALESCE(held_until, lease_expiry).
***************************************************************************)

Lapsed(r) == IF r.held = "none" THEN r.expiry = "passed"
             ELSE r.held \in {"passed", "free"}

IsFree(r) == r.owner = None \/ r.held = "free"

Held(c) == ~IsFree(c) /\ ~Lapsed(c)

\* The claim expired without a release, less than 5 minutes ago.
Unsettled(c) == ~IsFree(c) /\ Lapsed(c) /\ ~c.settled

(***************************************************************************
The forms that the new release writes
***************************************************************************)

ReleasedAs(owner) ==
    IF ReleaseName = "nobody" THEN Released
    ELSE IF ReleaseName = "none" THEN None
    ELSE owner

TakenLease(x) ==
    [owner |-> x, expiry |-> LeaseExpiry, held |-> "live", marked |-> TRUE]

\* A release writes the whole mark, because the row may be 0.9.1's.
FreedLease ==
    [owner |-> ReleasedAs(lease.owner), expiry |-> LeaseExpiry,
     held |-> "free", marked |-> TRUE]

MarkedClaim(x) ==
    [owner |-> x, expiry |-> "far", held |-> "live", marked |-> TRUE,
     settled |-> FALSE]

MarkedFreeClaim ==
    [owner |-> Released, expiry |-> "far", held |-> "free", marked |-> TRUE,
     settled |-> FALSE]

\* A claim in 0.9.1's form, which leaves the columns that 0.9.1 doesn't know.
OldFormClaim(c, x) ==
    [c EXCEPT !.owner = x, !.expiry = "live", !.settled = FALSE]

\* Whether a row is in the marked form, with whatever version.
InMarkedForm(r) == r.held # "none"

\* A take by a release that marks rows: the row decides the form. Only the
\* record raises the version of a claim.
TakenClaim(c, x) ==
    IF InMarkedForm(c) THEN [MarkedClaim(x) EXCEPT !.marked = c.marked]
    ELSE OldFormClaim(c, x)

RenewedClaim(c) ==
    IF InMarkedForm(c) /\ RenewInForm THEN [c EXCEPT !.held = "live"]
    ELSE [c EXCEPT !.expiry = "live"]

ReleasedClaim(c) ==
    IF InMarkedForm(c)
    THEN [c EXCEPT !.owner = ReleasedAs(c.owner), !.held = "free"]
    ELSE [c EXCEPT !.owner = None, !.expiry = "passed", !.settled = FALSE]

(***************************************************************************
Initial state

A store that the release before has served and that nobody uses now. Every
other state is reached from it by the actions. Once a release has marked a
lease, the row stays in the marked form. A claim is in that form if an earlier
upgrade has recorded its ledger, and in 0.9.1's if the release before has
created the store: both claims are the same then.
***************************************************************************)

FreeInOldForm ==
    [owner |-> None, expiry |-> "passed", held |-> "none", marked |-> FALSE]

FreeInMarkedForm ==
    [owner |-> Released, expiry |-> "far", held |-> "free", marked |-> FALSE]

FreeClaims(r) ==
    [k \in Rows |-> [owner |-> r.owner, expiry |-> r.expiry, held |-> r.held,
                     marked |-> r.marked, settled |-> FALSE]]

Init ==
    /\ ledger = FALSE
    /\ lease = IF OldMarks THEN FreeInMarkedForm ELSE FreeInOldForm
    /\ \/ claims = FreeClaims(FreeInOldForm)
       \/ OldMarks /\ claims = FreeClaims(FreeInMarkedForm)
    /\ pc = [x \in Processes |-> "down"]
    /\ uses = [x \in Alone |-> "none"]
    /\ current = [x \in Processes |-> FALSE]
    /\ landing = [k \in Rows |-> FALSE]
    /\ changedMark = FALSE
    /\ wroteMoved = FALSE
    /\ lateClaim = FALSE

(***************************************************************************
Epochs and ends of processes
***************************************************************************)

\* A take advances the epoch, and only the taker knows the new one.
OnlyKnownTo(x) == [y \in Processes |-> y = x]

\* A release advances the epoch, and its caller forgets the shard.
KnownToNobody == [y \in Processes |-> FALSE]

LeaseWithout(X) == [lease EXCEPT !.owner = IF @ \in X THEN Gone ELSE @]

ClaimsWithout(X) ==
    [k \in Rows |->
        [claims[k] EXCEPT !.owner = IF @ \in X THEN Gone ELSE @]]

PhasesWithout(X) == [x \in Processes |-> IF x \in X THEN "down" ELSE pc[x]]

UsesWithout(X) == [x \in Alone |-> IF x \in X THEN "none" ELSE uses[x]]

CurrentWithout(X) == [x \in Processes |-> x \notin X /\ current[x]]

\* A process can end at any step. Its rows keep a name that nobody has, and a
\* write that it has already sent can still land.
Crash(x) ==
    /\ pc[x] # "down"
    /\ pc' = PhasesWithout({x})
    /\ uses' = UsesWithout({x})
    /\ current' = CurrentWithout({x})
    /\ lease' = LeaseWithout({x})
    /\ claims' = ClaimsWithout({x})
    /\ UNCHANGED <<ledger, landing, changedMark, wroteMoved, lateClaim>>

(***************************************************************************
Fleet nodes of 0.9.1
***************************************************************************)

OldNodeStarts(n) ==
    /\ pc[n] = "down"
    /\ ~ledger
    /\ pc' = [pc EXCEPT ![n] = "up"]
    /\ UNCHANGED <<ledger, lease, claims, uses, current, landing, changedMark,
                   wroteMoved, lateClaim>>

\* TAKE_OVER_LEASE, and INSERT_LEASE for a row that is missing.
OldTakeable == lease.owner = None \/ lease.expiry = "passed"

OldNodeTakes(n) ==
    /\ pc[n] = "up"
    /\ OldTakeable
    /\ lease' = [lease EXCEPT !.owner = n, !.expiry = "live"]
    /\ current' = OnlyKnownTo(n)
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, wroteMoved, lateClaim>>

\* REFRESH_LEASE asks for the owner's name and not for the epoch, and tells
\* the node the epoch that the row has now.
OldNodeRefreshes(n) ==
    /\ pc[n] = "up"
    /\ lease.owner = n
    /\ lease.expiry # "passed"
    /\ lease' = [lease EXCEPT !.expiry = "live"]
    /\ current' = [current EXCEPT ![n] = TRUE]
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, wroteMoved, lateClaim>>

\* RENEW_LEASE doesn't look at the expiry.
OldNodeRenews(n) ==
    /\ pc[n] = "up"
    /\ lease.owner = n
    /\ current[n]
    /\ lease' = [lease EXCEPT !.expiry = "live"]
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, current, landing, wroteMoved,
                   lateClaim>>

\* RELEASE_LEASE leaves the expiry.
OldNodeReleases(n) ==
    /\ pc[n] = "up"
    /\ lease.owner = n
    /\ current[n]
    /\ lease' = [lease EXCEPT !.owner = None]
    /\ current' = KnownToNobody
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, wroteMoved, lateClaim>>

\* After a failed recovery the node forgets the shard and leaves the lease.
OldNodeForgets(n) ==
    /\ current[n]
    /\ current' = [current EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<ledger, lease, claims, pc, uses, landing, changedMark,
                   wroteMoved, lateClaim>>

\* A write that passes the fence.
OldNodeWrites(n) ==
    /\ pc[n] = "up"
    /\ lease.owner = n
    /\ current[n]
    /\ wroteMoved' = (wroteMoved \/ lease.marked)
    /\ UNCHANGED <<ledger, lease, claims, pc, uses, current, landing,
                   changedMark, lateClaim>>

(***************************************************************************
Processes of 0.9.1 running alone

The check of the ledger and the take of the claim are two steps, and any
amount of time can pass between them.
***************************************************************************)

OldAloneChecks(p, k) ==
    /\ pc[p] = "down"
    /\ ~ledger
    /\ pc' = [pc EXCEPT ![p] = "checked"]
    /\ uses' = [uses EXCEPT ![p] = k]
    /\ UNCHANGED <<ledger, lease, claims, current, landing, changedMark,
                   wroteMoved, lateClaim>>

\* The claim has no owner, so the process goes on at once.
OldAloneTakesClaim(p) ==
    /\ pc[p] = "checked"
    /\ claims[uses[p]].owner = None
    /\ claims' = [claims EXCEPT ![uses[p]] = OldFormClaim(@, p)]
    /\ pc' = [pc EXCEPT ![p] = "starting"]
    /\ changedMark' = (changedMark \/ claims[uses[p]].marked)
    /\ lateClaim' = (lateClaim \/ ledger)
    /\ UNCHANGED <<ledger, lease, uses, current, landing, wroteMoved>>

\* The claim has an owner and has expired, so the process waits 5 minutes.
OldAloneTakesExpiredClaim(p) ==
    /\ pc[p] = "checked"
    /\ claims[uses[p]].owner # None
    /\ claims[uses[p]].expiry = "passed"
    /\ claims' = [claims EXCEPT ![uses[p]] = OldFormClaim(@, p)]
    /\ pc' = [pc EXCEPT ![p] = "settling"]
    /\ changedMark' = (changedMark \/ claims[uses[p]].marked)
    /\ lateClaim' = (lateClaim \/ ledger)
    /\ UNCHANGED <<ledger, lease, uses, current, landing, wroteMoved>>

OldAloneRenewsClaim(p) ==
    /\ pc[p] \in Claimed
    /\ claims[uses[p]].owner = p
    /\ claims[uses[p]].expiry # "passed"
    /\ claims' = [claims EXCEPT ![uses[p]].expiry = "live"]
    /\ changedMark' = (changedMark \/ claims[uses[p]].marked)
    /\ UNCHANGED <<ledger, lease, pc, uses, current, landing, wroteMoved,
                   lateClaim>>

\* The holders of claim k from before process p's take, which are still
\* running although the claim has expired.
Outlasted(k, p) == {q \in Alone \ {p} : uses[q] = k /\ pc[q] \in Claimed}

\* 5 minutes after the take, the claim's last holder has nothing left to land.
OldAloneSettles(p) ==
    /\ pc[p] = "settling"
    /\ claims[uses[p]].owner = p
    /\ claims[uses[p]].expiry # "passed"
    /\ pc' = [PhasesWithout(Outlasted(uses[p], p)) EXCEPT ![p] = "starting"]
    /\ uses' = UsesWithout(Outlasted(uses[p], p))
    /\ current' = CurrentWithout(Outlasted(uses[p], p))
    /\ lease' = LeaseWithout(Outlasted(uses[p], p))
    /\ landing' = [landing EXCEPT ![uses[p]] = FALSE]
    /\ UNCHANGED <<ledger, claims, changedMark, wroteMoved, lateClaim>>

\* list_bundle_leases: it remembers the owner and epoch of a held lease.
OldAloneReadsLease(p) ==
    /\ pc[p] = "starting"
    /\ lease.owner # None
    /\ current' = [current EXCEPT ![p] = TRUE]
    /\ UNCHANGED <<ledger, lease, claims, pc, uses, landing, changedMark,
                   wroteMoved, lateClaim>>

\* RELEASE_LEASE with the owner and epoch that it read, whoever they name. When
\* it stops, an embedded engine also releases its own lease this way, and a
\* write that it sent before then can still land.
OldAloneReleasesLease(p) ==
    /\ pc[p] \in {"starting", "serving"}
    /\ current[p]
    /\ lease' = [lease EXCEPT !.owner = None]
    /\ current' = KnownToNobody
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, wroteMoved, lateClaim>>

\* From here on it writes without a fence. It never renews the lease.
OldAloneTakesLease(p) ==
    /\ pc[p] = "starting"
    /\ OldTakeable
    /\ lease' = [lease EXCEPT !.owner = p, !.expiry = "live"]
    /\ current' = OnlyKnownTo(p)
    /\ pc' = [pc EXCEPT ![p] = "serving"]
    /\ landing' = [landing EXCEPT ![uses[p]] = TRUE]
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, uses, wroteMoved, lateClaim>>

\* A write that was let in under claim k, by a process that may have crashed
\* or lost the claim since.
OldAloneWrites(k) ==
    /\ landing[k]
    /\ wroteMoved' = (wroteMoved \/ lease.marked)
    /\ UNCHANGED <<ledger, lease, claims, pc, uses, current, landing,
                   changedMark, lateClaim>>

\* A process that stops releases its claim only after its work has drained.
\* One that is still settling leaves the claim to expire, which is Crash.
OldAloneReleasesClaim(p) ==
    /\ pc[p] \in {"starting", "serving"}
    /\ claims[uses[p]].owner = p
    /\ claims' = [claims EXCEPT ![uses[p]].owner = None,
                                ![uses[p]].expiry = "passed",
                                ![uses[p]].settled = FALSE]
    /\ landing' = [landing EXCEPT ![uses[p]] = FALSE]
    /\ pc' = PhasesWithout({p})
    /\ uses' = UsesWithout({p})
    /\ current' = CurrentWithout({p})
    /\ lease' = LeaseWithout({p})
    /\ changedMark' = (changedMark \/ claims[uses[p]].marked)
    /\ UNCHANGED <<ledger, wroteMoved, lateClaim>>

(***************************************************************************
The release before, when it marks rows itself

Its statements are those of the new release with a lower version. A node of it
starts, forgets a shard and writes as one of 0.9.1 does. A process of it that
runs alone writes without a fence too, for all that is known, so only its claim
keeps it out.
***************************************************************************)

\* COALESCE(data_version, 0) <= its own version, in the statement of a take.
OldMayTake(r) == RefuseHigher => ~r.marked

\* The take writes its own version, whatever the row had.
MarkingNodeTakes(n) ==
    /\ pc[n] = "up"
    /\ OldMayTake(lease)
    /\ lease.owner = None \/ Lapsed(lease)
    /\ lease' = [TakenLease(n) EXCEPT !.marked = FALSE]
    /\ current' = OnlyKnownTo(n)
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, wroteMoved, lateClaim>>

\* For its own lease that hasn't lapsed. It learns the epoch that the row has.
MarkingNodeRefreshes(n) ==
    /\ pc[n] = "up"
    /\ OldMayTake(lease)
    /\ lease.owner = n
    /\ ~Lapsed(lease)
    /\ lease' = [TakenLease(n) EXCEPT !.marked = FALSE]
    /\ current' = [current EXCEPT ![n] = TRUE]
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, wroteMoved, lateClaim>>

MarkingNodeRenews(n) ==
    /\ pc[n] = "up"
    /\ lease.owner = n
    /\ current[n]
    /\ lease' = [lease EXCEPT !.held = "live"]
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, current, landing, wroteMoved,
                   lateClaim>>

\* A release never lowers the version of the row.
MarkingReleasesLease(x) ==
    /\ pc[x] \in {"up", "holding"}
    /\ lease.owner = x
    /\ current[x]
    /\ lease' = [FreedLease EXCEPT !.marked = lease.marked]
    /\ current' = KnownToNobody
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, wroteMoved, lateClaim>>

MarkingAloneChecks(p, k) ==
    /\ pc[p] = "down"
    /\ ~ledger
    /\ pc' = [pc EXCEPT ![p] = "waiting"]
    /\ uses' = [uses EXCEPT ![p] = k]
    /\ UNCHANGED <<ledger, lease, claims, current, landing, changedMark,
                   wroteMoved, lateClaim>>

MarkingAloneTakesClaim(p) ==
    /\ pc[p] = "waiting"
    /\ OldMayTake(claims[uses[p]])
    /\ IsFree(claims[uses[p]])
    /\ ~Held(claims[Other(uses[p])])
    /\ ~Unsettled(claims[Other(uses[p])])
    /\ claims' = [claims EXCEPT ![uses[p]] = TakenClaim(@, p)]
    /\ pc' = [pc EXCEPT ![p] = "holding"]
    /\ changedMark' = (changedMark \/ claims[uses[p]].marked)
    /\ lateClaim' = (lateClaim \/ ledger)
    /\ UNCHANGED <<ledger, lease, uses, current, landing, wroteMoved>>

MarkingAloneTakesExpiredClaim(p) ==
    /\ pc[p] = "waiting"
    /\ OldMayTake(claims[uses[p]])
    /\ ~Held(claims[uses[p]])
    /\ ~Held(claims[Other(uses[p])])
    /\ ~IsFree(claims[uses[p]]) \/ Unsettled(claims[Other(uses[p])])
    /\ claims' = [claims EXCEPT ![uses[p]] = TakenClaim(@, p)]
    /\ pc' = [pc EXCEPT ![p] = "settling"]
    /\ changedMark' = (changedMark \/ claims[uses[p]].marked)
    /\ lateClaim' = (lateClaim \/ ledger)
    /\ UNCHANGED <<ledger, lease, uses, current, landing, wroteMoved>>

MarkingAloneSettles(p) ==
    /\ pc[p] = "settling"
    /\ claims[uses[p]].owner = p
    /\ ~Lapsed(claims[uses[p]])
    /\ pc' = [PhasesWithout(Outlasted(uses[p], p)) EXCEPT ![p] = "holding"]
    /\ uses' = UsesWithout(Outlasted(uses[p], p))
    /\ current' = CurrentWithout(Outlasted(uses[p], p))
    /\ lease' = LeaseWithout(Outlasted(uses[p], p))
    /\ landing' = [landing EXCEPT ![uses[p]] = FALSE]
    /\ UNCHANGED <<ledger, claims, changedMark, wroteMoved, lateClaim>>

MarkingAloneRenewsClaim(p) ==
    /\ pc[p] \in Claimed
    /\ claims[uses[p]].owner = p
    /\ ~Lapsed(claims[uses[p]])
    /\ claims' = [claims EXCEPT ![uses[p]] = RenewedClaim(@)]
    /\ changedMark' = (changedMark \/ claims[uses[p]].marked)
    /\ UNCHANGED <<ledger, lease, pc, uses, current, landing, wroteMoved,
                   lateClaim>>

\* It frees a lease under the owner and epoch that it reads, with a statement
\* that doesn't ask for the version.
MarkingAloneFreesLease(p) ==
    /\ pc[p] = "holding"
    /\ ~IsFree(lease)
    /\ lease.owner # p
    /\ lease' = [FreedLease EXCEPT !.marked = lease.marked]
    /\ current' = KnownToNobody
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, wroteMoved, lateClaim>>

\* From here on it writes, which is OldAloneWrites.
MarkingAloneTakesLease(p) ==
    /\ pc[p] = "holding"
    /\ OldMayTake(lease)
    /\ lease.owner = None \/ Lapsed(lease)
    /\ lease' = [TakenLease(p) EXCEPT !.marked = FALSE]
    /\ current' = OnlyKnownTo(p)
    /\ landing' = [landing EXCEPT ![uses[p]] = TRUE]
    /\ changedMark' = (changedMark \/ lease.marked)
    /\ UNCHANGED <<ledger, claims, pc, uses, wroteMoved, lateClaim>>

\* Only after its work has drained, as one of 0.9.1 does.
MarkingAloneReleasesClaim(p) ==
    /\ pc[p] = "holding"
    /\ claims[uses[p]].owner = p
    /\ claims' = [claims EXCEPT ![uses[p]] = ReleasedClaim(@)]
    /\ landing' = [landing EXCEPT ![uses[p]] = FALSE]
    /\ pc' = PhasesWithout({p})
    /\ uses' = UsesWithout({p})
    /\ current' = CurrentWithout({p})
    /\ lease' = LeaseWithout({p})
    /\ changedMark' = (changedMark \/ claims[uses[p]].marked)
    /\ UNCHANGED <<ledger, wroteMoved, lateClaim>>

(***************************************************************************
The record: the ledger and both claims in one step
***************************************************************************)

\* Whether claim k lets another process record the ledger.
LetsRecord(k) ==
    /\ RefuseHeld => ~Held(claims[k])
    /\ WaitSettled => ~Unsettled(claims[k])

NewNodeRecords(n) ==
    /\ pc[n] = "up"
    /\ ~ledger
    /\ \A k \in Rows : LetsRecord(k)
    /\ ledger' = TRUE
    /\ claims' = IF MarkClaims THEN [k \in Rows |-> MarkedFreeClaim]
                 ELSE claims
    /\ UNCHANGED <<lease, pc, uses, current, landing, changedMark, wroteMoved,
                   lateClaim>>

\* A process running alone records under its own claim, which it keeps. If it
\* has lost the claim, the record fails. That is for the claim's next holder:
\* no property here depends on it.
NewAloneRecords(a) ==
    /\ pc[a] = "holding"
    /\ ~ledger
    /\ claims[uses[a]].owner = a
    /\ ~Lapsed(claims[uses[a]])
    /\ LetsRecord(Other(uses[a]))
    /\ ledger' = TRUE
    /\ claims' = IF MarkClaims
                 THEN [k \in Rows |-> IF k = uses[a] THEN MarkedClaim(a)
                                      ELSE MarkedFreeClaim]
                 ELSE claims
    /\ UNCHANGED <<lease, pc, uses, current, landing, changedMark, wroteMoved,
                   lateClaim>>

(***************************************************************************
Leases of the new release
***************************************************************************)

NewNodeStarts(n) ==
    /\ pc[n] = "down"
    /\ pc' = [pc EXCEPT ![n] = "up"]
    /\ UNCHANGED <<ledger, lease, claims, uses, current, landing, changedMark,
                   wroteMoved, lateClaim>>

\* A process of the new release that may write leases.
TakesLeases(x) == pc[x] \in {"up", "holding"}

MayMark == LedgerFirst => ledger

\* A lease without an owner, a free one or a lapsed one, whoever wrote it.
NewTakesLease(x) ==
    /\ TakesLeases(x)
    /\ MayMark
    /\ lease.owner = None \/ Lapsed(lease)
    /\ lease' = TakenLease(x)
    /\ current' = OnlyKnownTo(x)
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, changedMark, wroteMoved,
                   lateClaim>>

\* Moves only the real expiry.
NewNodeRenewsLease(n) ==
    /\ pc[n] = "up"
    /\ lease.owner = n
    /\ current[n]
    /\ lease' = [lease EXCEPT !.held = "live"]
    /\ UNCHANGED <<ledger, claims, pc, uses, current, landing, changedMark,
                   wroteMoved, lateClaim>>

NewReleasesLease(x) ==
    /\ TakesLeases(x)
    /\ lease.owner = x
    /\ current[x]
    /\ lease' = FreedLease
    /\ current' = KnownToNobody
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, changedMark, wroteMoved,
                   lateClaim>>

\* This extra release tests safety even if a process running alone could
\* evict a fleet owner. On DSQL it leaves another owner's lease in place:
\* a renewal preserves the epoch, so matching the owner and epoch could
\* still evict a live node. It waits for expiry in the take statement.
NewAloneFreesLease(a) ==
    /\ pc[a] = "holding"
    /\ MayMark
    /\ ~IsFree(lease)
    /\ lease.owner # a
    /\ lease' = FreedLease
    /\ current' = KnownToNobody
    /\ UNCHANGED <<ledger, claims, pc, uses, landing, changedMark, wroteMoved,
                   lateClaim>>

(***************************************************************************
Processes of the new release running alone: the claim
***************************************************************************)

NewAloneStarts(a, k) ==
    /\ pc[a] = "down"
    /\ pc' = [pc EXCEPT ![a] = "waiting"]
    /\ uses' = [uses EXCEPT ![a] = k]
    /\ UNCHANGED <<ledger, lease, claims, current, landing, changedMark,
                   wroteMoved, lateClaim>>

\* Both rows count as one claim. The process goes on at once if its own row
\* is free and the other one's last holder has nothing left to land. The record
\* looks at the other row again, since a process of 0.9.1 can take it later.
NewAloneTakesClaim(a) ==
    /\ pc[a] = "waiting"
    /\ IsFree(claims[uses[a]])
    /\ ~Held(claims[Other(uses[a])])
    /\ ~Unsettled(claims[Other(uses[a])])
    /\ claims' = [claims EXCEPT ![uses[a]] = TakenClaim(@, a)]
    /\ pc' = [pc EXCEPT ![a] = "holding"]
    /\ UNCHANGED <<ledger, lease, uses, current, landing, changedMark,
                   wroteMoved, lateClaim>>

\* Otherwise it waits 5 minutes once it has the claim.
NewAloneTakesExpiredClaim(a) ==
    /\ pc[a] = "waiting"
    /\ ~Held(claims[uses[a]])
    /\ ~Held(claims[Other(uses[a])])
    /\ ~IsFree(claims[uses[a]]) \/ Unsettled(claims[Other(uses[a])])
    /\ claims' = [claims EXCEPT ![uses[a]] = TakenClaim(@, a)]
    /\ pc' = [pc EXCEPT ![a] = "settling"]
    /\ UNCHANGED <<ledger, lease, uses, current, landing, changedMark,
                   wroteMoved, lateClaim>>

NewAloneSettles(a) ==
    /\ pc[a] = "settling"
    /\ claims[uses[a]].owner = a
    /\ ~Lapsed(claims[uses[a]])
    /\ pc' = [PhasesWithout(Outlasted(uses[a], a)) EXCEPT ![a] = "holding"]
    /\ uses' = UsesWithout(Outlasted(uses[a], a))
    /\ current' = CurrentWithout(Outlasted(uses[a], a))
    /\ lease' = LeaseWithout(Outlasted(uses[a], a))
    /\ landing' = [landing EXCEPT ![uses[a]] = FALSE]
    /\ UNCHANGED <<ledger, claims, changedMark, wroteMoved, lateClaim>>

\* The renewal runs beside everything else, so it can come before or after
\* the marks.
NewAloneRenewsClaim(a) ==
    /\ pc[a] \in Claimed
    /\ claims[uses[a]].owner = a
    /\ ~Lapsed(claims[uses[a]])
    /\ claims' = [claims EXCEPT ![uses[a]] = RenewedClaim(@)]
    /\ UNCHANGED <<ledger, lease, pc, uses, current, landing, changedMark,
                   wroteMoved, lateClaim>>

\* The phases in which it may release its claim. A released claim is free, and
\* the next process goes on at once. While the last holder may still write, a
\* process that stops leaves the claim to expire, which is Crash.
ReleasesIn == IF ReleaseSettled THEN {"holding"} ELSE {"settling", "holding"}

\* It stops, or it can't record the ledger because the other claim is held,
\* and starts again to wait.
NewAloneReleasesClaim(a) ==
    /\ pc[a] \in ReleasesIn
    /\ claims[uses[a]].owner = a
    /\ claims' = [claims EXCEPT ![uses[a]] = ReleasedClaim(@)]
    /\ pc' = PhasesWithout({a})
    /\ uses' = UsesWithout({a})
    /\ current' = CurrentWithout({a})
    /\ lease' = LeaseWithout({a})
    /\ UNCHANGED <<ledger, landing, changedMark, wroteMoved, lateClaim>>

(***************************************************************************
Time

Each of a row's two expiries passes by itself. A renewal in time is one that
comes before this step.
***************************************************************************)

LeaseExpiryPasses ==
    /\ lease.expiry = "live"
    /\ lease' = [lease EXCEPT !.expiry = "passed"]
    /\ UNCHANGED <<ledger, claims, pc, uses, current, landing, changedMark,
                   wroteMoved, lateClaim>>

LeaseHoldPasses ==
    /\ lease.held = "live"
    /\ lease' = [lease EXCEPT !.held = "passed"]
    /\ UNCHANGED <<ledger, claims, pc, uses, current, landing, changedMark,
                   wroteMoved, lateClaim>>

ClaimExpiryPasses(k) ==
    /\ claims[k].expiry = "live"
    /\ claims' = [claims EXCEPT ![k].expiry = "passed"]
    /\ UNCHANGED <<ledger, lease, pc, uses, current, landing, changedMark,
                   wroteMoved, lateClaim>>

ClaimHoldPasses(k) ==
    /\ claims[k].held = "live"
    /\ claims' = [claims EXCEPT ![k].held = "passed"]
    /\ UNCHANGED <<ledger, lease, pc, uses, current, landing, changedMark,
                   wroteMoved, lateClaim>>

\* 5 minutes after a claim expired. Its last holder stopped admitting work
\* before that, so by now it has nothing left to land, and it has ended.
ClaimSettles(k) ==
    /\ Unsettled(claims[k])
    /\ claims' = [ClaimsWithout(Outlasted(k, None)) EXCEPT ![k].settled = TRUE]
    /\ landing' = [landing EXCEPT ![k] = FALSE]
    /\ pc' = PhasesWithout(Outlasted(k, None))
    /\ uses' = UsesWithout(Outlasted(k, None))
    /\ current' = CurrentWithout(Outlasted(k, None))
    /\ lease' = LeaseWithout(Outlasted(k, None))
    /\ UNCHANGED <<ledger, changedMark, wroteMoved, lateClaim>>

(***************************************************************************
Next-state relation and fairness
***************************************************************************)

OldNodeStep(n) ==
    \/ OldNodeStarts(n)
    \/ OldNodeTakes(n)
    \/ OldNodeRefreshes(n)
    \/ OldNodeRenews(n)
    \/ OldNodeReleases(n)
    \/ OldNodeForgets(n)
    \/ OldNodeWrites(n)

OldAloneStep(p) ==
    \/ \E k \in Rows : OldAloneChecks(p, k)
    \/ OldAloneTakesClaim(p)
    \/ OldAloneTakesExpiredClaim(p)
    \/ OldAloneRenewsClaim(p)
    \/ OldAloneSettles(p)
    \/ OldAloneReadsLease(p)
    \/ OldAloneReleasesLease(p)
    \/ OldAloneTakesLease(p)
    \/ OldAloneReleasesClaim(p)

MarkingNodeStep(n) ==
    \/ OldNodeStarts(n)
    \/ MarkingNodeTakes(n)
    \/ MarkingNodeRefreshes(n)
    \/ MarkingNodeRenews(n)
    \/ MarkingReleasesLease(n)
    \/ OldNodeForgets(n)
    \/ OldNodeWrites(n)

MarkingAloneStep(p) ==
    \/ \E k \in Rows : MarkingAloneChecks(p, k)
    \/ MarkingAloneTakesClaim(p)
    \/ MarkingAloneTakesExpiredClaim(p)
    \/ MarkingAloneSettles(p)
    \/ MarkingAloneRenewsClaim(p)
    \/ MarkingAloneFreesLease(p)
    \/ MarkingAloneTakesLease(p)
    \/ MarkingReleasesLease(p)
    \/ MarkingAloneReleasesClaim(p)

NewNodeStep(n) ==
    \/ NewNodeStarts(n)
    \/ NewNodeRecords(n)
    \/ NewTakesLease(n)
    \/ NewNodeRenewsLease(n)
    \/ NewReleasesLease(n)

NewAloneStep(a) ==
    \/ \E k \in Rows : NewAloneStarts(a, k)
    \/ NewAloneTakesClaim(a)
    \/ NewAloneTakesExpiredClaim(a)
    \/ NewAloneSettles(a)
    \/ NewAloneRenewsClaim(a)
    \/ NewAloneRecords(a)
    \/ NewAloneFreesLease(a)
    \/ NewTakesLease(a)
    \/ NewReleasesLease(a)
    \/ NewAloneReleasesClaim(a)

Next ==
    \/ LeaseExpiryPasses
    \/ LeaseHoldPasses
    \/ \E k \in Rows : ClaimExpiryPasses(k)
    \/ \E k \in Rows : ClaimHoldPasses(k)
    \/ \E k \in Rows : ClaimSettles(k)
    \/ ~OldMarks /\ \E n \in OldNodes : OldNodeStep(n)
    \/ ~OldMarks /\ \E p \in OldAlone : OldAloneStep(p)
    \/ OldMarks /\ \E n \in OldNodes : MarkingNodeStep(n)
    \/ OldMarks /\ \E p \in OldAlone : MarkingAloneStep(p)
    \/ \E k \in Rows : OldAloneWrites(k)
    \/ \E n \in NewNodes : NewNodeStep(n)
    \/ \E a \in NewAlone : NewAloneStep(a)
    \/ \E x \in Processes : Crash(x)

\* The claim of a process that has ended, which nobody renews.
AbandonedClaimExpires(k) ==
    /\ claims[k].owner = Gone
    /\ ClaimHoldPasses(k)

NewAloneGetsClaim(a) == NewAloneTakesClaim(a) \/ NewAloneTakesExpiredClaim(a)

\* Weak fairness only, and none on anything that 0.9.1 does:
\* - a process of the new release keeps trying to take the lease;
\* - one that runs alone keeps trying its claim, and goes on once it has
\*   settled;
\* - time passes for a claim that nobody renews.
\* Starts, records, renewals, releases, crashes and the lease's own expiry
\* are left to the environment.
Fairness ==
    /\ \A x \in New : WF_vars(NewTakesLease(x))
    /\ \A a \in NewAlone : WF_vars(NewAloneGetsClaim(a))
    /\ \A a \in NewAlone : WF_vars(NewAloneSettles(a))
    /\ \A k \in Rows : WF_vars(AbandonedClaimExpires(k))
    /\ \A k \in Rows : WF_vars(ClaimSettles(k))

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************
Invariants and properties
***************************************************************************)

TypeOK ==
    /\ ledger \in BOOLEAN
    /\ lease \in [owner : Owners, expiry : Expiries, held : Holds,
                  marked : BOOLEAN]
    /\ \A k \in Rows :
          claims[k] \in [owner : Owners, expiry : Expiries, held : Holds,
                         marked : BOOLEAN, settled : BOOLEAN]
    /\ pc \in [Processes -> Phases]
    /\ uses \in [Alone -> Rows \cup {"none"}]
    /\ current \in [Processes -> BOOLEAN]
    /\ landing \in [Rows -> BOOLEAN]
    /\ changedMark \in BOOLEAN
    /\ wroteMoved \in BOOLEAN
    /\ lateClaim \in BOOLEAN

NoOldChangeOfMark == ~changedMark

NoOldWriteAfterMove == ~wroteMoved

LedgerBeforeMark ==
    (lease.marked \/ \E k \in Rows : claims[k].marked) => ledger

NoOldStartAfterRecord == ~lateClaim

\* Nobody serves the moved shard: its lease is free or has lapsed.
Unserved == lease.marked /\ Lapsed(lease)

\* If process x of the new release runs while the moved shard is unserved,
\* somebody serves it in the end, unless x ends first.
MovedShardIsServed ==
    \A x \in New :
        (Unserved /\ pc[x] # "down") ~> (~Unserved \/ pc[x] = "down")

=============================================================================
