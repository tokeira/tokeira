---------------------- MODULE 51_connection_allocation -----------------------
EXTENDS Naturals, Integers, FiniteSets, TLC

(***************************************************************************
How the fleet allocates DSQL connections under a ceiling.

The count item holds `unallocated`: the ceiling less every node's
allocation. Each node keeps an entry in a shard item with its allocation and
an expiry, renewed each refresh, and holds no more connections than its
allocation. Every write is one conditional update of one item, except a
sweep, which removes a lapsed entry and releases its allocation in one
transaction. A node changes its own allocation in two writes:

- allocating: the count item first, then the entry, at the next renewal;
- releasing: the entry first, then the count item;
- registering after its entry lapsed: the count item for the connections it
  holds, whether or not `unallocated` covers them, then the entry.

So a node that stops between its two writes leaves connections allocated but
unused, never counted twice. An entry lapses when its node has stopped
renewing it, after a stall or a crash; any node that reads a lapsed entry
plans a sweep, which applies only while the entry's expiry is the one it
read. A renewal that writes a new expiry therefore cancels every sweep
planned before it.

`lost` is a ghost: the allocation a node held in transit between its two
writes when the second failed or never came. It lets AllocationConserved
state the accounting exactly.

Variant chooses one rule to break:
- `keep_expiry`: releasing renews the entry with its expiry unchanged.
- `fresh`: releasing renews the entry with a new expiry, as the ledger does.
- `count_first`: releasing writes the count item before the entry.
- `unchecked`: a sweep removes the entry whatever its expiry.

Time, the ceiling's changes, the refresh table's decisions, the count item's
recreation and the correction that returns what is lost are outside this
model; a node allocates or releases one connection at a time, as any decision
is a sum of such steps.
***************************************************************************)
CONSTANTS N, Ceiling, Stalls, Crashes, Variant
VARIABLES unallocated, entry, allocation, held, registered, step, transit,
          status, plan, lost, stalls, crashes
vars == <<unallocated, entry, allocation, held, registered, step, transit,
          status, plan, lost, stalls, crashes>>

NodeSet == 1..N
Steps == {"idle", "allocate", "release", "register"}
Statuses == {"up", "stalled", "down"}
NoEntry == [present |-> FALSE, allocation |-> 0, lapsed |-> FALSE]
NoPlan == [on |-> FALSE, target |-> 1, allocation |-> 0, valid |-> FALSE]

ASSUME /\ N \in Nat \ {0} /\ Ceiling \in Nat \ {0}
       /\ Stalls \in Nat /\ Crashes \in Nat
       /\ Variant \in {"keep_expiry", "fresh", "count_first", "unchecked"}

RECURSIVE SumOver(_, _)
SumOver(f(_), S) == IF S = {} THEN 0
                    ELSE LET n == CHOOSE x \in S : TRUE
                         IN f(n) + SumOver(f, S \ {n})
Stored(n) == IF entry[n].present THEN entry[n].allocation ELSE 0
\* The node's connections are within what the count item has allocated:
\* its entry stands, or it has allocated to register again.
Accounted(n) == entry[n].present \/ step[n] = "register"
\* What the reservoir may fill to: an allocation being released is offered
\* at its lowered size.
Offered(n) == allocation[n] - (IF step[n] = "release" THEN transit[n] ELSE 0)

\* A renewal with a new expiry cancels every sweep planned against the entry.
Cancel(m) == [n \in NodeSet |->
    IF plan[n].on /\ plan[n].target = m
    THEN [plan[n] EXCEPT !.valid = FALSE] ELSE plan[n]]

Init ==
    /\ unallocated = Ceiling
    /\ entry = [n \in NodeSet |-> NoEntry]
    /\ allocation = [n \in NodeSet |-> 0]
    /\ held = [n \in NodeSet |-> 0]
    /\ registered = [n \in NodeSet |-> FALSE]
    /\ step = [n \in NodeSet |-> "idle"]
    /\ transit = [n \in NodeSet |-> 0]
    /\ status = [n \in NodeSet |-> "up"]
    /\ plan = [n \in NodeSet |-> NoPlan]
    /\ lost = 0
    /\ stalls = 0
    /\ crashes = 0

Up(n) == status[n] = "up"

Open(n) ==
    /\ Up(n) /\ held[n] < Offered(n)
    /\ held' = [held EXCEPT ![n] = @ + 1]
    /\ UNCHANGED <<unallocated, entry, allocation, registered, step, transit,
                   status, plan, lost, stalls, crashes>>

Close(n) ==
    /\ Up(n) /\ held[n] > 0
    /\ held' = [held EXCEPT ![n] = @ - 1]
    /\ UNCHANGED <<unallocated, entry, allocation, registered, step, transit,
                   status, plan, lost, stalls, crashes>>

\* Allocate one more connection while `unallocated` covers it.
Allocate(n) ==
    /\ Up(n) /\ step[n] = "idle" /\ registered[n]
    /\ unallocated >= 1 /\ allocation[n] < Ceiling
    /\ unallocated' = unallocated - 1
    /\ allocation' = [allocation EXCEPT ![n] = @ + 1]
    /\ step' = [step EXCEPT ![n] = "allocate"]
    /\ transit' = [transit EXCEPT ![n] = 1]
    /\ UNCHANGED <<entry, held, registered, status, plan, lost, stalls, crashes>>

\* Renew the entry with the allocation and a new expiry. A refused renewal
\* means the entry lapsed and was swept: the node holds no allocation, and
\* what it allocated since its last renewal is lost.
Renew(n) ==
    /\ Up(n) /\ registered[n] /\ step[n] \in {"idle", "allocate"}
    /\ IF entry[n].present
       THEN /\ entry' = [entry EXCEPT ![n] =
                  [present |-> TRUE, allocation |-> allocation[n], lapsed |-> FALSE]]
            /\ plan' = Cancel(n)
            /\ UNCHANGED <<allocation, registered, lost>>
       ELSE /\ registered' = [registered EXCEPT ![n] = FALSE]
            /\ allocation' = [allocation EXCEPT ![n] = 0]
            /\ lost' = lost + transit[n]
            /\ UNCHANGED <<entry, plan>>
    /\ step' = [step EXCEPT ![n] = "idle"]
    /\ transit' = [transit EXCEPT ![n] = 0]
    /\ UNCHANGED <<unallocated, held, status, stalls, crashes>>

\* Release one connection of the allocation that the node does not hold.
\* The first write lowers the entry, or under `count_first` adds it back to
\* `unallocated`.
ReleaseFirst(n) ==
    /\ Up(n) /\ step[n] = "idle" /\ registered[n] /\ entry[n].present
    /\ allocation[n] > held[n]
    /\ step' = [step EXCEPT ![n] = "release"]
    /\ transit' = [transit EXCEPT ![n] = 1]
    /\ IF Variant = "count_first"
       THEN /\ unallocated' = unallocated + 1
            /\ UNCHANGED <<entry, plan>>
       ELSE /\ entry' = [entry EXCEPT ![n] =
                  [present |-> TRUE, allocation |-> allocation[n] - 1,
                   lapsed |-> (IF Variant = "fresh" THEN FALSE ELSE entry[n].lapsed)]]
            /\ plan' = (IF Variant = "fresh" THEN Cancel(n) ELSE plan)
            /\ UNCHANGED unallocated
    /\ UNCHANGED <<allocation, held, registered, status, lost, stalls, crashes>>

ReleaseSecond(n) ==
    /\ Up(n) /\ step[n] = "release"
    /\ allocation' = [allocation EXCEPT ![n] = @ - 1]
    /\ step' = [step EXCEPT ![n] = "idle"]
    /\ transit' = [transit EXCEPT ![n] = 0]
    /\ IF Variant = "count_first"
       THEN IF entry[n].present
            THEN /\ entry' = [entry EXCEPT ![n].allocation = allocation[n] - 1]
                 /\ UNCHANGED <<unallocated, lost>>
            \* The allocation was released with the sweep as well.
            ELSE UNCHANGED <<entry, unallocated, lost>>
       ELSE /\ unallocated' = unallocated + 1
            /\ UNCHANGED <<entry, lost>>
    /\ UNCHANGED <<held, registered, status, plan, stalls, crashes>>

\* A node whose entry lapsed allocates the connections it holds, then
\* writes its entry.
RegisterCount(n) ==
    /\ Up(n) /\ step[n] = "idle" /\ ~registered[n]
    /\ unallocated' = unallocated - held[n]
    /\ allocation' = [allocation EXCEPT ![n] = held[n]]
    /\ step' = [step EXCEPT ![n] = "register"]
    /\ transit' = [transit EXCEPT ![n] = held[n]]
    /\ UNCHANGED <<entry, held, registered, status, plan, lost, stalls, crashes>>

RegisterEntry(n) ==
    /\ Up(n) /\ step[n] = "register"
    /\ IF entry[n].present
       THEN /\ lost' = lost + transit[n]
            /\ UNCHANGED <<entry, plan>>
       ELSE /\ entry' = [entry EXCEPT ![n] =
                  [present |-> TRUE, allocation |-> allocation[n], lapsed |-> FALSE]]
            /\ plan' = Cancel(n)
            /\ UNCHANGED lost
    /\ registered' = [registered EXCEPT ![n] = TRUE]
    /\ step' = [step EXCEPT ![n] = "idle"]
    /\ transit' = [transit EXCEPT ![n] = 0]
    /\ UNCHANGED <<unallocated, allocation, held, status, stalls, crashes>>

\* A node's refresh reads another node's lapsed entry and plans its sweep.
PlanSweep(n, m) ==
    /\ Up(n) /\ m # n /\ ~plan[n].on
    /\ entry[m].present /\ entry[m].lapsed
    /\ plan' = [plan EXCEPT ![n] =
           [on |-> TRUE, target |-> m, allocation |-> entry[m].allocation, valid |-> TRUE]]
    /\ UNCHANGED <<unallocated, entry, allocation, held, registered, step, transit,
                   status, lost, stalls, crashes>>

\* Remove the entry and release the allocation read, in one transaction.
Sweep(n) ==
    /\ Up(n) /\ plan[n].on
    /\ LET m == plan[n].target
       IN IF entry[m].present /\ (plan[n].valid \/ Variant = "unchecked")
          THEN /\ entry' = [entry EXCEPT ![m] = NoEntry]
               /\ unallocated' = unallocated + plan[n].allocation
          ELSE UNCHANGED <<entry, unallocated>>
    /\ plan' = [plan EXCEPT ![n] = NoPlan]
    /\ UNCHANGED <<allocation, held, registered, step, transit, status, lost,
                   stalls, crashes>>

\* At shutdown a node sweeps its own entry, releasing its allocation, and
\* its connections close.
Leave(n) ==
    /\ Up(n) /\ step[n] = "idle" /\ registered[n] /\ entry[n].present
    /\ entry' = [entry EXCEPT ![n] = NoEntry]
    /\ unallocated' = unallocated + allocation[n]
    /\ allocation' = [allocation EXCEPT ![n] = 0]
    /\ registered' = [registered EXCEPT ![n] = FALSE]
    /\ held' = [held EXCEPT ![n] = 0]
    /\ status' = [status EXCEPT ![n] = "down"]
    /\ plan' = [plan EXCEPT ![n] = NoPlan]
    /\ UNCHANGED <<step, transit, lost, stalls, crashes>>

\* The process pauses with its connections open, then carries on.
Stall(n) ==
    /\ Up(n) /\ stalls < Stalls
    /\ status' = [status EXCEPT ![n] = "stalled"]
    /\ stalls' = stalls + 1
    /\ UNCHANGED <<unallocated, entry, allocation, held, registered, step, transit,
                   plan, lost, crashes>>

Resume(n) ==
    /\ status[n] = "stalled"
    /\ status' = [status EXCEPT ![n] = "up"]
    /\ UNCHANGED <<unallocated, entry, allocation, held, registered, step, transit,
                   plan, lost, stalls, crashes>>

\* The process dies: its connections close, and any allocation in transit
\* is lost.
Crash(n) ==
    /\ status[n] # "down" /\ crashes < Crashes
    /\ status' = [status EXCEPT ![n] = "down"]
    /\ held' = [held EXCEPT ![n] = 0]
    /\ lost' = lost + transit[n]
    /\ step' = [step EXCEPT ![n] = "idle"]
    /\ transit' = [transit EXCEPT ![n] = 0]
    /\ plan' = [plan EXCEPT ![n] = NoPlan]
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<unallocated, entry, allocation, registered, stalls>>

\* An entry not renewed for long enough lapses; only a node that is not
\* running stops renewing.
Lapse(m) ==
    /\ status[m] # "up" /\ entry[m].present /\ ~entry[m].lapsed
    /\ entry' = [entry EXCEPT ![m].lapsed = TRUE]
    /\ UNCHANGED <<unallocated, allocation, held, registered, step, transit,
                   status, plan, lost, stalls, crashes>>

Refresh(n) ==
    \/ Renew(n) \/ ReleaseSecond(n) \/ RegisterCount(n) \/ RegisterEntry(n)
    \/ Sweep(n)

Next ==
    \E n \in NodeSet :
        \/ Open(n) \/ Close(n) \/ Allocate(n) \/ ReleaseFirst(n) \/ Refresh(n)
        \/ Leave(n) \/ Stall(n) \/ Resume(n) \/ Crash(n) \/ Lapse(n)
        \/ \E m \in NodeSet : PlanSweep(n, m)

Spec == Init /\ [][Next]_vars
    /\ \A n \in NodeSet : WF_vars(Refresh(n)) /\ WF_vars(Resume(n))

TypeOK ==
    /\ unallocated \in -(N * Ceiling)..(N * Ceiling + Ceiling)
    /\ entry \in [NodeSet -> [present : BOOLEAN, allocation : 0..Ceiling,
                              lapsed : BOOLEAN]]
    /\ allocation \in [NodeSet -> 0..Ceiling]
    /\ held \in [NodeSet -> 0..Ceiling]
    /\ registered \in [NodeSet -> BOOLEAN]
    /\ step \in [NodeSet -> Steps]
    /\ transit \in [NodeSet -> 0..Ceiling]
    /\ status \in [NodeSet -> Statuses]
    /\ plan \in [NodeSet -> [on : BOOLEAN, target : NodeSet,
                             allocation : 0..Ceiling, valid : BOOLEAN]]
    /\ lost \in 0..(N * Ceiling)

\* Every connection under the ceiling is counted in exactly one place:
\* unallocated, in an entry, in transit between a node's two writes, or lost
\* when the second never came.
AllocationConserved ==
    unallocated + SumOver(Stored, NodeSet) + SumOver(LAMBDA n : transit[n], NodeSet) + lost
        = Ceiling

\* The connections the ledger accounts for fit in what it has allocated, so
\* while `unallocated` is not negative they fit under the ceiling.
AccountedWithinAllocation ==
    SumOver(LAMBDA n : IF Accounted(n) THEN held[n] ELSE 0, NodeSet)
        <= Ceiling - unallocated - lost

\* A running node whose connections the ledger does not account for, after
\* its entry lapsed in a stall, accounts for them again.
Reaccounted == \A n \in NodeSet :
    (Up(n) /\ held[n] > 0 /\ ~Accounted(n)) ~> (Accounted(n) \/ ~Up(n))
=============================================================================
