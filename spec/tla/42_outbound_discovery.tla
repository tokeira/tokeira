------------------------ MODULE 42_outbound_discovery ------------------------
EXTENDS Naturals, FiniteSets, TLC

(***************************************************************************
Outbound discovery visits a fixed set of active home/kind streams on ticks.
Each round has at most Min(Pages, Homes * Kinds) places of the order. Tick counts
them, and there is one less if the round begins within a home: the home's offset
moves when its last kind is seen, so a full circle would come to one stream twice.
ReadOnce checks that no round visits a stream twice. A round stops before a
visit when global admission is full. A visit fills available admission from
that stream's pending rows in row order; a full home is visited without a read.
Rows are reusable slots: arrival has no fairness, and each admitted attempt
weakly fairly retires its row or fails back to pending. Completion may interleave
with visits. Payloads, scan cursors, retry delays and ownership changes are
outside this scheduling model.

Unless Rests is "never", a stream rests once a read has found no row in it. An
arrival wakes its stream. The order goes on by the same number of places in each
round, and passes over a stream that rests and isn't woken. After the last place,
the round reads streams out of turn, up to Pages reads in all, and none that it has
read already. Only a read that finds nothing takes two steps, because only then can
an arrival in between matter: the stream rests at the second. The wake of a stream
ends as its visit begins. If its home is full, that visit reads nothing. The stream
then no longer rests, so the order doesn't pass over it until a visit has found a
place. Nothing here says when that is, and WokenIsVisited doesn't claim a read. The
read that a resting stream gets for safety after a while is left out, so that
nothing here depends on it. Two broken rules are for comparison: forgets ends the
wake only as the read ends, and first gives woken streams the places of the order.

Out of turn the driver reads a stream that rests only if a commit has woken it, and
one with work only until two scans after a commit into it are over. Scans are outside
this model, so here a stream with work can be read out of turn in every round. That
is more than the driver does, and it moves no turn either.

What a read out of turn takes from others is outside this model, too. In a home that
has a stream with work, the driver leaves it two of the eight places, and it reads
none out of turn once such a stream has lacked places, until the order has come to
that one again and it had enough. It also reads none out of turn while a stream has
work and fewer admission places are free than two homes can use. Here the rows of a
stream that is read out of turn can fill a home before the turn of another stream
comes. The Rust tests check that rule. A stream that it holds back has its visit in
turn, which WokenIsVisited covers.

The reset, continue and full rules walk streams in home/kind key order. Reset
hands over after the round's first stream, continue after its last, and full
uses reset only after a complete sweep. Home instead carries a partial home
across rounds and rotates that home's kind offset after all its kinds are seen.

The leader observer follows consecutive visits, including across rounds. A new
home visit begins after another home or after all kinds of the same home were
seen. Wait counters begin on a stream's first turn and saturate one beyond
WaitBound so liveness-only checks still have a finite state space. They count
places of the order, also those where a full home or a resting stream isn't read,
so the bound is about turns and not about time or about attempts. A read out of
turn leaves every counter as it is, that of its own stream too. In the driver a
round can also begin before the next tick, once a stream that lacked places can have
one. That is a Tick here too, as nothing says when one comes. Passing over a
stream resets its counter only while it rests and isn't woken. Fair visits
and rotating leaders do not reserve admission for a pending row. The observers
leader, seenKinds and wait keep value-level IF expressions; protocol outcomes
are separate flat conjunctions. Tick captures the first stream before any visit;
arrivals and completions cannot change which stream the walk selects.
***************************************************************************)
CONSTANTS Homes, Kinds, Pages, MaxPerHome, MaxInFlight, MaxRows, Rule, Rests
VARIABLES rows, active, visits, first, previous, home, offset, within,
          lastHome, seenKinds, leader, wait, places, reads, again, rest, woken,
          look
restVars == <<places, reads, again, rest, woken, look>>
vars == <<rows, active, visits, first, previous, home, offset, within,
          lastHome, seenKinds, leader, wait, restVars>>

HomeSet == 1..Homes
KindSet == 1..Kinds
Streams == HomeSet \X KindSet
Rows == HomeSet \X KindSet \X (1..MaxRows)
N == Homes * Kinds
Min(a, b) == IF a < b THEN a ELSE b
\* How many places of the order a round has that begins now.
PlacesNow == Min(Pages, IF within = 0 THEN N ELSE N - 1)
WaitBound == IF N <= Pages THEN 2 * N - 2 ELSE N + Kinds - 2
Unseen == WaitBound + 2
NextHome(h) == (h % Homes) + 1
NextKind(k) == (k % Kinds) + 1
After(s) == IF s[2] = Kinds THEN <<NextHome(s[1]), 1>>
           ELSE <<s[1], NextKind(s[2])>>
stream == IF Rule = "home"
          THEN <<home, ((offset[home] - 1 + within) % Kinds) + 1>>
          ELSE After(previous)
InFlight == {r \in Rows : rows[r] = "flight"}
HomeFlight(h) == {r \in InFlight : r[1] = h}
Pending(s) == {r \in Rows : <<r[1], r[2]>> = s /\ rows[r] = "pending"}
Room(s) == Min(MaxPerHome - Cardinality(HomeFlight(s[1])),
               MaxInFlight - Cardinality(InFlight))
Offered(s) == {r \in Pending(s) :
    Cardinality({q \in Pending(s) : q[3] <= r[3]}) <= Room(s)}
Begins(s) == lastHome # s[1] \/ seenKinds = KindSet
\* A read that has found nothing is under way for the stream `look`.
NoStream == <<0, 0>>
Rested(s) == rest[s[1]][s[2]] /\ ~woken[s[1]][s[2]]
\* A full home isn't read, so nobody knows whether the stream has a row.
FindsNothing(s) ==
    /\ Rests # "never"
    /\ Room(s) # 0
    /\ \A n \in 1..MaxRows : rows[<<s[1], s[2], n>>] = "absent"

ASSUME /\ Homes \in Nat \ {0} /\ Kinds \in Nat \ {0}
       /\ Pages \in Nat \ {0} /\ MaxPerHome \in Nat \ {0}
       /\ MaxInFlight \in Nat \ {0} /\ MaxRows \in Nat \ {0}
       /\ Rule \in {"reset", "continue", "full", "home"}
       /\ Rests \in {"never", "yes", "forgets", "first"}

Init ==
    /\ rows = [r \in Rows |-> "absent"]
    /\ active = FALSE
    /\ visits = 0
    /\ first = <<1, 1>>
    /\ previous = <<Homes, Kinds>>
    /\ home = 1
    /\ offset = [h \in HomeSet |-> 1]
    /\ within = 0
    /\ lastHome = 0
    /\ seenKinds = {}
    /\ leader = [h \in HomeSet |-> 0]
    /\ wait = [s \in Streams |-> Unseen]
    /\ places = 0
    /\ reads = {}
    /\ again = FALSE
    /\ rest = [h \in HomeSet |-> [k \in KindSet |-> FALSE]]
    /\ woken = [h \in HomeSet |-> [k \in KindSet |-> FALSE]]
    /\ look = NoStream

Arrive(r) ==
    /\ rows[r] = "absent"
    /\ rows' = [rows EXCEPT ![r] = "pending"]
    /\ woken' = [woken EXCEPT ![r[1]][r[2]] = Rests # "never"]
    /\ UNCHANGED <<active, visits, first, previous, home, offset, within,
                    lastHome, seenKinds, leader, wait, places, reads, again,
                    rest, look>>

Retire(r) ==
    /\ rows[r] = "flight"
    /\ rows' = [rows EXCEPT ![r] = "absent"]
    /\ UNCHANGED <<active, visits, first, previous, home, offset, within,
                    lastHome, seenKinds, leader, wait, restVars>>

Fail(r) ==
    /\ rows[r] = "flight"
    /\ rows' = [rows EXCEPT ![r] = "pending"]
    /\ UNCHANGED <<active, visits, first, previous, home, offset, within,
                    lastHome, seenKinds, leader, wait, restVars>>

Tick ==
    /\ ~active
    /\ active' = TRUE
    /\ first' = stream
    /\ places' = PlacesNow
    /\ UNCHANGED <<rows, visits, previous, home, offset, within, lastHome,
                    seenKinds, leader, wait, reads, again, rest, woken, look>>

\* Read the stream, or nothing if its home is full. If the stream has no row, the read is
\* still under way afterwards.
Read(s) ==
    /\ look = NoStream
    /\ Cardinality(reads) < Pages
    /\ rows' = [r \in Offered(s) |-> "flight"] @@ rows
    /\ reads' = reads \cup {<<s[1], s[2]>>}
    /\ again' = (<<s[1], s[2]>> \in reads)
    /\ UNCHANGED places
    /\ woken' = [woken EXCEPT ![s[1]][s[2]] =
           @ /\ Rests = "forgets" /\ FindsNothing(s)]
    /\ rest' = [rest EXCEPT ![s[1]][s[2]] = @ /\ FindsNothing(s)]
    /\ look' = IF FindsNothing(s) THEN <<s[1], s[2]>> ELSE NoStream

PassOver(s) ==
    /\ look = NoStream
    /\ Rested(s)
    /\ UNCHANGED <<rows, restVars>>

EndRead ==
    /\ look # NoStream
    /\ look' = NoStream
    /\ rest' = [rest EXCEPT ![look[1]][look[2]] = TRUE]
    /\ woken' = [woken EXCEPT ![look[1]][look[2]] = @ /\ Rests # "forgets"]
    /\ UNCHANGED <<rows, active, visits, first, previous, home, offset, within,
                    lastHome, seenKinds, leader, wait, places, reads, again>>

UsePlace(s) ==
    /\ active
    /\ visits < places
    /\ Cardinality(InFlight) < MaxInFlight
    /\ visits' = visits + 1
    /\ lastHome' = s[1]
    /\ seenKinds' = IF Begins(s) THEN {s[2]}
                    ELSE seenKinds \cup {s[2]}
    /\ leader' = IF Begins(s)
                 THEN [leader EXCEPT ![s[1]] = s[2]] ELSE leader
    /\ wait' = [other \in Streams |->
           \* Component comparison avoids tla-rs tuple representation differences.
           IF other[1] = s[1] /\ other[2] = s[2] THEN 0
           ELSE IF wait[other] = Unseen THEN Unseen
           ELSE Min(wait[other] + 1, WaitBound + 1)]
    /\ UNCHANGED <<active, first>>

ReadInTurn(s) == ~Rested(s) /\ UsePlace(s) /\ Read(s)
PassInTurn(s) == UsePlace(s) /\ PassOver(s)
VisitStream(s) == ReadInTurn(s) \/ PassInTurn(s)

\* The driver takes the one that has waited longest, and one with work only for a commit.
\* Here any choice is allowed.
VisitEarly(s) ==
    /\ active
    /\ Rests # "never" /\ Rests # "first"
    /\ visits = places
    /\ <<s[1], s[2]>> \notin reads
    /\ Cardinality(InFlight) < MaxInFlight
    /\ ~Rested(s)
    /\ Read(s)
    /\ UNCHANGED <<active, visits, first, previous, home, offset, within,
                    lastHome, seenKinds, leader, wait>>

VisitWokenFirst(s) ==
    /\ Rests = "first"
    /\ rest[s[1]][s[2]] /\ woken[s[1]][s[2]]
    /\ UsePlace(s)
    /\ Read(s)
    /\ UNCHANGED <<previous, home, offset, within>>

VisitKeyOrder ==
    /\ Rule # "home"
    /\ VisitStream(After(previous))
    /\ previous' = After(previous)
    /\ UNCHANGED <<home, offset, within>>

VisitHomeWithin ==
    /\ Rule = "home"
    /\ within + 1 < Kinds
    /\ VisitStream(stream)
    /\ within' = within + 1
    /\ UNCHANGED <<previous, home, offset>>

VisitHomeLast ==
    /\ Rule = "home"
    /\ within + 1 = Kinds
    /\ VisitStream(stream)
    /\ home' = NextHome(home)
    /\ offset' = [offset EXCEPT ![home] = NextKind(@)]
    /\ within' = 0
    /\ UNCHANGED previous

VisitOutOfTurn == \E s \in Streams : VisitEarly(s) \/ VisitWokenFirst(s)

Visit == VisitKeyOrder \/ VisitHomeWithin \/ VisitHomeLast \/ VisitOutOfTurn

ResetPrevious == visits > 0 /\ (Rule = "reset" \/ (Rule = "full" /\ visits = N))

\* It can also end before a stream that was woken just now.
EndRound ==
    /\ active
    /\ look = NoStream
    /\ visits = places \/ Cardinality(InFlight) = MaxInFlight
    /\ active' = FALSE
    /\ visits' = 0
    /\ places' = 0
    /\ reads' = {}
    /\ again' = FALSE
    /\ first' = <<1, 1>>
    /\ UNCHANGED <<rows, home, offset, within, lastHome, seenKinds, leader, wait,
                    rest, woken, look>>

EndFirst ==
    /\ ResetPrevious
    /\ EndRound
    /\ previous' = first

EndKeep ==
    /\ ~ResetPrevious
    /\ EndRound
    /\ UNCHANGED previous

End == EndFirst \/ EndKeep

Next ==
    \/ Tick \/ Visit \/ EndRead \/ End
    \/ (\E r \in Rows : Arrive(r) \/ Retire(r) \/ Fail(r))
Spec == Init /\ [][Next]_vars
    /\ WF_vars(Tick) /\ WF_vars(Visit) /\ WF_vars(EndRead) /\ WF_vars(End)
    /\ (\A r \in Rows : WF_vars(Retire(r) \/ Fail(r)))

TypeOK ==
    /\ rows \in [Rows -> {"absent", "pending", "flight"}]
    /\ active \in BOOLEAN
    /\ places \in 0..Min(Pages, N)
    /\ visits \in 0..places
    /\ first \in Streams /\ previous \in Streams
    /\ home \in HomeSet
    /\ offset \in [HomeSet -> KindSet]
    /\ within \in 0..(Kinds - 1)
    /\ lastHome \in 0..Homes
    /\ seenKinds \subseteq KindSet
    /\ leader \in [HomeSet -> 0..Kinds]
    /\ wait \in [Streams -> 0..Unseen]
    /\ reads \subseteq Streams /\ Cardinality(reads) <= Pages
    /\ again \in BOOLEAN
    /\ rest \in [HomeSet -> [KindSet -> BOOLEAN]]
    /\ woken \in [HomeSet -> [KindSet -> BOOLEAN]]
    /\ look[1] \in 0..Homes /\ look[2] \in 0..Kinds
AdmissionBounded ==
    /\ Cardinality(InFlight) <= MaxInFlight
    /\ \A h \in HomeSet : Cardinality(HomeFlight(h)) <= MaxPerHome
BoundedWait == \A s \in Streams : wait[s] # WaitBound + 1
ReadOnce == ~again
RestingRowIsWoken == \A r \in Rows :
    rows[r] # "absent" /\ rest[r[1]][r[2]] => woken[r[1]][r[2]]
WokenIsVisited == \A s \in Streams :
    (rest[s[1]][s[2]] /\ woken[s[1]][s[2]]) ~> ~(rest[s[1]][s[2]] /\ woken[s[1]][s[2]])
FirstPickRotates == \A h \in HomeSet, k \in KindSet : []<>(leader[h] = k)
EventuallyOffered == \A r \in Rows :
    (rows[r] = "pending") ~> (rows[r] = "flight" \/ rows[r] = "absent")
=============================================================================
