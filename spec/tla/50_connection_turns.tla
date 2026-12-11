------------------------- MODULE 50_connection_turns -------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC

(***************************************************************************
Nodes take turns booking new DSQL connections from the fleet's rate item.

Every node asks continuously at one priority and holds at most one booking
at a time. The burst is spent, so every booking pays one Interval: the next
free slot is the item's arrival time, and a booking takes it when it lies
within the asking node's reach of now, Lead for a refill. Bookings made at
one instant are applied by the store in any order, so the model lets that
order be anything; with no booking pending, `slot` stays where it is and
falls back to now as time passes.

Time is discrete and every time is kept relative to now, so the state space
stays finite. A node asks exactly when its timer fires, and time moves only
when every node whose time has come has asked, as timers firing in one tick
do. A node whose booking had to wait asks again one Interval after its
booked time; a node that could not book is told when to ask again.

Rule chooses how a node that could not book is told to ask again:
- `next_ask`: one Lead before the next free slot.
- `aging`: as `next_ask`, but a waiting node's reach grows with how long it
  has waited, up to AgeCap, so of two waiting nodes the one that has waited
  longer asks first for the same slot.
- `line`: the item keeps a line; a node that cannot book takes a place at
  the end of it, and only the place at the head of the line may book while
  the line is not empty. It asks again when its place in the line comes.
  This is the design's rule.

The turn observer counts, for each pair, the bookings one node made after
waiting while the other waited, since the other's last booking. Nodes that
stop or crash holding a place in the line are the subject of
`52_connection_line`; stale views and the burst are outside both models,
and the property tests cover them.
***************************************************************************)
CONSTANTS N, Interval, Lead, Rule, AgeCap
VARIABLES slot, ask, waiting, age, line, streak
vars == <<slot, ask, waiting, age, line, streak>>

NodeSet == 1..N
Pairs == {p \in NodeSet \X NodeSet : p[1] # p[2]}
Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b
\* A fair turn: a waiting node books before any other node books twice.
WaitBound == (N - 1) * Interval
\* Ages saturate one past the bound, so a run that waits longer stays finite.
AgeMax == Max(WaitBound, AgeCap) + 1
SlotMax == Lead + AgeCap + Interval
AskMax == SlotMax + N * Interval

ASSUME /\ N \in Nat \ {0} /\ Interval \in Nat \ {0} /\ Lead \in Nat
       /\ AgeCap \in Nat
       /\ Rule \in {"next_ask", "aging", "line"}

\* How long this node has waited, if it is waiting.
Waited(n) == IF waiting[n] THEN age[n] ELSE 0
\* How far ahead of now the node may book.
Reach(n) == IF Rule = "aging" THEN Lead + Min(Waited(n), AgeCap) ELSE Lead
\* Under `line`, a node may book only from the head of the line, or when
\* there is none.
MayBook(n) == Rule # "line" \/ line = <<>> \/ Head(line) = n
Position(q, n) == CHOOSE i \in 1..Len(q) : q[i] = n
InLine(n) == \E i \in 1..Len(line) : line[i] = n

\* The first tick at which a node that has waited `a` may book a slot `s`
\* ticks away, as its reach grows; the node could not book it now.
AgingAskIn(s, a) ==
    CHOOSE t \in 1..s :
        /\ s - t <= Lead + Min(a + t, AgeCap)
        /\ \A u \in 1..(t - 1) : s - u > Lead + Min(a + u, AgeCap)

Init ==
    /\ slot = 0
    /\ ask = [n \in NodeSet |-> 0]
    /\ waiting = [n \in NodeSet |-> FALSE]
    /\ age = [n \in NodeSet |-> 0]
    /\ line = <<>>
    /\ streak = [p \in Pairs |-> 0]

Book(n) ==
    LET waited == slot > 0
    IN /\ slot' = slot + Interval
       \* After a booking that had to wait, the node asks one Interval after
       \* its booked time; after one that did not, at once.
       /\ ask' = [ask EXCEPT ![n] = IF waited THEN slot + Interval ELSE 0]
       /\ waiting' = [waiting EXCEPT ![n] = FALSE]
       /\ age' = [age EXCEPT ![n] = 0]
       /\ line' = (IF line # <<>> /\ Head(line) = n THEN Tail(line) ELSE line)
       /\ streak' = [p \in Pairs |->
              IF p[2] = n THEN 0
              ELSE IF p[1] = n /\ waited /\ waiting[p[2]]
                   THEN Min(streak[p] + 1, 3)
                   ELSE streak[p]]

Wait(n) ==
    LET a == Waited(n)
        q == IF Rule = "line" /\ ~InLine(n) THEN Append(line, n) ELSE line
        in == CASE Rule = "next_ask" -> slot - Lead
                [] Rule = "aging" -> AgingAskIn(slot, a)
                [] Rule = "line" ->
                       Max(slot + (Position(q, n) - 1) * Interval - Lead, 1)
    IN /\ waiting' = [waiting EXCEPT ![n] = TRUE]
       /\ age' = [age EXCEPT ![n] = a]
       /\ ask' = [ask EXCEPT ![n] = in]
       /\ line' = q
       /\ UNCHANGED <<slot, streak>>

Ask(n) ==
    /\ ask[n] = 0
    /\ IF MayBook(n) /\ slot <= Reach(n) THEN Book(n) ELSE Wait(n)

\* Time moves once every node whose timer fired has asked.
Tick ==
    /\ \A n \in NodeSet : ask[n] > 0
    /\ slot' = Max(slot - 1, 0)
    /\ ask' = [n \in NodeSet |-> ask[n] - 1]
    /\ age' = [n \in NodeSet |-> IF waiting[n] THEN Min(age[n] + 1, AgeMax) ELSE 0]
    /\ UNCHANGED <<waiting, line, streak>>

Next == Tick \/ \E n \in NodeSet : Ask(n)
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ \A n \in NodeSet : WF_vars(Ask(n))

TypeOK ==
    /\ slot \in 0..SlotMax
    /\ ask \in [NodeSet -> 0..AskMax]
    /\ waiting \in [NodeSet -> BOOLEAN]
    /\ age \in [NodeSet -> 0..AgeMax]
    /\ line \in Seq(NodeSet) /\ Len(line) <= N
    /\ streak \in [Pairs -> 0..3]

\* Neither node of a pair books three times in a row after waiting while
\* the other waits.
TurnsTaken == \A p \in Pairs : streak[p] <= 2
\* No node waits longer than one booking by each other node.
BoundedWait == \A n \in NodeSet : age[n] <= WaitBound
\* Every node that waits books in the end.
EveryWaitEnds == \A n \in NodeSet : waiting[n] ~> ~waiting[n]
=============================================================================
