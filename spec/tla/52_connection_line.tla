-------------------------- MODULE 52_connection_line --------------------------
EXTENDS Integers, Sequences, FiniteSets, TLC

(***************************************************************************
The line on the rate item, when nodes stop, stall, or sit out a pause.

`50_connection_turns` shows that a line makes the nodes waiting at one
priority take turns, whatever order the store applies their writes in. This
module checks the line when the nodes in it misbehave, and pins down when its
front place may be skipped.

A node that cannot book takes a place at the end of the line, and only the
front place may book while the line is not empty. A node holds its place
until it books or the place is skipped:

- a node that crashes, or stops asking because it no longer wants a
  connection, keeps its place, and the line stops behind it;
- every write that moves the front on (a booking or a skip) also writes the
  front's deadline: the moment its next slot comes within its reach, or now
  if that is later, plus Grace;
- any node in the line may skip the front once its deadline has passed and,
  by the slot as it stands, the front could have booked for Grace;
- a node behind the front asks again within half a Grace, and sooner when
  its turn or the front's lapse comes first. Should the line move on while
  it waits, its deadline as the front is at least Grace after the write that
  made it the front, which came after it asked, so it asks again at least
  half a Grace before that deadline. The bound rests on no estimate of the
  slot, which in the ledger also moves earlier when a burst step opens;
- a node whose place was skipped joins the line again at the end.

A pause stops every booking, skip and join. A node that asks during one is
told to ask again when it ends, and may ask up to Late after that: when the
probe connects, the others learn of it at their next ask. The write that
records the probe's success starts every line afresh, and moves the next
slot to at least one Interval away, as the ledger's arrival time does.

Bookings at the other priorities share the next slot. `Bump` is one of them:
it moves the slot one Interval later without touching this line.

Time is discrete and relative to now, as in `50_connection_turns`: a node
asks exactly when its timer fires, and time moves once every running node
whose timer fired has asked. A slot at or below 0 has passed, so the bucket
has room and the next booking takes now. The line is the sequence of the
nodes holding its places; the stored item keeps only two counters, places
handed out and places done, and a place's position is the one less the other.

Variant chooses one rule to change:
- `design`: as above.
- `no_skip`: the front never lapses.
- `second_only`: only the place right behind the front may skip it.
- `front_clock`: the front lapses at its deadline, whether or not its slot
  has been within reach for Grace.
- `slot_only`: the front lapses once its slot has been within reach for
  Grace, with no deadline.
- `keep_line`: the probe's success leaves the lines as they are.
- `at_lapse`: a node behind the front sleeps until its turn or the lapse,
  however far off. If the line moves on all at once meanwhile, the node may
  become the front with its deadline at the moment it asks, and another
  node may skip it first.
***************************************************************************)
CONSTANTS N, Interval, Lead, Grace, Late, PauseLen, Pauses, Crashes, Quits,
          Bumps, Variant
VARIABLES slot, ask, waiting, line, frontIn, up, wants, pauseLeft, pauses,
          crashes, quits, bumps, streak, liveSkipped, kept
vars == <<slot, ask, waiting, line, frontIn, up, wants, pauseLeft, pauses,
          crashes, quits, bumps, streak, liveSkipped, kept>>

NodeSet == 1..N
Pairs == {p \in NodeSet \X NodeSet : p[1] # p[2]}
Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b
\* Far enough in the past that the slot has been within reach for Grace.
SlotMin == Min(0, Lead - Grace)
SlotMax == Lead + 2 * Interval
FrontMax == SlotMax - Lead + Grace
AskMax == SlotMax + N * Interval + PauseLen + Late

ASSUME /\ N \in Nat \ {0} /\ Interval \in Nat \ {0} /\ Lead \in Nat
       /\ Grace \in Nat \ {0} /\ Late \in Nat /\ PauseLen \in Nat \ {0}
       /\ Pauses \in Nat /\ Crashes \in Nat /\ Quits \in Nat /\ Bumps \in Nat
       /\ Variant \in {"design", "no_skip", "second_only", "front_clock",
                       "slot_only", "keep_line", "at_lapse"}

\* A node that is running and wants a connection.
Active(n) == up[n] /\ wants[n]
InLine(n) == \E i \in 1..Len(line) : line[i] = n
Position(n) == CHOOSE i \in 1..Len(line) : line[i] = n
\* The deadline a booking or skip writes for the next front.
Deadline(s) == Max(s - Lead, 0) + Grace
\* Ticks until the front may be skipped.
LapseIn == CASE Variant = "front_clock" -> frontIn
             [] Variant = "slot_only" -> slot - (Lead - Grace)
             [] OTHER -> Max(frontIn, slot - (Lead - Grace))
Lapsed == line # <<>> /\ Variant # "no_skip" /\ LapseIn <= 0
MaySkip(n) == Lapsed /\ (Variant = "second_only" => Position(n) = 2)
\* A pair's turn count restarts when its second node stops taking part.
Forget(n) == [p \in Pairs |-> IF p[2] = n THEN 0 ELSE streak[p]]

Init ==
    /\ slot = 0
    /\ ask = [n \in NodeSet |-> 0]
    /\ waiting = [n \in NodeSet |-> FALSE]
    /\ line = <<>>
    /\ frontIn = 0
    /\ up = [n \in NodeSet |-> TRUE]
    /\ wants = [n \in NodeSet |-> TRUE]
    /\ pauseLeft = 0
    /\ pauses = 0
    /\ crashes = 0
    /\ quits = 0
    /\ bumps = 0
    /\ streak = [p \in Pairs |-> 0]
    /\ liveSkipped = FALSE
    /\ kept = [n \in NodeSet |-> FALSE]

\* Book the next slot. After a booking that had to wait, the node asks one
\* Interval after its booked time; after one that did not, at once.
Book(n) ==
    LET next == Max(slot, 0) + Interval
    IN /\ slot' = next
       /\ ask' = [ask EXCEPT ![n] = IF slot > 0 THEN slot + Interval ELSE 0]
       /\ waiting' = [waiting EXCEPT ![n] = FALSE]
       /\ line' = (IF InLine(n) THEN Tail(line) ELSE line)
       /\ frontIn' = Deadline(next)
       /\ streak' = [p \in Pairs |->
              IF p[2] = n THEN 0
              ELSE IF p[1] = n /\ waiting[n] /\ waiting[p[2]] /\ Active(p[2])
                   THEN Min(streak[p] + 1, 3)
                   ELSE streak[p]]
       /\ UNCHANGED <<up, wants, pauseLeft, pauses, crashes, quits, bumps,
                      liveSkipped, kept>>

\* Take a place at the end of the line, then plan again at once. The write
\* only adds to the places handed out, so it leaves the deadline alone.
Join(n) ==
    /\ line' = Append(line, n)
    /\ waiting' = [waiting EXCEPT ![n] = TRUE]
    /\ kept' = [kept EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<slot, ask, frontIn, up, wants, pauseLeft, pauses, crashes,
                   quits, bumps, streak, liveSkipped>>

WaitFront(n) ==
    /\ ask' = [ask EXCEPT ![n] = slot - Lead]
    /\ UNCHANGED <<slot, waiting, line, frontIn, up, wants, pauseLeft, pauses,
                   crashes, quits, bumps, streak, liveSkipped, kept>>

\* Behind the front: ask again when this place's slot would come within
\* reach if every place ahead booked one Interval after the last, but no
\* sooner than one tick for each place ahead (the ledger's PLACE_TIME); or
\* when the front lapses; or after half a Grace; whichever is soonest.
WaitBehind(n) ==
    LET ahead == Position(n) - 1
        turn == Max(Max(slot, 0) + ahead * Interval - Lead, ahead)
        next == CASE Variant = "no_skip" -> turn
                  [] Variant = "at_lapse" -> Min(turn, LapseIn)
                  [] OTHER -> Min(Min(turn, LapseIn), Grace \div 2)
    IN /\ ask' = [ask EXCEPT ![n] = Max(next, 1)]
       /\ UNCHANGED <<slot, waiting, line, frontIn, up, wants, pauseLeft,
                      pauses, crashes, quits, bumps, streak, liveSkipped, kept>>

\* Skip the lapsed front, then plan again at once.
Skip(n) ==
    /\ line' = Tail(line)
    /\ frontIn' = Deadline(slot)
    /\ liveSkipped' = (liveSkipped \/ (Active(Head(line)) /\ kept[Head(line)]))
    /\ UNCHANGED <<slot, ask, waiting, up, wants, pauseLeft, pauses, crashes,
                   quits, bumps, streak, kept>>

AskNow(n) ==
    /\ Active(n) /\ ask[n] = 0 /\ pauseLeft = 0
    /\ CASE ~InLine(n) /\ line = <<>> /\ slot <= Lead -> Book(n)
         [] ~InLine(n) -> Join(n)
         [] Head(line) = n /\ slot <= Lead -> Book(n)
         [] Head(line) = n -> WaitFront(n)
         [] MaySkip(n) -> Skip(n)
         [] OTHER -> WaitBehind(n)

\* During a pause a node is told to ask again when it ends, and may learn
\* that it has ended up to Late afterwards.
AskPaused(n) ==
    /\ Active(n) /\ ask[n] = 0 /\ pauseLeft > 0
    /\ \E d \in 0..Late : ask' = [ask EXCEPT ![n] = pauseLeft + d]
    /\ UNCHANGED <<slot, waiting, line, frontIn, up, wants, pauseLeft, pauses,
                   crashes, quits, bumps, streak, liveSkipped, kept>>

\* Time moves once every running node whose timer fired has asked. When the
\* pause ends, the probe's success starts the lines afresh and empties the
\* bucket, and turns are counted afresh.
Tick ==
    LET resumes == pauseLeft = 1
        s == Max(slot - 1, SlotMin)
    IN /\ \A n \in NodeSet : Active(n) => ask[n] > 0
       /\ slot' = (IF resumes THEN Max(s, Interval) ELSE s)
       /\ ask' = [n \in NodeSet |-> IF Active(n) THEN ask[n] - 1 ELSE ask[n]]
       /\ frontIn' = Max(frontIn - 1, 0)
       /\ pauseLeft' = Max(pauseLeft - 1, 0)
       /\ line' = (IF resumes /\ Variant # "keep_line" THEN <<>> ELSE line)
       /\ streak' = (IF resumes THEN [p \in Pairs |-> 0] ELSE streak)
       /\ UNCHANGED <<waiting, up, wants, pauses, crashes, quits, bumps,
                      liveSkipped, kept>>

\* A refusal pauses the fleet.
Pause ==
    /\ pauseLeft = 0 /\ pauses < Pauses
    /\ pauseLeft' = PauseLen
    /\ pauses' = pauses + 1
    /\ UNCHANGED <<slot, ask, waiting, line, frontIn, up, wants, crashes,
                   quits, bumps, streak, liveSkipped, kept>>

\* A node at a higher priority, whose reach is one Interval longer, books.
Bump ==
    /\ bumps < Bumps /\ pauseLeft = 0 /\ slot <= Lead + Interval
    /\ slot' = Max(slot, 0) + Interval
    /\ bumps' = bumps + 1
    /\ UNCHANGED <<ask, waiting, line, frontIn, up, wants, pauseLeft, pauses,
                   crashes, quits, streak, liveSkipped, kept>>

\* A node dies, keeping whatever place it holds.
Crash(n) ==
    /\ up[n] /\ crashes < Crashes
    /\ up' = [up EXCEPT ![n] = FALSE]
    /\ crashes' = crashes + 1
    /\ streak' = Forget(n)
    /\ kept' = [kept EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<slot, ask, waiting, line, frontIn, wants, pauseLeft, pauses,
                   quits, bumps, liveSkipped>>

\* A node stops asking, keeping whatever place it holds.
Quit(n) ==
    /\ Active(n) /\ quits < Quits
    /\ wants' = [wants EXCEPT ![n] = FALSE]
    /\ quits' = quits + 1
    /\ streak' = Forget(n)
    /\ kept' = [kept EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<slot, ask, waiting, line, frontIn, up, pauseLeft, pauses,
                   crashes, bumps, liveSkipped>>

\* It asks again later, at once, with whatever place it still holds; a place
\* that lapsed while it was away may be skipped before it asks.
Return(n) ==
    /\ up[n] /\ ~wants[n]
    /\ wants' = [wants EXCEPT ![n] = TRUE]
    /\ ask' = [ask EXCEPT ![n] = 0]
    /\ UNCHANGED <<slot, waiting, line, frontIn, up, pauseLeft, pauses,
                   crashes, quits, bumps, streak, liveSkipped, kept>>

Next ==
    \/ Tick \/ Pause \/ Bump
    \/ \E n \in NodeSet :
           AskNow(n) \/ AskPaused(n) \/ Crash(n) \/ Quit(n) \/ Return(n)

Spec == Init /\ [][Next]_vars /\ WF_vars(Tick)
    /\ \A n \in NodeSet : WF_vars(AskNow(n)) /\ WF_vars(AskPaused(n))

TypeOK ==
    /\ slot \in SlotMin..SlotMax
    /\ ask \in [NodeSet -> 0..AskMax]
    /\ waiting \in [NodeSet -> BOOLEAN]
    /\ line \in Seq(NodeSet) /\ Len(line) <= N
    /\ frontIn \in 0..FrontMax
    /\ up \in [NodeSet -> BOOLEAN] /\ wants \in [NodeSet -> BOOLEAN]
    /\ pauseLeft \in 0..PauseLen /\ pauses \in 0..Pauses
    /\ crashes \in 0..Crashes /\ quits \in 0..Quits /\ bumps \in 0..Bumps
    /\ streak \in [Pairs -> 0..3]
    /\ liveSkipped \in BOOLEAN
    /\ kept \in [NodeSet -> BOOLEAN]

\* A node holds at most one place.
OnePlace == \A i, j \in 1..Len(line) : i # j => line[i] # line[j]
\* No skip removes the place of a node that has kept asking since it took
\* the place.
NoLiveSkip == ~liveSkipped
\* Between pauses, of two nodes still asking, neither books three times in a
\* row after waiting while the other waits.
TurnsTaken == \A p \in Pairs : streak[p] <= 2
\* Every node that waits, and keeps running and asking, books in the end.
EveryWaitEnds ==
    \A n \in NodeSet : (Active(n) /\ waiting[n]) ~> (~waiting[n] \/ ~Active(n))
=============================================================================
