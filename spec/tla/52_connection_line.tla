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
  by the slot as it stands, the front could have booked for Grace since the
  pace that slot is taken at came into force;
- the front asks again when its slot comes within its reach, and within half
  a Grace whatever the slot;
- a node behind the front asks again within half a Grace, and sooner when
  its turn or the front's lapse comes first. Should the line move on while
  it waits, its deadline as the front is at least Grace after the write that
  made it the front, which came after it asked, so it asks again at least
  half a Grace before that deadline. The bound rests on no estimate of the
  slot, which in the ledger also moves earlier when a burst step opens;
- a node whose place was skipped joins the line again at the end.

The slot moves earlier for every node at once when the pace speeds up. A
burst step opens at a booking once the step before it was admitted whole and
has settled (`Ready`), and the booking that opens it books by the slot the
larger burst gives; the learned level falls back by a write of its own
(`Fall`). Either moves the slot Widen earlier, and by the new pace it may
read as within reach for longer than the pace has been in force. A node
behind judges the front by the step the item holds, not one a booking would
open, and counts the slot as within reach only since that step opened and
the level was last set.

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
- `front_sleeps`: the front asks again only when its slot comes within
  reach. A step that opens or a level that falls back meanwhile brings its
  lapse sooner, and it may be skipped asleep.
- `no_pace_time`: the front lapses by the slot as it stands, however
  recently the pace that put it there came into force.
- `judge_ahead`: a node behind judges the front by the slot at a step that
  only a booking would open, which the front, still asking, has not yet
  had the chance to book by.
- `judge_ahead_now`: as `judge_ahead`, counting that step as in force from
  now. A line whose front stopped then waits for good, since nothing at its
  priority books to open the step.
***************************************************************************)
CONSTANTS N, Interval, Lead, Grace, Late, PauseLen, Pauses, Crashes, Quits,
          Bumps, Opens, Widen, Variant
VARIABLES slot, ask, waiting, line, frontIn, up, wants, pauseLeft, pauses,
          crashes, quits, bumps, streak, liveSkipped, kept, pending, paceIn,
          opens
vars == <<slot, ask, waiting, line, frontIn, up, wants, pauseLeft, pauses,
          crashes, quits, bumps, streak, liveSkipped, kept, pending, paceIn,
          opens>>
\* Changed by no action but those that move the pace.
paceVars == <<pending, paceIn, opens>>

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
       /\ Opens \in Nat /\ Widen \in Nat \ {0}
       /\ Variant \in {"design", "no_skip", "second_only", "front_clock",
                       "slot_only", "keep_line", "at_lapse", "front_sleeps",
                       "no_pace_time", "judge_ahead", "judge_ahead_now"}

\* A node that is running and wants a connection.
Active(n) == up[n] /\ wants[n]
InLine(n) == \E i \in 1..Len(line) : line[i] = n
Position(n) == CHOOSE i \in 1..Len(line) : line[i] = n
\* The deadline a booking or skip writes for the next front.
Deadline(s) == Max(s - Lead, 0) + Grace
\* The slot once the pace speeds up.
Opened(s) == Max(s - Widen, SlotMin)
\* The slot a booking now takes: a step ready to open opens at the booking.
BookSlot == IF pending THEN Opened(slot) ELSE slot
\* The slot a node behind judges the front by.
JudgedSlot == IF Variant \in {"judge_ahead", "judge_ahead_now"}
              THEN BookSlot ELSE slot
\* Ticks until the pace the judged slot is taken at has been in force for
\* Grace.
JudgedPaceIn == CASE Variant = "no_pace_time" -> 0
                  [] Variant = "judge_ahead_now" /\ pending -> Grace
                  [] OTHER -> paceIn
\* Ticks until the front may be skipped.
LapseIn == CASE Variant = "front_clock" -> frontIn
             [] Variant = "slot_only" ->
                    Max(JudgedSlot - (Lead - Grace), JudgedPaceIn)
             [] OTHER ->
                    Max(Max(frontIn, JudgedSlot - (Lead - Grace)), JudgedPaceIn)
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
    /\ pending = FALSE
    /\ paceIn = 0
    /\ opens = 0

\* Book the next slot, opening a step that is ready. After a booking that had
\* to wait, the node asks one Interval after its booked time; after one that
\* did not, at once. Only a booking that had to wait is a turn: one that did
\* not came from the open burst, which goes to whichever node asks first, and
\* a step that opens adds to it.
Book(n) ==
    LET s == BookSlot
        next == Max(s, 0) + Interval
    IN /\ slot' = next
       /\ ask' = [ask EXCEPT ![n] = IF s > 0 THEN s + Interval ELSE 0]
       /\ pending' = FALSE
       /\ paceIn' = (IF pending THEN Grace ELSE paceIn)
       /\ waiting' = [waiting EXCEPT ![n] = FALSE]
       /\ line' = (IF InLine(n) THEN Tail(line) ELSE line)
       /\ frontIn' = Deadline(next)
       /\ streak' = [p \in Pairs |->
              IF p[2] = n THEN 0
              ELSE IF p[1] = n /\ s > 0 /\ waiting[n] /\ waiting[p[2]]
                      /\ Active(p[2])
                   THEN Min(streak[p] + 1, 3)
                   ELSE streak[p]]
       /\ UNCHANGED <<up, wants, pauseLeft, pauses, crashes, quits, bumps,
                      liveSkipped, kept, opens>>

\* Take a place at the end of the line, then plan again at once. The write
\* only adds to the places handed out, so it leaves the deadline alone.
Join(n) ==
    /\ line' = Append(line, n)
    /\ waiting' = [waiting EXCEPT ![n] = TRUE]
    /\ kept' = [kept EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<slot, ask, frontIn, up, wants, pauseLeft, pauses, crashes,
                   quits, bumps, streak, liveSkipped, paceVars>>

\* The front asks again when its slot comes within reach, and within half a
\* Grace whatever the slot: a step that opens or a level that falls back
\* meanwhile brings its slot, and its lapse, sooner.
WaitFront(n) ==
    LET reach == BookSlot - Lead
    IN /\ ask' = [ask EXCEPT ![n] = IF Variant = "front_sleeps" THEN reach
                                   ELSE Max(Min(reach, Grace \div 2), 1)]
       /\ UNCHANGED <<slot, waiting, line, frontIn, up, wants, pauseLeft,
                      pauses, crashes, quits, bumps, streak, liveSkipped, kept,
                      paceVars>>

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
                      pauses, crashes, quits, bumps, streak, liveSkipped, kept,
                      paceVars>>

\* Skip the lapsed front, then plan again at once.
Skip(n) ==
    /\ line' = Tail(line)
    /\ frontIn' = Deadline(slot)
    /\ liveSkipped' = (liveSkipped \/ (Active(Head(line)) /\ kept[Head(line)]))
    /\ UNCHANGED <<slot, ask, waiting, up, wants, pauseLeft, pauses, crashes,
                   quits, bumps, streak, kept, paceVars>>

AskNow(n) ==
    /\ Active(n) /\ ask[n] = 0 /\ pauseLeft = 0
    /\ CASE ~InLine(n) /\ line = <<>> /\ BookSlot <= Lead -> Book(n)
         [] ~InLine(n) -> Join(n)
         [] Head(line) = n /\ BookSlot <= Lead -> Book(n)
         [] Head(line) = n -> WaitFront(n)
         [] MaySkip(n) -> Skip(n)
         [] OTHER -> WaitBehind(n)

\* During a pause a node is told to ask again when it ends, and may learn
\* that it has ended up to Late afterwards.
AskPaused(n) ==
    /\ Active(n) /\ ask[n] = 0 /\ pauseLeft > 0
    /\ \E d \in 0..Late : ask' = [ask EXCEPT ![n] = pauseLeft + d]
    /\ UNCHANGED <<slot, waiting, line, frontIn, up, wants, pauseLeft, pauses,
                   crashes, quits, bumps, streak, liveSkipped, kept, paceVars>>

\* Time moves once every running node whose timer fired has asked. When the
\* pause ends, the probe's success starts the lines afresh and empties the
\* bucket, and turns are counted afresh; the burst starts again at its first
\* step, so no step is ready to open.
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
       /\ pending' = (pending /\ ~resumes)
       /\ paceIn' = Max(paceIn - 1, 0)
       /\ UNCHANGED <<waiting, up, wants, pauses, crashes, quits, bumps,
                      liveSkipped, kept, opens>>

\* A refusal pauses the fleet.
Pause ==
    /\ pauseLeft = 0 /\ pauses < Pauses
    /\ pauseLeft' = PauseLen
    /\ pauses' = pauses + 1
    /\ UNCHANGED <<slot, ask, waiting, line, frontIn, up, wants, crashes,
                   quits, bumps, streak, liveSkipped, kept, paceVars>>

\* A node at a higher priority, whose reach is one Interval longer, books,
\* opening a step that is ready.
Bump ==
    /\ bumps < Bumps /\ pauseLeft = 0 /\ BookSlot <= Lead + Interval
    /\ slot' = Max(BookSlot, 0) + Interval
    /\ bumps' = bumps + 1
    /\ pending' = FALSE
    /\ paceIn' = (IF pending THEN Grace ELSE paceIn)
    /\ UNCHANGED <<ask, waiting, line, frontIn, up, wants, pauseLeft, pauses,
                   crashes, quits, streak, liveSkipped, kept, opens>>

\* The step in force has been admitted whole and has settled, so the next
\* booking at any priority opens the next one. Nothing is written.
Ready ==
    /\ ~pending /\ opens < Opens /\ pauseLeft = 0
    /\ pending' = TRUE
    /\ opens' = opens + 1
    /\ UNCHANGED <<slot, ask, waiting, line, frontIn, up, wants, pauseLeft,
                   pauses, crashes, quits, bumps, streak, liveSkipped, kept,
                   paceIn>>

\* The learned level falls back, by a write that touches no line.
Fall ==
    /\ opens < Opens /\ pauseLeft = 0
    /\ slot' = Opened(slot)
    /\ paceIn' = Grace
    /\ opens' = opens + 1
    /\ UNCHANGED <<ask, waiting, line, frontIn, up, wants, pauseLeft, pauses,
                   crashes, quits, bumps, streak, liveSkipped, kept, pending>>

\* A node dies, keeping whatever place it holds.
Crash(n) ==
    /\ up[n] /\ crashes < Crashes
    /\ up' = [up EXCEPT ![n] = FALSE]
    /\ crashes' = crashes + 1
    /\ streak' = Forget(n)
    /\ kept' = [kept EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<slot, ask, waiting, line, frontIn, wants, pauseLeft, pauses,
                   quits, bumps, liveSkipped, paceVars>>

\* A node stops asking, keeping whatever place it holds.
Quit(n) ==
    /\ Active(n) /\ quits < Quits
    /\ wants' = [wants EXCEPT ![n] = FALSE]
    /\ quits' = quits + 1
    /\ streak' = Forget(n)
    /\ kept' = [kept EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<slot, ask, waiting, line, frontIn, up, pauseLeft, pauses,
                   crashes, bumps, liveSkipped, paceVars>>

\* It asks again later, at once, with whatever place it still holds; a place
\* that lapsed while it was away may be skipped before it asks.
Return(n) ==
    /\ up[n] /\ ~wants[n]
    /\ wants' = [wants EXCEPT ![n] = TRUE]
    /\ ask' = [ask EXCEPT ![n] = 0]
    /\ UNCHANGED <<slot, waiting, line, frontIn, up, pauseLeft, pauses,
                   crashes, quits, bumps, streak, liveSkipped, kept, paceVars>>

Next ==
    \/ Tick \/ Pause \/ Bump \/ Ready \/ Fall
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
    /\ pending \in BOOLEAN /\ paceIn \in 0..Grace /\ opens \in 0..Opens

\* A node holds at most one place.
OnePlace == \A i, j \in 1..Len(line) : i # j => line[i] # line[j]
\* No skip removes the place of a node that has kept asking since it took
\* the place.
NoLiveSkip == ~liveSkipped
\* Between pauses, of two nodes still asking, neither books three times in a
\* row after waiting, by bookings that had to wait, while the other waits.
TurnsTaken == \A p \in Pairs : streak[p] <= 2
\* Every node that waits, and keeps running and asking, books in the end.
EveryWaitEnds ==
    \A n \in NodeSet : (Active(n) /\ waiting[n]) ~> (~waiting[n] \/ ~Active(n))
=============================================================================
