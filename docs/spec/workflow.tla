--------------------------- MODULE workflow ---------------------------
(* One workflow instance and the calls that commit beside its input gate (#281; crates/compute/src/sandbox/shim.js and
   crates/compute/src/sandbox/workflow.rs).

   The engine runs the customer's `run()` inside one alarm event at a time, behind the gate. `sendEvent`, `pause`, `resume`,
   `terminate` and `restart` are each one transaction on the instance's storage at any moment, also while a step runs. A
   commit writes rows and alarm together. An event's storage is fenced once another one starts, so at most one engine
   exists. `restart` and `terminate` ask the host to stop the engine, which may still commit until it is gone (Kill).
   Listing and retention (#294): an event adds the instance to the index beside the run, and the commit that ends it
   stores `listed` if the answer came. An ended instance that is not listed adds itself from a later alarm. Past its
   retention an ended instance, listed or not, moves to "deleting", removes the entry, then deletes the actor ("gone").
   The index refuses an add older than 30 s, and every commit that leaves an ended instance an alarm sets it at least
   60 s after the last add, so no add that can still be taken is on the way when retention begins.
   Not modelled: steps side by side, retries and sleeps, limit stops, and how the volume deletes (volume.tla). *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Events, Program, MaxRun, Bug

VARIABLES
  status,
  alarm,     \* "none", "soon" (within a minute) or "late" (the end of a wait, or of retention)
  done,      \* the recorded steps, each with the run that did it and the event it took, or "-"
  inbox,     \* the unread events, oldest first
  phase,     \* the engine: "off", "idle" between steps, "step", "waits", "refused", or "took" (only a deliberate bug)
  mine,      \* ghost: the run the engine belongs to
  held,      \* the event a "took" engine holds
  run,       \* ghost: how often the instance was restarted; no code reads it
  sent,      \* events ever sent
  accepted,  \* ghost: events accepted in this run
  badStart,  \* ghost: a step started while the instance was not running
  listed,    \* the instance knows that the index has it
  entry,     \* the index has it
  wire,      \* adds on their way: "fresh" ones the index takes, "old" ones it refuses
  answered   \* the running event has the answer to its add

listing == <<listed, entry, wire, answered>>
vars == <<status, alarm, done, inbox, phase, mine, held, run, sent, accepted, badStart, listing>>

\* Stands for `run()`: a step, two waits, a step.
Steps == <<"do", "wait", "wait", "do">>

Ended == {"complete", "terminated"}
\* Retention has begun: every call is told that the instance does not exist.
Deleted == {"deleting", "gone"}
\* The alarm that the commit which ends the instance sets.
After(known) == IF known \/ Bug = "finish-unlisted-without-alarm" THEN "late" ELSE "soon"
Next1 == Len(done) + 1
AtWait == Next1 <= Len(Program) /\ Program[Next1] = "wait"
\* Recording a result and ending an event need one of these; starting a step needs "running".
Recordable == status \in {"running", "waitingForPause"} \/ Bug = "record-without-check"

Init ==
  /\ status = "queued" /\ alarm = "soon" /\ done = <<>> /\ inbox = <<>>
  /\ phase = "off" /\ mine = 0 /\ held = "-" /\ run = 0
  /\ sent = {} /\ accepted = {} /\ badStart = FALSE
  /\ listed = FALSE /\ entry = FALSE /\ wire = {} /\ answered = FALSE

(* The calls. *)

Send(e) ==
  /\ e \notin sent /\ status \notin Ended \cup Deleted
  /\ sent' = sent \cup {e} /\ accepted' = accepted \cup {e}
  /\ inbox' = Append(inbox, e)
  /\ alarm' = IF status \in {"paused", "waitingForPause"} THEN alarm ELSE "soon"
  /\ UNCHANGED <<status, done, phase, mine, held, run, badStart, listing>>

Pause ==
  /\ status \in {"queued", "waiting", "running"}
  /\ status' = IF status = "running" THEN "waitingForPause" ELSE "paused"
  /\ UNCHANGED <<alarm, done, inbox, phase, mine, held, run, sent, accepted, badStart, listing>>

Resume ==
  /\ status \in {"paused", "waitingForPause"}
  /\ status' = IF status = "paused" /\ Bug # "resume-to-running" THEN "queued" ELSE "running"
  /\ alarm' = "soon"
  /\ UNCHANGED <<done, inbox, phase, mine, held, run, sent, accepted, badStart, listing>>

Terminate ==
  /\ status \notin Ended \cup Deleted
  /\ status' = "terminated" /\ alarm' = After(listed)
  /\ UNCHANGED <<done, inbox, phase, mine, held, run, sent, accepted, badStart, listing>>

Restart ==
  /\ run < MaxRun /\ status \notin Deleted
  /\ run' = run + 1 /\ status' = "queued" /\ alarm' = "soon"
  /\ done' = <<>> /\ inbox' = <<>> /\ accepted' = {}
  /\ UNCHANGED <<phase, mine, held, sent, badStart, listing>>

(* The engine. *)

\* The alarm fires: one transaction reads the status and answers it. An event that runs `run()` adds the instance to
\* the index if it does not know itself listed.
Begin ==
  /\ phase = "off" /\ alarm # "none"
  /\ IF status \in {"paused", "waitingForPause"}
     THEN /\ status' = "paused" /\ alarm' = "none"
          /\ UNCHANGED <<phase, mine, wire>>
     ELSE /\ status \notin Ended \cup Deleted
          /\ status' = "running" /\ alarm' = "soon"
          /\ phase' = "idle" /\ mine' = run
          /\ wire' = IF listed THEN wire ELSE wire \cup {"fresh"}
  /\ answered' = FALSE
  /\ UNCHANGED <<done, inbox, held, run, sent, accepted, badStart, listed, entry>>

\* The engine is gone. The host clears an alarm only if it is still the one that fired and no commit of the event set one.
Gone == /\ phase' = "off" /\ held' = "-" /\ answered' = FALSE /\ UNCHANGED <<listed, entry, wire>>
        /\ alarm' = IF Bug = "clear-moved-alarm" THEN "none" ELSE alarm

\* What the engine knows of its place in `run()` is what it recorded; after a restart its next commit is refused.
Start ==
  /\ phase = "idle" /\ (mine = run => Next1 <= Len(Program) /\ Program[Next1] = "do")
  /\ IF status = "running" \/ Bug = "start-while-paused"
     THEN phase' = "step" /\ badStart' = (badStart \/ status # "running")
     ELSE phase' = "refused" /\ UNCHANGED badStart
  /\ UNCHANGED <<status, alarm, done, inbox, mine, held, run, sent, accepted, listing>>

Record(value) == done' = Append(done, [run |-> mine, value |-> value])

EndStep ==
  /\ phase = "step"
  /\ IF Recordable
     THEN /\ Len(done) < Len(Program) /\ Record("-") /\ phase' = "idle"
          /\ UNCHANGED <<alarm, held, listing>>
     ELSE Gone /\ UNCHANGED done
  /\ UNCHANGED <<status, inbox, mine, run, sent, accepted, badStart>>

\* The wait takes the oldest event and records it in one transaction. With none, it waits, or its time is up. Like the
\* start of a step, it needs "running".
Wait ==
  /\ phase = "idle" /\ mine = run /\ AtWait
  /\ IF status # "running" THEN phase' = "refused" /\ UNCHANGED <<alarm, done, inbox, held>>
     ELSE IF inbox = <<>>
     THEN /\ \/ Record("-") /\ UNCHANGED phase
             \/ phase' = "waits" /\ UNCHANGED done
          /\ UNCHANGED <<alarm, inbox, held>>
     ELSE /\ inbox' = Tail(inbox) /\ UNCHANGED alarm
          /\ IF Bug = "take-then-record"
             THEN phase' = "took" /\ held' = Head(inbox) /\ UNCHANGED done
             ELSE Record(Head(inbox)) /\ UNCHANGED <<phase, held>>
  /\ UNCHANGED <<status, mine, run, sent, accepted, badStart, listing>>

RecordTook ==
  /\ phase = "took" /\ mine = run /\ Record(held) /\ phase' = "idle" /\ held' = "-"
  /\ UNCHANGED <<status, alarm, inbox, mine, run, sent, accepted, badStart, listing>>

\* The commit that ends the event, after a wait or a refused start. It looks for events that came in the meantime.
End ==
  /\ phase \in {"waits", "refused"}
  /\ phase' = "off" /\ held' = "-"
  /\ listed' = (listed \/ answered) /\ answered' = FALSE
  /\ CASE status = "running" /\ phase = "waits" ->
            /\ status' = "waiting"
            /\ alarm' = IF (inbox # <<>> /\ Bug # "end-overwrites-alarm") \/ ~listed' THEN "soon" ELSE "late"
       [] status = "running" /\ phase = "refused" -> status' = status /\ alarm' = "soon"
       [] status = "waitingForPause" -> status' = "paused" /\ alarm' = "none"
       [] OTHER -> UNCHANGED <<status, alarm>>
  /\ UNCHANGED <<done, inbox, mine, run, sent, accepted, badStart, entry, wire>>

Finish ==
  /\ phase = "idle" /\ mine = run /\ Next1 > Len(Program)
  /\ IF status \in {"running", "waitingForPause"}
     THEN /\ status' = "complete" /\ phase' = "off" /\ held' = "-"
          /\ listed' = (listed \/ answered) /\ answered' = FALSE /\ alarm' = After(listed')
          /\ UNCHANGED <<entry, wire>>
     ELSE Gone /\ UNCHANGED status
  /\ UNCHANGED <<done, inbox, mine, run, sent, accepted, badStart>>

\* The host dies, or stops the event.
Kill ==
  /\ phase # "off" /\ phase' = "off" /\ held' = "-" /\ answered' = FALSE
  /\ UNCHANGED <<status, alarm, done, inbox, mine, run, sent, accepted, badStart, listed, entry, wire>>

(* The index. *)

engine == <<done, inbox, phase, mine, held, run, sent, accepted, badStart>>

\* A `terminate` committed between the alarm's status read and the engine's: that one leaves an ended instance its
\* alarm, which changes nothing here. The bug clears it.
BeginEnded ==
  /\ Bug = "begin-clears-ended-alarm" /\ phase = "off" /\ status \in Ended /\ alarm' = "none"
  /\ UNCHANGED <<status, engine, listing>>

\* The index takes an add. Its answer may be lost.
Take ==
  /\ "fresh" \in wire /\ entry' = TRUE /\ wire' = wire \ {"fresh"}
  /\ \/ UNCHANGED <<listed, answered, alarm>>
     \/ phase # "off" /\ answered' = TRUE /\ UNCHANGED <<listed, alarm>>
     \* The alarm of an ended instance that is not listed stores the answer itself.
     \/ /\ phase = "off" /\ status \in Ended /\ ~listed
        /\ listed' = TRUE /\ alarm' = "late" /\ UNCHANGED answered
  /\ UNCHANGED <<status, engine>>

\* An add stays on its way for so long that the index would refuse it.
Age ==
  /\ "fresh" \in wire /\ wire' = (wire \ {"fresh"}) \cup {"old"}
  /\ UNCHANGED <<status, alarm, engine, listed, entry, answered>>

Late ==
  /\ "old" \in wire /\ wire' = wire \ {"old"}
  /\ entry' = (entry \/ Bug = "late-add-accepted")
  /\ UNCHANGED <<status, alarm, engine, listed, answered>>

(* The alarm of an instance that has ended. *)

\* The alarm of an ended instance, at least 60 s after the last add: none on its way is fresh.
Due == phase = "off" /\ alarm # "none" /\ status \in Ended /\ "fresh" \notin wire

\* Not listed: it adds itself, and `Take` stores the answer.
Add ==
  /\ phase = "off" /\ alarm # "none" /\ status \in Ended /\ ~listed
  /\ wire' = wire \cup {"fresh"} /\ alarm' = "soon"
  /\ UNCHANGED <<status, engine, listed, entry, answered>>

\* One transaction decides against a restart, before the entry goes.
Retire ==
  /\ IF Bug = "deadline-cuts-retry" THEN phase = "off" /\ alarm # "none" /\ status \in Ended ELSE Due
  /\ status' = "deleting" /\ alarm' = "soon"
  /\ UNCHANGED <<engine, listing>>

\* The wrong order: the entry goes while a restart can still win.
Unlist ==
  /\ Bug = "remove-before-deciding" /\ Due /\ listed /\ entry' = FALSE
  /\ UNCHANGED <<status, alarm, engine, listed, wire, answered>>

\* The answer may be lost: the next alarm removes again.
Remove ==
  /\ status = "deleting" /\ entry' = FALSE
  /\ UNCHANGED <<status, alarm, engine, listed, wire, answered>>

\* The host deletes the actor, after it has the answer.
Delete ==
  /\ status = "deleting" /\ (~entry \/ (Bug = "unlisted-skips-remove" /\ ~listed))
  /\ status' = "gone" /\ alarm' = "none"
  /\ UNCHANGED <<engine, listing>>

Next ==
  \/ \E e \in Events : Send(e)
  \/ Pause \/ Resume \/ Terminate \/ Restart
  \/ Begin \/ BeginEnded \/ Start \/ EndStep \/ Wait \/ RecordTook \/ End \/ Finish \/ Kill
  \/ Take \/ Age \/ Late \/ Add \/ Retire \/ Unlist \/ Remove \/ Delete

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ status \in {"queued", "running", "waiting", "paused", "waitingForPause"} \cup Ended \cup Deleted
  /\ listed \in BOOLEAN /\ entry \in BOOLEAN /\ wire \subseteq {"fresh", "old"} /\ answered \in BOOLEAN
  /\ alarm \in {"none", "soon", "late"}
  /\ phase \in {"off", "idle", "step", "waits", "refused", "took"}
  /\ run \in 0..MaxRun /\ mine \in 0..run /\ Len(done) <= Len(Program)
  /\ accepted \subseteq sent /\ sent \subseteq Events /\ badStart \in BOOLEAN

NoStepWhileStopped == ~badStart

\* Nothing from before a restart is recorded after it.
OwnRun == \A i \in 1..Len(done) : done[i].run = run

\* An accepted event is unread or was taken by one wait, never both or neither.
ExactlyOnce ==
  \A e \in accepted :
    Cardinality({i \in 1..Len(inbox) : inbox[i] = e}) + Cardinality({i \in 1..Len(done) : done[i].value = e}) = 1

\* With no engine, an instance with work left has its alarm. Only a wait without an event may have a late one.
NeverForgotten ==
  /\ (phase = "off" /\ status \in {"queued", "running", "waiting", "waitingForPause"}) =>
       /\ alarm # "none"
       /\ (alarm = "late" => status = "waiting" /\ AtWait /\ inbox = <<>>)
  /\ status \in Ended \cup {"deleting"} => alarm # "none"

\* An instance that knows itself listed is, unless it has ended: a restarted one too.
KeepsEntry == (listed /\ status \notin Ended \cup Deleted) => entry

\* One that is not comes back within a minute to add itself. A paused one does when it is resumed.
EntryComes == (phase = "off" /\ ~listed /\ status \in {"waiting"} \cup Ended) => alarm = "soon"

\* A deleted instance has no entry once no add is on its way.
NoGhost == (status = "gone" /\ wire = {}) => ~entry

=============================================================================
