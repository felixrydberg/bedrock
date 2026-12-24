--------------------------- MODULE workflow ---------------------------
(* One workflow instance and the calls that commit beside its input gate (#281; crates/compute/src/sandbox/shim.js and
   crates/compute/src/sandbox/workflow.rs).

   The engine runs the customer's `run()` inside one alarm event at a time, behind the gate. `sendEvent`, `pause`, `resume`,
   `terminate` and `restart` are each one transaction on the instance's storage at any moment, also while a step runs. A
   commit writes rows and alarm together. An event's storage is fenced once another one starts, so at most one engine
   exists. `restart` and `terminate` ask the host to stop the engine, which may still commit until it is gone (Kill).
   Not modelled: steps side by side, retries and sleeps, limit stops, and deletion of the instance (volume.tla). *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Events, Program, MaxRun, Bug

VARIABLES
  status,
  alarm,     \* "none", "soon" (now, or the retry of a stopped event) or "late" (the end of a wait)
  done,      \* the recorded steps, each with the run that did it and the event it took, or "-"
  inbox,     \* the unread events, oldest first
  phase,     \* the engine: "off", "idle" between steps, "step", "waits", "refused", or "took" (only a deliberate bug)
  mine,      \* ghost: the run the engine belongs to
  held,      \* the event a "took" engine holds
  run,       \* ghost: how often the instance was restarted; no code reads it
  sent,      \* events ever sent
  accepted,  \* ghost: events accepted in this run
  badStart   \* ghost: a step started while the instance was not running

vars == <<status, alarm, done, inbox, phase, mine, held, run, sent, accepted, badStart>>

\* Stands for `run()`: a step, two waits, a step.
Steps == <<"do", "wait", "wait", "do">>

Ended == {"complete", "terminated"}
Next1 == Len(done) + 1
AtWait == Next1 <= Len(Program) /\ Program[Next1] = "wait"
\* Recording a result and ending an event need one of these; starting a step needs "running".
Recordable == status \in {"running", "waitingForPause"} \/ Bug = "record-without-check"

Init ==
  /\ status = "queued" /\ alarm = "soon" /\ done = <<>> /\ inbox = <<>>
  /\ phase = "off" /\ mine = 0 /\ held = "-" /\ run = 0
  /\ sent = {} /\ accepted = {} /\ badStart = FALSE

(* The calls. *)

Send(e) ==
  /\ e \notin sent /\ status \notin Ended
  /\ sent' = sent \cup {e} /\ accepted' = accepted \cup {e}
  /\ inbox' = Append(inbox, e)
  /\ alarm' = IF status \in {"paused", "waitingForPause"} THEN alarm ELSE "soon"
  /\ UNCHANGED <<status, done, phase, mine, held, run, badStart>>

Pause ==
  /\ status \in {"queued", "waiting", "running"}
  /\ status' = IF status = "running" THEN "waitingForPause" ELSE "paused"
  /\ UNCHANGED <<alarm, done, inbox, phase, mine, held, run, sent, accepted, badStart>>

Resume ==
  /\ status \in {"paused", "waitingForPause"}
  /\ status' = IF status = "paused" /\ Bug # "resume-to-running" THEN "queued" ELSE "running"
  /\ alarm' = "soon"
  /\ UNCHANGED <<done, inbox, phase, mine, held, run, sent, accepted, badStart>>

Terminate ==
  /\ status \notin Ended
  /\ status' = "terminated" /\ alarm' = "none"
  /\ UNCHANGED <<done, inbox, phase, mine, held, run, sent, accepted, badStart>>

Restart ==
  /\ run < MaxRun
  /\ run' = run + 1 /\ status' = "queued" /\ alarm' = "soon"
  /\ done' = <<>> /\ inbox' = <<>> /\ accepted' = {}
  /\ UNCHANGED <<phase, mine, held, sent, badStart>>

(* The engine. *)

\* The alarm fires: one transaction reads the status and answers it.
Begin ==
  /\ phase = "off" /\ alarm # "none"
  /\ IF status \in {"paused", "waitingForPause"}
     THEN /\ status' = "paused" /\ alarm' = "none"
          /\ UNCHANGED <<phase, mine>>
     ELSE /\ status \notin Ended
          /\ status' = "running" /\ alarm' = "soon"
          /\ phase' = "idle" /\ mine' = run
  /\ UNCHANGED <<done, inbox, held, run, sent, accepted, badStart>>

\* The engine is gone. The host clears an alarm only if it is still the one that fired and no commit of the event set one.
Gone == /\ phase' = "off" /\ held' = "-"
        /\ alarm' = IF Bug = "clear-moved-alarm" THEN "none" ELSE alarm

\* What the engine knows of its place in `run()` is what it recorded; after a restart its next commit is refused.
Start ==
  /\ phase = "idle" /\ (mine = run => Next1 <= Len(Program) /\ Program[Next1] = "do")
  /\ IF status = "running" \/ Bug = "start-while-paused"
     THEN phase' = "step" /\ badStart' = (badStart \/ status # "running")
     ELSE phase' = "refused" /\ UNCHANGED badStart
  /\ UNCHANGED <<status, alarm, done, inbox, mine, held, run, sent, accepted>>

Record(value) == done' = Append(done, [run |-> mine, value |-> value])

EndStep ==
  /\ phase = "step"
  /\ IF Recordable
     THEN /\ Len(done) < Len(Program) /\ Record("-") /\ phase' = "idle"
          /\ UNCHANGED <<alarm, held>>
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
  /\ UNCHANGED <<status, mine, run, sent, accepted, badStart>>

RecordTook ==
  /\ phase = "took" /\ mine = run /\ Record(held) /\ phase' = "idle" /\ held' = "-"
  /\ UNCHANGED <<status, alarm, inbox, mine, run, sent, accepted, badStart>>

\* The commit that ends the event, after a wait or a refused start. It looks for events that came in the meantime.
End ==
  /\ phase \in {"waits", "refused"}
  /\ phase' = "off" /\ held' = "-"
  /\ CASE status = "running" /\ phase = "waits" ->
            /\ status' = "waiting"
            /\ alarm' = IF inbox # <<>> /\ Bug # "end-overwrites-alarm" THEN "soon" ELSE "late"
       [] status = "running" /\ phase = "refused" -> status' = status /\ alarm' = "soon"
       [] status = "waitingForPause" -> status' = "paused" /\ alarm' = "none"
       [] OTHER -> UNCHANGED <<status, alarm>>
  /\ UNCHANGED <<done, inbox, mine, run, sent, accepted, badStart>>

Finish ==
  /\ phase = "idle" /\ mine = run /\ Next1 > Len(Program)
  /\ IF status \in {"running", "waitingForPause"}
     THEN status' = "complete" /\ alarm' = "none" /\ phase' = "off" /\ held' = "-"
     ELSE Gone /\ UNCHANGED status
  /\ UNCHANGED <<done, inbox, mine, run, sent, accepted, badStart>>

\* The host dies, or stops the event.
Kill ==
  /\ phase # "off" /\ phase' = "off" /\ held' = "-"
  /\ UNCHANGED <<status, alarm, done, inbox, mine, run, sent, accepted, badStart>>

Next ==
  \/ \E e \in Events : Send(e)
  \/ Pause \/ Resume \/ Terminate \/ Restart
  \/ Begin \/ Start \/ EndStep \/ Wait \/ RecordTook \/ End \/ Finish \/ Kill

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ status \in {"queued", "running", "waiting", "paused", "waitingForPause", "complete", "terminated"}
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
  (phase = "off" /\ status \in {"queued", "running", "waiting", "waitingForPause"}) =>
    /\ alarm # "none"
    /\ (alarm = "late" => status = "waiting" /\ AtWait /\ inbox = <<>>)

=============================================================================
