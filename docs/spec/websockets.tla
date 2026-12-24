---------------------------- MODULE websockets ----------------------------
EXTENDS Naturals, Sequences, FiniteSets
\* #123 / S-15. Quorum commits, recovery and single-serving-holder leases
\* compose with volume.tla. Epoch is the existing actor Writer.epoch, not a
\* membership epoch. An emitted callback may arrive after its holder stops.
\* Emit is actual transport handoff, not preparing an RPC future; unsent work
\* is cancelled on stop. websocket_transport.tla refines physical cleanup/drain.
\* Lookup is read-only, including presence-only admission and split retries.
\* Payload/deadline exhaustion preserves unknown roster candidates; only a
\* certified Missing result or explicit Close permits pruning (UnknownRetained).
\* Lookup timing covers the supported recovered roster independently of the
\* current registration cap; Apply retains its configured one-shot deadline.
\* A client's upgrade is one request (#267): the Gateway reserves an ID, the
\* object's accepting event binds it to that object and commits the roster entry,
\* and only then does the client get its 101. Until then output waits in its queue.
CONSTANTS Gateways, Connections, Events, MaxEpoch, Capacity, Bug
Owner(c) == IF c = "c2" THEN "g2" ELSE "g1"
Birth(c) == IF c = "c3" THEN 1 ELSE 0
Effect == [event : Events, socket : Connections]
Pair(e, c) == [event |-> e, socket |-> c]
VARIABLE s
vars == <<s>>
Init == s = [boot |-> [g \in Gateways |-> 0], stopping |-> {}, allocated |-> Connections \ {"c3"},
    live |-> Connections \ {"c3"}, accepted |-> {}, attachments |-> Connections \ {"c3"},
    roster |-> {}, retired |-> {}, view |-> {}, actor |-> "serving", epoch |-> 1,
    scope |-> 0, serial |-> 0, phase |-> [e \in Events |-> "new"], at |-> [e \in Events |-> 0],
    number |-> [e \in Events |-> 0],
    committed |-> {}, effects |-> {}, inflight |-> {},
    attempts |-> [p \in Effect |-> 0], inputs |-> [e \in Events |-> 0],
    unknownInputs |-> {}, unknownOutputs |-> {}, highest |-> [c \in Connections |-> 0],
    queues |-> [c \in Connections |-> <<>>], delivered |-> [c \in Connections |-> <<>>],
    slot |-> [c \in Connections |-> "free"], accepting |-> {}, opened |-> {}, quit |-> {},
    ending |-> {}, ended |-> {}, told |-> [c \in Connections |-> 0], reached |-> TRUE,
    gated |-> TRUE, bound |-> TRUE, retained |-> TRUE, isolated |-> TRUE, validInput |-> TRUE, admitted |-> TRUE]

Idle == s.scope = 0 /\ s.accepting = {}
\* A stopping Gateway keeps its sockets until their objects were told, but takes no
\* callback for them: it is closing them.
Closing(c) == Owner(c) \in s.stopping
Stop(g) == /\ g \notin s.stopping /\ s' = [s EXCEPT !.stopping = @ \cup {g}]
\* The accepting event's last step before its commit. The first object to bind keeps the ID.
Bind(c) == /\ s.actor = "serving" /\ Idle /\ c \in s.live /\ ~Closing(c) /\ s.slot[c] = "free"
           /\ s' = [s EXCEPT !.slot[c] = "target", !.accepting = {c}]
BindOther(c) == /\ c \in s.live /\ ~Closing(c) /\ s.slot[c] # "other"
                /\ (s.slot[c] = "free" \/ Bug = "rebind")
                /\ s' = [s EXCEPT !.slot[c] = "other"]
\* A roster write abstracts one acknowledged, recovered actor-volume commit. The
\* object cannot know whether the Gateway has given the client up meanwhile.
Register(c) == /\ s.actor = "serving" /\ c \in s.accepting
               /\ s' = [s EXCEPT !.roster = @ \cup {c}, !.view = @ \cup {c}, !.accepting = {}]
AcceptFails == /\ s.accepting # {} /\ s' = [s EXCEPT !.accepting = {}]
\* The client has its 101, which a stopping Gateway and one whose object has already
\* closed the socket send too, so that it hears the code.
Accept(c) == /\ c \in s.live /\ c \notin s.accepted /\ (c \notin s.retired \/ c \in s.quit)
             /\ (c \in s.roster \/ c \in s.quit \/ Bug = "accept-before-commit")
             /\ s' = [s EXCEPT !.accepted = @ \cup {c}, !.opened = @ \cup {c}]
\* The Gateway drops a socket at any time, answered or not. Only a bound one has an object to tell.
\* Graceful accepted input has drained before this final logical cleanup;
\* callback visibility and retained physical reservations are refined separately.
Ending(set) == s.ending \cup {c \in set : s.slot[c] = "target"}
Drop(c) == /\ c \in s.live
           /\ s' = [s EXCEPT !.live = @ \ {c}, !.accepted = @ \ {c},
                !.attachments = @ \ {c}, !.queues[c] = <<>>,
                !.ending = IF Bug = "silent-abandon" /\ c \notin s.opened THEN @ ELSE Ending({c}),
                !.ended = IF Bug = "silent-abandon" /\ c \notin s.opened THEN @ \cup {c} ELSE @]
\* One terminal event, behind the accepting event at the input gate. The object's
\* handler runs if the socket was open or its entry was committed.
Tell(c) == /\ c \in s.ending /\ s.actor = "serving" /\ (Idle \/ Bug = "early-terminal")
           /\ LET known == c \in s.roster \cup s.opened \/ Bug = "phantom-close"
              IN s' = [s EXCEPT !.ending = @ \ {c}, !.ended = @ \cup {c},
                   !.told[c] = IF known THEN @ + 1 ELSE @,
                   !.retired = IF c \in s.roster THEN @ \cup {c} ELSE @,
                   !.roster = @ \ {c}, !.view = @ \ {c}]
\* A lost terminal event leaves a candidate.
TellLost(c) == /\ c \in s.ending /\ s' = [s EXCEPT !.ending = @ \ {c}]
\* Retire even when the owner is unreachable; later input must be refused.
Retire(c) == /\ s.actor = "serving" /\ Idle /\ c \in s.roster
             /\ s' = [s EXCEPT !.roster = @ \ {c}, !.view = @ \ {c}, !.retired = @ \cup {c}, !.quit = @ \cup {c}]
Sleep == /\ s.actor = "serving" /\ Idle
         /\ s' = [s EXCEPT !.actor = "sleeping", !.view = {}]
Wake == /\ s.actor \in {"sleeping", "fenced"} /\ s.scope = 0 /\ s.epoch < MaxEpoch
        /\ s' = [s EXCEPT !.actor = "serving", !.epoch = @ + 1, !.serial = 0,
             !.view = IF Bug = "forget-roster" THEN {} ELSE s.roster]
Fence == /\ s.actor = "serving"
         /\ s' = [s EXCEPT !.actor = "fenced", !.view = {}, !.accepting = {}]
Restart(g) == /\ s.boot[g] = 0
              /\ s' = [s EXCEPT !.boot[g] = 1, !.stopping = @ \ {g},
                   !.live = {c \in @ : Owner(c) # g},
                   !.accepted = {c \in @ : Owner(c) # g},
                   !.ending = {c \in @ : Owner(c) # g},
                   !.attachments = IF Bug = "keep-attachment" THEN @ ELSE {c \in @ : Owner(c) # g},
                   !.queues = [c \in Connections |-> IF Owner(c) = g THEN <<>> ELSE s.queues[c]]]
\* Replacement gets a fresh lifetime ID, not a new membership epoch.
Replacement == /\ "c3" \in Connections /\ s.boot["g1"] = 1 /\ "c3" \notin s.allocated
               /\ LET c == IF Bug = "reuse-id" THEN "c1" ELSE "c3"
                  IN s' = [s EXCEPT !.allocated = @ \cup {"c3"}, !.live = @ \cup {c}, !.attachments = @ \cup {c}]
Timeout(c) == /\ c \in s.roster
              /\ s' = [s EXCEPT !.roster = IF Bug = "timeout-prune" THEN @ \ {c} ELSE @,
                   !.view = IF Bug = "timeout-prune" THEN @ \ {c} ELSE @,
                   !.retained = @ /\ Bug # "timeout-prune"]
\* Only a certified owner's NotFound proves this exact ID absent, or closing after its
\* client had the 101. The Gateway keeps answering for an unanswered socket until its
\* object was told, also while it stops.
NotFound(c) == /\ c \in s.roster /\ Idle
               /\ \/ c \notin s.live /\ (c \notin s.ending \/ c \in s.opened \/ Bug = "prune-abandoned")
                  \/ c \in s.live /\ Closing(c) /\ (c \in s.opened \/ Bug = "early-open")
               /\ s.actor = "serving"
               /\ s' = [s EXCEPT !.roster = @ \ {c}, !.view = @ \ {c}, !.retired = @ \cup {c}]

\* One input followed by an alarm, sharing the same instance and input gate.
Begin(e) == /\ s.actor = "serving" /\ Idle /\ s.phase[e] = "new"
            /\ IF e = 1 THEN /\ "c1" \in s.accepted
                               /\ ("c1" \in s.roster \/ Bug = "retired-input")
                           ELSE s.phase[1] \in {"ok", "failed", "cancelled"}
            /\ s' = [s EXCEPT !.scope = e, !.phase[e] = "running", !.at[e] = s.epoch,
                 !.number[e] = s.serial + 1, !.serial = @ + 1,
                 !.inputs[e] = @ + 1, !.validInput = @ /\ (e # 1 \/ "c1" \in s.roster)]
Stage(e, c) == /\ s.scope = e /\ s.phase[e] = "running" /\ c \in s.view
               /\ Pair(e, c) \notin s.effects
               /\ s' = [s EXCEPT !.effects = @ \cup {Pair(e, c)}]
Commit(e) == /\ s.actor = "serving" /\ s.scope = e /\ s.phase[e] = "running"
             /\ e \notin s.committed /\ s' = [s EXCEPT !.committed = @ \cup {e}]
Finish(e, result) == /\ s.scope = e /\ s.phase[e] = "running"
                     /\ s' = [s EXCEPT !.phase[e] = result]
End(e) == /\ s.scope = e /\ s.phase[e] \in {"ok", "failed", "cancelled"}
          /\ s' = [s EXCEPT !.scope = 0,
               !.effects = IF Bug = "old-effects" THEN @ ELSE {p \in @ : p.event # e}]
Eligible(e, c) == /\ Pair(e, c) \in s.effects /\ s.attempts[Pair(e, c)] = 0
                  /\ s.scope = e /\ s.phase[e] = "ok" /\ e \in s.committed /\ s.actor = "serving"
\* Gate emission; an already emitted packet may arrive after lease loss.
Emit(e, c) == /\ Pair(e, c) \in s.effects /\ s.attempts[Pair(e, c)] = 0
              /\ Eligible(e, c) \/ Bug = "ungated"
                 \/ (Bug = "old-effects" /\ s.scope # e /\ s.phase[e] = "ok" /\ e \in s.committed /\ s.actor = "serving")
              /\ Bug # "slow-stalls" \/ \A other \in Connections : Len(s.queues[other]) < Capacity
              /\ s' = [s EXCEPT !.attempts[Pair(e, c)] = @ + 1,
                   !.inflight = @ \cup {Pair(e, c)}, !.gated = @ /\ Eligible(e, c)]
\* Logical event identity is distinct from the per-awake number: wake resets
\* the latter, so an epoch-2/event-1 callback must outrank epoch-1/event-1.
Stamp(p) == s.at[p.event] * 3 + s.number[p.event]
LastNumber(c) == IF s.highest[c] = 0 THEN 0 ELSE IF s.highest[c] \in {4, 7} THEN 1 ELSE 2
\* The (Writer.epoch,event) tuple is volatile ordering, never a replay log.
Receive(p, g, claim) ==
    /\ p \in s.inflight
    /\ LET c == p.socket
           correctOwner == g = Owner(c) /\ claim = "target" /\ Birth(c) = s.boot[g] /\ s.slot[c] = "target"
           newer == Stamp(p) > s.highest[c]
           accepts == /\ ~Closing(c) /\ c \in (IF Bug = "miss-pending" THEN s.accepted ELSE s.live)
                      /\ (Bug = "unchecked-owner" \/ correctOwner)
                      /\ (IF Bug = "event-only" THEN s.number[p.event] > LastNumber(c)
                          ELSE newer \/ Bug = "stale-callback")
           full == accepts /\ Len(s.queues[c]) = Capacity /\ Bug # "unbounded"
           close == IF full THEN (IF Bug = "overflow-all" THEN s.live ELSE {c}) ELSE {}
       IN s' = [s EXCEPT !.inflight = @ \ {p},
            !.queues = [other \in Connections |-> IF other \in close THEN <<>>
                         ELSE IF other = c /\ accepts THEN Append(s.queues[other], p.event) ELSE s.queues[other]],
            !.highest[c] = IF accepts THEN Stamp(p) ELSE @,
            !.live = @ \ close, !.accepted = @ \ close, !.attachments = @ \ close,
            !.ending = Ending(close \cap s.live),
            !.reached = @ /\ (~(c \in s.live /\ ~Closing(c) /\ correctOwner /\ newer) \/ accepts \/ c \in s.accepted),
            !.bound = @ /\ (~accepts \/ (g = Owner(c) /\ claim = "target" /\ Birth(c) = s.boot[g])),
            !.admitted = @ /\ (~(c \in s.accepted /\ ~Closing(c) /\ correctOwner /\ newer) \/ accepts),
            !.isolated = @ /\ close \subseteq {c}]
Lost(p) == /\ p \in s.inflight /\ s' = [s EXCEPT !.inflight = @ \ {p}]
UnknownInput == /\ s.inputs[1] = 1 /\ 1 \notin s.unknownInputs
                /\ s' = [s EXCEPT !.unknownInputs = @ \cup {1}, !.live = @ \ {"c1"},
                     !.ending = Ending({"c1"} \cap s.live), !.accepted = @ \ {"c1"}, !.attachments = @ \ {"c1"}, !.queues["c1"] = <<>>]
ReplayInput == /\ Bug = "replay-input" /\ 1 \in s.unknownInputs /\ s.inputs[1] = 1
               /\ Idle /\ s.actor = "serving"
               /\ s' = [s EXCEPT !.inputs[1] = @ + 1, !.scope = 1, !.phase[1] = "running", !.at[1] = s.epoch]
UnknownOutput(p) == /\ s.attempts[p] = 1 /\ p \notin s.unknownOutputs
                    /\ s' = [s EXCEPT !.unknownOutputs = @ \cup {p}]
ReplayOutput(p) == /\ Bug = "replay-output" /\ p \in s.unknownOutputs /\ s.attempts[p] = 1
                   /\ s' = [s EXCEPT !.attempts[p] = @ + 1, !.inflight = @ \cup {p}]
Deliver(c) == /\ Len(s.queues[c]) > 0 /\ (c \in s.accepted \/ Bug = "output-before-101")
              /\ s' = [s EXCEPT !.delivered[c] = Append(@, Head(s.queues[c])), !.queues[c] = Tail(@)]
Next == \/ \E c \in Connections : Bind(c) \/ BindOther(c) \/ Register(c) \/ Accept(c) \/ Timeout(c) \/ NotFound(c)
                                      \/ Retire(c) \/ Deliver(c) \/ Drop(c) \/ Tell(c) \/ TellLost(c)
        \/ AcceptFails \/ Sleep \/ Wake \/ Fence \/ Replacement \/ UnknownInput \/ ReplayInput
        \/ \E g \in Gateways : Restart(g) \/ Stop(g)
        \/ \E e \in Events : Begin(e) \/ Commit(e) \/ End(e)
             \/ (\E result \in {"ok", "failed", "cancelled"} : Finish(e, result))
             \/ (\E c \in Connections : Stage(e, c) \/ Emit(e, c))
        \/ \E p \in Effect : Lost(p) \/ UnknownOutput(p) \/ ReplayOutput(p)
             \/ (\E g \in Gateways, claim \in {"target", "other"} : Receive(p, g, claim))
Spec == Init /\ [][Next]_vars
TypeOK == /\ s.boot \in [Gateways -> 0..1] /\ s.stopping \subseteq Gateways /\ s.allocated \subseteq Connections
          /\ s.live \subseteq s.allocated /\ s.accepted \subseteq s.live /\ s.attachments \subseteq Connections
          /\ s.roster \subseteq Connections /\ s.retired \subseteq Connections /\ s.view \subseteq Connections
          /\ s.actor \in {"serving", "sleeping", "fenced"} /\ s.epoch \in 1..MaxEpoch
          /\ s.scope \in {0} \cup Events /\ s.serial \in 0..(Cardinality(Events) + 1)
          /\ s.phase \in [Events -> {"new", "running", "ok", "failed", "cancelled"}]
          /\ s.at \in [Events -> 0..MaxEpoch] /\ s.number \in [Events -> 0..(Cardinality(Events) + 1)]
          /\ s.committed \subseteq Events /\ s.effects \subseteq Effect /\ s.inflight \subseteq Effect
          /\ s.attempts \in [Effect -> 0..2] /\ s.inputs \in [Events -> 0..2]
          /\ s.unknownInputs \subseteq Events /\ s.unknownOutputs \subseteq Effect
          /\ s.highest \in [Connections -> 0..(MaxEpoch * 3 + 2)]
          /\ s.queues \in [Connections -> Seq(Events)] /\ s.delivered \in [Connections -> Seq(Events)]
          /\ s.slot \in [Connections -> {"free", "target", "other"}] /\ s.accepting \subseteq Connections
          /\ s.opened \subseteq Connections /\ s.quit \subseteq Connections /\ s.ending \subseteq Connections \ s.live
          /\ s.ended \subseteq Connections /\ s.told \in [Connections -> 0..2] /\ s.reached \in BOOLEAN
          /\ s.gated \in BOOLEAN /\ s.bound \in BOOLEAN /\ s.retained \in BOOLEAN /\ s.isolated \in BOOLEAN /\ s.validInput \in BOOLEAN /\ s.admitted \in BOOLEAN
AcceptedRecorded == s.accepted \ s.retired \subseteq s.roster
RecoveredRoster == s.actor = "serving" => s.view = s.roster
AttachmentLifetime == s.attachments \subseteq s.live
IncarnationSafe == \A c \in s.live : Birth(c) = s.boot[Owner(c)]
\* #267: a delivered terminal event leaves no entry, and the object heard of every socket it
\* recorded exactly once, unless it closed the socket itself before the client was answered.
EndedForgotten == s.ended \cap s.roster = {}
ToldOnce == \A c \in Connections :
    /\ s.told[c] <= 1
    /\ s.told[c] = 1 => c \in s.retired \cup s.opened
    /\ (c \in s.ended /\ c \in s.retired) => (s.told[c] = 1 \/ c \in s.quit \ s.opened)
SlotKept == \A c \in s.roster \cap s.live : s.slot[c] = "target"
PendingReached == s.reached
AnsweredFirst == \A c \in Connections : s.delivered[c] # <<>> => c \in s.opened
OutputGated == s.gated
OwnerBound == s.bound
UnknownRetained == s.retained
RetiredInputRefused == s.validInput
EpochAdmission == s.admitted
NoReplay == /\ \A e \in Events : s.inputs[e] <= 1
            /\ \A p \in Effect : s.attempts[p] <= 1
QueueBound == \A c \in Connections : Len(s.queues[c]) <= Capacity
OverflowIsolated == s.isolated
OutputOrdered == \A c \in Connections : \A i, j \in 1..Len(s.delivered[c]) : i < j => s.delivered[c][i] < s.delivered[c][j]
\* Enabledness only: a full unrelated socket cannot block this event's emission.
HealthyNotStalled == \A e \in Events, c \in Connections :
    (Eligible(e, c) /\ c \in s.accepted /\ Len(s.queues[c]) < Capacity)
       => ENABLED Emit(e, c)
=============================================================================
