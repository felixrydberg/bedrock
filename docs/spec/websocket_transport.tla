----------------------- MODULE websocket_transport -----------------------
EXTENDS Naturals, Sequences, FiniteSets
\* #123 / S-15. Refinement of websockets.tla's logical Close: accepted input
\* drains before graceful actor Close; the owner retains physical reservations
\* until its transport is released. Callback invisibility is not resource release.
CONSTANTS Connections, MaxFrames, ConnectionCap, ByteBudget, Bug
VARIABLE s
vars == <<s>>
Total(charges) == charges["c1"] + charges["c2"]
Init == s = [allocated |-> {}, physical |-> {}, slots |-> {}, visible |-> {},
    peerClosed |-> {}, aborted |-> {}, notified |-> {},
    accepted |-> [c \in Connections |-> <<>>], dispatched |-> [c \in Connections |-> <<>>],
    queued |-> [c \in Connections |-> <<>>], busy |-> [c \in Connections |-> 0],
    retained |-> [c \in Connections |-> 0], charged |-> [c \in Connections |-> 0]]
Open(c) == /\ c \notin s.allocated /\ Cardinality(s.slots) < ConnectionCap
           /\ s' = [s EXCEPT !.allocated = @ \cup {c}, !.physical = @ \cup {c},
                !.slots = @ \cup {c}, !.visible = @ \cup {c}]
\* Each frame represents one unit of held bytes; IDs are ordered per socket.
AcceptInput(c) == /\ c \in s.visible /\ c \notin s.peerClosed
                  /\ Len(s.accepted[c]) < MaxFrames /\ Total(s.charged) < ByteBudget
                  /\ LET frame == Len(s.accepted[c]) + 1
                     IN s' = [s EXCEPT !.accepted[c] = Append(@, frame),
                          !.queued[c] = Append(@, frame), !.retained[c] = @ + 1, !.charged[c] = @ + 1]
StartInput(c) == /\ c \in s.physical /\ c \notin s.aborted
                 /\ s.busy[c] = 0 /\ Len(s.queued[c]) > 0
                 /\ s' = [s EXCEPT !.busy[c] = Head(s.queued[c]), !.queued[c] = Tail(@),
                      !.charged[c] = IF Bug = "release-inflight" THEN @ - 1 ELSE @]
FinishInput(c) == /\ c \in s.physical /\ c \notin s.aborted /\ s.busy[c] # 0
                  /\ s' = [s EXCEPT !.dispatched[c] = Append(@, s.busy[c]), !.busy[c] = 0,
                       !.retained[c] = @ - 1, !.charged[c] = IF @ = 0 THEN 0 ELSE @ - 1]
\* A graceful peer Close stops further reads, not accepted input or Lookup.
PeerClose(c) == /\ c \in s.physical /\ c \notin s.aborted /\ c \notin s.peerClosed
                /\ s' = [s EXCEPT !.peerClosed = @ \cup {c}]
ActorClose(c) == /\ c \in s.peerClosed /\ c \notin s.aborted /\ c \notin s.notified
                 /\ (Len(s.queued[c]) = 0 /\ s.busy[c] = 0) \/ Bug = "close-before-drain"
                 /\ s' = [s EXCEPT !.notified = @ \cup {c}, !.visible = @ \ {c}]
\* Abort hides the socket immediately. Until final transport cleanup, its task
\* still owns its connection slot and held-byte reservation (including flush).
Abort(c) == /\ c \in s.physical /\ c \notin s.aborted
            /\ s' = [s EXCEPT !.aborted = @ \cup {c}, !.visible = @ \ {c},
                 !.queued[c] = <<>>, !.busy[c] = 0,
                 !.charged[c] = IF Bug = "release-closing-bytes" THEN 0 ELSE @,
                 !.slots = IF Bug = "release-closing-slot" THEN @ \ {c} ELSE @]
\* Physical cleanup can precede delivery of the actor Close callback, but never
\* discard a graceful accepted input that has not finished dispatching.
Cleanup(c) == /\ c \in s.physical
              /\ c \in s.aborted \/ (c \in s.peerClosed /\ Len(s.queued[c]) = 0 /\ s.busy[c] = 0)
              /\ s' = [s EXCEPT !.physical = @ \ {c}, !.slots = @ \ {c}, !.visible = @ \ {c},
                   !.queued[c] = <<>>, !.busy[c] = 0, !.retained[c] = 0, !.charged[c] = 0]
Next == \E c \in Connections : Open(c) \/ AcceptInput(c) \/ StartInput(c) \/ FinishInput(c)
                                 \/ PeerClose(c) \/ ActorClose(c) \/ Abort(c) \/ Cleanup(c)
Spec == Init /\ [][Next]_vars
TypeOK == /\ s.allocated \subseteq Connections /\ s.physical \subseteq s.allocated
          /\ s.slots \subseteq Connections /\ s.visible \subseteq s.physical
          /\ s.peerClosed \subseteq Connections /\ s.aborted \subseteq Connections /\ s.notified \subseteq Connections
          /\ s.accepted \in [Connections -> Seq(1..MaxFrames)]
          /\ s.dispatched \in [Connections -> Seq(1..MaxFrames)]
          /\ s.queued \in [Connections -> Seq(1..MaxFrames)] /\ s.busy \in [Connections -> 0..MaxFrames]
          /\ s.retained \in [Connections -> 0..ByteBudget] /\ s.charged \in [Connections -> 0..ByteBudget]
InputBeforeClose == \A c \in s.notified \ s.aborted : s.dispatched[c] = s.accepted[c]
BytesRemainCharged == \A c \in Connections : s.charged[c] >= s.retained[c]
PhysicalSlotsCharged == s.physical \subseteq s.slots
ResourceBounds == /\ Cardinality(s.physical) <= ConnectionCap
                  /\ Total(s.retained) <= ByteBudget /\ Total(s.charged) <= ByteBudget
DrainRemainsVisible == {c \in s.peerClosed \ s.aborted : Len(s.queued[c]) > 0 \/ s.busy[c] # 0} \subseteq s.visible
StoppedHidden == (s.aborted \cup s.notified) \cap s.visible = {}
=============================================================================
