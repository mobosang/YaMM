---- MODULE SM04Pause ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES run, pause, timer, snapshot
vars == <<run, pause, timer, snapshot>>

TypeOK ==
    /\ run \in {"done", "failed", "interrupted", "paused", "running", "stopping"}
    /\ pause \in {"no", "yes"}
    /\ timer \in {"due", "off"}
    /\ snapshot \in {"automatic", "held", "none"}

Init == run = "running" /\ pause = "no" /\ timer = "due" /\ snapshot = "none"

Complete ==
    /\ run = "running"
    /\ run' = "done"
    /\ UNCHANGED <<pause, timer, snapshot>>

PauseAccepted ==
    /\ run = "running"
    /\ run' = "stopping" /\ pause' = "yes" /\ timer' = "off"
    /\ UNCHANGED <<snapshot>>

StoppedCleanly ==
    /\ run = "stopping"
    /\ run' = "paused" /\ snapshot' = "held"
    /\ UNCHANGED <<pause, timer>>

StartupAfterCrash ==
    /\ run = "stopping"
    /\ run' = "interrupted"
    /\ UNCHANGED <<pause, timer, snapshot>>

InFlightFault ==
    /\ run = "stopping"
    /\ run' = "failed" /\ timer' = "due" /\ snapshot' = "automatic"
    /\ UNCHANGED <<pause>>

Rest0 ==
    /\ run = "done"
    /\ UNCHANGED <<run, pause, timer, snapshot>>

Rest1 ==
    /\ run = "paused"
    /\ UNCHANGED <<run, pause, timer, snapshot>>

Rest2 ==
    /\ run = "failed"
    /\ UNCHANGED <<run, pause, timer, snapshot>>

Rest3 ==
    /\ run = "interrupted"
    /\ UNCHANGED <<run, pause, timer, snapshot>>

Next ==
    \/ Complete
    \/ PauseAccepted
    \/ StoppedCleanly
    \/ StartupAfterCrash
    \/ InFlightFault
    \/ Rest0
    \/ Rest1
    \/ Rest2
    \/ Rest3

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

HoldPause == ~(pause = "yes" /\ timer = "due")
KeepCursor == (pause = "yes") ~> (snapshot = "held")
====
