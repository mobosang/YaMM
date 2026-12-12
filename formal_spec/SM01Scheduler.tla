---- MODULE SM01Scheduler ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES mode, timer, pump, run
vars == <<mode, timer, pump, run>>

TypeOK ==
    /\ mode \in {"external", "internal"}
    /\ timer \in {"due", "legacy", "off"}
    /\ pump \in {"alive", "stopped"}
    /\ run \in {"finished", "idle", "served", "stopped"}

Init == mode = "internal" /\ timer = "due" /\ pump = "alive" /\ run = "idle"

PickLocal ==
    /\ run = "idle" /\ mode = "internal"
    /\ run' = "served"
    /\ UNCHANGED <<mode, timer, pump>>

SaveExternal ==
    /\ run = "idle" /\ mode = "internal"
    /\ mode' = "external" /\ timer' = "off"
    /\ UNCHANGED <<pump, run>>

StopEnabled ==
    /\ run = "idle" /\ mode = "external"
    /\ timer' = "off" /\ run' = "stopped"
    /\ UNCHANGED <<mode, pump>>

FinishAfterSwitch ==
    /\ run = "idle" /\ mode = "external"
    /\ timer' = "off" /\ run' = "finished"
    /\ UNCHANGED <<mode, pump>>

LoadLegacyTimer ==
    /\ run = "idle" /\ mode = "external"
    /\ timer' = "legacy" /\ run' = "stopped"
    /\ UNCHANGED <<mode, pump>>

ClearLegacyTimer ==
    /\ timer = "legacy"
    /\ timer' = "off"
    /\ UNCHANGED <<mode, pump, run>>

ServeOtherAfterStopped ==
    /\ timer = "off" /\ run = "stopped"
    /\ run' = "served"
    /\ UNCHANGED <<mode, timer, pump>>

ServeOtherAfterFinished ==
    /\ timer = "off" /\ run = "finished"
    /\ run' = "served"
    /\ UNCHANGED <<mode, timer, pump>>

Rest0 ==
    /\ pump = "stopped"
    /\ UNCHANGED <<mode, timer, pump, run>>

Rest1 ==
    /\ run = "served"
    /\ UNCHANGED <<mode, timer, pump, run>>

Next ==
    \/ PickLocal
    \/ SaveExternal
    \/ StopEnabled
    \/ FinishAfterSwitch
    \/ LoadLegacyTimer
    \/ ClearLegacyTimer
    \/ ServeOtherAfterStopped
    \/ ServeOtherAfterFinished
    \/ Rest0
    \/ Rest1

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoExternalDue == ~(mode = "external" /\ timer = "due")
PumpAlive == ~(pump = "stopped")
====
