---- MODULE SM14Probe ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES probe, key, item
vars == <<probe, key, item>>

TypeOK ==
    /\ probe \in {"interrupted", "reading", "ready"}
    /\ key \in {"different", "same"}
    /\ item \in {"done", "unchanged", "writing"}

Init == probe = "reading" /\ key = "same" /\ item = "writing"

ProbeOK ==
    /\ probe = "reading"
    /\ probe' = "ready" /\ item' = "done"
    /\ UNCHANGED <<key>>

Restart ==
    /\ probe = "reading"
    /\ probe' = "interrupted"
    /\ UNCHANGED <<key, item>>

ChangeProbeKey ==
    /\ probe = "interrupted" /\ item = "writing" /\ key = "same"
    /\ key' = "different"
    /\ UNCHANGED <<probe, item>>

ReadChanged ==
    /\ probe = "interrupted" /\ key = "different"
    /\ probe' = "ready" /\ item' = "done"
    /\ UNCHANGED <<key>>

ReuseInterrupted ==
    /\ probe = "interrupted" /\ key = "same" /\ item = "writing"
    /\ item' = "done"
    /\ UNCHANGED <<probe, key>>

ManualFastPath ==
    /\ probe = "interrupted" /\ item = "done"
    /\ item' = "unchanged"
    /\ UNCHANGED <<probe, key>>

Rest0 ==
    /\ probe = "ready"
    /\ UNCHANGED <<probe, key, item>>

Rest1 ==
    /\ item = "unchanged"
    /\ UNCHANGED <<probe, key, item>>

Next ==
    \/ ProbeOK
    \/ Restart
    \/ ChangeProbeKey
    \/ ReadChanged
    \/ ReuseInterrupted
    \/ ManualFastPath
    \/ Rest0
    \/ Rest1

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoStickyInterruption == ~(probe = "interrupted" /\ item = "unchanged")
ProbeAfterRestart == (probe = "interrupted") ~> (probe = "ready")
====
