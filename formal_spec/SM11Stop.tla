---- MODULE SM11Stop ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES plan, command, target
vars == <<plan, command, target>>

TypeOK ==
    /\ plan \in {"ended", "old", "removed", "reused"}
    /\ command \in {"pending", "processed"}
    /\ target \in {"none", "original", "replacement"}

Init == plan = "old" /\ command = "pending" /\ target = "none"

StopOriginal ==
    /\ plan = "old" /\ command = "pending"
    /\ command' = "processed" /\ target' = "original"
    /\ UNCHANGED <<plan>>

EndOldRun ==
    /\ plan = "old" /\ command = "pending"
    /\ plan' = "ended"
    /\ UNCHANGED <<command, target>>

DropHighestIds ==
    /\ plan = "ended" /\ command = "pending"
    /\ plan' = "removed"
    /\ UNCHANGED <<command, target>>

RecreateAndScan ==
    /\ plan = "removed" /\ command = "pending"
    /\ plan' = "reused"
    /\ UNCHANGED <<command, target>>

RejectLate ==
    /\ plan = "ended" /\ command = "pending"
    /\ command' = "processed"
    /\ UNCHANGED <<plan, target>>

StopByIds ==
    /\ plan = "reused" /\ command = "pending"
    /\ command' = "processed" /\ target' = "replacement"
    /\ UNCHANGED <<plan>>

Rest0 ==
    /\ command = "processed"
    /\ UNCHANGED <<plan, command, target>>

Next ==
    \/ StopOriginal
    \/ EndOldRun
    \/ DropHighestIds
    \/ RecreateAndScan
    \/ RejectLate
    \/ StopByIds
    \/ Rest0

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

StopGeneration == ~(target = "replacement")
====
