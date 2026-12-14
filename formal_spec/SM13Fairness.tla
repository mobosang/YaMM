---- MODULE SM13Fairness ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES slot, low, high
vars == <<slot, low, high>>

TypeOK ==
    /\ slot \in {"busy", "free"}
    /\ low \in {"empty", "ready", "running"}
    /\ high \in {"ready", "served"}

Init == slot = "free" /\ low = "ready" /\ high = "ready"

StartLowerId ==
    /\ slot = "free" /\ low = "ready"
    /\ slot' = "busy" /\ low' = "running"
    /\ UNCHANGED <<high>>

FinishWithNewPushDue ==
    /\ slot = "busy"
    /\ slot' = "free" /\ low' = "ready"
    /\ UNCHANGED <<high>>

FinishNoPush ==
    /\ slot = "busy"
    /\ slot' = "free" /\ low' = "empty"
    /\ UNCHANGED <<high>>

StartHigherId ==
    /\ slot = "free" /\ low = "empty" /\ high = "ready"
    /\ high' = "served"
    /\ UNCHANGED <<slot, low>>

Rest0 ==
    /\ high = "served"
    /\ UNCHANGED <<slot, low, high>>

Next ==
    \/ StartLowerId
    \/ FinishWithNewPushDue
    \/ FinishNoPush
    \/ StartHigherId
    \/ Rest0

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

ServeEveryPlan == (high = "ready") ~> (high = "served")
====
