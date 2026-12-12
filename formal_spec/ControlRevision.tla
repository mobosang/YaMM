---- MODULE ControlRevision ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES claim, current, result
vars == <<claim, current, result>>

TypeOK ==
    /\ claim \in {"none", "old"}
    /\ current \in {"new", "old"}
    /\ result \in {"kept", "pending", "removed"}

Init == claim = "none" /\ current = "old" /\ result = "pending"

ClaimOld ==
    /\ claim = "none"
    /\ claim' = "old"
    /\ UNCHANGED <<current, result>>

PushNew ==
    /\ claim = "old" /\ current = "old" /\ result = "pending"
    /\ current' = "new"
    /\ UNCHANGED <<claim, result>>

FinishOld ==
    /\ claim = "old" /\ current = "old" /\ result = "pending"
    /\ result' = "removed"
    /\ UNCHANGED <<claim, current>>

SkipNew ==
    /\ claim = "old" /\ current = "new" /\ result = "pending"
    /\ result' = "kept"
    /\ UNCHANGED <<claim, current>>

Rest0 ==
    /\ result = "removed"
    /\ UNCHANGED <<claim, current, result>>

Rest1 ==
    /\ result = "kept"
    /\ UNCHANGED <<claim, current, result>>

Next ==
    \/ ClaimOld
    \/ PushNew
    \/ FinishOld
    \/ SkipNew
    \/ Rest0
    \/ Rest1

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoStaleDelete == ~(current = "new" /\ result = "removed")
====
