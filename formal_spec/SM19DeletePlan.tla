---- MODULE SM19DeletePlan ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES profile, intent, history
vars == <<profile, intent, history>>

TypeOK ==
    /\ profile \in {"held", "idle", "removed"}
    /\ intent \in {"settled", "uncertain"}
    /\ history \in {"gone", "kept"}

Init == profile = "idle" /\ intent = "uncertain" /\ history = "kept"

LaterReceipt ==
    /\ profile = "idle" /\ intent = "uncertain"
    /\ intent' = "settled"
    /\ UNCHANGED <<profile, history>>

RefuseDeletion ==
    /\ profile = "idle" /\ intent = "uncertain"
    /\ profile' = "held"
    /\ UNCHANGED <<intent, history>>

Reconcile ==
    /\ profile = "held" /\ intent = "uncertain"
    /\ intent' = "settled" /\ profile' = "idle"
    /\ UNCHANGED <<history>>

DeleteProfile ==
    /\ profile = "idle" /\ intent = "settled"
    /\ profile' = "removed" /\ history' = "gone"
    /\ UNCHANGED <<intent>>

Rest0 ==
    /\ profile = "removed"
    /\ UNCHANGED <<profile, intent, history>>

Next ==
    \/ LaterReceipt
    \/ RefuseDeletion
    \/ Reconcile
    \/ DeleteProfile
    \/ Rest0

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

KeepOpenReceipts == ~(intent = "uncertain" /\ history = "gone")
====
