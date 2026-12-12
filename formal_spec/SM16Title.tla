---- MODULE SM16Title ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES job, call, write
vars == <<job, call, write>>

TypeOK ==
    /\ job \in {"discarded", "failed"}
    /\ call \in {"idle", "returned", "waiting"}
    /\ write \in {"early", "late", "none"}

Init == job = "failed" /\ call = "idle" /\ write = "none"

StartTitleLookup ==
    /\ job = "failed" /\ call = "idle"
    /\ call' = "waiting"
    /\ UNCHANGED <<job, write>>

DiscardIdle ==
    /\ job = "failed" /\ call = "idle"
    /\ job' = "discarded"
    /\ UNCHANGED <<call, write>>

DiscardWaiting ==
    /\ job = "failed" /\ call = "waiting"
    /\ job' = "discarded"
    /\ UNCHANGED <<call, write>>

UpdateFailed ==
    /\ job = "failed" /\ call = "waiting"
    /\ call' = "returned" /\ write' = "early"
    /\ UNCHANGED <<job>>

StaleUpdate ==
    /\ job = "discarded" /\ call = "waiting"
    /\ call' = "returned" /\ write' = "late"
    /\ UNCHANGED <<job>>

Rest0 ==
    /\ call = "returned"
    /\ UNCHANGED <<job, call, write>>

Rest1 ==
    /\ job = "discarded" /\ call = "idle"
    /\ UNCHANGED <<job, call, write>>

Next ==
    \/ StartTitleLookup
    \/ DiscardIdle
    \/ DiscardWaiting
    \/ UpdateFailed
    \/ StaleUpdate
    \/ Rest0
    \/ Rest1

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

FrozenDiscarded == ~(job = "discarded" /\ write = "late")
====
