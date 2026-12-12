---- MODULE ControlMemory ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES version, callback, hits
vars == <<version, callback, hits>>

TypeOK ==
    /\ version \in {"changed", "original"}
    /\ callback \in {"finished", "waiting"}
    /\ hits \in {"none", "one"}

Init == version = "original" /\ callback = "waiting" /\ hits = "none"

CorrectAlias ==
    /\ version = "original" /\ callback = "waiting"
    /\ version' = "changed"
    /\ UNCHANGED <<callback, hits>>

Touch ==
    /\ version = "original" /\ callback = "waiting"
    /\ callback' = "finished" /\ hits' = "one"
    /\ UNCHANGED <<version>>

RejectStale ==
    /\ version = "changed" /\ callback = "waiting"
    /\ callback' = "finished"
    /\ UNCHANGED <<version, hits>>

Rest0 ==
    /\ callback = "finished"
    /\ UNCHANGED <<version, callback, hits>>

Next ==
    \/ CorrectAlias
    \/ Touch
    \/ RejectStale
    \/ Rest0

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoStaleHit == ~(version = "changed" /\ hits = "one")
====
