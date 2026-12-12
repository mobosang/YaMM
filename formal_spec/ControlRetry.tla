---- MODULE ControlRetry ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES phase, cursor, retry
vars == <<phase, cursor, retry>>

TypeOK ==
    /\ phase \in {"backoff", "finished", "initial"}
    /\ cursor \in {"first", "second"}
    /\ retry \in {"later", "none"}

Init == phase = "initial" /\ cursor = "first" /\ retry = "none"

ReceiptPending ==
    /\ phase = "initial"
    /\ phase' = "backoff"
    /\ UNCHANGED <<cursor, retry>>

AdvanceCursor ==
    /\ phase = "backoff" /\ cursor = "first"
    /\ cursor' = "second"
    /\ UNCHANGED <<phase, retry>>

CompareAndDefer ==
    /\ phase = "backoff" /\ cursor = "first"
    /\ retry' = "later" /\ phase' = "finished"
    /\ UNCHANGED <<cursor>>

CompareAndSkip ==
    /\ phase = "backoff" /\ cursor = "second"
    /\ phase' = "finished"
    /\ UNCHANGED <<cursor, retry>>

Rest0 ==
    /\ phase = "finished"
    /\ UNCHANGED <<phase, cursor, retry>>

Next ==
    \/ ReceiptPending
    \/ AdvanceCursor
    \/ CompareAndDefer
    \/ CompareAndSkip
    \/ Rest0

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NewStepNotDelayed == ~(cursor = "second" /\ retry = "later")
====
