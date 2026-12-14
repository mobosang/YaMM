---- MODULE ControlDaily ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES first, second, bytes
vars == <<first, second, bytes>>

TypeOK ==
    /\ first \in {"cancelled", "charged", "deferred", "ready"}
    /\ second \in {"cancelled", "charged", "deferred", "ready"}
    /\ bytes \in {"one", "zero"}

Init == first = "ready" /\ second = "ready" /\ bytes = "one"

ReserveFirst ==
    /\ first = "ready" /\ bytes = "one"
    /\ first' = "charged" /\ bytes' = "zero"
    /\ UNCHANGED <<second>>

DeferFirst ==
    /\ first = "ready" /\ bytes = "zero"
    /\ first' = "deferred"
    /\ UNCHANGED <<second, bytes>>

CancelFirst ==
    /\ first = "ready" /\ second = "ready"
    /\ first' = "cancelled"
    /\ UNCHANGED <<second, bytes>>

ReserveSecond ==
    /\ second = "ready" /\ bytes = "one"
    /\ second' = "charged" /\ bytes' = "zero"
    /\ UNCHANGED <<first>>

DeferSecond ==
    /\ second = "ready" /\ bytes = "zero"
    /\ second' = "deferred"
    /\ UNCHANGED <<first, bytes>>

CancelSecond ==
    /\ second = "ready" /\ first = "ready"
    /\ second' = "cancelled"
    /\ UNCHANGED <<first, bytes>>

Rest0 ==
    /\ first = "charged" /\ second = "deferred"
    /\ UNCHANGED <<first, second, bytes>>

Rest1 ==
    /\ first = "deferred" /\ second = "charged"
    /\ UNCHANGED <<first, second, bytes>>

Rest2 ==
    /\ first = "charged" /\ second = "cancelled"
    /\ UNCHANGED <<first, second, bytes>>

Rest3 ==
    /\ first = "cancelled" /\ second = "charged"
    /\ UNCHANGED <<first, second, bytes>>

Next ==
    \/ ReserveFirst
    \/ DeferFirst
    \/ CancelFirst
    \/ ReserveSecond
    \/ DeferSecond
    \/ CancelSecond
    \/ Rest0
    \/ Rest1
    \/ Rest2
    \/ Rest3

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoOverdraw == ~(first = "charged" /\ second = "charged")
====
