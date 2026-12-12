---- MODULE SM06Scope ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES scope, receipt, poll
vars == <<scope, receipt, poll>>

TypeOK ==
    /\ scope \in {"changed", "original"}
    /\ receipt \in {"done", "submitted"}
    /\ poll \in {"ready", "sleeping"}

Init == scope = "original" /\ receipt = "submitted" /\ poll = "ready"

SetOtherRoot ==
    /\ scope = "original" /\ receipt = "submitted" /\ poll = "ready"
    /\ scope' = "changed"
    /\ UNCHANGED <<receipt, poll>>

ReadOldScope ==
    /\ scope = "original" /\ receipt = "submitted"
    /\ receipt' = "done"
    /\ UNCHANGED <<scope, poll>>

OtherScopeScan ==
    /\ scope = "changed" /\ receipt = "submitted" /\ poll = "ready"
    /\ poll' = "sleeping"
    /\ UNCHANGED <<scope, receipt>>

NextInterval ==
    /\ scope = "changed" /\ receipt = "submitted" /\ poll = "sleeping"
    /\ poll' = "ready"
    /\ UNCHANGED <<scope, receipt>>

WorkerPoll ==
    /\ scope = "changed" /\ receipt = "submitted"
    /\ receipt' = "done"
    /\ UNCHANGED <<scope, poll>>

Rest0 ==
    /\ receipt = "done"
    /\ UNCHANGED <<scope, receipt, poll>>

Next ==
    \/ SetOtherRoot
    \/ ReadOldScope
    \/ OtherScopeScan
    \/ NextInterval
    \/ WorkerPoll
    \/ Rest0

Spec == Init /\ [][Next]_vars /\ WF_vars(Next) /\ WF_vars(WorkerPoll)

ReconcileSubmitted == (receipt = "submitted") ~> (receipt = "done")
====
