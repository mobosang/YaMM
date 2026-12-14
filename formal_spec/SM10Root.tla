---- MODULE SM10Root ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES folder, binding, run
vars == <<folder, binding, run>>

TypeOK ==
    /\ folder \in {"first", "second"}
    /\ binding \in {"first", "none", "second"}
    /\ run \in {"editable", "failed", "ok"}

Init == folder = "first" /\ binding = "none" /\ run = "editable"

ScanEmpty ==
    /\ folder = "first" /\ binding = "none"
    /\ binding' = "first"
    /\ UNCHANGED <<folder, run>>

RebindPlan ==
    /\ folder = "first"
    /\ folder' = "second"
    /\ UNCHANGED <<binding, run>>

BindNew ==
    /\ folder = "second" /\ binding = "none"
    /\ binding' = "second" /\ run' = "ok"
    /\ UNCHANGED <<folder>>

RejectStaleBinding ==
    /\ folder = "second" /\ binding = "first" /\ run = "editable"
    /\ run' = "failed"
    /\ UNCHANGED <<folder, binding>>

Rest0 ==
    /\ run = "ok"
    /\ UNCHANGED <<folder, binding, run>>

Rest1 ==
    /\ run = "failed"
    /\ UNCHANGED <<folder, binding, run>>

Next ==
    \/ ScanEmpty
    \/ RebindPlan
    \/ BindNew
    \/ RejectStaleBinding
    \/ Rest0
    \/ Rest1

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

EmptyPlanRebind == ~(folder = "second" /\ run = "failed")
====
