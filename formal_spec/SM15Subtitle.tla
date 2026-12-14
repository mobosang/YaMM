---- MODULE SM15Subtitle ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES move, rename, actual, recorded
vars == <<move, rename, actual, recorded>>

TypeOK ==
    /\ move \in {"done", "pending", "rejected"}
    /\ rename \in {"error", "ok", "pending", "rejected"}
    /\ actual \in {"original", "source", "target"}
    /\ recorded \in {"none", "original", "target"}

Init == move = "pending" /\ rename = "pending" /\ actual = "source" /\ recorded = "none"

MoveRejected ==
    /\ move = "pending"
    /\ move' = "rejected"
    /\ UNCHANGED <<rename, actual, recorded>>

MoveOK ==
    /\ move = "pending"
    /\ move' = "done" /\ actual' = "original"
    /\ UNCHANGED <<rename, recorded>>

RenameTrue ==
    /\ move = "done" /\ rename = "pending"
    /\ rename' = "ok" /\ actual' = "target" /\ recorded' = "target"
    /\ UNCHANGED <<move>>

RenameRaises ==
    /\ move = "done" /\ rename = "pending"
    /\ rename' = "error" /\ recorded' = "original"
    /\ UNCHANGED <<move, actual>>

RenameFalse ==
    /\ move = "done" /\ rename = "pending"
    /\ rename' = "rejected" /\ recorded' = "target"
    /\ UNCHANGED <<move, actual>>

Rest0 ==
    /\ move = "rejected"
    /\ UNCHANGED <<move, rename, actual, recorded>>

Rest1 ==
    /\ recorded = "original"
    /\ UNCHANGED <<move, rename, actual, recorded>>

Rest2 ==
    /\ recorded = "target"
    /\ UNCHANGED <<move, rename, actual, recorded>>

Next ==
    \/ MoveRejected
    \/ MoveOK
    \/ RenameTrue
    \/ RenameRaises
    \/ RenameFalse
    \/ Rest0
    \/ Rest1
    \/ Rest2

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

RecordedNameExists == ~(actual = "original" /\ recorded = "target")
====
