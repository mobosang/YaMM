---- MODULE SM03Backoff ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES config, receipt, read, attempts
vars == <<config, receipt, read, attempts>>

TypeOK ==
    /\ config \in {"different", "same"}
    /\ receipt \in {"confirmed", "delayed", "due", "held", "pending"}
    /\ read \in {"no", "yes"}
    /\ attempts \in {"one", "zero"}

Init == config = "same" /\ receipt = "due" /\ read = "no" /\ attempts = "zero"

ToggleWash ==
    /\ config = "same" /\ receipt = "due"
    /\ config' = "different"
    /\ UNCHANGED <<receipt, read, attempts>>

LookupPending ==
    /\ config = "same" /\ receipt = "due"
    /\ read' = "yes" /\ receipt' = "pending"
    /\ UNCHANGED <<config, attempts>>

LookupDone ==
    /\ config = "same" /\ receipt = "due"
    /\ read' = "yes" /\ receipt' = "confirmed"
    /\ UNCHANGED <<config, attempts>>

ExitBeforeRead ==
    /\ config = "different" /\ receipt = "due"
    /\ receipt' = "held"
    /\ UNCHANGED <<config, read, attempts>>

RestoreSettings ==
    /\ config = "different" /\ receipt = "held"
    /\ config' = "same" /\ receipt' = "due"
    /\ UNCHANGED <<read, attempts>>

Defer ==
    /\ receipt = "pending" /\ read = "yes"
    /\ receipt' = "delayed" /\ attempts' = "one"
    /\ UNCHANGED <<config, read>>

Rest0 ==
    /\ receipt = "confirmed"
    /\ UNCHANGED <<config, receipt, read, attempts>>

Rest1 ==
    /\ attempts = "one"
    /\ UNCHANGED <<config, receipt, read, attempts>>

Next ==
    \/ ToggleWash
    \/ LookupPending
    \/ LookupDone
    \/ ExitBeforeRead
    \/ RestoreSettings
    \/ Defer
    \/ Rest0
    \/ Rest1

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

CountOnlyChecked == ~(read = "no" /\ attempts = "one")
ResolvedNeverDeferred == ~(receipt = "confirmed" /\ attempts = "one")
====
