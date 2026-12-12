---- MODULE SM02Fingerprint ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES old, stamp, nextFile
vars == <<old, stamp, nextFile>>

TypeOK ==
    /\ old \in {"confirmed", "deferred", "uncertain"}
    /\ stamp \in {"first", "second"}
    /\ nextFile \in {"blocked", "none", "planned", "sent", "waiting"}

Init == old = "uncertain" /\ stamp = "first" /\ nextFile = "none"

Receipt ==
    /\ old = "uncertain" /\ nextFile = "none"
    /\ old' = "confirmed"
    /\ UNCHANGED <<stamp, nextFile>>

RetryDueLater ==
    /\ old = "uncertain" /\ nextFile = "none"
    /\ old' = "deferred"
    /\ UNCHANGED <<stamp, nextFile>>

MetadataDrift ==
    /\ old = "deferred" /\ stamp = "first" /\ nextFile = "none"
    /\ stamp' = "second"
    /\ UNCHANGED <<old, nextFile>>

SameRow ==
    /\ old = "deferred" /\ stamp = "first" /\ nextFile = "none"
    /\ nextFile' = "blocked"
    /\ UNCHANGED <<old, stamp>>

BindOpenIntent ==
    /\ old = "deferred" /\ stamp = "second" /\ nextFile = "none"
    /\ nextFile' = "blocked"
    /\ UNCHANGED <<old, stamp>>

LateReceipt ==
    /\ old = "deferred" /\ stamp = "second" /\ nextFile = "none"
    /\ old' = "confirmed"
    /\ UNCHANGED <<stamp, nextFile>>

ReturnedAfterConfirmation ==
    /\ old = "confirmed" /\ stamp = "second" /\ nextFile = "none"
    /\ nextFile' = "waiting"
    /\ UNCHANGED <<old, stamp>>

VerifyAndPlan ==
    /\ nextFile = "waiting"
    /\ nextFile' = "planned"
    /\ UNCHANGED <<old, stamp>>

BeforeSend ==
    /\ nextFile = "planned"
    /\ nextFile' = "sent"
    /\ UNCHANGED <<old, stamp>>

Rest0 ==
    /\ old = "confirmed" /\ stamp = "first"
    /\ UNCHANGED <<old, stamp, nextFile>>

Rest1 ==
    /\ nextFile = "blocked"
    /\ UNCHANGED <<old, stamp, nextFile>>

Rest2 ==
    /\ nextFile = "sent"
    /\ UNCHANGED <<old, stamp, nextFile>>

Next ==
    \/ Receipt
    \/ RetryDueLater
    \/ MetadataDrift
    \/ SameRow
    \/ BindOpenIntent
    \/ LateReceipt
    \/ ReturnedAfterConfirmation
    \/ VerifyAndPlan
    \/ BeforeSend
    \/ Rest0
    \/ Rest1
    \/ Rest2

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoParallelIntent == ~(nextFile = "sent" /\ old = "deferred")
StableKeyProtected == ~(stamp = "first" /\ nextFile = "sent")
====
