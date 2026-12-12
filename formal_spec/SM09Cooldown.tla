---- MODULE SM09Cooldown ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES item, pending, age
vars == <<item, pending, age>>

TypeOK ==
    /\ item \in {"done", "repair", "review"}
    /\ pending \in {"claimed", "due", "lost", "none", "retry", "returning"}
    /\ age \in {"early", "late", "now"}

Init == item = "repair" /\ pending = "due" /\ age = "now"

RefreshOK ==
    /\ item = "repair"
    /\ item' = "done" /\ pending' = "none"
    /\ UNCHANGED <<age>>

RefreshIOError ==
    /\ item = "repair"
    /\ item' = "review" /\ pending' = "retry"
    /\ UNCHANGED <<age>>

AfterMinute ==
    /\ pending = "retry"
    /\ pending' = "claimed" /\ age' = "early"
    /\ UNCHANGED <<item>>

AfterFiveMinutes ==
    /\ pending = "retry"
    /\ pending' = "claimed" /\ age' = "late"
    /\ UNCHANGED <<item>>

ReviewCooldown ==
    /\ pending = "claimed" /\ age = "early"
    /\ pending' = "returning"
    /\ UNCHANGED <<item, age>>

FinishRevision ==
    /\ pending = "returning"
    /\ pending' = "lost"
    /\ UNCHANGED <<item, age>>

RetryOK ==
    /\ pending = "claimed" /\ age = "late"
    /\ item' = "done" /\ pending' = "none"
    /\ UNCHANGED <<age>>

Rest0 ==
    /\ item = "done"
    /\ UNCHANGED <<item, pending, age>>

Rest1 ==
    /\ pending = "lost"
    /\ UNCHANGED <<item, pending, age>>

Next ==
    \/ RefreshOK
    \/ RefreshIOError
    \/ AfterMinute
    \/ AfterFiveMinutes
    \/ ReviewCooldown
    \/ FinishRevision
    \/ RetryOK
    \/ Rest0
    \/ Rest1

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

PreserveRetry == ~(item = "review" /\ pending = "lost")
RetryWhenHealthy == (item = "review") ~> (item = "done")
====
