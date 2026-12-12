---- MODULE SM12Notice ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES endpoint, notice, transient
vars == <<endpoint, notice, transient>>

TypeOK ==
    /\ endpoint \in {"choose", "emby", "nova"}
    /\ notice \in {"accepted", "due", "lost", "retry"}
    /\ transient \in {"no", "yes"}

Init == endpoint = "choose" /\ notice = "due" /\ transient = "no"

SelectEmby ==
    /\ endpoint = "choose"
    /\ endpoint' = "emby"
    /\ UNCHANGED <<notice, transient>>

SelectNova ==
    /\ endpoint = "choose"
    /\ endpoint' = "nova"
    /\ UNCHANGED <<notice, transient>>

Query503 ==
    /\ endpoint = "emby" /\ notice = "due"
    /\ notice' = "lost" /\ transient' = "yes"
    /\ UNCHANGED <<endpoint>>

Libraries429 ==
    /\ endpoint = "nova" /\ notice = "due" /\ transient = "no"
    /\ notice' = "retry" /\ transient' = "yes"
    /\ UNCHANGED <<endpoint>>

RetryInterval ==
    /\ notice = "retry"
    /\ notice' = "due"
    /\ UNCHANGED <<endpoint, transient>>

AcceptEmby ==
    /\ endpoint = "emby" /\ notice = "due"
    /\ notice' = "accepted"
    /\ UNCHANGED <<endpoint, transient>>

AcceptNova ==
    /\ endpoint = "nova" /\ notice = "due"
    /\ notice' = "accepted"
    /\ UNCHANGED <<endpoint, transient>>

Rest0 ==
    /\ notice = "accepted"
    /\ UNCHANGED <<endpoint, notice, transient>>

Rest1 ==
    /\ notice = "lost"
    /\ UNCHANGED <<endpoint, notice, transient>>

Next ==
    \/ SelectEmby
    \/ SelectNova
    \/ Query503
    \/ Libraries429
    \/ RetryInterval
    \/ AcceptEmby
    \/ AcceptNova
    \/ Rest0
    \/ Rest1

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

TransientHasRetry == ~(notice = "lost" /\ transient = "yes")
NovaKeepsRetry == ~(endpoint = "nova" /\ notice = "lost")
NotifyAfterRecovery == (notice = "due") ~> (notice = "accepted")
====
