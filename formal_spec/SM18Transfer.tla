---- MODULE SM18Transfer ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES job, owner, sentTo, quota
vars == <<job, owner, sentTo, quota>>

TypeOK ==
    /\ job \in {"failed", "preparing", "queued", "sent", "submitting", "uncertain"}
    /\ owner \in {"first", "second"}
    /\ sentTo \in {"first", "none", "second"}
    /\ quota \in {"charged", "free"}

Init == job = "queued" /\ owner = "first" /\ sentTo = "none" /\ quota = "free"

LoginOther ==
    /\ job = "queued" /\ owner = "first"
    /\ owner' = "second"
    /\ UNCHANGED <<job, sentTo, quota>>

Prepare ==
    /\ job = "queued" /\ owner = "first"
    /\ job' = "preparing"
    /\ UNCHANGED <<owner, sentTo, quota>>

SwitchWhilePreparing ==
    /\ job = "preparing" /\ owner = "first"
    /\ owner' = "second"
    /\ UNCHANGED <<job, sentTo, quota>>

RejectStaleQueue ==
    /\ job = "queued" /\ owner = "second"
    /\ job' = "failed"
    /\ UNCHANGED <<owner, sentTo, quota>>

RejectBeforeReserve ==
    /\ job = "preparing" /\ owner = "second"
    /\ job' = "failed"
    /\ UNCHANGED <<owner, sentTo, quota>>

PrepareError ==
    /\ job = "preparing"
    /\ job' = "failed"
    /\ UNCHANGED <<owner, sentTo, quota>>

Reserve ==
    /\ job = "preparing" /\ owner = "first"
    /\ job' = "submitting" /\ quota' = "charged"
    /\ UNCHANGED <<owner, sentTo>>

SwitchDuringAuth ==
    /\ job = "submitting" /\ owner = "first"
    /\ owner' = "second"
    /\ UNCHANGED <<job, sentTo, quota>>

RejectDifferentToken ==
    /\ job = "submitting" /\ owner = "second"
    /\ job' = "uncertain"
    /\ UNCHANGED <<owner, sentTo, quota>>

TransferFirst ==
    /\ job = "submitting" /\ owner = "first"
    /\ job' = "sent" /\ sentTo' = "first"
    /\ UNCHANGED <<owner, quota>>

Rest0 ==
    /\ job = "sent"
    /\ UNCHANGED <<job, owner, sentTo, quota>>

Rest1 ==
    /\ job = "failed"
    /\ UNCHANGED <<job, owner, sentTo, quota>>

Rest2 ==
    /\ job = "uncertain"
    /\ UNCHANGED <<job, owner, sentTo, quota>>

Next ==
    \/ LoginOther
    \/ Prepare
    \/ SwitchWhilePreparing
    \/ RejectStaleQueue
    \/ RejectBeforeReserve
    \/ PrepareError
    \/ Reserve
    \/ SwitchDuringAuth
    \/ RejectDifferentToken
    \/ TransferFirst
    \/ Rest0
    \/ Rest1
    \/ Rest2

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoChargeOnEarlyMismatch == ~(job = "failed" /\ quota = "charged")
JobBoundToOwner == ~(sentTo = "second")
====
