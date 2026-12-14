---- MODULE SM20RetryIntent ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES job, attempt, late, version, grant
vars == <<job, attempt, late, version, grant>>

TypeOK ==
    /\ job \in {"queued", "submitting", "success", "uncertain"}
    /\ attempt \in {"first", "second", "third"}
    /\ late \in {"pending", "processed"}
    /\ version \in {"first", "incremented", "next"}
    /\ grant \in {"denied", "fresh", "none"}

Init == job = "uncertain" /\ attempt = "first" /\ late = "pending" /\ version = "first" /\ grant = "none"

ConfirmFirst ==
    /\ attempt = "first" /\ job = "uncertain"
    /\ job' = "queued" /\ attempt' = "second"
    /\ UNCHANGED <<late, version, grant>>

BeginSend ==
    /\ attempt = "second" /\ job = "queued" /\ late = "pending"
    /\ job' = "submitting"
    /\ UNCHANGED <<attempt, late, version, grant>>

TimeoutAgain ==
    /\ job = "submitting" /\ late = "pending"
    /\ job' = "uncertain" /\ version' = "next"
    /\ UNCHANGED <<attempt, late, grant>>

SameClockTimeout ==
    /\ job = "submitting" /\ late = "pending"
    /\ job' = "uncertain" /\ version' = "incremented"
    /\ UNCHANGED <<attempt, late, grant>>

ReceiptOK ==
    /\ job = "submitting" /\ late = "pending"
    /\ job' = "success"
    /\ UNCHANGED <<attempt, late, version, grant>>

IgnoreLateQueued ==
    /\ job = "queued" /\ late = "pending"
    /\ late' = "processed"
    /\ UNCHANGED <<job, attempt, version, grant>>

IgnoreLateSubmitting ==
    /\ job = "submitting" /\ late = "pending"
    /\ late' = "processed"
    /\ UNCHANGED <<job, attempt, version, grant>>

IgnoreLateSuccess ==
    /\ job = "success" /\ late = "pending"
    /\ late' = "processed"
    /\ UNCHANGED <<job, attempt, version, grant>>

RejectOldNext ==
    /\ job = "uncertain" /\ attempt = "second" /\ late = "pending" /\ version = "next"
    /\ late' = "processed" /\ grant' = "denied"
    /\ UNCHANGED <<job, attempt, version>>

FreshReviewNext ==
    /\ job = "uncertain" /\ attempt = "second" /\ late = "pending" /\ version = "next"
    /\ late' = "processed" /\ grant' = "fresh" /\ job' = "queued"
    /\ UNCHANGED <<attempt, version>>

RejectOldIncremented ==
    /\ job = "uncertain" /\ attempt = "second" /\ late = "pending" /\ version = "incremented"
    /\ late' = "processed" /\ grant' = "denied"
    /\ UNCHANGED <<job, attempt, version>>

FreshReviewIncremented ==
    /\ job = "uncertain" /\ attempt = "second" /\ late = "pending" /\ version = "incremented"
    /\ late' = "processed" /\ grant' = "fresh" /\ job' = "queued"
    /\ UNCHANGED <<attempt, version>>

Rest0 ==
    /\ late = "processed"
    /\ UNCHANGED <<job, attempt, late, version, grant>>

Next ==
    \/ ConfirmFirst
    \/ BeginSend
    \/ TimeoutAgain
    \/ SameClockTimeout
    \/ ReceiptOK
    \/ IgnoreLateQueued
    \/ IgnoreLateSubmitting
    \/ IgnoreLateSuccess
    \/ RejectOldNext
    \/ FreshReviewNext
    \/ RejectOldIncremented
    \/ FreshReviewIncremented
    \/ Rest0

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoStaleGrant == ~(grant = "denied" /\ job = "queued")
ConfirmThisAttempt == ~(attempt = "third")
====
