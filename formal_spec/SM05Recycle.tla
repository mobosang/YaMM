---- MODULE SM05Recycle ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES item, part, recovery, decision
vars == <<item, part, recovery, decision>>

TypeOK ==
    /\ item \in {"done", "moving", "planned", "review", "uncertain"}
    /\ part \in {"blocked", "deleting", "done", "none", "queued", "submitted"}
    /\ recovery \in {"checked", "no", "stale", "yes"}
    /\ decision \in {"pending", "settled"}

Init == item = "planned" /\ part = "none" /\ recovery = "no" /\ decision = "pending"

CommitIntentBatchAndMarker ==
    /\ item = "planned"
    /\ item' = "moving" /\ part' = "deleting"
    /\ UNCHANGED <<recovery, decision>>

RecoverLegacyNone ==
    /\ item = "planned"
    /\ item' = "moving" /\ recovery' = "yes" /\ part' = "none"
    /\ UNCHANGED <<decision>>

ReturnToReviewNone ==
    /\ item = "moving" /\ recovery = "yes" /\ part = "none"
    /\ item' = "review" /\ decision' = "settled"
    /\ UNCHANGED <<part, recovery>>

RecoverLegacyQueued ==
    /\ item = "planned"
    /\ item' = "moving" /\ recovery' = "yes" /\ part' = "queued"
    /\ UNCHANGED <<decision>>

ReturnToReviewQueued ==
    /\ item = "moving" /\ recovery = "yes" /\ part = "queued"
    /\ item' = "review" /\ decision' = "settled"
    /\ UNCHANGED <<part, recovery>>

SaveTask ==
    /\ item = "moving" /\ part = "deleting" /\ recovery = "no"
    /\ part' = "submitted"
    /\ UNCHANGED <<item, recovery, decision>>

HardRestart ==
    /\ item = "moving" /\ recovery = "no"
    /\ recovery' = "yes"
    /\ UNCHANGED <<item, part, decision>>

PollSuccess ==
    /\ item = "moving" /\ part = "submitted"
    /\ item' = "done" /\ part' = "done" /\ decision' = "settled" /\ recovery' = "stale"

RefuseStaleReplay ==
    /\ item = "done" /\ recovery = "stale"
    /\ recovery' = "checked"
    /\ UNCHANGED <<item, part, decision>>

PollRejected ==
    /\ item = "moving" /\ part = "submitted"
    /\ item' = "review" /\ part' = "blocked" /\ decision' = "settled"
    /\ UNCHANGED <<recovery>>

HoldUnknownSend ==
    /\ item = "moving" /\ recovery = "yes" /\ part = "deleting"
    /\ item' = "uncertain" /\ decision' = "settled"
    /\ UNCHANGED <<part, recovery>>

Rest0 ==
    /\ item = "done" /\ recovery = "checked"
    /\ UNCHANGED <<item, part, recovery, decision>>

Rest1 ==
    /\ item = "review"
    /\ UNCHANGED <<item, part, recovery, decision>>

Rest2 ==
    /\ item = "uncertain" /\ decision = "settled"
    /\ UNCHANGED <<item, part, recovery, decision>>

Next ==
    \/ CommitIntentBatchAndMarker
    \/ RecoverLegacyNone
    \/ ReturnToReviewNone
    \/ RecoverLegacyQueued
    \/ ReturnToReviewQueued
    \/ SaveTask
    \/ HardRestart
    \/ PollSuccess
    \/ RefuseStaleReplay
    \/ PollRejected
    \/ HoldUnknownSend
    \/ Rest0
    \/ Rest1
    \/ Rest2

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoReopen == ~(part = "done" /\ item = "review")
NoBlindReplay == ~(part = "deleting" /\ item = "planned")
SuccessRequiresTask == ~(part = "deleting" /\ item = "done")
NoMissingBatch == ~(item = "uncertain" /\ part = "none")
NoUnsentOrphan == ~(item = "uncertain" /\ part = "queued")
ReachDecision == (item = "moving") ~> (decision = "settled")
====
