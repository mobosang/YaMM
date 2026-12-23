---- MODULE LocalWinner ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES winner, version, deps, archive, source
vars == <<winner, version, deps, archive, source>>

TypeOK ==
    /\ winner \in {"done", "moving", "planned", "retired", "review", "skipped", "uncertain"}
    /\ version \in {"current", "stale"}
    /\ deps \in {"both", "hold", "promoted", "recycled", "replan"}
    /\ archive \in {"lost", "unchecked", "unproven", "verified"}
    /\ source \in {"changed", "unchecked", "verified"}

Init == winner = "planned" /\ version = "current" /\ deps = "both" /\ archive = "unchecked" /\ source = "unchecked"

Submit ==
    /\ winner = "planned"
    /\ winner' = "moving"
    /\ UNCHANGED <<version, deps, archive, source>>

RejectBeforeSubmit ==
    /\ winner = "planned"
    /\ winner' = "review"
    /\ UNCHANGED <<version, deps, archive, source>>

LostReceipt ==
    /\ winner = "moving"
    /\ winner' = "uncertain"
    /\ UNCHANGED <<version, deps, archive, source>>

ConfirmMoving ==
    /\ winner = "moving"
    /\ winner' = "done"
    /\ UNCHANGED <<version, deps, archive, source>>

ConflictMoving ==
    /\ winner = "moving"
    /\ winner' = "review"
    /\ UNCHANGED <<version, deps, archive, source>>

ConfirmUncertain ==
    /\ winner = "uncertain"
    /\ winner' = "done"
    /\ UNCHANGED <<version, deps, archive, source>>

ConflictUncertain ==
    /\ winner = "uncertain"
    /\ winner' = "review"
    /\ UNCHANGED <<version, deps, archive, source>>

Skip ==
    /\ winner = "moving"
    /\ winner' = "skipped"
    /\ UNCHANGED <<version, deps, archive, source>>

Retire ==
    /\ winner = "moving"
    /\ winner' = "retired"
    /\ UNCHANGED <<version, deps, archive, source>>

ReleaseReview ==
    /\ winner = "review" /\ deps = "both"
    /\ deps' = "replan"
    /\ UNCHANGED <<winner, version, archive, source>>

ReleaseSkipped ==
    /\ winner = "skipped" /\ deps = "both"
    /\ deps' = "replan"
    /\ UNCHANGED <<winner, version, archive, source>>

ReleaseRetired ==
    /\ winner = "retired" /\ deps = "both"
    /\ deps' = "replan"
    /\ UNCHANGED <<winner, version, archive, source>>

PlanChanged ==
    /\ deps = "both" /\ version = "current"
    /\ version' = "stale"
    /\ UNCHANGED <<winner, deps, archive, source>>

ReleaseStale ==
    /\ winner = "done" /\ version = "stale" /\ deps = "both"
    /\ deps' = "replan"
    /\ UNCHANGED <<winner, version, archive, source>>

ElectB ==
    /\ deps = "replan"
    /\ deps' = "promoted"
    /\ UNCHANGED <<winner, version, archive, source>>

MissingProof ==
    /\ winner = "done" /\ version = "current" /\ deps = "both" /\ archive = "unchecked"
    /\ archive' = "unproven" /\ deps' = "hold"
    /\ UNCHANGED <<winner, version, source>>

ArchiveFound ==
    /\ winner = "done" /\ version = "current" /\ deps = "both" /\ archive = "unchecked"
    /\ archive' = "verified"
    /\ UNCHANGED <<winner, version, deps, source>>

ArchiveLost ==
    /\ winner = "done" /\ version = "current" /\ deps = "both" /\ archive = "unchecked"
    /\ archive' = "lost" /\ deps' = "hold"
    /\ UNCHANGED <<winner, version, source>>

SourceChanged ==
    /\ archive = "verified" /\ version = "current" /\ deps = "both"
    /\ source' = "changed" /\ deps' = "hold"
    /\ UNCHANGED <<winner, version, archive>>

VerifySourceAndSubmit ==
    /\ archive = "verified" /\ version = "current" /\ deps = "both"
    /\ source' = "verified" /\ deps' = "recycled"
    /\ UNCHANGED <<winner, version, archive>>

Rest0 ==
    /\ deps = "recycled"
    /\ UNCHANGED <<winner, version, deps, archive, source>>

Rest1 ==
    /\ deps = "hold"
    /\ UNCHANGED <<winner, version, deps, archive, source>>

Rest2 ==
    /\ deps = "promoted" /\ winner = "done"
    /\ UNCHANGED <<winner, version, deps, archive, source>>

Rest3 ==
    /\ deps = "promoted" /\ winner = "review"
    /\ UNCHANGED <<winner, version, deps, archive, source>>

Rest4 ==
    /\ deps = "promoted" /\ winner = "skipped"
    /\ UNCHANGED <<winner, version, deps, archive, source>>

Rest5 ==
    /\ deps = "promoted" /\ winner = "retired"
    /\ UNCHANGED <<winner, version, deps, archive, source>>

Next ==
    \/ Submit
    \/ RejectBeforeSubmit
    \/ LostReceipt
    \/ ConfirmMoving
    \/ ConflictMoving
    \/ ConfirmUncertain
    \/ ConflictUncertain
    \/ Skip
    \/ Retire
    \/ ReleaseReview
    \/ ReleaseSkipped
    \/ ReleaseRetired
    \/ PlanChanged
    \/ ReleaseStale
    \/ ElectB
    \/ MissingProof
    \/ ArchiveFound
    \/ ArchiveLost
    \/ SourceChanged
    \/ VerifySourceAndSubmit
    \/ Rest0
    \/ Rest1
    \/ Rest2
    \/ Rest3
    \/ Rest4
    \/ Rest5

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoReleaseWhilePlanned == ~(winner = "planned" /\ deps = "replan")
NoPromotionWhilePlanned == ~(winner = "planned" /\ deps = "promoted")
NoReleaseWhileMoving == ~(winner = "moving" /\ deps = "replan")
NoPromotionWhileMoving == ~(winner = "moving" /\ deps = "promoted")
NoReleaseWhileUncertain == ~(winner = "uncertain" /\ deps = "replan")
NoPromotionWhileUncertain == ~(winner = "uncertain" /\ deps = "promoted")
ProtectAgainstPlanned == ~(winner = "planned" /\ deps = "recycled")
ProtectAgainstMoving == ~(winner = "moving" /\ deps = "recycled")
ProtectAgainstUncertain == ~(winner = "uncertain" /\ deps = "recycled")
ProtectAgainstSkipped == ~(winner = "skipped" /\ deps = "recycled")
ProtectAgainstRetired == ~(winner = "retired" /\ deps = "recycled")
ProtectAgainstReview == ~(winner = "review" /\ deps = "recycled")
NeverUseStalePlan == ~(version = "stale" /\ deps = "recycled")
NoMissingProof == ~(archive = "unproven" /\ deps = "recycled")
NoMissingArchive == ~(archive = "lost" /\ deps = "recycled")
NoChangedSource == ~(source = "changed" /\ deps = "recycled")
ArchiveRequired == ~(archive = "unchecked" /\ deps = "recycled")
SourceRequired == ~(source = "unchecked" /\ deps = "recycled")
PromoteAfterReview == (winner = "review") ~> (deps = "promoted")
PromoteAfterSkipped == (winner = "skipped") ~> (deps = "promoted")
PromoteAfterRetired == (winner = "retired") ~> (deps = "promoted")
PromoteAfterChange == (version = "stale") ~> (deps = "promoted")
====
