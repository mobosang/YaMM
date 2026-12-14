---- MODULE SM17Coalescing ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES scope, child, found, claimed, age
vars == <<scope, child, found, claimed, age>>

TypeOK ==
    /\ scope \in {"file", "parent"}
    /\ child \in {"generated", "lost", "newer", "pending", "retry", "unseen"}
    /\ found \in {"no", "yes"}
    /\ claimed \in {"no", "yes"}
    /\ age \in {"fresh", "old"}

Init == scope = "file" /\ child = "pending" /\ found = "no" /\ claimed = "no" /\ age = "fresh"

AddParentEvent ==
    /\ claimed = "no" /\ scope = "file"
    /\ scope' = "parent"
    /\ UNCHANGED <<child, found, claimed, age>>

QueueDelay ==
    /\ claimed = "no" /\ scope = "parent" /\ age = "fresh"
    /\ age' = "old"
    /\ UNCHANGED <<scope, child, found, claimed>>

ClaimDue ==
    /\ claimed = "no"
    /\ claimed' = "yes"
    /\ UNCHANGED <<scope, child, found, age>>

ListingShowsChild ==
    /\ claimed = "yes" /\ child = "pending"
    /\ child' = "generated" /\ found' = "yes"
    /\ UNCHANGED <<scope, claimed, age>>

FileTemporarilyMissing ==
    /\ claimed = "yes" /\ scope = "file" /\ child = "pending"
    /\ child' = "retry"
    /\ UNCHANGED <<scope, found, claimed, age>>

StaleParentListing ==
    /\ claimed = "yes" /\ scope = "parent" /\ child = "pending"
    /\ child' = "unseen"
    /\ UNCHANGED <<scope, found, claimed, age>>

AnotherRevision ==
    /\ child = "unseen"
    /\ child' = "newer"
    /\ UNCHANGED <<scope, found, claimed, age>>

FinishParent ==
    /\ child = "unseen"
    /\ child' = "retry"
    /\ UNCHANGED <<scope, found, claimed, age>>

Rest0 ==
    /\ child = "generated"
    /\ UNCHANGED <<scope, child, found, claimed, age>>

Rest1 ==
    /\ child = "lost"
    /\ UNCHANGED <<scope, child, found, claimed, age>>

Rest2 ==
    /\ child = "retry"
    /\ UNCHANGED <<scope, child, found, claimed, age>>

Rest3 ==
    /\ child = "newer"
    /\ UNCHANGED <<scope, child, found, claimed, age>>

Next ==
    \/ AddParentEvent
    \/ QueueDelay
    \/ ClaimDue
    \/ ListingShowsChild
    \/ FileTemporarilyMissing
    \/ StaleParentListing
    \/ AnotherRevision
    \/ FinishParent
    \/ Rest0
    \/ Rest1
    \/ Rest2
    \/ Rest3

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

KeepUnseenHandoff == ~(child = "lost" /\ found = "no")
ExactScopeProtected == ~(scope = "file" /\ child = "lost")
====
