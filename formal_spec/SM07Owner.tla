---- MODULE SM07Owner ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES qr, refresh, token, owner
vars == <<qr, refresh, token, owner>>

TypeOK ==
    /\ qr \in {"done", "waiting"}
    /\ refresh \in {"done", "idle", "new", "old"}
    /\ token \in {"new", "old"}
    /\ owner \in {"new", "old"}

Init == qr = "waiting" /\ refresh = "idle" /\ token = "old" /\ owner = "old"

RefreshSnapshotsOld ==
    /\ qr = "waiting" /\ refresh = "idle"
    /\ refresh' = "old"
    /\ UNCHANGED <<qr, token, owner>>

SaveQRIdle ==
    /\ qr = "waiting" /\ refresh = "idle"
    /\ qr' = "done" /\ token' = "new" /\ owner' = "new"
    /\ UNCHANGED <<refresh>>

SaveQRDone ==
    /\ qr = "waiting" /\ refresh = "done"
    /\ qr' = "done" /\ token' = "new" /\ owner' = "new"
    /\ UNCHANGED <<refresh>>

RefreshSnapshotsNew ==
    /\ qr = "done" /\ refresh = "idle"
    /\ refresh' = "new"
    /\ UNCHANGED <<qr, token, owner>>

OldRefreshReturns ==
    /\ qr = "waiting" /\ refresh = "old"
    /\ refresh' = "done" /\ token' = "old"
    /\ UNCHANGED <<qr, owner>>

OldRefreshRejected ==
    /\ qr = "waiting" /\ refresh = "old"
    /\ refresh' = "done"
    /\ UNCHANGED <<qr, token, owner>>

NewRefreshReturns ==
    /\ qr = "done" /\ refresh = "new"
    /\ refresh' = "done" /\ token' = "new"
    /\ UNCHANGED <<qr, owner>>

Rest0 ==
    /\ qr = "done" /\ refresh = "done"
    /\ UNCHANGED <<qr, refresh, token, owner>>

Next ==
    \/ RefreshSnapshotsOld
    \/ SaveQRIdle
    \/ SaveQRDone
    \/ RefreshSnapshotsNew
    \/ OldRefreshReturns
    \/ OldRefreshRejected
    \/ NewRefreshReturns
    \/ Rest0

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

CredentialMatchesOwner == ~(owner = "new" /\ token = "old")
====
