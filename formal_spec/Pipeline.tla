---- MODULE Pipeline ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES old, scan, newFile, push, parent, seen, writer, overlap
vars == <<old, scan, newFile, push, parent, seen, writer, overlap>>

TypeOK ==
    /\ old \in {"deferred", "done", "pending"}
    /\ scan \in {"finished", "idle", "listed"}
    /\ newFile \in {"done", "moving", "none", "planned", "skip", "uncertain", "waiting"}
    /\ push \in {"dropped", "generated", "none", "queued", "retry"}
    /\ parent \in {"absent", "present"}
    /\ seen \in {"no", "yes"}
    /\ writer \in {"busy", "free"}
    /\ overlap \in {"no", "yes"}

Init == old = "pending" /\ scan = "idle" /\ newFile = "none" /\ push = "none" /\ parent = "absent" /\ seen = "no" /\ writer = "free" /\ overlap = "no"

RecoveryConfirmed ==
    /\ old = "pending"
    /\ old' = "done"
    /\ UNCHANGED <<scan, newFile, push, parent, seen, writer, overlap>>

RecoveryDeferred ==
    /\ old = "pending"
    /\ old' = "deferred"
    /\ UNCHANGED <<scan, newFile, push, parent, seen, writer, overlap>>

ScanList ==
    /\ scan = "idle"
    /\ scan' = "listed"
    /\ UNCHANGED <<old, newFile, push, parent, seen, writer, overlap>>

PushFolder ==
    /\ parent = "absent" /\ push = "none" /\ newFile = "none"
    /\ parent' = "present"
    /\ UNCHANGED <<old, scan, newFile, push, seen, writer, overlap>>

SkipDone ==
    /\ scan = "listed" /\ old = "done"
    /\ scan' = "finished" /\ newFile' = "skip"
    /\ UNCHANGED <<old, push, parent, seen, writer, overlap>>

SkipDeferred ==
    /\ scan = "listed" /\ old = "deferred"
    /\ scan' = "finished" /\ newFile' = "skip"
    /\ UNCHANGED <<old, push, parent, seen, writer, overlap>>

DifferentTimestamp ==
    /\ scan = "listed" /\ old = "deferred"
    /\ scan' = "finished" /\ newFile' = "skip"
    /\ UNCHANGED <<old, push, parent, seen, writer, overlap>>

NewIdentity ==
    /\ scan = "listed" /\ old = "done"
    /\ scan' = "finished" /\ newFile' = "waiting"
    /\ UNCHANGED <<old, push, parent, seen, writer, overlap>>

Revalidate ==
    /\ newFile = "waiting"
    /\ newFile' = "planned"
    /\ UNCHANGED <<old, scan, push, parent, seen, writer, overlap>>

Dispatch ==
    /\ newFile = "planned" /\ writer = "free" /\ old = "done"
    /\ newFile' = "moving" /\ writer' = "busy"
    /\ UNCHANGED <<old, scan, push, parent, seen, overlap>>

NoReceipt ==
    /\ newFile = "moving"
    /\ newFile' = "uncertain" /\ writer' = "free"
    /\ UNCHANGED <<old, scan, push, parent, seen, overlap>>

CommitAndHandoff ==
    /\ newFile = "moving"
    /\ newFile' = "done" /\ writer' = "free" /\ push' = "queued"
    /\ UNCHANGED <<old, scan, parent, seen, overlap>>

OtherPush ==
    /\ parent = "absent" /\ push = "queued"
    /\ parent' = "present"
    /\ UNCHANGED <<old, scan, newFile, push, seen, writer, overlap>>

VerifyFile ==
    /\ push = "queued"
    /\ push' = "generated" /\ seen' = "yes"
    /\ UNCHANGED <<old, scan, newFile, parent, writer, overlap>>

ExactMissing ==
    /\ parent = "absent" /\ push = "queued"
    /\ push' = "retry"
    /\ UNCHANGED <<old, scan, newFile, parent, seen, writer, overlap>>

Replay ==
    /\ push = "retry"
    /\ push' = "queued"
    /\ UNCHANGED <<old, scan, newFile, parent, seen, writer, overlap>>

ListStale ==
    /\ parent = "present" /\ push = "queued"
    /\ push' = "retry"
    /\ UNCHANGED <<old, scan, newFile, parent, seen, writer, overlap>>

Rest0 ==
    /\ scan = "finished" /\ newFile = "skip"
    /\ UNCHANGED <<old, scan, newFile, push, parent, seen, writer, overlap>>

Rest1 ==
    /\ newFile = "uncertain"
    /\ UNCHANGED <<old, scan, newFile, push, parent, seen, writer, overlap>>

Rest2 ==
    /\ newFile = "done" /\ push = "generated"
    /\ UNCHANGED <<old, scan, newFile, push, parent, seen, writer, overlap>>

Rest3 ==
    /\ newFile = "done" /\ push = "dropped"
    /\ UNCHANGED <<old, scan, newFile, push, parent, seen, writer, overlap>>

Next ==
    \/ RecoveryConfirmed
    \/ RecoveryDeferred
    \/ ScanList
    \/ PushFolder
    \/ SkipDone
    \/ SkipDeferred
    \/ DifferentTimestamp
    \/ NewIdentity
    \/ Revalidate
    \/ Dispatch
    \/ NoReceipt
    \/ CommitAndHandoff
    \/ OtherPush
    \/ VerifyFile
    \/ ExactMissing
    \/ Replay
    \/ ListStale
    \/ Rest0
    \/ Rest1
    \/ Rest2
    \/ Rest3

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoSecondWriterIntent == ~(overlap = "yes" /\ old = "deferred")
NoLostPush == ~(newFile = "done" /\ push = "dropped" /\ seen = "no")
DoneHasHandoff == ~(newFile = "done" /\ push = "none")
ReleaseWriter == ~(newFile = "done" /\ writer = "busy")
====
