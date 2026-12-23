---- MODULE LocalBatchReceipt ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES phase, listing, revision, second, rename, first
vars == <<phase, listing, revision, second, rename, first>>

TypeOK ==
    /\ phase \in {"end", "preflight", "read", "restart", "submitted", "verify"}
    /\ listing \in {"both", "changedHash", "firstOnly", "none"}
    /\ revision \in {"current", "new"}
    /\ second \in {"done", "held", "moving", "planned", "renaming", "review", "uncertain"}
    /\ rename \in {"none", "sent", "verified"}
    /\ first \in {"confirmed", "moving"}

Init == phase = "submitted" /\ listing = "none" /\ revision = "current" /\ second = "moving" /\ rename = "none" /\ first = "moving"

ReadBoth ==
    /\ phase = "submitted"
    /\ phase' = "read" /\ listing' = "both"
    /\ UNCHANGED <<revision, second, rename, first>>

ReadFirstonly ==
    /\ phase = "submitted"
    /\ phase' = "read" /\ listing' = "firstOnly"
    /\ UNCHANGED <<revision, second, rename, first>>

ReadChangedhash ==
    /\ phase = "submitted"
    /\ phase' = "read" /\ listing' = "changedHash"
    /\ UNCHANGED <<revision, second, rename, first>>

PlanChanged ==
    /\ phase = "read" /\ revision = "current"
    /\ revision' = "new"
    /\ UNCHANGED <<phase, listing, second, rename, first>>

IgnoreLate ==
    /\ phase = "read" /\ revision = "new"
    /\ first' = "confirmed" /\ second' = "held" /\ phase' = "end"
    /\ UNCHANGED <<listing, revision, rename>>

HoldFirstonly ==
    /\ phase = "read" /\ revision = "current" /\ listing = "firstOnly"
    /\ first' = "confirmed" /\ second' = "uncertain" /\ phase' = "end"
    /\ UNCHANGED <<listing, revision, rename>>

HoldChangedhash ==
    /\ phase = "read" /\ revision = "current" /\ listing = "changedHash"
    /\ first' = "confirmed" /\ second' = "uncertain" /\ phase' = "end"
    /\ UNCHANGED <<listing, revision, rename>>

AdvanceBoth ==
    /\ phase = "read" /\ revision = "current" /\ listing = "both"
    /\ first' = "confirmed" /\ second' = "planned" /\ phase' = "preflight"
    /\ UNCHANGED <<listing, revision, rename>>

NameTaken ==
    /\ phase = "preflight"
    /\ second' = "review" /\ phase' = "end"
    /\ UNCHANGED <<listing, revision, rename, first>>

SubmitRename ==
    /\ phase = "preflight" /\ second = "planned" /\ rename = "none"
    /\ second' = "renaming" /\ phase' = "verify" /\ rename' = "sent"
    /\ UNCHANGED <<listing, revision, first>>

LoseReply ==
    /\ phase = "verify"
    /\ phase' = "restart" /\ second' = "uncertain"
    /\ UNCHANGED <<listing, revision, rename, first>>

ConfirmVerify ==
    /\ phase = "verify"
    /\ phase' = "end" /\ second' = "done" /\ rename' = "verified"
    /\ UNCHANGED <<listing, revision, first>>

DeferVerify ==
    /\ phase = "verify"
    /\ phase' = "end" /\ second' = "uncertain"
    /\ UNCHANGED <<listing, revision, rename, first>>

ConfirmRestart ==
    /\ phase = "restart"
    /\ phase' = "end" /\ second' = "done" /\ rename' = "verified"
    /\ UNCHANGED <<listing, revision, first>>

DeferRestart ==
    /\ phase = "restart"
    /\ phase' = "end" /\ second' = "uncertain"
    /\ UNCHANGED <<listing, revision, rename, first>>

Rest0 ==
    /\ phase = "end"
    /\ UNCHANGED <<phase, listing, revision, second, rename, first>>

Next ==
    \/ ReadBoth
    \/ ReadFirstonly
    \/ ReadChangedhash
    \/ PlanChanged
    \/ IgnoreLate
    \/ HoldFirstonly
    \/ HoldChangedhash
    \/ AdvanceBoth
    \/ NameTaken
    \/ SubmitRename
    \/ LoseReply
    \/ ConfirmVerify
    \/ DeferVerify
    \/ ConfirmRestart
    \/ DeferRestart
    \/ Rest0

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoRenameFirstonly == ~(listing = "firstOnly" /\ rename = "sent")
NoHandoffFirstonly == ~(listing = "firstOnly" /\ second = "done")
NoRenameChangedhash == ~(listing = "changedHash" /\ rename = "sent")
NoHandoffChangedhash == ~(listing = "changedHash" /\ second = "done")
NoStaleRename == ~(revision = "new" /\ rename = "sent")
NoUnverifiedHandoff == ~(second = "done" /\ rename = "sent")
NoUnsentHandoff == ~(second = "done" /\ rename = "none")
DoNotReplay == ~(second = "planned" /\ rename = "sent")
PartialDoesNotBlockFirst == (phase = "read") ~> (first = "confirmed")
RecheckOrBackOff == (phase = "restart") ~> (phase = "end")
====
