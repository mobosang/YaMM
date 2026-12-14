---- MODULE SM08Claims ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES autoJob, directory, listed
vars == <<autoJob, directory, listed>>

TypeOK ==
    /\ autoJob \in {"blocked", "deleting", "done", "pending", "uncertain"}
    /\ directory \in {"none", "preview", "queued", "rejected", "sent"}
    /\ listed \in {"no", "yes"}

Init == autoJob = "pending" /\ directory = "none" /\ listed = "yes"

AutomaticDeleteNone ==
    /\ autoJob = "pending" /\ listed = "yes" /\ directory = "none"
    /\ autoJob' = "deleting"
    /\ UNCHANGED <<directory, listed>>

AutomaticDeletePreview ==
    /\ autoJob = "pending" /\ listed = "yes" /\ directory = "preview"
    /\ autoJob' = "deleting"
    /\ UNCHANGED <<directory, listed>>

AutomaticDeleteQueued ==
    /\ autoJob = "pending" /\ listed = "yes" /\ directory = "queued"
    /\ autoJob' = "deleting"
    /\ UNCHANGED <<directory, listed>>

ReplyOK ==
    /\ autoJob = "deleting"
    /\ autoJob' = "done" /\ listed' = "no"
    /\ UNCHANGED <<directory>>

ReplyLost ==
    /\ autoJob = "deleting"
    /\ autoJob' = "uncertain"
    /\ UNCHANGED <<directory, listed>>

RejectNone ==
    /\ autoJob = "uncertain" /\ directory = "none"
    /\ directory' = "rejected"
    /\ UNCHANGED <<autoJob, listed>>

RejectPreview ==
    /\ autoJob = "uncertain" /\ directory = "preview"
    /\ directory' = "rejected"
    /\ UNCHANGED <<autoJob, listed>>

RejectQueued ==
    /\ autoJob = "uncertain" /\ directory = "queued"
    /\ directory' = "rejected"
    /\ UNCHANGED <<autoJob, listed>>

ManualPreview ==
    /\ autoJob = "pending" /\ directory = "none"
    /\ directory' = "preview"
    /\ UNCHANGED <<autoJob, listed>>

Confirm ==
    /\ autoJob = "pending" /\ directory = "preview"
    /\ directory' = "queued"
    /\ UNCHANGED <<autoJob, listed>>

InvisibleBeforeCheck ==
    /\ autoJob = "pending" /\ directory = "queued" /\ listed = "yes"
    /\ listed' = "no"
    /\ UNCHANGED <<autoJob, directory>>

Mismatch ==
    /\ autoJob = "pending" /\ directory = "queued" /\ listed = "no"
    /\ directory' = "rejected"
    /\ UNCHANGED <<autoJob, listed>>

ClaimAndDelete ==
    /\ autoJob = "pending" /\ directory = "queued" /\ listed = "yes"
    /\ autoJob' = "blocked" /\ directory' = "sent"
    /\ UNCHANGED <<listed>>

Rest0 ==
    /\ autoJob = "done"
    /\ UNCHANGED <<autoJob, directory, listed>>

Rest1 ==
    /\ directory = "rejected"
    /\ UNCHANGED <<autoJob, directory, listed>>

Rest2 ==
    /\ directory = "sent"
    /\ UNCHANGED <<autoJob, directory, listed>>

Next ==
    \/ AutomaticDeleteNone
    \/ AutomaticDeletePreview
    \/ AutomaticDeleteQueued
    \/ ReplyOK
    \/ ReplyLost
    \/ RejectNone
    \/ RejectPreview
    \/ RejectQueued
    \/ ManualPreview
    \/ Confirm
    \/ InvisibleBeforeCheck
    \/ Mismatch
    \/ ClaimAndDelete
    \/ Rest0
    \/ Rest1
    \/ Rest2

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

CrossChannelOnce == ~(autoJob = "uncertain" /\ directory = "sent")
====
