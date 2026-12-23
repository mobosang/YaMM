"""Guards of one bounded episode per model. Labels are explained in the report."""


def define(Model):
    m = Model("SM01Scheduler", "mode=internal timer=due pump=alive run=idle",
              "pump=stopped", "run=served")
    m.retain("pump=stopped")
    m.step("PickLocal", "run=idle mode=internal", "run=served")
    m.step("SaveExternal", "run=idle mode=internal", "mode=external timer=off")
    m.step("StopEnabled", "run=idle mode=external", "timer=off run=stopped")
    m.step("FinishAfterSwitch", "run=idle mode=external", "timer=off run=finished")
    m.step("LoadLegacyTimer", "run=idle mode=external", "timer=legacy run=stopped")
    m.step("ClearLegacyTimer", "timer=legacy", "timer=off")
    for state in ("stopped", "finished"):
        m.step("ServeOtherAfter" + state.title(), "timer=off run=" + state, "run=served")
    m.forbid("NoExternalDue", "mode=external timer=due")
    m.forbid("PumpAlive", "pump=stopped")

    m = Model("SM02Fingerprint", "old=uncertain stamp=first nextFile=none",
              "old=confirmed stamp=first", "nextFile=blocked", "nextFile=sent")
    m.step("Receipt", "old=uncertain nextFile=none", "old=confirmed")
    m.step("RetryDueLater", "old=uncertain nextFile=none", "old=deferred")
    m.step("MetadataDrift", "old=deferred stamp=first nextFile=none", "stamp=second")
    m.step("SameRow", "old=deferred stamp=first nextFile=none", "nextFile=blocked")
    m.step("BindOpenIntent", "old=deferred stamp=second nextFile=none", "nextFile=blocked")
    m.step("LateReceipt", "old=deferred stamp=second nextFile=none", "old=confirmed")
    m.step("ReturnedAfterConfirmation", "old=confirmed stamp=second nextFile=none", "nextFile=waiting")
    m.step("VerifyAndPlan", "nextFile=waiting", "nextFile=planned")
    m.step("BeforeSend", "nextFile=planned", "nextFile=sent")
    m.forbid("NoParallelIntent", "nextFile=sent old=deferred")
    m.forbid("StableKeyProtected", "stamp=first nextFile=sent")

    m = Model("SM03Backoff", "config=same receipt=due read=no attempts=zero",
              "receipt=confirmed", "attempts=one")
    m.step("ToggleWash", "config=same receipt=due", "config=different")
    m.step("LookupPending", "config=same receipt=due", "read=yes receipt=pending")
    m.step("LookupDone", "config=same receipt=due", "read=yes receipt=confirmed")
    m.step("ExitBeforeRead", "config=different receipt=due", "receipt=held")
    m.step("RestoreSettings", "config=different receipt=held", "config=same receipt=due")
    m.step("Defer", "receipt=pending read=yes", "receipt=delayed attempts=one")
    m.forbid("CountOnlyChecked", "read=no attempts=one")
    m.forbid("ResolvedNeverDeferred", "receipt=confirmed attempts=one")

    m = Model("SM04Pause", "run=running pause=no timer=due snapshot=none",
              "run=done", "run=paused", "run=failed", "run=interrupted")
    m.step("Complete", "run=running", "run=done")
    m.step("PauseAccepted", "run=running", "run=stopping pause=yes timer=off")
    m.step("StoppedCleanly", "run=stopping", "run=paused snapshot=held")
    m.step("StartupAfterCrash", "run=stopping", "run=interrupted")
    m.step("InFlightFault", "run=stopping", "run=failed timer=due snapshot=automatic")
    m.forbid("HoldPause", "pause=yes timer=due")
    m.progress("KeepCursor", "pause=yes", "snapshot=held")

    m = Model("SM05Recycle", "item=planned part=none recovery=no decision=pending",
              "item=done recovery=checked", "item=review", "item=uncertain decision=settled")
    m.step("CommitIntentBatchAndMarker", "item=planned", "item=moving part=deleting")
    for part in ("none", "queued"):
        m.step("RecoverLegacy" + part.title(), "item=planned", "item=moving recovery=yes part=" + part)
        m.step("ReturnToReview" + part.title(), "item=moving recovery=yes part=" + part,
               "item=review decision=settled")
    m.step("SaveTask", "item=moving part=deleting recovery=no", "part=submitted")
    m.step("HardRestart", "item=moving recovery=no", "recovery=yes")
    m.step("PollSuccess", "item=moving part=submitted", "item=done part=done decision=settled recovery=stale")
    m.step("RefuseStaleReplay", "item=done recovery=stale", "recovery=checked")
    m.forbid("NoReopen", "part=done item=review")
    m.step("PollRejected", "item=moving part=submitted", "item=review part=blocked decision=settled")
    # A committed marker without a task is a manual hold, never proof of deletion.
    m.step("HoldUnknownSend", "item=moving recovery=yes part=deleting", "item=uncertain decision=settled")
    m.forbid("NoBlindReplay", "part=deleting item=planned")
    m.forbid("SuccessRequiresTask", "part=deleting item=done")
    m.forbid("NoMissingBatch", "item=uncertain part=none")
    m.forbid("NoUnsentOrphan", "item=uncertain part=queued")
    m.progress("ReachDecision", "item=moving", "decision=settled")

    m = Model("SM06Scope", "scope=original receipt=submitted poll=ready",
              "receipt=done")
    m.step("SetOtherRoot", "scope=original receipt=submitted poll=ready", "scope=changed")
    m.step("ReadOldScope", "scope=original receipt=submitted", "receipt=done")
    m.step("OtherScopeScan", "scope=changed receipt=submitted poll=ready", "poll=sleeping")
    m.step("NextInterval", "scope=changed receipt=submitted poll=sleeping", "poll=ready")
    m.step("WorkerPoll", "scope=changed receipt=submitted", "receipt=done")
    # Scans may repeat arbitrarily. The independent worker must get the shared
    # lock eventually for a continuously due task whose account remains valid.
    m.fair_action = "WorkerPoll"
    m.progress("ReconcileSubmitted", "receipt=submitted", "receipt=done")

    m = Model("SM07Owner", "qr=waiting refresh=idle token=old owner=old",
              "qr=done refresh=done")
    m.step("RefreshSnapshotsOld", "qr=waiting refresh=idle", "refresh=old")
    for refresh in ("idle", "done"):
        m.step("SaveQR" + refresh.title(), "qr=waiting refresh=" + refresh, "qr=done token=new owner=new")
    m.step("RefreshSnapshotsNew", "qr=done refresh=idle", "refresh=new")
    m.step("OldRefreshReturns", "qr=waiting refresh=old", "refresh=done token=old")
    m.step("OldRefreshRejected", "qr=waiting refresh=old", "refresh=done")
    m.step("NewRefreshReturns", "qr=done refresh=new", "refresh=done token=new")
    m.forbid("CredentialMatchesOwner", "owner=new token=old")

    m = Model("SM08Claims", "autoJob=pending directory=none listed=yes",
              "autoJob=done", "directory=rejected", "directory=sent")
    for state in ("none", "preview", "queued"):
        m.step("AutomaticDelete" + state.title(), "autoJob=pending listed=yes directory=" + state, "autoJob=deleting")
    m.step("ReplyOK", "autoJob=deleting", "autoJob=done listed=no")
    m.step("ReplyLost", "autoJob=deleting", "autoJob=uncertain")
    for state in ("none", "preview", "queued"):
        m.step("Reject" + state.title(), "autoJob=uncertain directory=" + state, "directory=rejected")
    m.step("ManualPreview", "autoJob=pending directory=none", "directory=preview")
    m.step("Confirm", "autoJob=pending directory=preview", "directory=queued")
    m.step("InvisibleBeforeCheck", "autoJob=pending directory=queued listed=yes", "listed=no")
    m.step("Mismatch", "autoJob=pending directory=queued listed=no", "directory=rejected")
    m.step("ClaimAndDelete", "autoJob=pending directory=queued listed=yes", "autoJob=blocked directory=sent")
    m.forbid("CrossChannelOnce", "autoJob=uncertain directory=sent")

    m = Model("SM09Cooldown", "item=repair pending=due age=now",
              "item=done", "pending=lost")
    m.step("RefreshOK", "item=repair", "item=done pending=none")
    m.step("RefreshIOError", "item=repair", "item=review pending=retry")
    m.step("AfterMinute", "pending=retry", "pending=claimed age=early")
    m.step("AfterFiveMinutes", "pending=retry", "pending=claimed age=late")
    m.step("ReviewCooldown", "pending=claimed age=early", "pending=returning")
    m.step("FinishRevision", "pending=returning", "pending=lost")
    m.step("RetryOK", "pending=claimed age=late", "item=done pending=none")
    m.forbid("PreserveRetry", "item=review pending=lost")
    m.progress("RetryWhenHealthy", "item=review", "item=done")

    m = Model("SM10Root", "folder=first binding=none run=editable",
              "run=ok", "run=failed")
    m.step("ScanEmpty", "folder=first binding=none", "binding=first")
    m.step("RebindPlan", "folder=first", "folder=second")
    m.step("BindNew", "folder=second binding=none", "binding=second run=ok")
    m.step("RejectStaleBinding", "folder=second binding=first run=editable", "run=failed")
    m.forbid("EmptyPlanRebind", "folder=second run=failed")

    m = Model("SM11Stop", "plan=old command=pending target=none",
              "command=processed")
    m.step("StopOriginal", "plan=old command=pending", "command=processed target=original")
    m.step("EndOldRun", "plan=old command=pending", "plan=ended")
    m.step("DropHighestIds", "plan=ended command=pending", "plan=removed")
    m.step("RecreateAndScan", "plan=removed command=pending", "plan=reused")
    m.step("RejectLate", "plan=ended command=pending", "command=processed")
    m.step("StopByIds", "plan=reused command=pending", "command=processed target=replacement")
    m.forbid("StopGeneration", "target=replacement")

    m = Model("SM12Notice", "endpoint=choose notice=due transient=no",
              "notice=accepted", "notice=lost")
    m.step("SelectEmby", "endpoint=choose", "endpoint=emby")
    m.step("SelectNova", "endpoint=choose", "endpoint=nova")
    m.step("Query503", "endpoint=emby notice=due", "notice=lost transient=yes")
    m.step("Libraries429", "endpoint=nova notice=due transient=no", "notice=retry transient=yes")
    m.step("RetryInterval", "notice=retry", "notice=due")
    for e in ("emby", "nova"):
        m.step("Accept" + e.title(), "endpoint=" + e + " notice=due", "notice=accepted")
    m.forbid("TransientHasRetry", "notice=lost transient=yes")
    m.forbid("NovaKeepsRetry", "endpoint=nova notice=lost")
    m.progress("NotifyAfterRecovery", "notice=due", "notice=accepted")

    m = Model("SM13Fairness", "slot=free low=ready high=ready",
              "high=served")
    m.step("StartLowerId", "slot=free low=ready", "slot=busy low=running")
    m.step("FinishWithNewPushDue", "slot=busy", "slot=free low=ready")
    m.step("FinishNoPush", "slot=busy", "slot=free low=empty")
    m.step("StartHigherId", "slot=free low=empty high=ready", "high=served")
    m.progress("ServeEveryPlan", "high=ready", "high=served")

    m = Model("SM14Probe", "probe=reading key=same item=writing",
              "probe=ready", "item=unchanged")
    m.step("ProbeOK", "probe=reading", "probe=ready item=done")
    m.step("Restart", "probe=reading", "probe=interrupted")
    m.step("ChangeProbeKey", "probe=interrupted item=writing key=same", "key=different")
    m.step("ReadChanged", "probe=interrupted key=different", "probe=ready item=done")
    m.step("ReuseInterrupted", "probe=interrupted key=same item=writing", "item=done")
    m.step("ManualFastPath", "probe=interrupted item=done", "item=unchanged")
    m.forbid("NoStickyInterruption", "probe=interrupted item=unchanged")
    m.progress("ProbeAfterRestart", "probe=interrupted", "probe=ready")

    m = Model("SM15Subtitle", "move=pending rename=pending actual=source recorded=none",
              "move=rejected", "recorded=original", "recorded=target")
    m.step("MoveRejected", "move=pending", "move=rejected")
    m.step("MoveOK", "move=pending", "move=done actual=original")
    m.step("RenameTrue", "move=done rename=pending", "rename=ok actual=target recorded=target")
    m.step("RenameRaises", "move=done rename=pending", "rename=error recorded=original")
    m.step("RenameFalse", "move=done rename=pending", "rename=rejected recorded=target")
    m.forbid("RecordedNameExists", "actual=original recorded=target")

    m = Model("SM16Title", "job=failed call=idle write=none",
              "call=returned", "job=discarded call=idle")
    m.step("StartTitleLookup", "job=failed call=idle", "call=waiting")
    for c in ("idle", "waiting"):
        m.step("Discard" + c.title(), "job=failed call=" + c, "job=discarded")
    m.step("UpdateFailed", "job=failed call=waiting", "call=returned write=early")
    m.step("StaleUpdate", "job=discarded call=waiting", "call=returned write=late")
    m.forbid("FrozenDiscarded", "job=discarded write=late")

    m = Model("SM17Coalescing", "scope=file child=pending found=no claimed=no age=fresh",
              "child=generated", "child=lost", "child=retry", "child=newer")
    m.step("AddParentEvent", "claimed=no scope=file", "scope=parent")
    m.step("QueueDelay", "claimed=no scope=parent age=fresh", "age=old")
    m.step("ClaimDue", "claimed=no", "claimed=yes")
    m.step("ListingShowsChild", "claimed=yes child=pending", "child=generated found=yes")
    m.step("FileTemporarilyMissing", "claimed=yes scope=file child=pending", "child=retry")
    m.step("StaleParentListing", "claimed=yes scope=parent child=pending", "child=unseen")
    m.step("AnotherRevision", "child=unseen", "child=newer")
    m.retain("child=lost")
    m.step("FinishParent", "child=unseen", "child=retry")
    m.forbid("KeepUnseenHandoff", "child=lost found=no")
    m.forbid("ExactScopeProtected", "scope=file child=lost")

    m = Model("SM18Transfer", "job=queued owner=first sentTo=none quota=free",
              "job=sent", "job=failed", "job=uncertain")
    m.step("LoginOther", "job=queued owner=first", "owner=second")
    m.step("Prepare", "job=queued owner=first", "job=preparing")
    m.step("SwitchWhilePreparing", "job=preparing owner=first", "owner=second")
    m.step("RejectStaleQueue", "job=queued owner=second", "job=failed")
    m.step("RejectBeforeReserve", "job=preparing owner=second", "job=failed")
    m.step("PrepareError", "job=preparing", "job=failed")
    m.retain("sentTo=second")
    m.step("Reserve", "job=preparing owner=first", "job=submitting quota=charged")
    m.step("SwitchDuringAuth", "job=submitting owner=first", "owner=second")
    m.step("RejectDifferentToken", "job=submitting owner=second", "job=uncertain")
    m.step("TransferFirst", "job=submitting owner=first", "job=sent sentTo=first")
    m.forbid("NoChargeOnEarlyMismatch", "job=failed quota=charged")
    m.forbid("JobBoundToOwner", "sentTo=second")

    m = Model("SM19DeletePlan", "profile=idle intent=uncertain history=kept",
              "profile=removed")
    m.step("LaterReceipt", "profile=idle intent=uncertain", "intent=settled")
    m.step("RefuseDeletion", "profile=idle intent=uncertain", "profile=held")
    m.step("Reconcile", "profile=held intent=uncertain", "intent=settled profile=idle")
    m.step("DeleteProfile", "profile=idle intent=settled", "profile=removed history=gone")
    m.forbid("KeepOpenReceipts", "intent=uncertain history=gone")

    m = Model("SM20RetryIntent", "job=uncertain attempt=first late=pending version=first grant=none",
              "late=processed")
    m.step("ConfirmFirst", "attempt=first job=uncertain", "job=queued attempt=second")
    m.step("BeginSend", "attempt=second job=queued late=pending", "job=submitting")
    m.step("TimeoutAgain", "job=submitting late=pending", "job=uncertain version=next")
    m.step("SameClockTimeout", "job=submitting late=pending", "job=uncertain version=incremented")
    m.step("ReceiptOK", "job=submitting late=pending", "job=success")
    for state in ("queued", "submitting", "success"):
        m.step("IgnoreLate" + state.title(), "job=" + state + " late=pending", "late=processed")
    m.retain("attempt=third")
    for version in ("next", "incremented"):
        guard = "job=uncertain attempt=second late=pending version=" + version
        m.step("RejectOld" + version.title(), guard, "late=processed grant=denied")
        m.step("FreshReview" + version.title(), guard, "late=processed grant=fresh job=queued")
    m.forbid("NoStaleGrant", "grant=denied job=queued")
    m.forbid("ConfirmThisAttempt", "attempt=third")

    # Coupled cut: two independent sources of work (receipt recovery and
    # discovery), one writer and one STRM consumer. The old intent and drifted
    # name refer to the same ID. We allow a push to precede or follow handoff.
    m = Model("Pipeline", "old=pending scan=idle newFile=none push=none parent=absent seen=no writer=free overlap=no",
              "scan=finished newFile=skip", "newFile=uncertain",
              "newFile=done push=generated", "newFile=done push=dropped")
    m.step("RecoveryConfirmed", "old=pending", "old=done")
    m.step("RecoveryDeferred", "old=pending", "old=deferred")
    m.step("ScanList", "scan=idle", "scan=listed")
    m.step("PushFolder", "parent=absent push=none newFile=none", "parent=present")
    for prev in ("done", "deferred"):
        m.step("Skip" + prev.title(), "scan=listed old=" + prev, "scan=finished newFile=skip")
    m.step("DifferentTimestamp", "scan=listed old=deferred", "scan=finished newFile=skip")
    m.step("NewIdentity", "scan=listed old=done", "scan=finished newFile=waiting")
    m.step("Revalidate", "newFile=waiting", "newFile=planned")
    m.step("Dispatch", "newFile=planned writer=free old=done", "newFile=moving writer=busy")
    m.retain("overlap=yes push=dropped")
    m.step("NoReceipt", "newFile=moving", "newFile=uncertain writer=free")
    m.step("CommitAndHandoff", "newFile=moving", "newFile=done writer=free push=queued")
    m.step("OtherPush", "parent=absent push=queued", "parent=present")
    m.step("VerifyFile", "push=queued", "push=generated seen=yes")
    m.step("ExactMissing", "parent=absent push=queued", "push=retry")
    m.step("Replay", "push=retry", "push=queued")
    m.step("ListStale", "parent=present push=queued", "push=retry")
    m.forbid("NoSecondWriterIntent", "overlap=yes old=deferred")
    m.forbid("NoLostPush", "newFile=done push=dropped seen=no")
    m.forbid("DoneHasHandoff", "newFile=done push=none")
    m.forbid("ReleaseWriter", "newFile=done writer=busy")

    # Two contenders, one byte of daily budget. reserve_transfer is atomic.
    m = Model("ControlDaily", "first=ready second=ready bytes=one",
              *("first="+a+" second="+b for a,b in
                (("charged","deferred"),("deferred","charged"),("charged","cancelled"),("cancelled","charged"))))
    for job, other in (("first","second"), ("second","first")):
        m.step("Reserve" + job.title(), job+"=ready bytes=one", job+"=charged bytes=zero")
        m.step("Defer" + job.title(), job+"=ready bytes=zero", job+"=deferred")
        m.step("Cancel" + job.title(), job+"=ready "+other+"=ready", job+"=cancelled")
    m.forbid("NoOverdraw", "first=charged second=charged")

    m = Model("ControlMemory", "version=original callback=waiting hits=none",
              "callback=finished")
    m.step("CorrectAlias", "version=original callback=waiting", "version=changed")
    m.step("Touch", "version=original callback=waiting", "callback=finished hits=one")
    m.step("RejectStale", "version=changed callback=waiting", "callback=finished")
    m.forbid("NoStaleHit", "version=changed hits=one")

    # Positive controls. These do not model time drift or arbitrary capacities.
    m = Model("ControlQuota", "budget=two used=zero stage=none",
              "budget=zero")
    for before, after, usage, spent in (("two", "one", "zero", "one"), ("one", "zero", "one", "two")):
        for stage in ("discover", "check", "move"):
            m.step("Start" + stage.title() + before.title(), "budget=" + before + " used=" + usage,
                   "budget=" + after + " used=" + spent + " stage=" + stage)
    m.forbid("NoCapacityAfterTwo", "used=two budget=one")
    m.forbid("NoFreeSecondStart", "used=two budget=two")

    m = Model("ControlRevision", "claim=none current=old result=pending",
              "result=removed", "result=kept")
    m.step("ClaimOld", "claim=none", "claim=old")
    m.step("PushNew", "claim=old current=old result=pending", "current=new")
    m.step("FinishOld", "claim=old current=old result=pending", "result=removed")
    m.step("SkipNew", "claim=old current=new result=pending", "result=kept")
    m.forbid("NoStaleDelete", "current=new result=removed")

    m = Model("ControlRetry", "phase=initial cursor=first retry=none",
              "phase=finished")
    m.step("ReceiptPending", "phase=initial", "phase=backoff")
    m.step("AdvanceCursor", "phase=backoff cursor=first", "cursor=second")
    m.step("CompareAndDefer", "phase=backoff cursor=first", "retry=later phase=finished")
    m.step("CompareAndSkip", "phase=backoff cursor=second", "phase=finished")
    m.forbid("NewStepNotDelayed", "cursor=second retry=later")

    # Local-index P1 acceptance contract, not an alternative cloud executor.
    # A and B depend on C in one version slot. B is the strongest remaining
    # eligible version. Both must be released before the group is re-evaluated.
    m = Model("LocalWinner", "winner=planned version=current deps=both archive=unchecked source=unchecked",
              "deps=recycled", "deps=hold",
              *("deps=promoted winner=" + s for s in ("done", "review", "skipped", "retired")))
    m.step("Submit", "winner=planned", "winner=moving")
    m.step("RejectBeforeSubmit", "winner=planned", "winner=review")
    m.step("LostReceipt", "winner=moving", "winner=uncertain")
    for state in ("moving", "uncertain"):
        m.step("Confirm" + state.title(), "winner=" + state, "winner=done")
        m.step("Conflict" + state.title(), "winner=" + state, "winner=review")
    m.step("Skip", "winner=moving", "winner=skipped")
    m.step("Retire", "winner=moving", "winner=retired")
    for state in ("review", "skipped", "retired"):
        m.step("Release" + state.title(), "winner=" + state + " deps=both", "deps=replan")
        m.progress("PromoteAfter" + state.title(), "winner=" + state, "deps=promoted")
    # Losing the source snapshot never resolves the winner's pending receipt.
    m.step("PlanChanged", "deps=both version=current", "version=stale")
    m.step("ReleaseStale", "winner=done version=stale deps=both", "deps=replan")
    m.progress("PromoteAfterChange", "version=stale", "deps=promoted")
    m.step("ElectB", "deps=replan", "deps=promoted")
    m.step("MissingProof", "winner=done version=current deps=both archive=unchecked", "archive=unproven deps=hold")
    m.step("ArchiveFound", "winner=done version=current deps=both archive=unchecked", "archive=verified")
    m.step("ArchiveLost", "winner=done version=current deps=both archive=unchecked", "archive=lost deps=hold")
    m.step("SourceChanged", "archive=verified version=current deps=both", "source=changed deps=hold")
    m.step("VerifySourceAndSubmit", "archive=verified version=current deps=both", "source=verified deps=recycled")
    for state in ("planned", "moving", "uncertain"):
        m.forbid("NoReleaseWhile" + state.title(), "winner=" + state + " deps=replan")
        m.forbid("NoPromotionWhile" + state.title(), "winner=" + state + " deps=promoted")
    for state in ("planned", "moving", "uncertain", "skipped", "retired", "review"):
        m.forbid("ProtectAgainst" + state.title(), "winner=" + state + " deps=recycled")
    m.forbid("NeverUseStalePlan", "version=stale deps=recycled")
    m.forbid("NoMissingProof", "archive=unproven deps=recycled")
    m.forbid("NoMissingArchive", "archive=lost deps=recycled")
    m.forbid("NoChangedSource", "source=changed deps=recycled")
    m.forbid("ArchiveRequired", "archive=unchecked deps=recycled")
    m.forbid("SourceRequired", "source=unchecked deps=recycled")

    # Local writeback. The first file landed. The second is evaluated
    # independently on the same listing. Stop at the next retry deadline.
    m = Model("LocalBatchReceipt",
              "phase=submitted listing=none revision=current second=moving rename=none first=moving",
              "phase=end")
    for result in ("both", "firstOnly", "changedHash"):
        m.step("Read" + result.title(), "phase=submitted", "phase=read listing=" + result)
    m.step("PlanChanged", "phase=read revision=current", "revision=new")
    m.step("IgnoreLate", "phase=read revision=new", "first=confirmed second=held phase=end")
    for result in ("firstOnly", "changedHash"):
        m.step("Hold" + result.title(), "phase=read revision=current listing=" + result,
               "first=confirmed second=uncertain phase=end")
    m.step("AdvanceBoth", "phase=read revision=current listing=both",
           "first=confirmed second=planned phase=preflight")
    m.step("NameTaken", "phase=preflight", "second=review phase=end")
    m.step("SubmitRename", "phase=preflight second=planned rename=none",
           "second=renaming phase=verify rename=sent")
    m.step("LoseReply", "phase=verify", "phase=restart second=uncertain")
    for phase in ("verify", "restart"):
        m.step("Confirm" + phase.title(), "phase=" + phase, "phase=end second=done rename=verified")
        m.step("Defer" + phase.title(), "phase=" + phase, "phase=end second=uncertain")
    for result in ("firstOnly", "changedHash"):
        m.forbid("NoRename" + result.title(), "listing=" + result + " rename=sent")
        m.forbid("NoHandoff" + result.title(), "listing=" + result + " second=done")
    m.forbid("NoStaleRename", "revision=new rename=sent")
    m.forbid("NoUnverifiedHandoff", "second=done rename=sent")
    m.forbid("NoUnsentHandoff", "second=done rename=none")
    m.forbid("DoNotReplay", "second=planned rename=sent")
    m.progress("PartialDoesNotBlockFirst", "phase=read", "first=confirmed")
    m.progress("RecheckOrBackOff", "phase=restart", "phase=end")
