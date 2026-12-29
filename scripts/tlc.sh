#!/usr/bin/env bash
# Checks the TLA+ models in docs/spec with TLC (#25 / B-23 Layer 1): every model's config must pass, and every
# deliberate bug must break the invariant it names, checked alone so no other invariant fires first.
#
#   scripts/tlc.sh          Every model, then every bug: many hours since per-point health (#103 / B-62); `handoff` alone
#                           took 2 hours at 4 workers, and `handoff-volume-faulty` did not finish in 2.5 (membership.md).
#                           It leaves out handoff-ranges, which did not finish (its bugs only run with it).
#                           It also skips passing appointed_writer and appointed_writer-members, whose full passes
#                           have not been run (appointed_writer.md); their bugs still run.
#   scripts/tlc.sh handoff-ranges   That model and its bugs; likewise appointed_writer, appointed_writer-members.
#   scripts/tlc.sh bugs     Only the bugs: about 40 minutes, mostly volume-base's previous.
#   scripts/tlc.sh relays   One model and its bugs.
#
# A model with several configs names each one model-variant.cfg (volume-handoff.cfg checks volume.tla).
#
# Needs Java 11 or later. The TLA+ tools jar (v1.8.0 from https://github.com/tlaplus/tlaplus/releases, sha256
# e1f11b75c4b5bc4478ba0ac5cb6ae28e40a01b0016bc33e0aa97da22dfdbcd7f) is checked in beside this script; set TLA2TOOLS to use another. Paths stay relative, so Windows Java works
# from Git Bash too.
set -euo pipefail
cd "$(dirname "$0")/../docs/spec"
jar="${TLA2TOOLS:-../../scripts/tla2tools.jar}"
work=../../target/tlc
rm -rf "$work" && mkdir -p "$work"

# Model, the value of its Bug constant, and the invariant or property that must catch it. TypeOK has none: it only
# catches mistakes in the model itself. handoff's single point cannot split a range, so membership checks
# DirectoryCoverage.
BUGS='
websocket_transport close-before-drain InputBeforeClose
websocket_transport release-inflight BytesRemainCharged
websocket_transport release-closing-bytes BytesRemainCharged
websocket_transport release-closing-slot PhysicalSlotsCharged
websockets accept-before-commit AcceptedRecorded
websockets forget-roster RecoveredRoster
websockets keep-attachment AttachmentLifetime
websockets reuse-id IncarnationSafe
websockets ungated OutputGated
websockets old-effects OutputGated
websockets unchecked-owner OwnerBound
websockets timeout-prune UnknownRetained
websockets retired-input RetiredInputRefused
websockets replay-input NoReplay
websockets replay-output NoReplay
websockets stale-callback OutputOrdered
websockets event-only EpochAdmission
websockets overflow-all OverflowIsolated
websockets unbounded QueueBound
websockets slow-stalls HealthyNotStalled
websockets miss-pending PendingReached
websockets output-before-101 AnsweredFirst
websockets rebind SlotKept
websockets silent-abandon EndedForgotten
websockets early-terminal EndedForgotten
websockets phantom-close ToldOnce
websockets prune-abandoned ToldOnce
websockets early-open ToldOnce
websockets-local accept-before-commit AcceptedRecorded
websockets-local forget-roster RecoveredRoster
websockets-local keep-attachment AttachmentLifetime
websockets-local ungated OutputGated
websockets-local old-effects OutputGated
websockets-local unchecked-owner OwnerBound
websockets-local timeout-prune UnknownRetained
websockets-local retired-input RetiredInputRefused
websockets-local replay-input NoReplay
websockets-local replay-output NoReplay
websockets-local slow-stalls HealthyNotStalled
websockets-local miss-pending PendingReached
websockets-local output-before-101 AnsweredFirst
websockets-local rebind SlotKept
websockets-local silent-abandon EndedForgotten
websockets-local early-terminal EndedForgotten
websockets-local phantom-close ToldOnce
websockets-local prune-abandoned ToldOnce
websockets-local early-open ToldOnce
alarms consume CommitOnly
alarms stale CurrentAlarmOnly
alarms early-fallback LateFallbackOnly
alarms released-only CrashRecoverable
alarms committed-only CrashRecoverable
alarms volatile-strikes BoundedRetry
alarms early-drop DropOnlyExhausted
alarms stale-strikes DropOnlyExhausted
queue delete-on-lease NoneLost
queue no-expiry-alarm NeverForgotten
queue dlq-delete-first NoneLost
queue return-ignored NoneLost
queue stale-report-accepted CurrentHoldsLease
workflow end-overwrites-alarm NeverForgotten
workflow clear-moved-alarm NeverForgotten
workflow take-then-record ExactlyOnce
workflow record-without-check OwnRun
workflow resume-to-running OwnRun
workflow start-while-paused NoStepWhileStopped
workflow remove-before-deciding KeepsEntry
workflow late-add-accepted NoGhost
workflow finish-unlisted-without-alarm EntryComes
workflow begin-clears-ended-alarm NeverForgotten
workflow deadline-cuts-retry NoGhost
workflow unlisted-skips-remove NoGhost
cell buffered DurableCommit
cell uncommitted CommittedApply
cell cas OrderedCAS
cell torn AtomicApply
cell lagging-answer CurrentStart
relays skip OrderedCoverage
relays lease ProtectedBootstrap
relays gc ProtectedTail
relays payload GapFreeApply
relays unfiltered GapFreeApply
relays first-key GapFreeApply
relays unconfirmed ReadyAfterConfirmation
relays report ReportedHolds
relays lost ReadyNotLost
relays untargeted ConfirmedThroughTarget
relays launder ConfirmedThroughTarget
relays fresh ConfirmedThroughTarget
relays unheard ReportedCaughtUp
relays floor ReportedCaughtUp
relays early ReportedCaughtUp
materialized torn AtomicBuffered
materialized partial AtomicDurable
materialized half AtomicBuffered
materialized ack NoLostAck
materialized crash OrderedPositions
materialized cleanup YoungEventsSurvive
materialized retry RetryProtection
materialized event PendingRetained
raft_writer buffered CommittedRecoverable
raft_writer uncommitted NoLostAck
raft_writer retry-tail ConsistentApply
raft_writer replay ConsistentApply
raft_writer regress NoRegression
raft_writer unfenced NoRegression
raft_writer progress CommittedRecoverable
raft_writer closed CommittedRecoverable
raft_writer-durable early DurableAck
raft_members-small reach NeverRemoved
raft_members-small reach NeverPromoted
raft_members-small stray NoStrayLeader
raft_members-small auto OnlyCommanded
raft_members-small min MinKept
raft_members-small early CaughtUp
raft_members-two two Agree
raft_members-four term Chosen
raft_members-four domain DomainsKept
appointed_writer-log minority SequencerComplete
appointed_writer-log any SequencerComplete
appointed_writer-log old-term CommittedKept
appointed_writer-log unfenced-append CommittedKept
appointed_writer-log truncate CommittedKept
appointed_writer-log resume CommittedKept
appointed_writer-log seal-once CanFailOver
appointed_writer-log no-cas OneSequencer
appointed_writer-log late-answer CommittedKept
appointed_writer unconfirmed FreshRead
appointed_writer unfenced NoRegression
appointed_writer regress NoRegression
appointed_writer reach NoLaterRead
appointed_writer reach NoLaterPublish
appointed_writer-members-log empty CommittedKept
appointed_writer-members-log new-only SequencerComplete
appointed_writer-members-log reach NoMovedCommit
appointed_writer-single new-only Agreement
kv_actor bulk AtomicBuffered
kv_actor torn AtomicCommitted
kv_actor ack NoLostAck
kv_actor claim AtomicCommitted
kv_actor bytes ExactQuota
kv_actor quota ExactQuota
kv_actor retry-drop RetryProtection
kv_actor retry-expiry AtomicCommitted
kv_actor retry-result RetryOriginalResult
kv_actor retry-time RetryOriginalResult
kv_actor staged-retry AtomicBuffered
kv_actor cache-regress CacheMonotonic
kv_actor cache-ttl CacheLifetime
kv_actor minimum ReadMinimum
kv_actor expired ReadVisibility
kv_actor-local bulk AtomicBuffered
kv_actor-local torn AtomicCommitted
kv_actor-local ack NoLostAck
kv_actor-local claim AtomicCommitted
kv_actor-local bytes ExactQuota
kv_actor-local quota ExactQuota
kv_actor-local retry-drop RetryProtection
kv_actor-local retry-expiry AtomicCommitted
kv_actor-local retry-result RetryOriginalResult
kv_actor-local retry-time RetryOriginalResult
kv_actor-local staged-retry AtomicBuffered
kv_actor-local cache-regress CacheMonotonic
kv_actor-local cache-ttl CacheLifetime
kv_actor-local minimum ReadMinimum
kv_actor-local expired ReadVisibility
kv_actor-overwrite bulk AtomicBuffered
kv_actor-overwrite torn AtomicCommitted
kv_actor-overwrite ack NoLostAck
kv_actor-overwrite claim AtomicCommitted
kv_actor-overwrite bytes ExactQuota
kv_actor-overwrite quota ExactQuota
kv_actor-overwrite retry-drop RetryProtection
kv_actor-overwrite retry-expiry AtomicCommitted
kv_actor-overwrite retry-result RetryOriginalResult
kv_actor-overwrite retry-time RetryOriginalResult
kv_actor-overwrite staged-retry AtomicBuffered
kv_actor-overwrite cache-regress CacheMonotonic
kv_actor-overwrite cache-ttl CacheLifetime
kv_actor-overwrite minimum ReadMinimum
kv_actor-overwrite expired ReadVisibility
kv_actor-review bulk AtomicBuffered
kv_actor-review torn AtomicCommitted
kv_actor-review ack NoLostAck
kv_actor-review claim AtomicCommitted
kv_actor-review bytes ExactQuota
kv_actor-review quota ExactQuota
kv_actor-review retry-drop RetryProtection
kv_actor-review retry-expiry AtomicCommitted
kv_actor-review retry-result RetryOriginalResult
kv_actor-review retry-time RetryOriginalResult
kv_actor-review staged-retry AtomicBuffered
kv_actor-review cache-regress CacheMonotonic
kv_actor-review cache-ttl CacheLifetime
kv_actor-review minimum ReadMinimum
kv_actor-review expired ReadVisibility
kv_actor-spread cache-regress CacheMonotonic
kv_actor-spread cache-ttl CacheLifetime
kv_actor-spread cache-copy CacheAge
kv_actor-spread minimum ReadMinimum
kv_actor-spread expired ReadVisibility
kv_actor-spread none SpreadAgree
kv_admission admin-bypass PurgeAuthorized
kv_admission tenant-bypass PurgeAuthorized
kv_admission record-first RecordOutlivesData
kv_admission revive TombstoneFinal
kv_admission stale-floor KnownDeletionFences
publisher unconditional NoLostUpdate
deploy redeploy LiveHeld
deploy unchecked LiveHeld
deploy remove LiveHeld
deploy remove DeletedFinal
deploy redeploy DeletedFinal
deploy delete-active ActiveLive
deploy activate-any ActiveLive
deploy activate-unstarted ActiveStarts
deploy none NeverActive
cron activate-deleting LiveMarker
cron clear-early NoOrphan
cron apply-any NewestWins
cron activate-unarmed ArmedBeforeActive
cron no-recheck Converges
cron stale-read HeldAsRead
cron none NeverRecreated
restart interrupt NoLostAck
restart late-op NoLostAck
restart unchecked NoOldBundle
restart fallback NoOldBundle
restart no-minimum NeverBack
restart none NeverRestarted
publisher unconditional NoRegression
publisher ahead ViewsLag
membership minority OnePublisher
membership clock ClockBound
membership gap DirectoryCoverage
membership draining NewOwnersPublished
membership drain-record NewOwnersPublished
membership early-completion DrainCompletionAfterHandoff
membership sick NoUnhealthyRouting
membership early-drop NoDropBeforeReady
membership early-removal NoEarlyRemoval
membership minority-write Freeze
membership merge-unequal NoDropBeforeReady
membership range-only NoUnhealthyRouting
service_isolation global-freeze HealthyServiceEnabled
service_isolation stale-clock ClockBound
service_isolation stale-clock NoEarlyRemoval
service_isolation cas OrderedCAS
service_isolation unreadable-write ServiceFreeze
service_isolation minority-write Freeze
handoff unready ReadyHasData
handoff view ServesHeld
handoff keep OwnedOrLeaving
handoff absent NewOwnersPublished
handoff early-drop NoDropBeforeReady
handoff any-ready KeepsHealthyHolder
handoff minority-write Freeze
handoff-ranges start-only KeepsHealthyHolder
handoff-ranges unverified DamageRefused
handoff-ranges-restart forget DamageRefused
handoff-ranges-restart unverified DamageRefused
handoff-volume early-report ReadyCopied
handoff-volume no-gen ReadyCopied
handoff-volume-split early-report ReadyCopied
handoff-volume-split no-gen ReadyCopied
handoff-volume-faulty early-report ReadyCopied
handoff-volume-faulty no-gen ReadyCopied
handoff-cdn streams-only BytesHeld
handoff-cdn vacuous BytesHeld
handoff-cdn evict-in-use BytesHeld
cdn_gc create Kept
cdn_gc create-manifest ManifestKept
cdn_gc unversioned Kept
cdn_gc no-grace Kept
cdn_gc no-refresh Kept
cdn_gc stale Kept
cdn_gc ungated Kept
cdn_gc unowned Kept
cdn_gc none Reclaims
cdn_gc none Sweeps
cdn_gc none Strands
cdn_gc none Outlasts
cdn_gc-split slow Own
cdn_gc-split one-read Own
cdn_gc-split none Deletes
cdn_idle no-ask InUse
cdn_idle silent InUse
cdn_idle forget InUse
cdn_idle refetch StaysOut
cdn_idle none Settles
follows untagged NoFalseGap
follows ahead HeldBeforeNext
follows unnumbered KnownFromFollow
merge lower GapFreeApply
merge higher GapFreeApply
merge drift OneCursor
volume-base appoint NoLostAck
volume-base previous NoLostAck
volume-base flush S3Committed
volume-handoff populating NoLostAck
volume-handoff unsealed NoLostAck
volume-wipe self-epoch NoLostAck
volume-wipe early NoLostAck
volume-wipe blank-reserved NoLostAck
volume-rewipe blank-reserved NoLostAck
volume-rewipe unblank UntouchedVotes
volume-rewipe unheld NoLostAck
volume-topology new-only NoLostAck
volume-topology new-only OneWriter
volume-topology new-only NoStaleAppend
volume-truncate learn S3Committed
volume-truncate truncate TruncatedInS3
volume-truncate skip-keep TruncatedInS3
volume-truncate skip-any TruncatedInS3
volume-kinds any-kind KindKept
volume-kinds commit-kind KindKept
volume-kinds reserve-only KindKept
volume-kinds reach NeverOther
volume-lease sticky-lease OneWriter
volume-lease unpromised-lease OneWriter
volume-lease reach NeverLapsed
volume-lease-handoff moved-lease OneWriter
volume-lease-handoff gone-proof OneWriter
volume-lease-handoff reach NeverMovedOn
volume-lease-handoff-small moved-lease OneWriter
volume-lease-handoff-small gone-proof OneWriter
volume-lease-handoff-small reach NeverMovedOn
volume-replace unconfirmed NoLostAck
volume-replace early-copy NoLostAck
volume-replace reach NeverReplaced
volume-replace-epochs unconfirmed NoLostAck
volume-replace-epochs early-copy NoLostAck
volume-replace-epochs reach NeverReplaced
volume-delete-wipe undelete DeletedNeverServes
volume-delete-handoff undelete DeletedNeverServes
volume-delete-truncate undelete DeletedNeverServes
volume-close-handoff close-copy ClosedEverywhere
volume-close-handoff close-once ClosedEverywhere
volume-close-handoff close-early ClosedNeverServes
volume-close-handoff reach NeverClosed
volume-close-wipe close-copy ClosedEverywhere
volume-close-wipe close-early ClosedNeverServes
volume-close-wipe reach NeverClosed
volume-close-replace close-copy ClosedEverywhere
volume-close-replace close-once ClosedEverywhere
volume-close-replace close-early ClosedNeverServes
volume-close-replace reach NeverClosed
volume_cold-split no-retire NoLostFlush
volume_cold-split no-cas NoLostFlush
volume_cold-split prefix-truncate NoLostFlush
volume_cold-move no-adopt Consistent
volume_cold-move prefix-truncate NoLostFlush
cells unchecked ListedLive
cells sticky ListedLive
cells unscoped ServedInTarget
cells unattributed TablesOfTarget
freshness own-head FailClosed
freshness no-age FailClosed
freshness no-rtt FailClosed
freshness no-id FailClosed
freshness head-only FailClosed
freshness reach NeverFreshAfterWrite
volume_dc no-import NoLostAck
volume_dc early-import NoLostAck
volume_dc any-move NoLostAck
volume_dc serve-moved OneWriter
volume_dc flush S3Committed
volume_dc reach NewNeverServes
volume_dc-small no-import NoLostAck
volume_dc-small early-import NoLostAck
volume_dc-small any-move NoLostAck
volume_dc-small serve-moved OneWriter
volume_dc-small flush S3Committed
volume_dc-small reach NewNeverServes
placement no-cap MovingCap
placement unfit NoReturn
placement narrow SpreadKept
placement whole NoReturn
placement-single no-cap MovingCap
placement-single unfit NoReturn
placement-single whole NoReturn
analytics-wal ack_single_slot NoLostAck
analytics-wal repaired_votes NoLostAck
analytics-wal stale_watermark NoLostCompactedRows
analytics-wal flush_uncommitted NoLostCompactedRows
analytics-wal truncate_before_register NoEarlyTruncate
analytics-wal none NeverVotesAgain
analytics-wal-epochs commit_old_epoch NoLostAck
analytics-wal-deep ack_single_slot NoLostAck
analytics-wal-deep repaired_votes NoLostAck
analytics-wal-deep stale_watermark NoLostCompactedRows
analytics-wal-deep flush_uncommitted NoLostCompactedRows
analytics-wal-deep truncate_before_register NoEarlyTruncate
analytics-wal-deep none NeverVotesAgain
analytics-regions register_one_watermark NoLostCompactedRows
analytics-catalog register_no_watermark_cas NoDuplicateFlush
analytics-catalog register_gap NoLostCompactedRows
analytics-catalog register_per_file NoLostCompactedRows
analytics-catalog register_reactivates NoDuplicateFlush
analytics-catalog compact_clobbers_late NoLostCompactedRows
analytics-catalog gc_no_grace NoReadDeletedFile
analytics-catalog none NeverCompacted
analytics-catalog none NeverRecompacted
analytics-catalog none NeverGcDeleted
analytics-catalog-deep register_no_watermark_cas NoDuplicateFlush
analytics-catalog-deep register_gap NoLostCompactedRows
analytics-catalog-deep register_per_file NoLostCompactedRows
analytics-catalog-deep register_reactivates NoDuplicateFlush
analytics-catalog-deep compact_clobbers_late NoLostCompactedRows
analytics-catalog-deep gc_no_grace NoReadDeletedFile
analytics-catalog-deep none NeverCompacted
analytics-catalog-deep none NeverRecompacted
analytics-catalog-deep none NeverGcDeleted
analytics ack_single_slot NoLostAck
analytics stale_watermark NoLostCompactedRows
analytics flush_uncommitted NoLostCompactedRows
analytics register_no_watermark_cas NoDuplicateFlush
analytics register_one_watermark NoLostCompactedRows
analytics truncate_before_register NoEarlyTruncate
analytics compact_clobbers_late NoLostCompactedRows
analytics gc_no_grace NoReadDeletedFile
analytics none NeverCompacted
analytics none NeverRecompacted
analytics none NeverGcDeleted
'

tlc() {
    local name="$1" config="$2" model="${3%%-*}"
    # TLC_WORKERS and TLC_HEAP override the defaults; progress goes to $work/$name.log while TLC runs.
    mkdir -p "$work"
    java -Xmx"${TLC_HEAP:-4g}" -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers "${TLC_WORKERS:-2}" -noGenerateSpecTE \
        -metadir "$work/$name" -config "$config" "$model.tla" 2>&1 | tee "$work/$name.log"
}

failed=0
pass() {
    local model="$1" started=$SECONDS out
    out="$(tlc "$model" "$model.cfg" "$model" || true)"
    if grep -q "No error has been found" <<< "$out"; then
        echo "PASS $model: $(grep -m1 "distinct states found, 0 states left on queue" <<< "$out")" \
            "depth $(sed -n 's/.*depth of the complete state graph search is \([0-9]*\).*/\1/p' <<< "$out")" \
            "($((SECONDS - started)) s)"
    else
        echo "FAIL $model"
        grep -E "Error|violated" <<< "$out" | head -5
        failed=1
    fi
}

bug() {
    local model="$1" value="$2" invariant="$3" kind config out
    kind="$(grep -E "^(INVARIANTS|PROPERTIES) .*\b$invariant\b" "$model.cfg" | cut -d' ' -f1 || true)"
    # A reachability check is not among the model's invariants: it is an invariant TLC must find violated.
    kind="${kind:-INVARIANTS}"
    config="$work/$model-$value-$invariant.cfg"
    sed -e "s/Bug = \"none\"/Bug = \"$value\"/" -e '/^INVARIANTS /d' -e '/^PROPERTIES /d' "$model.cfg" > "$config"
    echo "$kind $invariant" >> "$config"
    out="$(tlc "$model-$value-$invariant" "$config" "$model" || true)"
    if grep -qE "(Invariant|property) $invariant (is|was) violated" <<< "$out"; then
        echo "PASS $model Bug=$value breaks $invariant"
    else
        echo "FAIL $model Bug=$value did not break $invariant"
        grep -E "Error|violated|distinct states found" <<< "$out" | head -5
        failed=1
    fi
}

models="websocket_transport websockets websockets-local alarms queue workflow relays cells freshness follows merge materialized raft_writer raft_writer-durable raft_writer-small raft_members raft_members-small raft_members-two raft_members-four appointed_writer appointed_writer-small appointed_writer-log appointed_writer-members appointed_writer-members-log appointed_writer-single kv_actor kv_actor-local kv_actor-overwrite kv_actor-review kv_actor-spread kv_admission publisher deploy cron restart membership service_isolation handoff handoff-ranges-restart handoff-volume handoff-volume-faulty handoff-cdn cdn_gc cdn_gc-split cdn_idle cell volume-base volume-handoff volume-wipe volume-rewipe volume-topology volume-truncate volume-kinds volume-lease volume-lease-handoff volume-lease-handoff-small volume-replace volume-replace-epochs volume-delete-wipe volume-delete-handoff volume-delete-truncate volume-close-handoff volume-close-wipe volume-close-replace volume_cold-split volume_cold-move volume_dc volume_dc-small placement placement-single analytics-wal analytics-wal-epochs analytics-wal-deep analytics-regions analytics-catalog analytics-catalog-deep analytics"
slow="appointed_writer appointed_writer-members analytics-catalog-deep analytics"
case "${1:-}" in
    bugs) ;;
    "") for model in $models; do [[ " $slow " == *" $model "* ]] || pass "$model"; done ;;
    *) models="$1"; pass "$1" ;;
esac
while read -r model value invariant; do
    [ -n "$model" ] && [[ " $models " == *" $model "* ]] && bug "$model" "$value" "$invariant"
done <<< "$BUGS"
exit "$failed"
