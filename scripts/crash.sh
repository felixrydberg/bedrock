#!/usr/bin/env bash
# Runs the real-binary crash and fault checks (#25 / B-23 Layer 3) on Linux or WSL: the release binaries, RocksDB
# and SeaweedFS as S3, killed and checked by tests/crash.
#
#   scripts/crash.sh run          One run of BEDROCK_CRASH_SECONDS (default 60) of faults, then convergence and checks.
#   scripts/crash.sh sweep 10     Ten runs with consecutive seeds; lists the failures.
#   scripts/crash.sh volume       Kills real bedrock-volume slots at every append delivery boundary (#124 / S-16).
#   scripts/crash.sh operations   Scale out, an operator drain and removal, and a rolling restart under writes (#104).
#   scripts/crash.sh cdn          The CDN end to end in two regions: publish, retrieval, kills and cache damage (#84).
#   scripts/crash.sh deploy       Deploys served in two regions through rollback, delete and kills (#100); needs workerd
#                                 (BEDROCK_WORKERD, else on PATH).
#   scripts/crash.sh kv           Customer KV through real Compute, Gateway, volume and KV nodes under kills (#61).
#                                 Its kills are its scenario, so it ignores BEDROCK_CRASH_FAULTS.
#
# BEDROCK_CRASH_SEED picks the workload and faults; a run is not deterministic, so a failing seed may not repeat.
# BEDROCK_CRASH_FAULTS=none runs without faults; BEDROCK_CRASH_LOG sets the processes' RUST_LOG (default info). Each
# run's configs, data and logs stay in BEDROCK_CRASH_DIR, by default /tmp/bedrock-crash-<seed> (removed on pass unless
# KEEP_CRASH_DIRS=1; failure dirs this script retained are capped at CRASH_MAX_DIRS, default 10, 0 disables pruning), with
# faults.log for run and sweep. Needs Docker for SeaweedFS (container bedrock-crash-s3; one this run started is removed on
# exit unless CRASH_KEEP_S3=1).
# Builds cap parallelism at CARGO_BUILD_JOBS (default 4) and go to CARGO_TARGET_DIR, by default
# ~/bedrock-crash-target-<checkout folder>, never shared between checkouts.
set -euo pipefail

cd "$(dirname "$0")/.."
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HOME/bedrock-crash-target-$(basename "$PWD")}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}"
export BEDROCK_CRASH_BINS="$CARGO_TARGET_DIR/release"

_crash_s3=0
cleanup() {
    if [ "$_crash_s3" -eq 1 ] && [ "${CRASH_KEEP_S3:-0}" != "1" ]; then
        docker rm -f bedrock-crash-s3 >/dev/null 2>&1 || true
        _crash_s3=0
    fi
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

build() {
    cargo build --release -p bedrock-api -p bedrock-relay -p bedrock-quicksilver -p bedrock-kv -p bedrock-cdn -p bedrock-volume \
        -p bedrock-gateway -p bedrock-compute || return
    cargo test --color never --release -p bedrock-crash --test crash --no-run 2>&1 | tee /dev/stderr | sed -n 's/.*Executable .*(\(.*\))$/\1/p'
}

s3() {
    if ! docker inspect -f '{{.State.Running}}' bedrock-crash-s3 2>/dev/null | grep -q true; then
        _crash_s3=1
        docker rm -f bedrock-crash-s3 >/dev/null 2>&1 || true
        docker run -d --name bedrock-crash-s3 -p 8333:8333 chrislusf/seaweedfs:4.01 server -s3 -dir=/data > /dev/null
    fi
    for _ in $(seq 1 60); do
        curl -s -o /dev/null http://127.0.0.1:8333/ && return 0
        sleep 1
    done
    echo "SeaweedFS did not start on :8333" >&2
    return 1
}

# Removes the workerd directory a run directory records, only if it is one the harness makes (/tmp/bw-<seed>-<pid>)
# and this user's.
remove_workerd_dir() {
    local marker="$1/workerd-dir" dir
    [ -f "$marker" ] && [ -O "$marker" ] || return 0
    dir="$(cat "$marker")"
    if [[ "$dir" =~ ^/tmp/bw-[0-9]+-[0-9]+$ ]] && [ -d "$dir" ] && [ ! -L "$dir" ] && [ -O "$dir" ]; then
        rm -rf "$dir"
    fi
}

# Keeps at most CRASH_MAX_DIRS (default 10) newest failure dirs this script retained in TMPDIR (those holding
# .crash-failed); 0 disables pruning. Dirs kept with KEEP_CRASH_DIRS=1 are never marked, so never pruned.
prune_crash_dirs() {
    local max="${CRASH_MAX_DIRS:-10}" count=0 dir
    [ "$max" -gt 0 ] 2>/dev/null || return 0
    while IFS= read -r dir; do
        [ -n "$dir" ] || continue
        count=$((count + 1))
        if [ "$count" -gt "$max" ]; then
            remove_workerd_dir "$dir"
            rm -rf "$dir"
        fi
    done < <(find "${TMPDIR:-/tmp}" -mindepth 2 -maxdepth 2 -path '*/bedrock-crash-*/.crash-failed' -printf '%T@ %h\n' 2>/dev/null | LC_ALL=C sort -rn | cut -d' ' -f2-)
}

run_test() {
    local test_bin="$1" test_name="$2" pattern="$3"
    local seed="${BEDROCK_CRASH_SEED:-$(date +%s)}" status=0
    local run_dir="${TMPDIR:-/tmp}/bedrock-crash-$seed"
    BEDROCK_CRASH_SEED="$seed" "$test_bin" --ignored --exact "$test_name" --nocapture 2>&1 |
        grep -E "$pattern" || status=$?
    if [ "${KEEP_CRASH_DIRS:-0}" != "1" ] && [ -z "${BEDROCK_CRASH_DIR:-}" ]; then
        if [ "$status" -eq 0 ]; then
            # This run's workerd directories and logs (#100 / B-52), short and so under /tmp, recorded in its directory.
            remove_workerd_dir "$run_dir"
            rm -rf "$run_dir"
        else
            touch "${TMPDIR:-/tmp}/bedrock-crash-$seed/.crash-failed" 2>/dev/null || true
            prune_crash_dirs
        fi
    fi
    return "$status"
}

case "${1:-}" in
    volume)
        test="$(build | tail -1)"
        s3
        run_test "$test" volume_slots_keep_every_acknowledged_commit_across_kills '^CRASH |broke|Logs|Rerun|panicked'
        ;;
    operations)
        test="$(build | tail -1)"
        s3
        run_test "$test" operations_keep_every_invariant '^CRASH |broke|Logs|Rerun|panicked'
        ;;
    cdn)
        test="$(build | tail -1)"
        s3
        run_test "$test" cdn_scenarios_pass_in_two_regions '^CRASH |broke|Logs|Rerun|panicked'
        ;;
    deploy)
        test="$(build | tail -1)"
        s3
        run_test "$test" deploy_scenarios_pass_in_two_regions '^CRASH |broke|Logs|Rerun|panicked'
        ;;
    kv)
        test="$(build | tail -1)"
        s3
        run_test "$test" kv_serves_every_acknowledged_write_across_kills '^CRASH |broke|Logs|Rerun|panicked'
        ;;
    run)
        test="$(build | tail -1)"
        s3
        run_test "$test" real_binaries_hold_every_invariant '^CRASH |broke|Faults and logs|Rerun|panicked'
        ;;
    sweep)
        test="$(build | tail -1)"
        s3
        first="${3:-$(date +%s)}"
        failed=0
        for seed in $(seq "$first" "$((first + $2 - 1))"); do
            BEDROCK_CRASH_SEED="$seed" run_test "$test" real_binaries_hold_every_invariant '^CRASH |broke|Faults and logs|Rerun|panicked' || failed=$((failed + 1))
        done
        echo "$2 runs, $failed failed"
        [ "$failed" -eq 0 ]
        ;;
    *) sed -n '2,20p' "$0"; exit 2 ;;
esac
