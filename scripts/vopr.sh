#!/usr/bin/env bash
# Runs the VOPR simulation (#25 / B-23) on Linux or WSL. madsim does not build on Windows, and CI does not run this.
#
#   scripts/vopr.sh quick                        Runs the retained seeds and deliberate bugs: seconds, before every change.
#   scripts/vopr.sh sweep 500 [first] [jobs]     Runs seeds (default min(nproc, 4) jobs) and lists failures: minutes, before merging.
#   scripts/vopr.sh soak 3600 8 [first] [jobs]   Runs 8 seeds for 3600 simulated seconds each, for what only shows over time.
#   scripts/vopr.sh replay 42 [more seeds]       Runs each seed in two processes and requires the same result, failures included.
#   scripts/vopr.sh watch [branch]               Forever: tests the branch's latest commit with fresh seeds and writes failure reports.
#
# BEDROCK_VOPR_FAULTS=storage,rpc restricts the fault classes. BEDROCK_VOPR_SECONDS sets the simulated run length; a seed
# only reproduces at the commit and length it ran with. VOPR_TIMEOUT caps one seed in wall-clock seconds, 0 for no limit.
# VOPR_JOBS overrides the default parallelism cap (min(nproc, 4)).
# Each failing seed is rerun with logs and a stack trace, and a report goes to VOPR_REPORTS, by default ~/bedrock-vopr/reports
# (written only on failure and bounded to VOPR_MAX_REPORTS, default 20, 0 for no limit).
# Each command builds what it runs. soak and watch use the `sim` profile, whose link-time optimisation runs seeds about 16%
# faster but takes about a minute longer to build; the rest use `release`. VOPR_PROFILE overrides the choice. Builds go to
# CARGO_TARGET_DIR, by default ~/bedrock-vopr-target-<checkout folder>: off the Windows drive, apart from normal builds,
# and never shared between checkouts, which would link another checkout's crates (AGENTS.md "Builds and disk hygiene").
set -euo pipefail

cd "$(dirname "$0")/.."
export RUSTFLAGS="--cfg madsim" RUSTDOCFLAGS="--cfg madsim"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HOME/bedrock-vopr-target-$(basename "$PWD")}"
export VOPR_REPORTS="${VOPR_REPORTS:-$HOME/bedrock-vopr/reports}"

_vopr_logs=""
_vopr_again=""
cleanup() {
    if [ -n "$_vopr_again" ]; then
        rm -f "$_vopr_again"
        _vopr_again=""
    fi
    if [ -n "$_vopr_logs" ]; then
        rm -rf "$_vopr_logs"
        _vopr_logs=""
    fi
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

default_jobs() {
    local n
    n="$(nproc 2>/dev/null || echo 4)"
    if [ "$n" -gt 4 ]; then echo 4; else echo "$n"; fi
}

binary() {
    CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-$(default_jobs)}" \
        cargo test --profile "${VOPR_PROFILE:-release}" -p bedrock-sim --test vopr --no-run 2>&1 |
        sed -n 's/.*Executable .*(\(.*\))$/\1/p'
}

# Prints one seed's output; fails if the seed did.
run_seed() {
    BEDROCK_VOPR_SEED="$2" timeout "${VOPR_TIMEOUT:-300}" \
        "$1" --exact seeds_hold_every_invariant --nocapture 2>&1
}

# What a run must reproduce: its trace, or the violation or panic that ended it. Thread ids differ between processes.
result() {
    grep -E -A1 '^VOPR |panicked at' | grep -vE '^(--|note:|test |$)' | sed -E 's/\([0-9]+\)//; s/^.*panicked at/panicked at/'
}

# Keeps at most VOPR_MAX_REPORTS (default 20) newest *.md failure reports in VOPR_REPORTS; 0 disables pruning.
prune_reports() {
    local max="${VOPR_MAX_REPORTS:-20}" count=0 file
    [ "$max" -gt 0 ] 2>/dev/null || return 0
    while IFS= read -r file; do
        [ -n "$file" ] || continue
        count=$((count + 1))
        if [ "$count" -gt "$max" ]; then
            rm -f "$file"
        fi
    done < <(find "$VOPR_REPORTS" -maxdepth 1 -type f -name '*.md' -printf '%T@ %p\n' 2>/dev/null | LC_ALL=C sort -rn | cut -d' ' -f2-)
}

# Reruns a failing seed with logs and a stack trace, and records whether it reproduced.
report() {
    local test="$1" seed="$2" log="$3" again verdict file
    mkdir -p "$VOPR_REPORTS"
    file="$VOPR_REPORTS/$(git rev-parse --short HEAD)-$seed.md"
    again="$(mktemp)"
    _vopr_again="$again"
    RUST_BACKTRACE=1 RUST_LOG=bedrock_lib=info run_seed "$test" "$seed" > "$again" || true
    if [ "$(result < "$log")" = "$(result < "$again")" ]; then verdict=yes; else verdict=NO; fi
    {
        echo "# Seed $seed failed"
        echo
        echo "- $(commit)"
        echo "- Seconds: ${BEDROCK_VOPR_SECONDS:-60}"
        echo "- Faults: ${BEDROCK_VOPR_FAULTS:-all}"
        echo "- Reproduced with logs on: $verdict"
        echo "- $(grep -m1 '^Replay:' "$log" || echo "Replay: scripts/vopr.sh replay $seed")"
        echo
        echo '## Failure'
        echo '```'
        result < "$log"
        echo '```'
        echo '## Stack trace and final state'
        echo '```'
        sed 's/\x1b\[[0-9;]*m//g' "$again" | grep -vE '^\S+ +(INFO|WARN|ERROR|DEBUG) ' | tail -120
        echo '```'
        echo '## Last log lines'
        echo '```'
        sed 's/\x1b\[[0-9;]*m//g' "$again" | grep -E '^\S+ +(WARN|ERROR) ' | tail -40
        echo '```'
    } > "$file"
    rm -f "$again"
    _vopr_again=""
    prune_reports
    echo "  Report: $file"
}

commit() {
    local dirty=""
    git diff --quiet HEAD -- || dirty=" (with uncommitted changes)"
    echo "commit $(git rev-parse HEAD)$dirty"
}

sweep() {
    local count="$1" first="${2:-1}" jobs="${3:-${VOPR_JOBS:-$(default_jobs)}}" test logs started seconds failures status=0
    test="$(binary)"
    logs="$(mktemp -d)"
    _vopr_logs="$logs"
    started="$SECONDS"
    echo "Logs (removed on exit): $logs"
    export -f run_seed
    seq "$first" "$((first + count - 1))" | xargs -P "$jobs" -I{} bash -c \
        'run_seed "$1" "$2" > "$3/$2.log" || touch "$3/$2.failed"' _ "$test" {} "$logs" || status=$?
    seconds="$((SECONDS - started))"
    failures="$(find "$logs" -name '*.failed' | wc -l)"
    commit
    (grep -hs '^VOPR seed' "$logs"/*.log || true) | sed 's/.*simulated=//' | awk -v seeds="$count" -v wall="$seconds" '
        /ms$/ { s += $0 / 1000; next }
        { s += $0 }
        END { printf "%d seeds in %d s, %d simulated seconds across the seeds that passed\n", seeds, wall, s }'
    (grep -hs '^VOPR seed' "$logs"/*.log || true) | (grep -oE '[A-Z][A-Za-z]+: [0-9]+' || true) | awk -F': ' '
        { n[$1] += $2 }
        END { for (class in n) printf "  %s: %d injected\n", class, n[class] }' | sort
    for failed in "$logs"/*.failed; do
        [ -e "$failed" ] || continue
        seed="$(basename "$failed" .failed)"
        echo "seed $seed FAILED: $(grep -m1 -E '^seed [0-9]+ broke' "$logs/$seed.log" || grep -m1 -A1 'panicked at' "$logs/$seed.log" || echo 'timed out or crashed')"
        echo "  $(grep -m1 '^Replay:' "$logs/$seed.log" || echo "Replay: scripts/vopr.sh replay $seed")"
        report "$test" "$seed" "$logs/$seed.log"
    done
    cleanup
    [ "$failures" -eq 0 ] || status=1
    return "$status"
}

replay() {
    local test first second status=0
    test="$(binary)"
    commit
    for seed in "$@"; do
        first="$(run_seed "$test" "$seed" | result || true)"
        second="$(run_seed "$test" "$seed" | result || true)"
        if [ -n "$first" ] && [ "$first" = "$second" ]; then
            echo "$first"
        else
            status=1
            echo "seed $seed did not replay:"
            echo "  first:  ${first:-no result}"
            echo "  second: ${second:-no result}"
        fi
    done
    return "$status"
}

# A dedicated clone, so it never touches a working checkout.
watch() {
    local branch="${1:-main}" url home first jobs
    url="$(git remote get-url origin)"
    home="${VOPR_WATCH_DIR:-$HOME/bedrock-vopr}"
    mkdir -p "$home"
    [ -d "$home/repo" ] || git clone -q "$url" "$home/repo"
    jobs="${VOPR_JOBS:-$(default_jobs)}"
    export VOPR_REPORTS="$home/reports" CARGO_TARGET_DIR="$home/target" VOPR_PROFILE="${VOPR_PROFILE:-sim}"
    while true; do
        git -C "$home/repo" fetch -q origin "$branch"
        git -C "$home/repo" checkout -q --detach FETCH_HEAD
        first="$(shuf -i 1-4000000000 -n 1)"
        bash "$home/repo/scripts/vopr.sh" sweep "${VOPR_WATCH_SEEDS:-500}" "$first" "$jobs" || true
        bash "$home/repo/scripts/vopr.sh" soak "${VOPR_WATCH_SECONDS:-3600}" "$jobs" "$first" "$jobs" || true
    done
}

case "${1:-}" in
    quick) "$(binary)" ;;
    watch) shift; watch "$@" ;;
    sweep) shift; sweep "$@" ;;
    soak)
        export BEDROCK_VOPR_SECONDS="$2" VOPR_TIMEOUT="${VOPR_TIMEOUT:-0}" VOPR_PROFILE="${VOPR_PROFILE:-sim}"
        shift 2
        sweep "$@"
        ;;
    replay) shift; replay "$@" ;;
    *) sed -n '2,14p' "$0"; exit 2 ;;
esac
