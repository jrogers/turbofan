#!/usr/bin/env bash
# Checks that what raft/ does is what Raft.tla allows: records runs of its nodes under faults
# (crates/turbofan/tests/trace.rs), and has TLC follow each with the spec (crates/turbofan/tla/MCTrace.tla).
# Needs Java, as scripts/tla.sh does. Run it after changing raft/ or the spec; CI doesn't.
#   scripts/trace.sh [seeds] [base]    # 50 seeds, from 0
# A run the spec doesn't allow fails, naming its seed and the step it stopped at:
# `scripts/trace.sh 1 <seed>` replays it.
set -euo pipefail
cd "$(dirname "$0")/.."
seeds=${1:-50} base=${2:-0}
jar=$(scripts/tla.sh --jar)
out=$PWD/target/tla/trace
rm -rf "$out"
mkdir -p "$out"
# A TLC for each few seeds, several at once. One worker each: MCTrace.tla counts the steps followed
# in TLC's registers, each worker's own.
jobs=4
follow() {
    local dir=$1
    cp crates/turbofan/tla/{Raft,MCTrace}.tla crates/turbofan/tla/MCTrace.cfg "$dir"
    (cd "$dir" && java -Xmx2g -XX:+UseSerialGC -Djava.io.tmpdir="$dir" -cp "$jar" tlc2.TLC -workers 1 -deadlock \
        -cleanup -metadir "$dir/states" -config MCTrace.cfg MCTrace.tla) >"$dir/tlc.log" 2>&1
}
[[ $seeds -ge $jobs ]] || jobs=$seeds
pids=()
for ((job = 0; job < jobs; job++)); do
    from=$((base + seeds * job / jobs)) to=$((base + seeds * (job + 1) / jobs))
    dir=$out/$from
    mkdir "$dir"
    TRACE_SEEDS=$((to - from)) TRACE_BASE=$from TRACE_OUT=$dir/RaftRuns.tla \
        cargo test -p turbofan --test trace --quiet -- --nocapture | grep Reached
    follow "$dir" &
    pids+=($!)
done
status=0
for pid in "${pids[@]}"; do
    wait "$pid" || status=1
done
if [[ $status != 0 ]]; then
    for log in "$out"/*/tlc.log; do
        grep -q 'No error has been found' "$log" || { grep -v '^<<"followed"' "$log" | head -60; echo "TLC failed: $log"; }
    done >&2
    exit 1
fi
# Each run's last step followed, of how many it has.
cat "$out"/*/tlc.log | awk -F'[<>, ]+' -v seeds="$seeds" -v base="$base" '
    /^<<"followed"/ { if ($4 > at[$3]) at[$3] = $4; of[$3] = $5 }
    END {
        for (seed = base; seed < base + seeds; seed++) {
            steps += at[seed]
            if (!(seed in at) || at[seed] != of[seed]) {
                printf "seed %d: the spec does not allow step %d of %s\n", seed, at[seed] + 1, of[seed]
                failed++
            }
        }
        if (failed) print "scripts/trace.sh 1 <seed> replays one: its steps are in target/tla/trace/<seed>/RaftRuns.tla"
        printf "%d of %d runs followed, %d steps\n", seeds - failed, seeds, steps
        exit failed > 0
    }'
