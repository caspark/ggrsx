#!/usr/bin/env bash
# Lean-only checks of the admission model. Requires the pinned Lean and Std.
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export LEAN_PATH="$work"
lean --version | grep -F 'version 4.35.0,'
for module in Trace Explore Lifetime Causal Participation Credit Cut Handover Seed Commit Overlap Assignment Replay Entry JoinTrace Joining Returning Concurrent Zero Boundary; do
    lean -DwarningAsError=true -o "$work/$module.olean" "$module.lean" | tee -a "$work/proofs"
done

for theorem in Lifetime.{initial,preserves,isolation,current,staleWork,overlapCollision} \
    Causal.{start,flip,preserves,coverage,live,repair,donation,renew,unresolved,fill,bootstrap,emptyPair} \
    Participation.{actual,initial,extend,preserves,agreement,stable,missing,absence} \
    Cut.bridge Credit.{initial,preserves,frozen,catchUp}; do
    grep -Fxq -e "'$theorem' does not depend on any axioms" \
        -e "'$theorem' depends on axioms: [propext, Classical.choice, Quot.sound]" \
        -e "'$theorem' depends on axioms: [propext, Quot.sound]" "$work/proofs" || {
        echo "Missing proof or unexpected dependency: $theorem" >&2; exit 1;
    }
done

lean -DwarningAsError=true --run Admission.lean | tee "$work/search"
for checked in '144 intersections;' '24640 lead/prefix budgets:' '126 snapshot projections;' \
    'churn: 342 states, 731 edges' 'handover: 4343 states, 8563 edges' \
    'preparation: 158 states, 324 edges' 'overlap: 1492 states, 6584 edges' \
    'solo: 288 queued groups; expired at 1225, pinning until Stop overflows at 1511' \
    'assignment delay=0: 810 states, 1591 edges' 'assignment delay=1: 1814 states, 3885 edges' \
    'commit: 25140 states, 66546 edges, 396 terminal' 'commit: partial upload retained:' \
    'commit: repair and Commit before marker:' 'commit: B donates after marker:' \
    'Admission.Fault.noticeOrigin: caught gameplay before marker:' \
    'Admission.Fault.skipRepair: caught incomplete download:' \
    'Admission.Fault.waitForDecision: caught frozen wait:' 'Admission.Fault.skipUpload: caught missed D:' \
    'commit: lost with marker in flight:' 'late decision:' \
    'Replay.Fault.skipEmpty: caught missed correction:' 'Entry.Fault.retry: caught duplicate sample:' \
    'Checked admission projections'; do
    grep -Fq "$checked" "$work/search" || { echo "Missing: $checked" >&2; exit 1; }
done
for g in 0 1; do
    for pad in 0 1; do
        for records in 0 1 2; do
            for p in 0 2; do
                grep -Eq "^replay $g/$pad/$records P=$p: [0-9]+ states, [0-9]+ edges, 1 terminal$" "$work/search"
            done
        done
    done
done
for args in 'p=0 target=0' 'p=0 target=2' 'p=1 target=1' 'p=2 target=0'; do
    grep -Fxq "entry $args P=0: 258 states, 739 edges, 1 terminal" "$work/search"
    grep -Fxq "entry $args P=2: 796 states, 2611 edges, 1 terminal" "$work/search"
done
# The explorer has already required the specific error for every mutation.
# Catch an accidentally omitted campaign or duplicate mutant name as well.
[[ $(awk '/: caught / {seen[$1]=1} END {print length(seen)}' "$work/search") == 60 ]] || {
    echo 'Incomplete admission controls' >&2; exit 1;
}

# Optional destination lets check.sh replay exactly the schedules checked here.
lean -DwarningAsError=true --run Joins.lean "${1:-$work/joins}" "${2:-1}" | tee "$work/join-search"
for checked in 'zero expiry=false: 18 states, 27 edges, 1 terminal' \
    'zero expiry=true: 30 states, 47 edges, 2 terminal' 'Checked admission schedules'; do
    grep -Fxq "$checked" "$work/join-search" || { echo "Missing: $checked" >&2; exit 1; }
done
for fault in requireUnknown waitMarker publishZero erase; do
    grep -Fq "Zero.Fault.$fault: caught " "$work/join-search"
done

# Current, per-source receipts and challenge arrival can race on separate
# physical links. Keep the prior admission manifest separate from these.
lean -DwarningAsError=true --run Trial.lean "${3:-$work/trials}" | tee "$work/trial-search"
grep -Fxq 'trial packets=1: 30 physical orders' "$work/trial-search"
grep -Fxq 'trial packets=2: 210 physical orders' "$work/trial-search"
grep -Fxq 'Checked overlapping replay checksum and trial receipt' "$work/trial-search"
