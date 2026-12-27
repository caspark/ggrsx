#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export LEAN_PATH="$work"

lean --version | grep -F 'version 4.35.0,'
lean -DwarningAsError=true -o "$work/Model.olean" Model.lean | tee "$work/proofs"
for theorem in preserves runSafe stableHistory; do
    grep -Fxq "'View.$theorem' depends on axioms: [propext, Classical.choice, Quot.sound]" "$work/proofs"
done
lean -DwarningAsError=true -o "$work/Trace.olean" Trace.lean
lean -DwarningAsError=true -o "$work/Window.olean" Window.lean | tee "$work/window"
for theorem in valid retained; do
    grep -Fxq "'Window.$theorem' depends on axioms: [propext, Classical.choice, Quot.sound]" "$work/window"
done
grep -Fxq "'Window.decodeSuffix' depends on axioms: [propext, Quot.sound]" "$work/window"
lean -DwarningAsError=true -o "$work/Recovery.olean" Recovery.lean
lean -DwarningAsError=true -o "$work/Plans.olean" Plans.lean | tee "$work/plans"
grep -Fxq "'Plan.stable' depends on axioms: [propext, Classical.choice, Quot.sound]" "$work/plans"
lean -DwarningAsError=true --run Search.lean "$work/traces" | tee "$work/search"
for checked in \
    'valid and invalid press and departure controls' \
    'all voting edges and three witnesses' \
    'all recovery edges and six witnesses' \
    'all game edges, service continuations and seven witnesses'; do
    grep -Fxq "Checked $checked" "$work/search" || { echo "Missing: $checked" >&2; exit 1; }
done

cd ..
export GGRSX_TRACES="$work/traces"
cargo nextest run --test model --no-capture 2>&1 | tee "$work/results"
grep -Fq 'Compared 335137 distinct paths (335118 distinct scripts)' "$work/results"

# A's first step guesses both missing presses. Claim that A confirmed it.
# A compiler failure or missing test must not count as a rejected observation.
printf '%s\n' 'a 0:1200:0:0/1/0:1/1/0:2/8/0 ask:0:1 view:0 | 1:0:1:0:0:0:0=1,1=0,2=0,;:' > "$work/traces"
if cargo nextest run --test model --no-capture > "$work/negative" 2>&1; then
    echo 'Accepted premature confirmation' >&2
    exit 1
fi
if ! grep -Fq 'unexpected observations on path a at action 2 (view:0)' "$work/negative"; then
    tail -50 "$work/negative" >&2
    exit 1
fi
echo 'Rejected premature confirmation on path a'
