#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export LEAN_PATH="$work"

case "${1:-short}" in
    short) export GGRSX_DEPTH=1; paths=15018; joins=254; graph='2934 game states, 11389 transitions, 3550 final corrections' ;;
    long) export GGRSX_DEPTH=2; paths=573749; joins=532; graph='108240 game states, 542534 transitions, 31136 final corrections' ;;
    *) echo 'usage: bash verification/check.sh [short|long]' >&2; exit 1 ;;
esac
lean --version | grep -F 'version 4.35.0,'
for module in Model Window Recovery Trace Split Directed Departure; do
    lean -DwarningAsError=true -o "$work/$module.olean" "$module.lean" | tee -a "$work/proofs"
done
for theorem in View.preserves View.runSafe View.stableHistory View.agrees View.agreement \
    Window.decodeSuffix Window.initial Window.preserves Window.retained Window.unacked \
    Recovery.initial Recovery.preserves Recovery.complete Recovery.outstanding \
    Recovery.voluntary Recovery.irrevocable; do
    grep -Fxq -e "'$theorem' depends on axioms: [propext, Classical.choice, Quot.sound]" \
        -e "'$theorem' depends on axioms: [propext, Quot.sound]" \
        -e "'$theorem' depends on axioms: [propext]" "$work/proofs" || {
        echo "Missing proof or unexpected dependency: $theorem" >&2; exit 1;
    }
done
lean -DwarningAsError=true --run Search.lean "$work/traces" "$GGRSX_DEPTH" | tee "$work/search"
for checked in \
    'Checked press and departure controls' \
    'removal: 1236 states, 2363 edges' \
    'voluntary: 360 states, 752 edges' \
    'blocked report: FIFO deadlock: loseB D/C.stop B/C.stop' \
    'blocked report: 1126 states, 2083 edges' \
    'rejected late input after removal at zero' \
    'pair: 585 states, 768 edges' \
    'discard held ACK: 735 states, 956 edges' \
    'worker P=0: 182 states, 454 edges' \
    'worker P=1: 410 states, 1098 edges' \
    'worker P=8: 690 states, 1926 edges' \
    "$graph" 'Checked game edges and service continuations' 'Checked directed schedules'; do
    grep -Fxq "$checked" "$work/search" || { echo "Missing: $checked" >&2; exit 1; }
done

bash admission.sh "$work/joins" "$GGRSX_DEPTH"
cd ..
export GGRSX_ADMISSIONS="$work/joins"
export GGRSX_TRACES="$work/traces"
cargo nextest run --test model --no-capture 2>&1 | tee "$work/results"
grep -Fq "Compared $paths distinct paths" "$work/results"
grep -Fq "Compared $joins distinct paths" "$work/results"
unset GGRSX_ADMISSIONS

# An unrelated failure (including the manifest check on a deliberately
# short file) must not count as rejection.
reject() {
    printf '%s\n' "$3" > "$work/traces"
    if cargo nextest run --test model --no-capture > "$work/negative" 2>&1; then
        echo "Accepted $1" >&2
        exit 1
    fi
    if ! grep -Fq "unexpected observations on path $2" "$work/negative"; then
        tail -50 "$work/negative" >&2
        exit 1
    fi
    echo "Rejected $1"
}

reject 'premature confirmation' 'wrong at action 2 (view:0)' \
    'wrong 0:1200:0:0/1/0:1/1/0 ask:0:1 view:0 | 1 1:0:1:0:0:1,:0=1,1=0,;:'
reject 'missing early departure' 'late at action 4 (drain:0)' \
    'late 0:1200:0:0/0/0:1/0/0:2/0/0 leave:2 take:2:0 receive:2:0 drain:0 | leave:0 facts:'

reject 'admission at an invalid lead plus prefix' 'span at action 1 (prepare:0:7:200:60:20)' \
    'span 0:1200:0:0/8/0!64 prepare:0:7:200:60:20 route:0:7 | seed:0 Preparing'
