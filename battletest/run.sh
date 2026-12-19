#!/usr/bin/env bash
# One command for the whole harness.
#
#   ./run.sh              everything except the long fuzz and the known-slow pass
#   ./run.sh fuzz         fuzz targets only, BATTLETEST_FUZZ_SECS controls the budget
#   ./run.sh group <name> one module: deadlock pipeline memory slowreader
#                         smuggling headers limits tls emfile fuzz
#
# Nothing here touches the benchmark VM. Keep cargo at -j2 so a parallel
# build storm does not land on anyone else's measurements.

set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CORE="$HERE/.."
export CARGO_INCREMENTAL=0
JOBS="${BATTLETEST_JOBS:-2}"
THREADS="${BATTLETEST_TEST_THREADS:-2}"

cd "$CORE" || exit 1

build() {
  echo "== building"
  # One build, not two: the log is kept so the errors can be shown without
  # paying for a second compile.
  local log="${TMPDIR:-/tmp}/battletest-build.$$"
  if ! cargo build -j "$JOBS" --example battletest_server --tests > "$log" 2>&1; then
    echo "BUILD FAILED"
    grep -E '^(error|warning: unused)' -A6 "$log" | head -40
    rm -f "$log"
    exit 1
  fi
  grep -E '^warning: unused' -A4 "$log" | head -20
  rm -f "$log"
}

group() {
  local name="$1"; shift
  echo
  echo "== $name"
  cargo test -j "$JOBS" --test battletest -- --test-threads="$THREADS" "$@" "${name}::"
}

case "${1:-all}" in
  group)
    build
    group "$2"
    ;;
  fuzz)
    build
    echo "== fuzz (BATTLETEST_FUZZ_SECS=${BATTLETEST_FUZZ_SECS:-15}, seed ${BATTLETEST_FUZZ_SEED:-default})"
    cargo test -j "$JOBS" --test battletest -- --test-threads=1 --nocapture fuzz::
    ;;
  all)
    build
    failed=0
    for g in deadlock pipeline slowreader smuggling headers limits tls emfile memory fuzz; do
      group "$g" || failed=1
    done
    echo
    echo "== known defects, expected to fail until fixed"
    cargo test -j "$JOBS" --test battletest -- --test-threads=1 --ignored
    echo
    echo "== the crate's own suite, so the harness does not mask a regression"
    cargo test -j "$JOBS" --lib --test h1_codec --test cors
    echo
    if [ "$failed" -ne 0 ]; then
      echo "RESULT: failures above"
    else
      echo "RESULT: all groups green"
    fi
    exit "$failed"
    ;;
  *)
    echo "usage: run.sh [all|fuzz|group <name>]"; exit 2
    ;;
esac
