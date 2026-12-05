#!/bin/bash
# Every row of the build matrix: core, then the full test suite of each Spark x Scala
# row (local-cluster, TorrentBroadcast and Kryo suites included). CI-ready: exits
# non-zero when anything fails. The sbt command list is the alias `testAll` in build.sbt.
# Usage: scripts/test_all.sh [log file]   (default work/logs/test_all.log)
REPO=$(cd "$(dirname "$0")/.." && pwd)
LOG=${1:-$REPO/work/logs/test_all.log}
mkdir -p "$(dirname "$LOG")"
"$REPO/scripts/sbt.sh" -batch testAll 2>&1 | tee "$LOG" | grep -E "^\[info\] (Tests:|Passed:)|\*\*\* FAILED|^\[error\]|Total time"
# sbt's exit status (grep's is 1 when nothing matched)
sbt_status=${PIPESTATUS[0]}
[ "$sbt_status" -ne 0 ] && { echo "test_all: FAILED (see $LOG)"; exit 1; }
echo "test_all: green (log $LOG)"
