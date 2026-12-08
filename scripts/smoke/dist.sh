#!/bin/bash
# Smoke test of a packaged jar on a clean Spark binary distribution (docs/RELEASING.md, release CI):
#   scripts/smoke/dist.sh <spark-version> <jar> [<dist-dir>]
# Downloads spark-<v>-bin-hadoop3 into <dist-dir> (default work/spark-dist) unless it is there, from the Apache
# CDN (current releases) or else archive.apache.org (all releases, often slow), and checks its SHA-512. Feeds
# scripts/smoke/quick.scala to spark-shell with the jar via --jars and fails unless the join returns the same row
# with the extension on and off and the report shows a compact relation.
set -euo pipefail
V=$1; JAR=$(cd "$(dirname "$2")" && pwd)/$(basename "$2"); DIST=${3:-work/spark-dist}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$DIST"; cd "$DIST"
NAME=spark-$V-bin-hadoop3
if [ ! -d "$NAME" ]; then
  # a cached tarball (nightly CI) skips the download; it is still checked against its SHA-512
  if [ ! -f "$NAME.tgz" ] || [ ! -f "$NAME.tgz.sha512" ]; then
    ok=
    for BASE in https://dlcdn.apache.org/spark https://archive.apache.org/dist/spark; do
      URL=$BASE/spark-$V/$NAME.tgz
      if curl -sSfL --connect-timeout 20 --max-time 900 --retry 3 -o "$NAME.tgz" "$URL" &&
         curl -sSfL --connect-timeout 20 --max-time 60 --retry 3 -o "$NAME.tgz.sha512" "$URL.sha512"; then
        ok=1; break
      fi
      echo "download from $BASE failed, trying the next mirror"; rm -f "$NAME.tgz" "$NAME.tgz.sha512"
    done
    [ -n "$ok" ] || { echo "could not download $NAME.tgz"; exit 1; }
  fi
  want=$(awk '{print $1}' "$NAME.tgz.sha512" | tr 'A-F' 'a-f'); have=$(shasum -a 512 "$NAME.tgz" | cut -d' ' -f1)
  [ "$want" = "$have" ] || { echo "SHA-512 mismatch for $NAME.tgz"; rm -f "$NAME.tgz" "$NAME.tgz.sha512"; exit 1; }
  tar xzf "$NAME.tgz"
fi
EXPLAIN=()
case $V in 3.*) ;; *) EXPLAIN=(--conf spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator) ;; esac
LOG=$PWD/smoke-$V.log
status=0
"$NAME/bin/spark-shell" --master 'local[2]' --driver-memory 2g --jars "$JAR" \
  --conf spark.ui.showConsoleProgress=false \
  --conf spark.sql.extensions=io.github.revhaus.enzyme.EnzymeExtensions ${EXPLAIN[@]+"${EXPLAIN[@]}"} \
  < "$ROOT/scripts/smoke/quick.scala" > "$LOG" 2>&1 || status=$?
# the script goes through stdin: Spark 4.0's shell ignores -i. The REPL prints results after its prompt, so the
# script starts each marker on a new line; the console progress bar ends its lines with a carriage return: split
# on it before matching
OUT=$(tr '\r' '\n' < "$LOG")
on=$(grep '^SMOKE_ON ' <<< "$OUT" | cut -d' ' -f2- || true); off=$(grep '^SMOKE_OFF ' <<< "$OUT" | cut -d' ' -f2- || true)
report=$(grep '^SMOKE_REPORT ' <<< "$OUT" || true)
echo "Spark $V: exit $status, on=[$on] off=[$off]"; echo "$report" | cut -c1-400
if [ "$status" -ne 0 ] || [ -z "$on" ] || [ "$on" != "$off" ] || ! echo "$report" | grep -q "compact relation: Compact"; then
  echo "SMOKE FAILED (log $LOG)"; tail -50 "$LOG"; exit 1
fi
echo "SMOKE OK"
