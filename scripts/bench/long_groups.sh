#!/bin/bash
# Runs bench LongGroupsJoin (a broadcast join with long groups, bench/README.md) in fresh JVMs, each with a
# JFR recording, and checks the recordings for deoptimizations of the group iterators.
#
# Usage: scripts/bench/long_groups.sh [output dir]     (default target/bench/long-groups-<UTC time>)
#   JVMS=6         fresh JVMs, one after the other
#   HEAP=3g        heap of each JVM
#   ARGS="..."     arguments of LongGroupsJoin (default: build=3000000 rowsPerKey=1000 probe=10000000 reps=2)
#   INLINING=1     also log the JIT's inlining decisions in every JVM (much output); the lines about the group
#                  iterators, the row reader and the v2 decoders go to jvm<i>.inlining.txt
#   MASTER=...     Spark master, e.g. "local-cluster[2,4,2048]" for executor JVMs of their own (each with its
#                  own JFR recording); default local mode with all cores
#
# Prints the wall time of every query and, per JVM, the deoptimizations of Enzyme's code, with reason, method,
# line, and for the probe path (index lookup, relations and their copies, row reader, group iterators, v2
# decoders) whether they fell inside a query. Exits 1 when one of the probe path falls inside a query: Enzyme's part of the probe loop must have no branch or type
# check that rare data takes, because a trap taken in the middle of a query discards the compiled probe loop
# the code is inlined into (and the executor may then run the loop interpreted for a long time). Spark's own
# deoptimizations are listed in jvm<i>.deopts but not checked.
# ARGS="shape=skewed" checks the other shape (one key larger than an arena chunk, rows with a length word).
# Run it on an idle machine, on AC power.
set -euo pipefail
REPO=$(cd "$(dirname "$0")/../.." && pwd)
cd "$REPO"
OUT=${1:-$REPO/target/bench/long-groups-$(date -u +%Y%m%dT%H%M%SZ)}
mkdir -p "$OUT"
JAVA_HOME=$("$REPO/scripts/java_home.sh")
JAVA="$JAVA_HOME/bin/java"
JFR="$JAVA_HOME/bin/jfr"
JVMS=${JVMS:-6}
HEAP=${HEAP:-3g}
ARGS=${ARGS:-build=3000000 rowsPerKey=1000 probe=10000000 reps=2}

OPENS="-XX:+IgnoreUnrecognizedVMOptions"
for p in java.lang java.lang.invoke java.lang.reflect java.io java.net java.nio java.util java.util.concurrent \
    java.util.concurrent.atomic jdk.internal.ref sun.nio.ch sun.nio.cs sun.security.action sun.util.calendar; do
  OPENS="$OPENS --add-opens=java.base/$p=ALL-UNNAMED"
done
OPENS="$OPENS -Djdk.reflect.useDirectMethodHandle=false -Dio.netty.tryReflectionSetAccessible=true"

# what was measured: a hash of the sources (any tree, with or without git)
SOURCE=$(cd "$REPO" && find core/src/main spark/src/main spark/v*/src/main bench/src -type f \( -name '*.java' -o -name '*.scala' \) \
  | LC_ALL=C sort | xargs cat | shasum | cut -c1-12)
echo "source $SOURCE ($REPO, $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo 'no git'))" | tee "$OUT/source.txt"
JIT_FLAGS=""
[ -n "${INLINING:-}" ] && JIT_FLAGS="-XX:+UnlockDiagnosticVMOptions -XX:+PrintCompilation -XX:+PrintInlining"

echo "== compiling the bench project"
"$REPO/scripts/sbt.sh" -batch "bench/compile" "export bench/Runtime/fullClasspath" > "$OUT/sbt.log" 2>&1 ||
  { tail -40 "$OUT/sbt.log"; exit 1; }
CP=$(grep -v '^\[' "$OUT/sbt.log" | tail -1)

MASTER_ARG=()
if [ -n "${MASTER:-}" ]; then
  # local-cluster starts executors from a Spark home; an empty `jars` directory is enough (they get our classpath)
  mkdir -p "$OUT/spark-home/jars"
  export SPARK_HOME="$OUT/spark-home" SPARK_SCALA_VERSION=2.13
  MASTER_ARG=("master=$MASTER")
fi

found=0
for i in $(seq 1 "$JVMS"); do
  echo "== JVM $i of $JVMS: $ARGS ${MASTER:-}"
  mkdir -p "$OUT/jvm$i-executors"
  # shellcheck disable=SC2086
  EXECUTOR_JAVA_OPTS="-Xss4m $JIT_FLAGS -XX:StartFlightRecording=filename=$OUT/jvm$i-executors/,settings=profile,dumponexit=true" \
  "$JAVA" -Xms"$HEAP" -Xmx"$HEAP" -Xss4m $OPENS $JIT_FLAGS \
    -XX:StartFlightRecording=filename="$OUT/jvm$i.jfr",settings=profile,dumponexit=true \
    -cp "$CP" org.apache.spark.sql.execution.joins.bench.LongGroupsJoin $ARGS ${MASTER_ARG[@]+"${MASTER_ARG[@]}"} > "$OUT/jvm$i.log" 2>&1
  grep -q '^LONGGROUPS' "$OUT/jvm$i.log" || { tail -20 "$OUT/jvm$i.log"; echo "jvm=$i failed"; exit 2; }
  grep '^LONGGROUPS' "$OUT/jvm$i.log" | sed "s/^/source=$SOURCE jvm=$i /" | tee -a "$OUT/times.txt"
  if [ -n "${INLINING:-}" ]; then
    # the driver's output and, with MASTER, the executors' (in the Spark home's work directory)
    { cat "$OUT/jvm$i.log"; [ -n "${MASTER:-}" ] && find "$OUT/spark-home/work" -name stdout -exec cat {} +; } \
      | grep -E 'GroupIterator::|RowReader::|V2Decoder::|Mem::copy|bhj_doConsume' > "$OUT/jvm$i.inlining.txt" || true
    rm -rf "$OUT/spark-home/work"
  fi
  : > "$OUT/jvm$i.deopt.txt"
  for f in "$OUT/jvm$i.jfr" "$OUT/jvm$i-executors"/*.jfr; do
    [ -e "$f" ] && "$JFR" print --events jdk.Deoptimization "$f" >> "$OUT/jvm$i.deopt.txt"
  done
  # the queries as local wall-clock windows HH:MM:SS.mmm (JFR prints its times like that)
  windows=$(grep '^LONGGROUPS' "$OUT/jvm$i.log" | sed -E 's/.* start=([0-9]+) end=([0-9]+).*/\1 \2/' |
    while read -r s e; do
      echo "$(date -r $((s / 1000)) +%H:%M:%S).$(printf %03d $((s % 1000)))-$(date -r $((e / 1000)) +%H:%M:%S).$(printf %03d $((e % 1000)))"
    done | tr '\n' ' ')
  # one line per deoptimization: time, reason, method, line
  awk '/^jdk.Deoptimization/ {m = ""; l = ""; r = ""; t = ""}
       /^  startTime = / {t = $3}
       /^  method = / {sub(/^  method = /, ""); m = $0}
       /^  lineNumber = / {l = $3}
       /^  reason = / {r = $3; gsub(/"/, "", r)}
       /^}/ {if (m != "") print t, r, m, "line", l}' "$OUT/jvm$i.deopt.txt" > "$OUT/jvm$i.deopts"
  # Enzyme's probe path (what a probe runs; the build and the planner run before it): checked inside queries.
  # Enzyme's other code: listed only.
  probe='^(io\.github\.revhaus\.enzyme\.core\.(LongIndex|BytesIndex|CompactIndex|Mphf|EntryTable|Hash64|Mem|ArenaLayout|Arena)[.$]'
  probe="$probe"'|org\.apache\.spark\.sql\.execution\.joins\.(RowReader|[A-Za-z0-9]*GroupIterator|ConstantIterator|KeyOnlyRows|Compact[A-Za-z]*HashedRelation|CompactLongCopies|[A-Za-z0-9]*V2Decoder)[.$])'
  awk -v windows="$windows" -v probe="$probe" '
    BEGIN {n = split(windows, w, " ")}
    $3 ~ /^(io\.github\.revhaus\.|org\.apache\.spark\.sql\.execution\.joins\.)/ && $3 !~ /\.bench\./ {
      where = "build/other"
      if ($3 ~ probe) {
        where = "probe-path,outside"
        for (k = 1; k <= n; k++) {split(w[k], se, "-"); if ($1 >= se[1] && $1 <= se[2]) where = "PROBE-PATH,INSIDE"}
      }
      print where, $0
    }' "$OUT/jvm$i.deopts" > "$OUT/jvm$i.enzyme-deopts"
  if [ -s "$OUT/jvm$i.enzyme-deopts" ]; then
    echo "jvm=$i deoptimizations in Enzyme code (queries: $windows):"
    sed 's/^/  /' "$OUT/jvm$i.enzyme-deopts"
  else
    echo "jvm=$i no deoptimization in Enzyme code"
  fi
  if grep -q '^PROBE-PATH,INSIDE' "$OUT/jvm$i.enzyme-deopts"; then
    found=1
  fi
done
echo "results in $OUT"
exit $found
