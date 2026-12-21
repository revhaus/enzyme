#!/bin/bash
# Runs the published benchmark set (docs/PERFORMANCE.md, bench/README.md) with fixed JMH settings and writes
# one JMH JSON file (and log) per run, plus env.txt and sizes.jsonl, into the output directory.
#
# Usage: scripts/bench/run_jmh.sh [output dir]          (default target/bench/<UTC time>)
#        ONLY="probe-small build-fixed17" scripts/bench/run_jmh.sh   runs some of the runs only
#        SMOKE=1 ONLY=wide-100k scripts/bench/run_jmh.sh            checks the setup in a minute
#
# Takes about two hours on a 10-core laptop. Run it on an idle machine; on a laptop, on AC power (macOS: the
# script waits for AC power before every JVM and logs the power source). The JMH forks run one at a time.
set -euo pipefail
REPO=$(cd "$(dirname "$0")/../.." && pwd)
cd "$REPO"   # sbt runs in the build directory
OUT=${1:-$REPO/target/bench/$(date -u +%Y%m%dT%H%M%SZ)}
mkdir -p "$OUT"
JAVA_HOME=$("$REPO/scripts/java_home.sh")
JAVA="$JAVA_HOME/bin/java"
PKG=org.apache.spark.sql.execution.joins.bench

# JMH settings of every timed run
PROBE_JMH=(-f 2 -wi 3 -w 2s -i 5 -r 2s)   # ProbeBase benchmarks: average time, 2^20 probes per invocation
BUILD_JMH=(-f 2 -wi 8 -i 10)              # BuildBenchmark: single shot, one build per iteration
# SMOKE=1: one fork, one short iteration (checks the setup; the numbers mean nothing)
if [ -n "${SMOKE:-}" ]; then PROBE_JMH=(-f 1 -wi 1 -w 1s -i 1 -r 1s); BUILD_JMH=(-f 1 -wi 1 -i 1); fi

# JVM flags Spark needs on Java 17 (the list of build.sbt), for the forks
OPENS="-XX:+IgnoreUnrecognizedVMOptions"
for p in java.lang java.lang.invoke java.lang.reflect java.io java.net java.nio java.util java.util.concurrent \
    java.util.concurrent.atomic jdk.internal.ref sun.nio.ch sun.nio.cs sun.security.action sun.util.calendar; do
  OPENS="$OPENS --add-opens=java.base/$p=ALL-UNNAMED"
done
OPENS="$OPENS -Djdk.reflect.useDirectMethodHandle=false -Dio.netty.tryReflectionSetAccessible=true"

power() { command -v pmset > /dev/null && pmset -g batt | head -1 || echo "power: unknown"; }
wait_for_ac() {
  command -v pmset > /dev/null || return 0
  while ! pmset -g batt | head -1 | grep -q "AC Power"; do
    echo "$(date '+%F %T') on battery, waiting for AC power" | tee -a "$OUT/power.log"
    sleep 60
  done
}

echo "== compiling the bench project"
"$REPO/scripts/sbt.sh" -batch "bench/Jmh/compile" "export bench/Jmh/fullClasspath" > "$OUT/sbt.log" 2>&1 ||
  { tail -40 "$OUT/sbt.log"; exit 1; }
CP=$(grep -v '^\[' "$OUT/sbt.log" | tail -1)

{
  echo "date: $(date -u '+%F %T') UTC"
  echo "commit: $(git -C "$REPO" rev-parse HEAD 2>/dev/null || echo unknown)"
  echo "java: $("$JAVA" -version 2>&1 | head -2 | tr '\n' ' ')"
  echo "spark: $(echo "$CP" | tr ':' '\n' | grep -oE 'spark-sql_2.13-[0-9]+[.][0-9]+[.][0-9]+' | head -1)"
  echo "os: $(uname -srm)"
  if command -v sysctl > /dev/null; then
    echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null), $(sysctl -n hw.ncpu) cores, $(( $(sysctl -n hw.memsize) / 1073741824 )) GiB"
  fi
  echo "jmh probe: ${PROBE_JMH[*]}"
  echo "jmh build: ${BUILD_JMH[*]}"
} > "$OUT/env.txt"
cat "$OUT/env.txt"

selected() { [ -z "${ONLY:-}" ] || [[ " $ONLY " == *" $1 "* ]]; }

# jmh <name> <heap> <jmh arguments...>
jmh() {
  local name=$1 heap=$2; shift 2
  selected "$name" || return 0
  wait_for_ac
  echo "$(date '+%F %T') start $name; $(power)" | tee -a "$OUT/power.log"
  "$JAVA" -Xmx512m -cp "$CP" org.openjdk.jmh.Main "$@" \
    -jvmArgs "$OPENS -Xms$heap -Xmx$heap -Xss4m" \
    -rf json -rff "$OUT/$name.json" > "$OUT/$name.log" 2>&1 || { echo "$name FAILED (see $OUT/$name.log)"; exit 1; }
  echo "$(date '+%F %T') end $name; $(power)" | tee -a "$OUT/power.log"
}

# probe time: built-in vs Enzyme, five key kinds, hit rates 10% and 90%
jmh probe-small 4g "$PKG.ProbeBenchmark\\." "${PROBE_JMH[@]}" -p rows=100000,1000000
jmh probe-10m 8g "$PKG.ProbeBenchmark\\." "${PROBE_JMH[@]}" -p rows=10000000
# long keys between the dense rule (30%) and 6% density: perfect hash vs a forced dense table
jmh density 8g "$PKG.DensityProbeBenchmark\\." "${PROBE_JMH[@]}"
# dense unique long keys: the dense table (0.1 layout) vs dense direct records / presence bitmap
jmh dense-direct 8g "$PKG.DenseDirectProbeBenchmark\\." "${PROBE_JMH[@]}"
# wide fixed-width rows with a long key: v2 records decoded on every hit vs rows kept vs built-in
jmh wide-100k 4g "$PKG.WideRowProbeBenchmark\\." "${PROBE_JMH[@]}" -p rows=100000
jmh wide-1m 4g "$PKG.WideRowProbeBenchmark\\." "${PROBE_JMH[@]}" -p rows=1000000 -p columns=4,17
jmh wide-10m 8g "$PKG.WideRowProbeBenchmark\\." "${PROBE_JMH[@]}" -p rows=10000000 -p columns=4,17
# build time: build threads 1, 2, 4 (the default on 8+ cores) against the built-in build
jmh build-narrow-builtin 8g "$PKG.BuildBenchmark\\." "${BUILD_JMH[@]}" -p impl=builtin -p value=narrow
jmh build-narrow-enzyme 8g "$PKG.BuildBenchmark\\." "${BUILD_JMH[@]}" -p impl=enzyme -p value=narrow -p threads=1,2,4
jmh build-fixed17 8g "$PKG.BuildBenchmark\\." "${BUILD_JMH[@]}" -p value=fixed17 -p key=long,string -p rows=1000000

# in-memory sizes (deterministic, one JVM)
if selected sizes; then
  rm -f "$OUT/sizes.jsonl"
  "$JAVA" -Xms8g -Xmx8g -Xss4m $OPENS -cp "$CP" $PKG.RelationSizes --out "$OUT/sizes.jsonl" | tee "$OUT/sizes.md"
fi
echo "== done: $OUT"
