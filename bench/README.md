# Benchmarks

JMH benchmarks of the broadcast relations, built-in against Enzyme, behind the probe, build and size
statements of [docs/PERFORMANCE.md](../docs/PERFORMANCE.md). The sbt project `bench` builds against the
Spark 4.1 row (Scala 2.13). It is not part of the product build: `root` does not aggregate it, `testAll` and CI
do not compile it, and it is not published.

| benchmark | what it measures |
|---|---|
| `ProbeBenchmark` | ns per probe key: sparse long, dense long, strided long (hourly timestamps), string and composite (two bigint) keys; 100k, 1M, 10M unique keys; hit rate 10% and 90% |
| `DensityProbeBenchmark` | long keys at 25%, 12.5% and 6.25% density: the perfect hash the build takes against a forced dense table and forced dense direct records |
| `DenseDirectProbeBenchmark` | dense unique long keys (full range, 70%, 40%) with a bigint, four fixed-width columns or the key alone: the dense table (`dense.direct.enabled=false`) against what the build picks (dense direct records, presence bitmap); 1M and 10M keys, hit rate 10% and 90% |
| `WideRowProbeBenchmark` | sparse long key with 1 to 17 fixed-width value columns: v2 records (decoded on every hit), rows kept as they are, built-in |
| `BuildBenchmark` | ms per build from rows generated up front, with `spark.enzyme.broadcast.build.threads` = 1, 2, 4 |
| `RelationSizes` (a main, not JMH) | `estimatedSize` of the built-in relation (as built and after serialization) and of Enzyme's |
| `LongGroupsJoin` (a main, not JMH) | wall time of a broadcast join with long groups (1,000 rows per key, or one key larger than an arena chunk) in a local Spark session, see below |

The probe loop makes the calls of the generated join code (`getValue` for unique keys) on a read-only copy of
the relation and reads two columns of every returned row. It measures throughput: the CPU overlaps the cache
misses of consecutive probes, which a real join, with more work per row, does less. Build sides are pure
functions of the row number (`BenchData`), so every JVM sees the same data.

## Running

```
scripts/bench/run_jmh.sh [output dir]     # the published set, about two hours; JSON per run, env.txt, sizes.md
SMOKE=1 ONLY=wide-100k scripts/bench/run_jmh.sh     # one short fork: checks the setup
```

The script fixes the JMH settings (probe: 2 forks, 3 warm-up and 5 measurement iterations of 2 s; build: 2
forks, 8 warm-up and 10 measured single builds), gives each fork Spark's `--add-opens` flags and a fixed heap
(`-Xms` = `-Xmx`, 4 GB up to 1M rows, 8 GB at 10M rows), and runs the JVMs one at a time outside sbt.

From sbt, for a single benchmark (sbt starts JMH with Spark's JVM flags and a 6 GB heap; the forks inherit
them):

```
sbt "bench/Jmh/run -f 1 -wi 2 -i 3 -p rows=1000000 -p key=long,string .*\.ProbeBenchmark\."
sbt "bench/runMain org.apache.spark.sql.execution.joins.bench.RelationSizes long:narrow:1000000"
```

`sbt "bench/Jmh/run -h"` lists JMH's options; `-lp` lists the parameters of every benchmark.

### Long groups

```
scripts/bench/long_groups.sh [output dir]     # JVMS=6 HEAP=3g MASTER=local-cluster[2,4,2048] ARGS="shape=skewed ..."
```

Runs `LongGroupsJoin` in fresh JVMs, one after the other, each JVM (and each executor JVM with `MASTER`) with a
JFR recording. Two shapes: `grouped` (1,000 rows per key, fixed-width values) and `skewed` (one key larger
than an arena chunk among single-row keys, a variable-width column). The script prints the wall time of every
query and lists per JVM the deoptimizations of Enzyme's code. It exits 1 when one of Enzyme's probe path (index
lookup, relations and their copies, row reader, group iterators, v2 decoders) falls inside a query: that part of
the probe loop must have no branch or type check that only rare data takes, because a trap taken in the middle
of a query discards the compiled probe loop the code is inlined into, and the executor may then run the loop
interpreted for a long time. Query times vary between JVMs with when the JIT compiles the probe loop; compare
distributions over several JVMs, not single runs.

## Caveats

- Run on an idle machine; on a laptop, on AC power (battery mode slows the CPU). The script waits
  for AC power on macOS and logs the power source around every JVM.
- Probe times of large build sides are memory-bound and depend on the cache sizes and the memory system: the
  ratios between the two relations carry over better than the absolute numbers. On x86, transparent huge pages
  (`-XX:+UseTransparentHugePages`) change the 10M-key numbers of both relations.
- The built-in relation is built without a `SparkEnv`; its memory pages are then 16 MiB (Spark computes the page
  size from the executor memory and cores, 1 to 64 MiB). Sizes of small build sides depend on that.
- Builds are timed on the benchmark thread with the default thread pool of the build; other work on the
  machine takes cores from the build threads.
