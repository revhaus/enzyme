# Enzyme

Built-in catalysts for Apache Spark: a Spark SQL extension with one "enzyme" per feature, each a set of
planner rules with its own settings, metrics and on/off switch. The name is a nod to Spark's Catalyst.

**Status: 0.1, the first release.** Configuration keys and metric names can still change before 1.0
(CHANGELOG.md lists every change).

### Supported versions

One artifact per Spark minor version and Scala version. Each is built against the
latest patch of its line and runs on any patch of it; open-source Spark only (vendor runtimes such as
Databricks are not checked).

| Spark | Scala | Artifact | Java (runtime) | Explain provider |
|---|---|---|---|---|
| 4.3.x | 2.13 | `enzyme-spark4.3_2.13` | 17, 21 | yes |
| 4.2.x | 2.13 | `enzyme-spark4.2_2.13` | 17, 21 | yes |
| 4.1.x | 2.13 | `enzyme-spark4.1_2.13` | 17, 21 | yes |
| 4.0.x | 2.13 | `enzyme-spark4.0_2.13` | 17, 21 | yes |
| 3.5.x | 2.13 | `enzyme-spark3.5_2.13` | 11, 17 (not 8) | no: driver log + `EnzymeExplain` |
| 3.5.x | 2.12 | `enzyme-spark3.5_2.12` | 11, 17 (not 8) | no: driver log + `EnzymeExplain` |

Built and tested against 4.3.0, 4.2.1, 4.1.4, 4.0.5 and 3.5.10 (`scripts/test_all.sh` runs every row,
local-cluster suites included). The 4.x artifacts are compiled for Java 17; the 3.5
artifacts for Java 11 (Spark 3.5 itself also runs on Java 8, which Enzyme does not support). Spark 3.4 and
older are not supported.

## Features

### `broadcast`: compact broadcast hash relations

Broadcast hash joins keep the whole build side in memory on the driver and on every executor, as Spark's
built-in `HashedRelation` (`LongHashedRelation` for a single long key, `UnsafeHashedRelation` otherwise). The
`broadcast` feature swaps in a relation that holds the same rows in much less memory:

- a minimal perfect hash (about 5.4 bytes per key), or a dense table for long keys whose range is mostly
  used (also keys that are multiples of a stride, such as hourly timestamps or scaled decimals: one slot per
  stride), instead of an open-addressing hash table;
- rows in a write-once arena of large chunks; keys that can be read back from the row are not stored twice;
  build sides whose rows consist of the key alone store no rows at all;
- optionally ("v2", on by default for fixed-width value columns) rows stored as compact records and decoded
  on a hit.

Joins return exactly the rows vanilla Spark returns, in the same order. The swap happens in one columnar rule
on the broadcast exchange, with and without adaptive query execution; whatever the compact relation does not
support (non-binary-stable keys, very large rows, ...) falls back to Spark's built-in relation. A smaller relation
also lowers the size that planning sees; `spark.enzyme.broadcast.planning.builtinSize=true` restores
the sizes and plans of vanilla Spark.

## Performance and known limitations

Measured on a laptop (Apple M2, local mode, AC power, interleaved rounds) and one x86 VM (AWS m6id).

- **Memory.** TPC-DS SF 10 (103 queries): the broadcast relations take 0.42 of Spark's built-in relations at the
  default 10 MiB threshold and 0.23 at a 200 MiB threshold (24.8 GB -> 5.8 GB; the largest relation 2.15 GB ->
  0.42 GB). A second, synthetic workload (digital-economy tables, scale factor 1): 54.6% less than the exact
  size of the built-in relations. Build sides with variable-length value columns (strings) keep their rows as they are
  and save less (the index and the page slack only). The broadcast's serialized size after Spark's LZ4
  compression is close to the built-in one: the saving is in driver and executor memory, not in network bytes.
- **Query time.** TPC-DS SF 10, geometric means over per-query medians of 3 rounds: 0.97 of vanilla Spark at the
  default threshold, 0.94 at a 200 MiB threshold (per-query noise on this machine is about +-20%). The largest
  gain is on build sides with many rows per key (q72 at 200 MiB: 323 s -> 51 s with the same plan, where the
  built-in relation chains duplicates through a large page). Results were identical in all 1,236 runs.
- **Probe speed** (JMH, 100k to 10M keys): faster for string and composite keys (0.35-0.83 of
  the built-in time), for dense long keys and for misses; on par or faster for long keys up to about 1M rows.

Known limitations:

- **Large sparse long keys** (random-looking 64-bit ids, hashes, snowflake-style ids with 10M+ distinct keys):
  probes are 1.5-2.3x slower than the built-in relation. The lookup is memory-bound (three dependent loads
  instead of two). Transparent huge pages on the executors (`-XX:+UseTransparentHugePages`) removed about 60%
  of the gap on x86 and speed up the built-in relation too.
- **Wide fixed-width value rows with a long key** (v2 records, e.g. 17 numeric columns): each hit decodes the
  record, about 1.2 ns per stored column in cache (17 columns: +22 ns at 1M rows, +54 ns at 10M; up to 4
  columns about on par). `spark.enzyme.broadcast.values.v2.longKey.maxColumns` keeps the rows as they are
  above a number of stored columns (12 removes the probe cost for these rows; they then take about 2.3x the
  memory of v2 records), `values.v2=off` everywhere (less memory saved, probe on par). The v2 build of
  such rows is now on par with the built-in build for long keys (generated code);
  with a string key it is about 1.16x.
- **Long keys between 30% and 3% density** use the perfect hash, which at 10M keys probes 1.5x slower than the
  dense table would (at 1M keys the dense table is slower below about 10% density). A semi-dense index for this
  range is planned.
- **Drivers with few cores**: the build uses `spark.enzyme.broadcast.build.threads` threads (default
  max(1, min(4, cores / 2))); with 1-2 threads a long-key build takes about 1.5x the built-in build instead of 0.7x.
- **Spark 4.3, projected dynamic partition pruning** (`spark.sql.optimizer.dynamicPartitionPruning.broadcastProjection.enabled`,
  internal, off by default): a compact relation with a non-long key does not provide the value domain, so
  that broadcast prunes nothing; results are unchanged.

## Quick start

Pick the artifact for your Spark minor version and Scala version (table above) and start a shell with it:

```
spark-shell \
  --packages io.github.revhaus:enzyme-spark4.1_2.13:0.1.0 \
  --conf spark.sql.extensions=io.github.revhaus.enzyme.EnzymeExtensions \
  --conf spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator
```

(`--jars enzyme-spark4.1_2.13-0.1.0.jar` works the same way with a downloaded jar. The extension has no
dependencies besides Spark. On Spark 3.5 leave out the second `--conf`; see "The same report on Spark 3.5".)

Run a broadcast hash join:

```scala
spark.range(0, 2000000).selectExpr("id AS k", "id % 100 AS v").createOrReplaceTempView("dim")
spark.range(0, 20000000).selectExpr("id % 2000000 AS k").createOrReplaceTempView("fact")

val q = spark.sql("SELECT /*+ BROADCAST(dim) */ count(*), sum(v) FROM fact JOIN dim USING (k)")
q.collect()
q.explain()
```

The plan ends with what the join got:

```
== Extended Information (Enzyme) ==
broadcast:
broadcast hash join 1: build keys [k]
  compact relation: CompactLongHashedRelation, dense index, key long, values v2 records, 2000000 keys, 2000000 rows
  size 22.9 MiB, built-in relation (estimate) 79.3 MiB (compact = 28.9%), built in 307 ms
```

Results are the same as without the extension. To compare, run the same query after
`SET spark.enzyme.broadcast.enabled=false`. That key, and every other one, is listed under "Configuration".

### PySpark

Enzyme runs inside the JVM, so PySpark needs no Python package: the same jar and settings, given before the
JVM starts. From the command line:

```
pyspark \
  --packages io.github.revhaus:enzyme-spark4.1_2.13:0.1.0 \
  --conf spark.sql.extensions=io.github.revhaus.enzyme.EnzymeExtensions \
  --conf spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator
```

(`spark-submit` takes the same options.) From a Python program or a notebook that starts Spark itself:

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .config("spark.jars.packages", "io.github.revhaus:enzyme-spark4.1_2.13:0.1.0")
         .config("spark.sql.extensions", "io.github.revhaus.enzyme.EnzymeExtensions")
         .config("spark.sql.extendedExplainProviders", "io.github.revhaus.enzyme.EnzymeExplainGenerator")
         .getOrCreate())
```

The jar has to be on the classpath when the JVM starts, and the extension configured before the first session
is created. The builder does both only when it starts the JVM itself. Under `spark-submit`, in the `pyspark`
shell, or wherever a JVM or a session already exists, pass the jar and the extension at launch (or in
`spark-defaults.conf`) instead: set later, they leave Enzyme inactive (Spark logs a warning that it cannot load
`io.github.revhaus.enzyme.EnzymeExtensions`) or fail on the explain provider. `df.explain()` shows the same
"Extended Information (Enzyme)" block; on Spark 3.5 the report is
`spark._jvm.io.github.revhaus.enzyme.EnzymeExplain.explain(df._jdf.queryExecution().executedPlan())`.

## Usage

Build the jar for your Spark and Scala version (sbt 1.11, JDK 17; `<version>` comes from git, see
docs/RELEASING.md):

| Spark / Scala | sbt | jar (one jar, includes the core classes) |
|---|---|---|
| 4.3 / 2.13 | `sbt enzymeSpark43/package` | `spark/target/spark4.3-jvm-2.13/enzyme-spark4.3_2.13-<version>.jar` |
| 4.2 / 2.13 | `sbt enzymeSpark42/package` | `spark/target/spark4.2-jvm-2.13/enzyme-spark4.2_2.13-<version>.jar` |
| 4.1 / 2.13 | `sbt enzymeSpark41/package` | `spark/target/spark4.1-jvm-2.13/enzyme-spark4.1_2.13-<version>.jar` |
| 4.0 / 2.13 | `sbt enzymeSpark40/package` | `spark/target/spark4.0-jvm-2.13/enzyme-spark4.0_2.13-<version>.jar` |
| 3.5 / 2.13 | `sbt enzymeSpark35/package` | `spark/target/spark3.5-jvm-2.13/enzyme-spark3.5_2.13-<version>.jar` |
| 3.5 / 2.12 | `sbt enzymeSpark352_12/package` | `spark/target/spark3.5-jvm-2.12/enzyme-spark3.5_2.12-<version>.jar` |

Put the jar on the driver and executor classpath (for example `--jars enzyme-spark4.1_2.13-<version>.jar`)
and enable the extension:

```
spark.sql.extensions=io.github.revhaus.enzyme.EnzymeExtensions
```

With `spark.kryo.registrationRequired=true`, also register the feature classes:

```
spark.kryo.registrator=io.github.revhaus.enzyme.EnzymeKryoRegistrator
```

To see in `EXPLAIN` and in the SQL UI what each broadcast hash join got (Spark 4, see "Observability"):

```
spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator
```

The artifacts are on Maven Central as `io.github.revhaus:enzyme-spark<major.minor>_<scala>`: a single
artifact with no dependency besides Spark itself.

| Spark | Maven coordinates |
|---|---|
| 4.3.x | `io.github.revhaus:enzyme-spark4.3_2.13:<version>` |
| 4.2.x | `io.github.revhaus:enzyme-spark4.2_2.13:<version>` |
| 4.1.x | `io.github.revhaus:enzyme-spark4.1_2.13:<version>` |
| 4.0.x | `io.github.revhaus:enzyme-spark4.0_2.13:<version>` |
| 3.5.x, Scala 2.13 | `io.github.revhaus:enzyme-spark3.5_2.13:<version>` |
| 3.5.x, Scala 2.12 | `io.github.revhaus:enzyme-spark3.5_2.12:<version>` |

The artifact must match the Spark minor version: the extension refuses to load a shim for another one
(`enzyme broadcast: no shim for Spark ...`).

## Configuration

All keys are Spark SQL confs (settable per session with `SET`; the public ones are listed by `SET -v`). Keys of a feature are
`spark.enzyme.<feature>.*`. There is no global `spark.enzyme.enabled` yet: with one feature it would duplicate
`spark.enzyme.broadcast.enabled`; it will be added with the second feature if a single switch is useful.

### `broadcast`

| Key | Default | Meaning |
|---|---|---|
| `spark.enzyme.broadcast.enabled` | `true` | When false, every broadcast hash join uses Spark's built-in relation. |
| `spark.enzyme.broadcast.minRows.long` | `0` | Build sides with a single long (or packed integral) key and fewer rows keep Spark's built-in relation. |
| `spark.enzyme.broadcast.minRows.bytes` | `0` | The same for every other key (strings, composite keys, dates, decimals). |
| `spark.enzyme.broadcast.keyOnly.enabled` | `true` | Store no row bytes when every build column is a losslessly encoded key column. |
| `spark.enzyme.broadcast.nullAware.enabled` | `true` | Compact relations for null-aware anti joins (`NOT IN`). |
| `spark.enzyme.broadcast.dateAsLong.enabled` | `true` | Index a single date / timestamp / timestamp_ntz / decimal(p <= 18) key as a long. |
| `spark.enzyme.broadcast.dense.minDensity` | `0.3` | Long keys use the dense table (4 bytes per value of the key range, or per stride when all keys are `min + i * stride`) when more than this share of the range is used, else the perfect hash. A range of at most 1,024 values is always dense. |
| `spark.enzyme.broadcast.dense.strided.enabled` | `true` | Long keys that are all `min + i * stride` (hourly timestamps, scaled decimals, ids with a step) may use the dense table with one slot per stride. `false` = only consecutive ranges. |
| `spark.enzyme.broadcast.keyFromRow.enabled` | `true` | Perfect-hash long keys are not stored when they can be read back from the stored row. |
| `spark.enzyme.broadcast.planning.builtinSize` | `false` | Report to planning the size Spark's built-in relation would have (plans and `spark.sql.maxBroadcastTableSize` behave as on vanilla Spark). |
| `spark.enzyme.broadcast.observability.builtinSize` | `true` | Estimate the size Spark's built-in relation would have, for the `built-in relation size` metric and EXPLAIN (about 1% of build time); false skips it unless `planning.builtinSize` is on. |
| `spark.enzyme.broadcast.values.v2` | `fixed` | v2 value format: `off`, or `fixed` (value columns all fixed-width). `auto` and `all` behave as `fixed` for now. |
| `spark.enzyme.broadcast.values.v2.codegen` | `true` | Decode (and build) v2 rows with generated code; false = the generic code. |
| `spark.enzyme.broadcast.values.v2.buildCodegen.minRows` | `100000` | The v2 build compiles its statistics and encoder code (in the background, cached per JVM) from this many rows on; cached classes are used at any size; -1 = never. |
| `spark.enzyme.broadcast.values.v2.longKey.maxColumns` | `0` | Long-keyed build sides with more stored value columns keep their rows as they are (no v2 records); 0 = no limit. |
| `spark.enzyme.broadcast.build.threads` | max(1, min(4, cores / 2)) | Threads one build may use on the driver (sorting key hashes, perfect hash search). |
| `spark.enzyme.broadcast.arena.chunkSize` | `32m` | Arena chunk size, a power of two between 64 bytes and 1 GiB; a key's first row and every further row must fit into one chunk. |
| `spark.enzyme.broadcast.startupCheck` | `plan` | Self-check on first use: `plan` (plans a trivial join without and with AQE's stage rule, runs no job; one warning if the mode is not swapped) or `off`. The former `run` mode was removed; the value is rejected. See "Observability". |
| `spark.enzyme.broadcast.verify` | `false` | Internal, tests only: build Spark's built-in relation too and compare every key and row. |

## Observability

Nothing here runs on the query path: the explain report is computed only when a plan is explained or
rendered, and the SQL metrics are set once per build on the driver.

### EXPLAIN (Spark 4)

Register the explain provider (it is a Spark SQL conf, so it can also be set per session):

```
spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator
```

`EXPLAIN`, `Dataset.explain()` and the plan description in the SQL tab of the UI then end with a block
`== Extended Information (Enzyme) ==`. For every broadcast hash join it says:

- after the broadcast has run: whether the compact relation was built (class, index kind `dense` or
  `perfect hash`, how the key is indexed, how the values are kept, keys, rows, size, the estimated size of
  Spark's built-in relation for the same rows, build time), or Spark's built-in relation with the fallback
  reason (`minRows`, `perfectHash`, `arenaTooLarge`, ...);
- before it has run: `compact mode; not built yet` (without AQE) or `pending` (with AQE the mode is swapped
  when the broadcast stage is created), with how the key will be indexed;
- when the exchange was not swapped: why (`spark.enzyme.broadcast.enabled=false`, the extension not
  installed, or a missed exchange, which is also counted and logged, see below).

Example (a 100-row build side, after execution; the built-in estimate is dominated by its first 1 MiB data
page):

```
== Extended Information (Enzyme) ==
broadcast:
broadcast hash join 1: build keys [k]
  compact relation: CompactLongHashedRelation, dense index, key long, values v2 records, 100 keys, 100 rows
  size 1592.0 B, built-in relation (estimate) 1024.8 KiB (compact = 0.2%), built in 3 ms
```

### The same report on Spark 3.5

Spark 3.5 has no explain provider hook. The report is the same shared code and is reachable two ways on every
version:

- the driver logs one INFO line per build, `enzyme broadcast: build of a broadcast hash join (key types ...):
  compact relation: ...` (logger `org.apache.spark.sql.execution.joins.CompactExplain`);
- `io.github.revhaus.enzyme.EnzymeExplain.explain(df.queryExecution.executedPlan)` returns the text of the
  block above for one query (after `collect()` for the built details).

The SQL metrics and the metrics source below work on every version.

### SQL metrics in the UI

A swapped exchange is a subclass of `BroadcastExchangeExec` (still shown as `BroadcastExchange`) with four
metrics next to Spark's own (`data size`, `time to build`, ...):

| Metric | Meaning |
|---|---|
| `compact relation size` | real size of the compact relation (not set after a fallback) |
| `built-in relation size (estimate if compact)` | for a compact relation, the size Spark's built-in relation of the same rows would have (computed from the row sizes during the build); after a fallback, the built-in relation's own size; not set after a compact build with `spark.enzyme.broadcast.observability.builtinSize=false` |
| `compact relations built` | 1 when the compact relation was built |
| `fallbacks to the built-in relation` | 1 when Spark's built-in relation was built instead (the reason is in EXPLAIN and in the counters) |

Build time is Spark's own `time to build` of the exchange, which times exactly the build of the relation.
`data size` is what planning sees: the compact size, or the built-in estimate with
`spark.enzyme.broadcast.planning.builtinSize=true`.

### Metrics source

The driver registers a metrics source named `enzyme`. The `broadcast` feature reports gauges
`broadcast.build.<outcome>` (how each build ended: `compact`, `empty`, `allNullKeys`, `v2`, or a fallback
reason such as `minRows`, `perfectHash`, `arenaTooLarge`) and `broadcast.rule.<swapped|missed|error>`.
`missed` counts broadcast exchanges the rule could not reach; each of the first 20 also logs a warning with
the plan.

### Startup check

`spark.enzyme.broadcast.startupCheck=plan` (the default) plans a trivial broadcast hash join once per
application, on a background thread, without and with AQE's stage rule, and logs a warning if the compact
mode is not applied (for example when another plugin replaces the exchange). It runs no Spark job. `off`
disables it.

## Memory errors

If the heap runs out while a compact relation is built or deserialized, the error is Spark's
`SparkOutOfMemoryError`, as for Spark's built-in relations that allocate through the memory manager: the task fails and
is retried, and an executor does not exit.

## Layout

```
core/                       index, arena, perfect hash (plain Java, no Spark, no Scala); packaged into each Spark jar
spark/                      enzyme-spark<minor>_<scala>: one sbt project matrix (Spark axis x Scala axis)
  src/main/scala/           sources of every Spark version
    io/github/revhaus/enzyme/          public: EnzymeExtensions, EnzymeKryoRegistrator
    org/apache/spark/sql/enzyme/            shared: features, config namespace, metrics, runtime, shim loader
    org/apache/spark/sql/execution/joins/   the broadcast feature (needs Spark-private access)
  src/main/scala-2.12|2.13/ the few Scala-version-specific calls (collections)
  v4.3/src/, v4.2/src/, v4.1/src/, v4.0/src/, v3.5/src/   one Spark minor only: its shim (3.5: also test helpers)
  v4.x/src/                 Spark 4.0 and later: the explain provider (Spark 4 API), shared Spark 4 shim, tests
  v4.2+/src/                Spark 4.2 and later: the shim of the page-based built-in long map
  v4.1+/src/                Spark 4.1 and later: the streaming test (4.1 packages)
  v3.5-4.0/src/             Spark 3.5 and 4.0: the streaming test (pre-4.1 packages)
```

sbt: `scripts/sbt.sh -batch core/test enzymeSpark41/test` (one row); `scripts/test_all.sh` (every row, alias
`testAll`). Contributing: CONTRIBUTING.md; releases: docs/RELEASING.md.
