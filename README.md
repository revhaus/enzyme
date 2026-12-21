# Enzyme

A drop-in Spark SQL extension: add a jar and a setting, keep your queries as they are. Each feature (an
"enzyme", a nod to Spark's Catalyst) is a set of planner rules with its own switch, settings and metrics:
`broadcast` holds broadcast hash joins in a fraction of the memory; `asof` (on by default) runs
`Dataset.joinAsOf` as a broadcast or sort-merge as-of join instead of a correlated subquery.

**Status: 0.1, the first release.** Configuration keys and metric names can still change before 1.0
(CHANGELOG.md lists every change).

## Why

A broadcast hash join keeps its whole build side in memory on the driver and on every executor. Enzyme
replaces Spark's built-in hash relation with a compact one that holds the same rows in less memory. Joins
return exactly the rows of vanilla Spark, in the same order; what the compact relation does not support
(non-binary-stable keys, very large rows, ...) falls back to Spark's own.

TPC-DS SF 10, 103 queries, 1,236 runs, identical results in every run:

- **Memory:** broadcast relations take 0.42 of Spark's at the default 10 MiB threshold and 0.23 at a 200 MiB
  threshold (24.8 GB -> 5.8 GB in total).
- **Time:** geometric mean 0.97 of vanilla Spark at the default threshold, 0.94 at 200 MiB. Raising the
  threshold to 200 MiB makes vanilla Spark slower in total (1.48x the time at the default threshold, mostly q72:
  323 s) and Enzyme faster (0.91x; q72 51 s); see [Raising the broadcast threshold](#raising-the-broadcast-threshold).

Methodology, more workloads and the cases where it is slower: [docs/PERFORMANCE.md](docs/PERFORMANCE.md).

## Quick start

Pick the artifact for your Spark minor version and Scala version (see [Supported versions](#supported-versions)) and start a shell
with it:

```
spark-shell \
  --packages io.github.revhaus:enzyme-spark4.1_2.13:0.2.0 \
  --conf spark.sql.extensions=io.github.revhaus.enzyme.EnzymeExtensions \
  --conf spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator
```

(On Spark 3.5 leave out the second `--conf`, see "Observability". `--jars` with a downloaded jar works the
same way.)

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
  compact relation: CompactLongHashedRelation, dense direct index, key long, values v2 records, 2000000 keys, 2000000 rows
  size 15.3 MiB, built-in relation (estimate) 79.3 MiB (compact = 19.3%), built in 290 ms
```

To compare, run the same query after `SET spark.enzyme.broadcast.enabled=false`.

### PySpark

No Python package: the same jar and settings, given before the JVM starts.

```
pyspark \
  --packages io.github.revhaus:enzyme-spark4.1_2.13:0.2.0 \
  --conf spark.sql.extensions=io.github.revhaus.enzyme.EnzymeExtensions \
  --conf spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator
```

`spark-submit` takes the same options. A Python program or notebook that starts Spark itself can set them on
the builder instead:

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .config("spark.jars.packages", "io.github.revhaus:enzyme-spark4.1_2.13:0.2.0")
         .config("spark.sql.extensions", "io.github.revhaus.enzyme.EnzymeExtensions")
         .config("spark.sql.extendedExplainProviders", "io.github.revhaus.enzyme.EnzymeExplainGenerator")
         .getOrCreate())
```

The builder only helps when it starts the JVM. Where a JVM or a session already exists (`spark-submit`, the
`pyspark` shell), settings given later leave Enzyme inactive (Spark logs a warning that it cannot load
`EnzymeExtensions`) or fail on the explain provider: pass them at launch or in `spark-defaults.conf`.

## Supported versions

One artifact per Spark minor version and Scala version, with no dependency besides Spark; it runs on any patch
of its line. Open-source Spark only (Databricks Runtime is not supported).

| Spark | Scala | Artifact | Java (runtime) | Explain provider |
|---|---|---|---|---|
| 4.3.x | 2.13 | `enzyme-spark4.3_2.13` | 17, 21 | yes |
| 4.2.x | 2.13 | `enzyme-spark4.2_2.13` | 17, 21 | yes |
| 4.1.x | 2.13 | `enzyme-spark4.1_2.13` | 17, 21 | yes |
| 4.0.x | 2.13 | `enzyme-spark4.0_2.13` | 17, 21 | yes |
| 3.5.x | 2.13 | `enzyme-spark3.5_2.13` | 11, 17 (not 8) | no: driver log + `EnzymeExplain` |
| 3.5.x | 2.12 | `enzyme-spark3.5_2.12` | 11, 17 (not 8) | no: driver log + `EnzymeExplain` |

Built and tested against 4.3.0, 4.2.1, 4.1.4, 4.0.5 and 3.5.10; the 4.x artifacts are compiled for Java 17, the
3.5 artifacts for Java 11. Spark 3.4 and older are not supported. Coordinates,
Kryo registration and building from source: [docs/CONFIGURATION.md](docs/CONFIGURATION.md).

## How `broadcast` works

Spark keeps a broadcast build side in a `LongHashedRelation` (single long key) or an `UnsafeHashedRelation`.
The compact relation instead uses:

- instead of an open-addressing hash table, a minimal perfect hash (about 5.4 bytes per key), or a dense table for long keys whose range is mostly used
  (also keys spaced by a stride, such as hourly timestamps or scaled decimals); for unique dense keys no table
  at all: records of one size at `(key - min) * record size` with a presence bitmap for the holes, or the bitmap
  alone when nothing but the key is stored;
- a write-once arena for the rows; keys that can be read back from the row are not stored twice, and build
  sides that consist of the key alone store no rows;
- compact "v2" records for fixed-width value columns, decoded on a hit.

The swap is one columnar rule on the broadcast exchange, with and without adaptive query execution. A smaller relation
also lowers the size that planning sees, so more joins can be broadcast under the same threshold;
`spark.enzyme.broadcast.planning.builtinSize=true` keeps the plans of vanilla Spark.

## How `asof` works

`Dataset.joinAsOf` (PySpark `DataFrame._joinAsOf`, pandas-on-Spark `merge_asof`, Spark Connect) finds, for every
left row, the right row with the same keys whose as-of value is closest (backward, forward or nearest, with an
optional tolerance). Up to Spark 4.3 the DataFrame API plans it as a correlated subquery that compares every
left row with every right row of its key: minutes for tens of thousands of rows. Spark 4.3 also has a
sort-merge as-of operator behind an internal flag (off by default), but no broadcast as-of join. With
the `asof` feature (on by default; `spark.enzyme.asof.enabled=false` turns it off) the join runs as one of two
operators:

- **broadcast**, when Spark would broadcast the right side of a join: a `BROADCAST` hint on it, or no
  `SHUFFLE_MERGE`, `SHUFFLE_HASH` or `SHUFFLE_REPLICATE_NL` hint (the last counts for inner joins only: Spark
  has no cartesian product for an outer join) and a size of at most `spark.sql.autoBroadcastJoinThreshold`
  (Spark's estimate; under adaptive execution, a finished stage against
  `spark.sql.adaptive.autoBroadcastJoinThreshold`): the right side becomes per key a run of rows sorted by the
  as-of value, held in the value formats of the `broadcast` feature; each left row looks its key up and
  binary-searches the run. The left side is neither shuffled nor sorted.
- **shuffled sort-merge** otherwise: both sides hash partitioned by the keys and sorted by (keys, as-of value),
  then one pass per partition with a cursor that only moves forward and keeps three right rows, whatever the
  size of a key group.

```python
# trades (sym, ts, ...) and quotes (sym, ts, bid, ask): the last quote at or before each trade
joined = trades._joinAsOf(quotes, trades.ts, quotes.ts, on="sym", how="left", direction="backward")
# or with pandas-on-Spark: ps.merge_asof(trades_ps, quotes_ps, on="ts", by="sym")
```

(In Scala `Dataset.joinAsOf` is `private[sql]`; code in an `org.apache.spark.sql` package can call it.)

Against Spark 4.3.0 on a laptop (backward, inner; best of 3 runs, the slowest Spark runs once): the default
`joinAsOf` takes 143-326 s at 20,000 rows per side, which Enzyme answers in under 1 s. With the internal sort-merge
operator turned on, Enzyme's sort-merge is level where every key has few rows and 3x to 100x faster where a key has
many (5M rows, 1,000 keys: 1.97 s against 68.2 s; a key with half of 200,000 rows: 0.82 s against 111 s). The
broadcast operator is 7x to 80x faster than Spark's sort-merge (20M x 100k rows: 0.56-0.81 s against 4.1-47 s) and
faster than Enzyme's own shuffled operator up to the largest size measured, 20M x 10M rows (3.2 s against 5.5 s).
Broadcast as-of joins exist elsewhere (ClickHouse `ASOF JOIN` over a hash join, kdb+ `aj`, pandas `merge_asof`);
Enzyme brings one to Spark with Spark's answers.

Answers are those of the running Spark version's `joinAsOf`: the tolerance bound and the exact-match rule are
Spark's own condition, evaluated on the candidate row (with `allowExactMatches=false` the tolerance bound is
strict up to Spark 4.3, as in Spark). Where Spark leaves the choice open, Enzyme picks: among right rows with the
same key and as-of value, any one (`spark.enzyme.asof.ties=any`, the default; `last` / `first` make it
deterministic); for `nearest`, a row before and a row after at the same distance give the row before (as
pandas `merge_asof` does). The distance and the tolerance are evaluated on the candidate rows only: where
Spark's own plan would overflow computing them for another right row of the key (as-of values further apart
than the type holds, e.g. int values more than 2^31 apart in one key), Spark fails under ANSI mode or may pick
another row without it, and Enzyme returns the closest row. An overflow on the candidate rows themselves is
not guarded: under ANSI mode it fails, as in Spark.

Captured: inner and left outer joins whose condition is equalities between the two sides (the keys; boolean,
integral, decimal, date, timestamp, binary or string keys without a collation) and predicates over one side;
as-of values of an integral, decimal, date or timestamp type. A join without an equality key is captured only
when its right side is broadcast. Everything else keeps Spark's plan: float and double keys or as-of values, a
condition over both sides that is not an equality, null-safe keys, streaming queries, SQL `ASOF JOIN` of
Spark 4.3 (which has its own operator), and on Spark 3.5 a join whose two sides share a computed column (one
derived from the same DataFrame, e.g. by `withColumn`, a window or an aggregate, and renamed or re-aliased on
the right side, as in a self join with `toDF(columns)`): Spark 3.5's analyzer leaves both sides with the same
attribute there, and Spark's optimizer would then merge them.

## Raising the broadcast threshold

Spark's default `spark.sql.autoBroadcastJoinThreshold` (10 MiB) is sized for its own hash relations. Enzyme
holds the same build sides in a quarter to a half of that memory, so the same memory budget allows a higher
threshold: more joins become broadcast hash joins instead of shuffles and sort-merge joins.

A reasonable start is a few times the default, for example 50 MB, then raise it while the driver and the
executors have room:

```
--conf spark.sql.autoBroadcastJoinThreshold=50MB
```

What to keep in mind:

- Broadcast relations are held on the driver and on every executor, and a stage holds all its relations at
  once. Size the threshold to executor memory, not to the data.
- The threshold is compared with the planner's size estimate, so the same value broadcasts fewer joins as the
  data grows.
- Build sides with many rows per key (a large fact table joined on a low-cardinality key) are slow to probe
  however they are stored, and can be slower as a broadcast than as a sort-merge join. Check the plans of
  the queries whose joins change.
- Spark's own limits on a broadcast still apply.

One data point, TPC-DS SF 10 in local mode with an 8 GiB heap, threshold raised to 200 MiB: the plans of 34 of
103 queries changed. Against vanilla Spark at the default threshold, Enzyme took 0.91 of the total time
(geometric mean 0.94) and vanilla Spark at 200 MiB took 1.48x, mostly q72, whose build side has 14.3 million
rows on 102,000 keys (323 s, against 51 s with Enzyme and about 36 s for vanilla Spark at the default
threshold). The broadcast relations took 5.8 GB with Enzyme, against 4.5 GB for vanilla Spark at 10 MiB and
24.8 GB at 200 MiB.

## Configuration

Every key is a Spark SQL conf, settable per session with `SET`. The ones you are most likely to touch:

| Key | Default | Meaning |
|---|---|---|
| `spark.enzyme.broadcast.enabled` | `true` | When false, every broadcast hash join uses Spark's built-in relation. |
| `spark.enzyme.broadcast.planning.builtinSize` | `false` | Report the built-in relation's size to planning (plans as on vanilla Spark). |
| `spark.enzyme.broadcast.build.threads` | max(1, min(4, cores / 2)) | Threads one build may use on the driver. |
| `spark.enzyme.broadcast.values.v2.longKey.maxColumns` | `0` | Long-keyed build sides with more stored value columns keep their rows as they are (0 = no limit). |
| `spark.enzyme.asof.enabled` | `true` | Run `Dataset.joinAsOf` as Enzyme's broadcast or sort-merge as-of join. |
| `spark.enzyme.asof.ties` | `any` | Right rows with the same key and as-of value: `any` (as Spark), or `last` / `first` by the other right columns read. |

All keys: [docs/CONFIGURATION.md](docs/CONFIGURATION.md).

## Observability

- **Spark 4:** with the explain provider registered, `EXPLAIN` and the SQL tab end with an
  `Extended Information (Enzyme)` block with an entry per broadcast hash join (what was built, size, built-in estimate, build
  time, or why it fell back).
- **Spark 3.5:** the same report from
  `io.github.revhaus.enzyme.EnzymeExplain.explain(df.queryExecution.executedPlan)`, or one driver log line per
  build. From PySpark:
  `spark._jvm.io.github.revhaus.enzyme.EnzymeExplain.explain(df._jdf.queryExecution().executedPlan())`.
- **Every version:** SQL metrics on the broadcast exchange, a metrics source `enzyme`, a startup self-check.

Details: [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md).

## Known limitations

- Large sparse 64-bit keys (random ids, hashes, 10M+ distinct): probes 1.2-1.5x slower than Spark's relation.
- Wide fixed-width rows with a long key: each hit decodes the record (17 columns: +22 ns at 1M rows); see
  `values.v2.longKey.maxColumns`.
- Long keys between 30% and 3% density use the perfect hash, slower than a dense table would be at 10M keys.
- With 1-2 build threads (drivers with up to 4 cores by default), a long-key build takes about 1.5x Spark's build
  time.
- Build sides with string value columns save less memory (the index and page slack only).
- The saving is in driver and executor memory, not in network bytes (LZ4-compressed sizes are similar).

Numbers and workarounds: [docs/PERFORMANCE.md](docs/PERFORMANCE.md).

## Building and contributing

```
scripts/sbt.sh -batch core/test enzymeSpark41/test   # core and one Spark / Scala row
scripts/test_all.sh                                   # every row, as CI does (alias testAll)
```

[CONTRIBUTING.md](CONTRIBUTING.md) (source layout, pull requests), [docs/RELEASING.md](docs/RELEASING.md).
Apache License 2.0.
