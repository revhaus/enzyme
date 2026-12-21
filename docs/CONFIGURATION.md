# Setup and configuration

## Setup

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

Put the jar on the driver and executor classpath (`--packages` with the coordinates above, or `--jars` with a
downloaded or built jar) and enable the extension:

```
spark.sql.extensions=io.github.revhaus.enzyme.EnzymeExtensions
```

On Spark 4, also register the explain provider to see in `EXPLAIN` and in the SQL UI what each broadcast hash
join got (see [OBSERVABILITY.md](OBSERVABILITY.md)):

```
spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator
```

With `spark.kryo.registrationRequired=true`, also register the feature classes:

```
spark.kryo.registrator=io.github.revhaus.enzyme.EnzymeKryoRegistrator
```

### Building from source

Build the jar for your Spark and Scala version (sbt 1.11, JDK 17; `<version>` comes from git, see
[RELEASING.md](RELEASING.md)):

| Spark / Scala | sbt | jar (one jar, includes the core classes) |
|---|---|---|
| 4.3 / 2.13 | `sbt enzymeSpark43/package` | `spark/target/spark4.3-jvm-2.13/enzyme-spark4.3_2.13-<version>.jar` |
| 4.2 / 2.13 | `sbt enzymeSpark42/package` | `spark/target/spark4.2-jvm-2.13/enzyme-spark4.2_2.13-<version>.jar` |
| 4.1 / 2.13 | `sbt enzymeSpark41/package` | `spark/target/spark4.1-jvm-2.13/enzyme-spark4.1_2.13-<version>.jar` |
| 4.0 / 2.13 | `sbt enzymeSpark40/package` | `spark/target/spark4.0-jvm-2.13/enzyme-spark4.0_2.13-<version>.jar` |
| 3.5 / 2.13 | `sbt enzymeSpark35/package` | `spark/target/spark3.5-jvm-2.13/enzyme-spark3.5_2.13-<version>.jar` |
| 3.5 / 2.12 | `sbt enzymeSpark352_12/package` | `spark/target/spark3.5-jvm-2.12/enzyme-spark3.5_2.12-<version>.jar` |

## Configuration

All keys are Spark SQL confs (settable per session with `SET`; the public ones are listed by `SET -v`). Keys of a feature are
`spark.enzyme.<feature>.*`. There is no global `spark.enzyme.enabled`: each feature has its own switch, `spark.enzyme.broadcast.enabled`
(on by default) and `spark.enzyme.asof.enabled` (on by default).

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
| `spark.enzyme.broadcast.dense.direct.enabled` | `true` | Dense long keys without duplicates (consecutive ranges, not strided) drop the dense table. Build sides whose values are records of one size (v2 records, or fixed-size rows) keep each record at `(key - min) * record size`, with a presence bitmap (1 bit per value of the range) when the keys leave holes, whenever that is not larger than the dense table with its records (8-byte records from about 52% of the range used, 16-byte from 76%) and the build, replayed from the order the rows arrived in, would not hold much more memory at its peak than the table's build (rows arriving in key order: yes; scattered: usually not); build sides without stored values (semi / anti / existence joins, `NOT IN`) keep only the bitmap, or nothing when the keys fill the range. `false` = the dense table for every dense build (the 0.1 layout). |
| `spark.enzyme.broadcast.keyFromRow.enabled` | `true` | Perfect-hash long keys are not stored when they can be read back from the stored row. |
| `spark.enzyme.broadcast.planning.builtinSize` | `false` | Report to planning the size Spark's built-in relation would have (plans and `spark.sql.maxBroadcastTableSize` behave as on vanilla Spark). |
| `spark.enzyme.broadcast.observability.builtinSize` | `true` | Estimate the size Spark's built-in relation would have, for the `built-in relation size` metric and EXPLAIN (about 1% of build time); false skips it unless `planning.builtinSize` is on. |
| `spark.enzyme.broadcast.values.v2` | `fixed` | v2 value format: `off`, or `fixed` (value columns all fixed-width). `auto` and `all` behave as `fixed` for now. |
| `spark.enzyme.broadcast.values.v2.codegen` | `true` | Decode (and build) v2 rows with generated code; false = the generic code. |
| `spark.enzyme.broadcast.values.v2.buildCodegen.minRows` | `100000` | The v2 build compiles its statistics and encoder code (in the background, cached per JVM) from this many rows on; cached classes are used at any size; -1 = never. |
| `spark.enzyme.broadcast.values.v2.longKey.maxColumns` | `0` | Long-keyed build sides with more stored value columns keep their rows as they are (no v2 records); 0 = no limit. |
| `spark.enzyme.broadcast.build.threads` | max(1, min(4, cores / 2)) | Threads one build may use on the driver (sorting key hashes, perfect hash search). |
| `spark.enzyme.broadcast.arena.chunkSize` | `32m` | Arena chunk size, a power of two between 64 bytes and 1 GiB; a key's first row and every further row must fit into one chunk. When the rows of one key have different sizes and together do not fit into a chunk, that relation's chunks are made large enough for them (up to the larger of this size and 256 MiB; above that, Spark's built-in relation is built, fallback reason `groupTooLarge`). |
| `spark.enzyme.broadcast.startupCheck` | `plan` | Self-check on first use: `plan` (plans a trivial join without and with AQE's stage rule, runs no job; one warning if the mode is not swapped) or `off`. The former `run` mode was removed; the value is rejected. See [OBSERVABILITY.md](OBSERVABILITY.md). |
| `spark.enzyme.broadcast.dense.maxGrowth` | `0.0` | Internal: long keys below `dense.minDensity` still get the dense table when it is at most (1 + this) times the perfect-hash relation's estimated size; 0 = only the density rule. |
| `spark.enzyme.broadcast.verify` | `false` | Internal, tests only: build Spark's built-in relation too and compare every key and row. |

### `asof`

As-of joins built with `Dataset.joinAsOf` (PySpark `DataFrame._joinAsOf`, pandas-on-Spark `merge_asof`, Spark
Connect). On by default; README "How `asof` works" lists what is captured.

| Key | Default | Meaning |
|---|---|---|
| `spark.enzyme.asof.enabled` | `true` | When true, supported as-of joins run as Enzyme's broadcast as-of join or shuffled sort-merge as-of join instead of Spark's correlated subquery. Read when the query is analyzed: a DataFrame keeps the plan it was analyzed with. On Spark 4.3 the join is captured also when Spark's internal `spark.sql.join.sortMergeAsOfJoin.enabled` is true; set this key to `false` to run Spark's own sort-merge as-of operator. |
| `spark.enzyme.asof.broadcast.enabled` | `true` | Broadcast the right side when Spark's join selection would: a `BROADCAST` hint on it, or, without a `SHUFFLE_MERGE` or `SHUFFLE_HASH` hint (either side), a `SHUFFLE_REPLICATE_NL` hint (either side of an inner join; Spark ignores it on an outer join), a size of at most `spark.sql.autoBroadcastJoinThreshold` (Spark's estimate; under adaptive execution a finished stage's runtime size against `spark.sql.adaptive.autoBroadcastJoinThreshold`, falling back to `spark.sql.autoBroadcastJoinThreshold`); and the as-of type is integral, date, timestamp, timestamp_ntz or decimal with up to 18 digits. `false`: every captured join is shuffled (and joins without an equality key keep Spark's plan). |
| `spark.enzyme.asof.ties` | `any` | Several right rows with the same key and as-of value: `any` returns one of them, as Spark does (no extra sort; which one may change between runs). `last` / `first`: the last / first of them in the ascending order of the other right columns the query reads (sortable types only), so the answer does not depend on scan or shuffle order. The winner depends on which right columns the query reads: a query that reads other columns of the right side may get another row of the tie. |
