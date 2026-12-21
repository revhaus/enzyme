/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.util.Locale

import org.apache.spark.internal.Logging
import org.apache.spark.network.util.ByteUnit
import org.apache.spark.sql.enzyme.EnzymeConf
import org.apache.spark.sql.internal.SQLConf

import io.github.revhaus.enzyme.core.{Arena, BuildPool, LongIndex}

/**
 * Session configuration of the broadcast feature (compact hashed relations), `spark.enzyme.broadcast.*`
 * (`EnzymeConf`). The entries are ordinary SQL confs (settable per session, listed by `SET -v`); they are read
 * on the driver when the rule swaps a broadcast mode and travel with the mode as a snapshot.
 *
 * Lives in this package (not in the public package `io.github.revhaus.enzyme`) because Spark's
 * `ConfigBuilder` is `private[spark]`.
 */
object CompactConf extends Logging {

  /** The feature name: keys `spark.enzyme.broadcast.*`, metrics `broadcast.*`. */
  val Feature: String = "broadcast"

  private def buildConf(key: String) = EnzymeConf.buildConf(Feature, key)

  val ENABLED = buildConf("enabled")
    .doc("When false the rule does not touch any plan: every broadcast hash join uses Spark's built-in " +
      "relation.")
    .version("0.1.0")
    .booleanConf
    .createWithDefault(true)

  val MIN_ROWS_LONG = buildConf("minRows.long")
    .doc("Build sides with a single long (or packed integral) key and fewer rows than this keep Spark's " +
      "built-in relation. 0 (the default): every build side gets a compact relation.")
    .version("0.1.0")
    .longConf
    .checkValue(_ >= 0, "must not be negative")
    .createWithDefault(CompactBuildConf.DefaultMinRowsLong)

  val MIN_ROWS_BYTES = buildConf("minRows.bytes")
    .doc("The same threshold for every other key (strings, composite keys, dates, decimals).")
    .version("0.1.0")
    .longConf
    .checkValue(_ >= 0, "must not be negative")
    .createWithDefault(0L)

  val KEY_ONLY_ENABLED = buildConf("keyOnly.enabled")
    .doc("Store no value bytes when every build column is a losslessly encoded key column.")
    .version("0.1.0")
    .booleanConf
    .createWithDefault(true)

  val NULL_AWARE_ENABLED = buildConf("nullAware.enabled")
    .doc("Build compact relations for null-aware anti joins (NOT IN). When false they keep Spark's " +
      "built-in relation.")
    .version("0.1.0")
    .booleanConf
    .createWithDefault(true)

  val DATE_AS_LONG_ENABLED = buildConf("dateAsLong.enabled")
    .doc("Index a single date / timestamp / timestamp_ntz / decimal(p <= 18) key as a long.")
    .version("0.1.0")
    .booleanConf
    .createWithDefault(true)

  val DENSE_MIN_DENSITY = buildConf("dense.minDensity")
    .doc("Long keys are indexed by a dense table (4 bytes per value of the key range, about twice as fast " +
      "to probe as the perfect hash on large build sides) when more than this share of the range " +
      "[min key, max key] is used; below it by a perfect hash (about 5.4 bytes per key, or 13.4 when the " +
      "key has to be stored). A range of at most 1024 values is always dense. A lower value trades memory for probe " +
      "speed: at density d the dense table costs 4 / d bytes per key.")
    .version("0.1.0")
    .doubleConf
    .checkValue(v => v > 0.0 && v <= 1.0, "must be in (0, 1]")
    .createWithDefault(LongIndex.DEFAULT_MIN_DENSITY)

  val DENSE_STRIDED_ENABLED = buildConf("dense.strided.enabled")
    .doc("Long keys whose distances to the smallest key share a common divisor (hourly timestamps, scaled " +
      "decimals, ids with a step) may use a dense table with one slot per min + i * stride, judged by the " +
      "density rule after dividing by the stride. When false only stride 1 is used.")
    .version("0.1.0")
    .booleanConf
    .createWithDefault(true)

  val DENSE_DIRECT_ENABLED = buildConf("dense.direct.enabled")
    .doc("Dense long keys without duplicates (stride 1) drop the dense table: a build side whose values are " +
      "stored as records of one size keeps them at (key - min key) * record size, with a presence bitmap (one " +
      "bit per value of the key range) when the keys leave holes, whenever that is not larger than the dense " +
      "table with its records (for 8-byte records from about 52% density on) and its build would not peak " +
      "much above the table's (rows arriving in key order); a build side without stored " +
      "values (semi, anti and existence joins, NOT IN) keeps only the bitmap, or nothing when the keys fill the " +
      "range. A hit reads the record without the table load. When false every dense build keeps the table.")
    .version("0.2.0")
    .booleanConf
    .createWithDefault(true)

  val DENSE_MAX_GROWTH = buildConf("dense.maxGrowth")
    .internal()
    .doc("Long keys below dense.minDensity still get the dense table when the relation with it is at most " +
      "(1 + this) times the relation with the perfect hash (both estimated at build time: the dense table " +
      "at 4 bytes per value of the key range plus the rows, against about 5.4 bytes per key plus the rows " +
      "and the stored key). The dense table is faster to probe at any density (one load instead of three " +
      "dependent ones). 0 = only the density rule.")
    .version("0.1.0")
    .doubleConf
    .checkValue(v => v >= 0.0 && v <= 100.0, "must be in [0, 100]")
    .createWithDefault(CompactBuildConf.DefaultDenseMaxGrowth)

  val KEY_FROM_ROW_ENABLED = buildConf("keyFromRow.enabled")
    .doc("Perfect-hash long keys: do not store the key when it can be read back from the stored row (a " +
      "bare integral, date, timestamp or decimal(p <= 18) column, or integral columns packed into a long); " +
      "saves 8 bytes per distinct key. When false the key is always stored in front of its rows.")
    .version("0.1.0")
    .booleanConf
    .createWithDefault(true)

  val PLANNING_BUILTIN_SIZE = buildConf("planning.builtinSize")
    .doc("When true, a compact relation reports to the driver the size Spark's built-in relation (" +
      "LongHashedRelation / UnsafeHashedRelation) of the same rows would have reported (its hash table " +
      "and data pages, page slack included) instead of its real size. That number is the broadcast exchange's 'data size' metric, which adaptive execution uses as " +
      "the statistics of the broadcast stage and which is checked against " +
      "spark.sql.maxBroadcastTableSize; with it, plans and that check behave as on vanilla Spark. The memory " +
      "actually used is still the compact size (executors always report the real size). Default false: " +
      "planning sees the real, smaller size, so adaptive plans can differ from vanilla Spark's (more " +
      "broadcast joins, fewer shuffles) and build sides that vanilla Spark refuses as too large can pass.")
    .version("0.1.0")
    .booleanConf
    .createWithDefault(false)

  val OBSERVABILITY_BUILTIN_SIZE = buildConf("observability.builtinSize")
    .doc("When true, every compact build also estimates the size Spark's built-in relation of the same rows " +
      "would have, for the 'built-in relation size' SQL metric and EXPLAIN (how much memory the compact " +
      "relation saves). It costs a few operations per build row, about 1% of the build time for long keys. " +
      "When false the estimate is skipped and the metric is not set after a compact " +
      "build, unless planning.builtinSize is on (which needs the estimate).")
    .version("0.1.0")
    .booleanConf
    .createWithDefault(true)

  val VALUES_V2 = buildConf("values.v2")
    .doc("The v2 value format: stored rows are kept as compact records and decoded on a hit, instead of as " +
      "the UnsafeRow bytes. 'off': never. 'fixed' (the default): build sides whose stored value columns " +
      "are all fixed-width (boolean, integral, float / double, date, timestamp, timestamp_ntz, " +
      "decimal(p <= 18), year-month and day-time intervals), after the columns that are rebuilt from the " +
      "key; each column is stored as (value - minimum) in whole bytes, no bytes for a constant column, " +
      "floats and doubles as they are, a null bit only for columns that have nulls. 'auto' and 'all' will " +
      "add build sides with string value columns in a later version; until then they behave as 'fixed' and log a " +
      "warning. The rows a join sees are byte for byte those of vanilla Spark in every mode.")
    .version("0.1.0")
    .stringConf
    .transform(_.toLowerCase(Locale.ROOT))
    .checkValues(Set("off", "fixed", "auto", "all"))
    .createWithDefault(CompactBuildConf.DefaultValuesV2)

  val VALUES_V2_CODEGEN = buildConf("values.v2.codegen")
    .doc("Decode v2 rows with code generated and compiled per row format on each executor (cached per JVM " +
      "by format). When false, or when compiling fails (logged as a warning), a generic decoder is used, " +
      "which is 2-3 times slower per row.")
    .version("0.1.0")
    .booleanConf
    .createWithDefault(true)

  val VALUES_V2_LONG_KEY_MAX_COLUMNS = buildConf("values.v2.longKey.maxColumns")
    .doc("Build sides indexed by a long key (dense table or perfect hash) with more stored value columns than " +
      "this keep their rows as they are (v1) instead of v2 records: every hit decodes the whole record, about " +
      "1.2 ns per stored column, so wide fixed-width rows probe slower in v2 while they take about half the " +
      "memory. 0 (the default): no limit. Build sides with other keys are not affected.")
    .version("0.1.0")
    .intConf
    .checkValue(_ >= 0, "must not be negative")
    .createWithDefault(0)

  val VALUES_V2_BUILD_CODEGEN_MIN_ROWS = buildConf("values.v2.buildCodegen.minRows")
    .doc("The v2 build gathers its column statistics and encodes the records with code generated per row " +
      "format (cached per JVM, compiled on a background thread while the build goes on; the build uses the " +
      "generic code until the compiled class is ready, both write the same bytes). A build starts a compile " +
      "only from this many rows on, where the time saved exceeds the compile; classes compiled before are " +
      "used by builds of any size. -1: never generate build code. values.v2.codegen = false also turns it off.")
    .version("0.1.0")
    .longConf
    .checkValue(_ >= -1, "must be -1 or more")
    .createWithDefault(CompactBuildConf.DefaultV2BuildCodegenMinRows)

  val BUILD_THREADS = buildConf("build.threads")
    .doc("Threads one build of a compact relation may use on the driver for sorting the key hashes and " +
      "searching the perfect hash (the rows are still read and written by the thread of the broadcast). " +
      "Default: max(1, min(4, available processors / 2)). The helper threads are shared: all builds running at " +
      "the same time use at most (available processors / 2) of them, and a build that gets none runs on " +
      "its own thread. 1 = no helper threads. The relation built does not depend on this setting.")
    .version("0.1.0")
    .intConf
    .checkValue(_ >= 1, "must be at least 1")
    .createWithDefault(BuildPool.defaultThreads())

  val ARENA_CHUNK_SIZE = buildConf("arena.chunkSize")
    .doc("Size of one arena chunk (a long[]), a power of two between 64 bytes and 1 GiB. A group head with " +
      "its first row, and every further row, must fit into one chunk, otherwise Spark's built-in relation is built. " +
      "When the rows of one key have different sizes and together do not fit into a chunk, that relation's " +
      "chunks are made large enough for them (up to the larger of this size and 256 MiB; above that, Spark's " +
      "built-in relation is built).")
    .version("0.1.0")
    .bytesConf(ByteUnit.BYTE)
    .checkValue(
      v => v >= (8L << Arena.MIN_CHUNK_SHIFT) && v <= (8L << Arena.MAX_CHUNK_SHIFT) && (v & (v - 1)) == 0,
      "must be a power of two between 64 bytes and 1 GiB")
    .createWithDefault(8L << Arena.DEFAULT_CHUNK_SHIFT)

  val VERIFY = buildConf("verify")
    .internal()
    .doc("Tests only: build Spark's built-in relation as well and compare every key and row; a difference fails " +
      "the broadcast. Doubles the build memory.")
    .version("0.1.0")
    .booleanConf
    .createWithDefault(false)

  val STARTUP_CHECK = buildConf("startupCheck")
    .doc("Self-check on the first use of the rule in a Spark application, on a background thread, in a " +
      "separate session; it logs a warning if a trivial broadcast hash join does not get the compact mode. " +
      "'plan' (the default) only applies the planner rules, without and with AQE's stage rule, and runs no " +
      "job; 'off' disables it. The former value 'run' (which also executed the join) was removed and is " +
      "rejected.")
    .version("0.1.0")
    .stringConf
    .transform(_.toLowerCase(Locale.ROOT))
    .checkValue(_ != "run", "the value 'run' was removed (it ran Spark jobs at startup); use 'plan' or 'off'")
    .checkValues(Set("plan", "off"))
    .createWithDefault("plan")

  /** Forces the registration of the entries (the extension calls it). */
  def register(): Unit = ()

  def enabled(conf: SQLConf): Boolean = conf.getConf(ENABLED)

  private[joins] def snapshot(conf: SQLConf): CompactBuildConf = CompactBuildConf(
    enabled = conf.getConf(ENABLED),
    minRowsLong = conf.getConf(MIN_ROWS_LONG),
    minRowsBytes = conf.getConf(MIN_ROWS_BYTES),
    keyOnlyEnabled = conf.getConf(KEY_ONLY_ENABLED),
    nullAwareEnabled = conf.getConf(NULL_AWARE_ENABLED),
    longIndexForFixedKeys = conf.getConf(DATE_AS_LONG_ENABLED),
    chunkShift = java.lang.Long.numberOfTrailingZeros(conf.getConf(ARENA_CHUNK_SIZE)) - 3,
    denseMinDensity = conf.getConf(DENSE_MIN_DENSITY),
    denseMaxGrowth = conf.getConf(DENSE_MAX_GROWTH),
    denseStrided = conf.getConf(DENSE_STRIDED_ENABLED),
    denseDirect = conf.getConf(DENSE_DIRECT_ENABLED),
    keyFromRowEnabled = conf.getConf(KEY_FROM_ROW_ENABLED),
    stockLikeSize = conf.getConf(PLANNING_BUILTIN_SIZE),
    builtinSizeEstimate = conf.getConf(OBSERVABILITY_BUILTIN_SIZE),
    buildThreads = conf.getConf(BUILD_THREADS),
    valuesV2 = valuesV2(conf),
    v2Codegen = conf.getConf(VALUES_V2_CODEGEN),
    v2BuildCodegenMinRows = conf.getConf(VALUES_V2_BUILD_CODEGEN_MIN_ROWS),
    v2LongKeyMaxColumns = conf.getConf(VALUES_V2_LONG_KEY_MAX_COLUMNS))

  private val stage2Warned = new java.util.concurrent.atomic.AtomicBoolean()

  /** `off` or `fixed`: string value columns are not encoded yet, so `auto` and `all` are `fixed`. */
  private def valuesV2(conf: SQLConf): String = conf.getConf(VALUES_V2) match {
    case "off" => "off"
    case "fixed" => "fixed"
    case other =>
      if (stage2Warned.compareAndSet(false, true)) {
        logWarning(s"spark.enzyme.broadcast.values.v2=$other: build sides with string value columns are not " +
          "encoded yet; the setting behaves as 'fixed'")
      }
      "fixed"
  }
}
