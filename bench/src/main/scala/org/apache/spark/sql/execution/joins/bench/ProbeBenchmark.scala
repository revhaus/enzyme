/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.bench

import java.util.concurrent.TimeUnit

import org.openjdk.jmh.annotations._

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.execution.joins._
import org.apache.spark.unsafe.Platform

/**
 * The probe loop of a broadcast hash join: the calls the generated join code makes (`getValue` for unique
 * keys, `get` and iteration otherwise) on a read-only copy of the relation, and two field reads per returned
 * row (the first value column and the last column), as a join that projects build columns does.
 * One operation = one probe key; an invocation probes 2^20 keys out of 2^22 generated ones.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Threads(1)
abstract class ProbeBase {
  final val Batch = 1 << 20
  final val ProbeCount = 1 << 22

  private var shape: BenchData.Shape = _
  private var relation: HashedRelation = _
  private var probes: BenchData.Probes = _
  private var start = 0
  private var unique = false
  private var keyRow: UnsafeRow = _
  private var f1 = 0
  private var f2 = 0

  protected def prepare(impl: String, s: BenchData.Shape, hitPct: Int,
      conf: CompactBuildConf = CompactBuildConf()): Unit = {
    shape = s
    val built = BenchData.build(impl, s, new BenchData.RowGen(s).iterator, conf)
    relation = built.asReadOnlyCopy()
    unique = relation.keyIsUnique
    probes = new BenchData.Probes(s, ProbeCount, hitPct, 42L)
    keyRow = new UnsafeRow(s.keyColumns)
    // key-only rows have the key column only
    f1 = if (s.keyOnly) 0 else s.keyColumns
    f2 = s.numFields - 1
    start = 0
    System.gc()
    println(s"\n[probe-setup] impl=$impl shape=${s.name} hit=$hitPct class=${built.getClass.getSimpleName} " +
      s"unique=$unique estimatedSize=${built.estimatedSize}" +
      (if (impl.startsWith("enzyme")) s" $built" else ""))
  }

  protected def run(): Long = {
    val from = start
    start = (start + Batch) & (ProbeCount - 1)
    if (shape.bytesKey) bytesProbe(from) else longProbe(from)
  }

  private def longProbe(from: Int): Long = {
    val rel = relation
    val keys = probes.longs
    val a = f1
    val b = f2
    var sum = 0L
    var i = from
    val end = from + Batch
    if (unique) {
      while (i < end) {
        val row = rel.getValue(keys(i))
        if (row ne null) {
          val u = row.asInstanceOf[UnsafeRow]
          sum += u.getLong(a) + u.getLong(b)
        }
        i += 1
      }
    } else {
      while (i < end) {
        val it = rel.get(keys(i))
        if (it ne null) while (it.hasNext) {
          val u = it.next().asInstanceOf[UnsafeRow]
          sum += u.getLong(a) + u.getLong(b)
        }
        i += 1
      }
    }
    sum
  }

  private def bytesProbe(from: Int): Long = {
    val rel = relation
    val bytes = probes.bytes
    val offsets = probes.offsets
    val sizes = probes.sizes
    val key = keyRow
    val a = f1
    val b = f2
    var sum = 0L
    var i = from
    val end = from + Batch
    if (unique) {
      while (i < end) {
        key.pointTo(bytes, Platform.BYTE_ARRAY_OFFSET + offsets(i), sizes(i))
        val row = rel.getValue(key: InternalRow)
        if (row ne null) {
          val u = row.asInstanceOf[UnsafeRow]
          sum += u.getLong(a) + u.getLong(b)
        }
        i += 1
      }
    } else {
      while (i < end) {
        key.pointTo(bytes, Platform.BYTE_ARRAY_OFFSET + offsets(i), sizes(i))
        val it = rel.get(key: InternalRow)
        if (it ne null) while (it.hasNext) {
          val u = it.next().asInstanceOf[UnsafeRow]
          sum += u.getLong(a) + u.getLong(b)
        }
        i += 1
      }
    }
    sum
  }
}

/**
 * Probe time, built-in relation against Enzyme (product defaults), unique keys, 24-byte rows (a key and a
 * bigint; composite keys: two bigints and a bigint). `key`: see [[BenchData]]; `hitPct`: share of probe keys
 * found in the build side.
 */
class ProbeBenchmark extends ProbeBase {
  @Param(Array("builtin", "enzyme")) var impl: String = _
  @Param(Array("long", "dense", "strided", "string", "composite")) var key: String = _
  @Param(Array("100000", "1000000", "10000000")) var rows: Int = _
  @Param(Array("10", "90")) var hitPct: Int = _

  @Setup(Level.Trial)
  def setup(): Unit = prepare(impl, BenchData.Shape(key, "narrow", rows), hitPct)

  @Benchmark
  @OperationsPerInvocation(1048576)
  def probe(): Long = run()
}

/**
 * Long keys at density 1 / `step` (25%, 12.5%, 6.25% for 4, 8, 16): below the dense rule's 30% the build takes
 * the perfect hash (`hash`); `dense` forces the dense table on the same keys, `direct` forces dense direct
 * records with a presence bitmap (larger than the table at these densities, so never chosen by the build).
 * 24-byte rows.
 */
class DensityProbeBenchmark extends ProbeBase {
  @Param(Array("hash", "dense", "direct")) var index: String = _
  @Param(Array("4", "8", "16")) var step: Int = _
  @Param(Array("1000000", "10000000")) var rows: Int = _
  @Param(Array("90")) var hitPct: Int = _

  @Setup(Level.Trial)
  def setup(): Unit = {
    val tune: io.github.revhaus.enzyme.core.CompactIndexBuilder.Options => Unit = index match {
      case "dense" => o => { o.forceDense = true; o.denseDirect = false }
      // dense direct records forced below the density their memory rule allows
      case "direct" => o => { o.forceDense = true; o.forceDenseDirect = true }
      case _ => o => o.allowDense = false
    }
    prepare("enzyme", BenchData.Shape(s"dens$step", "narrow", rows), hitPct, CompactBuildConf(tuneIndex = tune))
  }

  @Benchmark
  @OperationsPerInvocation(1048576)
  def probe(): Long = run()
}

/**
 * Wide fixed-width value rows with a sparse long key: `columns` value columns (`fixed<N>` of [[BenchData]]).
 * `impl`: builtin, enzyme (v2 records, decoded on every hit), enzyme-rows (rows kept as they are, as
 * `values.v2.longKey.maxColumns` does above its limit). Two columns of every returned row are read.
 */
class WideRowProbeBenchmark extends ProbeBase {
  @Param(Array("builtin", "enzyme", "enzyme-rows")) var impl: String = _
  @Param(Array("1", "4", "8", "17")) var columns: Int = _
  @Param(Array("100000", "1000000", "10000000")) var rows: Int = _
  @Param(Array("90")) var hitPct: Int = _

  @Setup(Level.Trial)
  def setup(): Unit = prepare(impl, BenchData.Shape("long", s"fixed$columns", rows), hitPct)

  @Benchmark
  @OperationsPerInvocation(1048576)
  def probe(): Long = run()
}

/**
 * Dense unique long keys, the dense table (`table`, `spark.enzyme.broadcast.dense.direct.enabled = false`, the
 * 0.1 layout) against what the build picks by default (`direct`: records at their slot, a presence bitmap when
 * the range has holes; key-only builds: the bitmap alone). `shape` = key:value. Keys: `dense` (every value of
 * the range) or `pct<P>` (density P%); values: `narrow` (a bigint), `fixed4` (four fixed-width columns),
 * `keyonly` (the key column alone). Misses: outside the range, and holes of the range when it has any.
 */
class DenseDirectProbeBenchmark extends ProbeBase {
  @Param(Array("table", "direct")) var index: String = _
  @Param(Array("dense:narrow", "dense:fixed4", "pct70:narrow", "pct70:fixed4", "dense:keyonly", "pct40:keyonly"))
  var shape: String = _
  @Param(Array("1000000", "10000000")) var rows: Int = _
  @Param(Array("10", "90")) var hitPct: Int = _

  @Setup(Level.Trial)
  def setup(): Unit = {
    val Array(key, value) = shape.split(":")
    val tune: io.github.revhaus.enzyme.core.CompactIndexBuilder.Options => Unit =
      if (index == "table") o => o.denseDirect = false else CompactBuildConf.NoTuning
    prepare("enzyme", BenchData.Shape(key, value, rows), hitPct, CompactBuildConf(tuneIndex = tune))
  }

  @Benchmark
  @OperationsPerInvocation(1048576)
  def probe(): Long = run()
}
