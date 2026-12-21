/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.bench

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter
import org.apache.spark.sql.execution.joins._
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.Platform

/**
 * Benchmark build sides. Every row is a pure function of its row number, so a build side is generated on the
 * fly, never held as a collection, and is the same in every JVM. All keys are unique.
 *
 * Keys (`key`):
 *  - `long`: sparse 64-bit keys (random-looking ids): the perfect hash
 *  - `dense`: consecutive longs: the dense table
 *  - `dens<N>`: one key in every N consecutive longs (density 1 / N)
 *  - `pct<P>`: keys spread evenly over a range at density P% (`1000 + floor(i * 100 / P)`), holes in between
 *  - `strided`: hourly timestamps in microseconds (`base + i * 3600000000`): the strided dense table
 *  - `string`: 8 to 64 bytes
 *  - `composite`: two bigint columns, (order id, line number 0..7): a key row of 24 bytes
 *
 * Values (`value`):
 *  - `narrow`: one bigint after the key (24-byte rows with a long key)
 *  - `fixed<N>`: the first N columns of a fixed-width row of 17 columns (9 bigint, 4 int, date, 2 double,
 *    boolean), N in 1..17; `fixed17` is a 152-byte row with a long key
 *  - `wide`: `fixed17` plus two strings of 16..48 and 72..112 bytes (about 300-byte rows)
 *  - `keyonly`: the key column only (a key-only relation: semi / anti joins and joins that use no build column)
 */
object BenchData {

  def mix(x: Long): Long = {
    var z = x + 0x9E3779B97F4A7C15L
    z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L
    z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL
    z ^ (z >>> 31)
  }

  private def mod(x: Long, m: Long): Long = java.lang.Long.remainderUnsigned(x, m)

  /** The first key of `strided`: a timestamp of 2023 in microseconds. */
  val StrideBase: Long = 1700000000000000L
  val Stride: Long = 3600000000L

  /** Key indexes from here on are never in a build side. */
  val MissBase: Long = 1L << 40

  private val FixedColumns: Seq[StructField] = Seq(
    StructField("id2", LongType), StructField("ts", LongType), StructField("qty", LongType),
    StructField("amount", LongType), StructField("cents", LongType), StructField("code", LongType),
    StructField("flag8", LongType), StructField("seq", LongType), StructField("opt", LongType),
    StructField("pct", IntegerType), StructField("zip", IntegerType), StructField("day", DateType),
    StructField("status", IntegerType), StructField("price", DoubleType), StructField("rate", DoubleType),
    StructField("active", BooleanType), StructField("spare", LongType))

  final case class Shape(key: String, value: String, rows: Int) {
    val stringKey: Boolean = key == "string"
    val compositeKey: Boolean = key == "composite"
    val bytesKey: Boolean = stringKey || compositeKey
    val denseStep: Int = if (key == "dense") 1 else if (key.startsWith("dens")) key.stripPrefix("dens").toInt else 0
    val strided: Boolean = key == "strided"
    /** `pct<P>`: density P% (1..100), keys spread evenly. */
    val densePct: Int = if (key.startsWith("pct")) key.stripPrefix("pct").toInt else 0
    require(densePct >= 0 && densePct <= 100, s"key $key")
    require(bytesKey || strided || denseStep > 0 || densePct > 0 || key == "long", s"key $key")

    val keyOnly: Boolean = value == "keyonly"
    val fixedColumns: Int = value match {
      case "narrow" | "keyonly" => 0
      case "wide" => 17
      case v if v.startsWith("fixed") => v.stripPrefix("fixed").toInt
      case v => sys.error(s"value $v")
    }
    require(fixedColumns <= 17, "fixed<N>: N <= 17")
    val strings: Boolean = value == "wide"

    val keyColumns: Int = if (compositeKey) 2 else 1
    val schema: StructType = {
      val keys =
        if (stringKey) Seq(StructField("k", StringType, nullable = false))
        else if (compositeKey) Seq(StructField("k1", LongType, nullable = false), StructField("k2", LongType, nullable = false))
        else Seq(StructField("k", LongType, nullable = false))
      val values =
        if (keyOnly) Nil
        else if (fixedColumns == 0) Seq(StructField("a", LongType, nullable = false))
        else FixedColumns.take(fixedColumns) ++
          (if (strings) Seq(StructField("name", StringType), StructField("descr", StringType)) else Nil)
      StructType(keys ++ values)
    }
    val numFields: Int = schema.length
    /** The join key, bound to the build row. */
    val keyExprs: Seq[Expression] =
      (0 until keyColumns).map(i => BoundReference(i, schema(i).dataType, nullable = false))

    /** The long key of key index `ki` (any `ki`, also the miss range). */
    def longKey(ki: Long): Long =
      if (strided) StrideBase + ki * Stride
      else if (densePct > 0) 1000L + ki * 100 / densePct
      else if (denseStep == 1) 1000L + ki
      else if (denseStep > 1) 1000L + ki * denseStep + mod(mix(ki), denseStep)
      else mix(ki)

    /** A long key that is not in the build side, from a random `r`. */
    def missLongKey(r: Long): Long =
      if (strided) {
        // half between two keys, half outside the range
        val ki = mod(mix(r), rows.toLong)
        if ((r & 1) == 0) StrideBase + ki * Stride + 1 + mod(r >>> 1, Stride - 1)
        else if ((r & 2) == 0) StrideBase + (rows + ki) * Stride
        else StrideBase - (1 + ki) * Stride
      } else if (densePct > 0) {
        // half in a hole of the range (when there are holes), half outside the range
        val span = (rows.toLong - 1) * 100 / densePct + 1
        var k = -1L
        var t = 0L
        while (k < 0 && densePct < 100 && (r & 1) == 0 && t < 64) {
          val off = mod(mix(r + t), span)
          // off is a key exactly when some ki has ki * 100 / densePct == off
          val ki = (off * densePct + 99) / 100
          if (ki * 100 / densePct != off) k = 1000L + off
          t += 1
        }
        if (k >= 0) k
        else if ((r & 2) == 0) 1000L + span + mod(mix(r), rows.toLong)
        else 999L - mod(mix(r), rows.toLong)
      } else if (denseStep == 1) {
        // outside the range, on both sides
        if ((r & 1) == 0) 1000L + rows + mod(mix(r), rows.toLong) else 999L - mod(mix(r), rows.toLong)
      } else if (denseStep > 1) {
        // a hole inside the range
        val ki = mod(mix(r), rows.toLong)
        val used = mod(mix(ki), denseStep)
        1000L + ki * denseStep + (used + 1 + mod(r, denseStep - 1)) % denseStep
      } else mix(MissBase + mod(mix(r), 1L << 39))

    /** The two columns of a composite key: (order id, line 0..7); misses are lines 8..15 of an existing order. */
    def compositeKey1(ki: Long): Long = 1000L + (ki >>> 3)
    def compositeKey2(ki: Long): Long = ki & 7L
    def missComposite2(r: Long): Long = 8L + (r & 7L)

    def name: String = s"$key-$value-$rows"
  }

  private val Alphabet: Array[Byte] =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".getBytes("US-ASCII")

  /** Writes the string key of key index `ki` into `out` and returns its length (8..64 bytes, unique). */
  def stringKey(ki: Long, out: Array[Byte]): Int = {
    val h = mix(ki ^ 0x5DEECE66DL)
    val len = 8 + mod(h, 57).toInt
    var i = 0
    // 8 characters of 6 bits: unique for ki < 2^48
    while (i < 8) { out(i) = Alphabet(((ki >>> (6 * i)) & 63).toInt); i += 1 }
    var x = h
    while (i < len) {
      x ^= x << 13; x ^= x >>> 7; x ^= x << 17
      out(i) = Alphabet((x & 63).toInt)
      i += 1
    }
    len
  }

  /** Generates the rows of a shape into one reused `UnsafeRow`. */
  final class RowGen(val shape: Shape) {
    private val writer = new UnsafeRowWriter(shape.numFields, 256)
    private val buf = new Array[Byte](128)

    private def filler(seed: Long, len: Int): Unit = {
      var x = seed | 1L
      var i = 0
      while (i < len) {
        x ^= x << 13; x ^= x >>> 7; x ^= x << 17
        buf(i) = Alphabet((x & 63).toInt)
        i += 1
      }
    }

    def row(i: Long): UnsafeRow = {
      val s = shape
      val w = writer
      w.reset()
      w.zeroOutNullBytes()
      if (s.stringKey) w.write(0, buf, 0, stringKey(i, buf))
      else if (s.compositeKey) { w.write(0, s.compositeKey1(i)); w.write(1, s.compositeKey2(i)) }
      else w.write(0, s.longKey(i))
      val o = s.keyColumns - 1
      val h = mix(i ^ 0x1234567L)
      val n = s.fixedColumns
      if (s.keyOnly) {
        // the key alone
      } else if (n == 0) {
        w.write(o + 1, mod(h, 1000000L))
      } else {
        if (n >= 1) w.write(o + 1, mod(h, 1000000000000L))                             // id2
        if (n >= 2) w.write(o + 2, 1700000000000000L + mod(mix(h), 31536000000000L))     // ts: one year
        if (n >= 3) w.write(o + 3, mod(h >>> 7, 1000L))                                  // qty
        if (n >= 4) w.write(o + 4, mod(h >>> 11, 1000000L))                              // amount
        if (n >= 5) w.write(o + 5, mod(h >>> 13, 100000000L))                            // cents
        if (n >= 6) w.write(o + 6, (h >>> 17) & 0xFFFFL)                                 // code
        if (n >= 7) w.write(o + 7, (h >>> 33) & 0xFFL)                                   // flag8
        if (n >= 8) w.write(o + 8, i)                                                    // seq
        if (n >= 9) {                                                                    // opt: 10% null
          if (mod(h >>> 5, 10L) == 0) w.setNullAt(o + 9) else w.write(o + 9, mod(h >>> 23, 50000L))
        }
        if (n >= 10) w.write(o + 10, mod(h >>> 3, 101L).toInt)                           // pct
        if (n >= 11) w.write(o + 11, mod(h >>> 9, 100000L).toInt)                        // zip
        if (n >= 12) w.write(o + 12, 18000 + mod(h >>> 19, 2000L).toInt)                 // day
        if (n >= 13) w.write(o + 13, mod(h >>> 29, 10L).toInt)                           // status
        if (n >= 14) w.write(o + 14, mod(h >>> 2, 1000000L) / 100.0)                     // price
        if (n >= 15) w.write(o + 15, (h >>> 11).toDouble / (1L << 53))                   // rate
        if (n >= 16) w.write(o + 16, (h & 1L) == 1L)                                     // active
        if (n >= 17) w.write(o + 17, 0L)                                                 // spare: constant
        if (s.strings) {
          val l1 = 16 + mod(h >>> 41, 33L).toInt                                         // name: 16..48
          filler(h, l1)
          w.write(o + 18, buf, 0, l1)
          val l2 = 72 + mod(h >>> 47, 41L).toInt                                         // descr: 72..112
          filler(mix(h), l2)
          w.write(o + 19, buf, 0, l2)
        }
      }
      w.getRow
    }

    def iterator: Iterator[InternalRow] = new Iterator[InternalRow] {
      private var i = 0L
      override def hasNext: Boolean = i < shape.rows
      override def next(): InternalRow = { val r = row(i); i += 1; r }
    }
  }

  /**
   * The rows of a build side generated once into packed long arrays (a length word, then the row), read back
   * through one reused `UnsafeRow`: the input of a build benchmark costs a copy per row, not a generator.
   */
  final class PackedRows(shape: Shape) {
    private val ChunkWords = 1 << 24
    private val chunks = {
      val out = scala.collection.mutable.ArrayBuffer(new Array[Long](ChunkWords))
      var used = 0
      val gen = new RowGen(shape)
      var i = 0L
      while (i < shape.rows) {
        val r = gen.row(i)
        val words = 1 + (r.getSizeInBytes + 7) / 8
        if (used + words > ChunkWords) {
          out(out.length - 1) = java.util.Arrays.copyOf(out.last, used)
          out += new Array[Long](ChunkWords)
          used = 0
        }
        val c = out.last
        c(used) = r.getSizeInBytes
        Platform.copyMemory(r.getBaseObject, r.getBaseOffset, c, Platform.LONG_ARRAY_OFFSET + 8L * (used + 1),
          r.getSizeInBytes)
        used += words
        i += 1
      }
      if (used < ChunkWords) out(out.length - 1) = java.util.Arrays.copyOf(out.last, used)
      out.toArray
    }

    def iterator: Iterator[InternalRow] = new Iterator[InternalRow] {
      private val row = new UnsafeRow(shape.numFields)
      private var left = shape.rows
      private var chunk = 0
      private var pos = 0
      override def hasNext: Boolean = left > 0
      override def next(): InternalRow = {
        if (pos >= chunks(chunk).length) { chunk += 1; pos = 0 }
        val c = chunks(chunk)
        val size = c(pos).toInt
        row.pointTo(c, Platform.LONG_ARRAY_OFFSET + 8L * (pos + 1), size)
        pos += 1 + (size + 7) / 8
        left -= 1
        row
      }
    }
  }

  /**
   * Builds a relation the way the broadcast mode does. `impl`: `builtin` (Spark's relation,
   * `HashedRelation.apply`), `enzyme` (the product defaults, or `conf`), `enzyme-rows` (value rows kept as
   * they are: `spark.enzyme.broadcast.values.v2 = off`).
   */
  def build(impl: String, shape: Shape, input: Iterator[InternalRow],
      conf: CompactBuildConf = CompactBuildConf()): HashedRelation = impl match {
    case "builtin" =>
      SparkShims.instance.stockRelation(input, shape.keyExprs, Some(shape.rows.toLong), isNullAware = false)
    case "enzyme" =>
      CompactRelationBuilder.build(input, shape.keyExprs, Some(shape.rows.toLong), isNullAware = false, conf,
        Some(shape.schema.map(_.dataType)))
    case "enzyme-rows" => build("enzyme", shape, input, conf.copy(valuesV2 = "off"))
    case other => sys.error(s"impl $other")
  }

  def build(impl: String, shape: Shape): HashedRelation = build(impl, shape, new RowGen(shape).iterator)

  /**
   * Probe keys: `count` keys, each a hit with probability hitPct / 100 (a uniformly chosen build key) or a key
   * that is not in the build side. Long keys in `longs`; bytes keys (string, composite) as key rows laid out in
   * `bytes`, row `i` at `offsets(i)` with `sizes(i)` bytes, as the join's key projection produces them.
   */
  final class Probes(shape: Shape, count: Int, hitPct: Int, seed: Long) {
    var longs: Array[Long] = _
    var bytes: Array[Byte] = _
    var offsets: Array[Int] = _
    var sizes: Array[Int] = _

    {
      val tmp = new Array[Byte](64)
      val keyWriter = new UnsafeRowWriter(shape.keyColumns, 64)
      if (shape.bytesKey) {
        bytes = new Array[Byte](count * 88)
        offsets = new Array[Int](count)
        sizes = new Array[Int](count)
      } else {
        longs = new Array[Long](count)
      }
      var cursor = 0
      var i = 0
      while (i < count) {
        val r = mix(seed + i)
        val hit = mod(r, 100L) < hitPct
        val pick = mod(mix(r), shape.rows.toLong)
        if (shape.bytesKey) {
          keyWriter.reset()
          keyWriter.zeroOutNullBytes()
          if (shape.stringKey) {
            keyWriter.write(0, tmp, 0, stringKey(if (hit) pick else MissBase + pick, tmp))
          } else {
            keyWriter.write(0, shape.compositeKey1(pick))
            keyWriter.write(1, if (hit) shape.compositeKey2(pick) else shape.missComposite2(r))
          }
          val k = keyWriter.getRow
          Platform.copyMemory(k.getBaseObject, k.getBaseOffset, bytes, Platform.BYTE_ARRAY_OFFSET + cursor,
            k.getSizeInBytes)
          offsets(i) = cursor
          sizes(i) = k.getSizeInBytes
          cursor += k.getSizeInBytes
        } else {
          longs(i) = if (hit) shape.longKey(pick) else shape.missLongKey(r)
        }
        i += 1
      }
    }
  }
}
