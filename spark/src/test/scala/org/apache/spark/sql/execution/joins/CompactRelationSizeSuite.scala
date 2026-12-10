/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.{ByteArrayOutputStream, ObjectOutputStream}
import java.util.Locale

import org.openjdk.jol.info.GraphLayout
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.SparkConf
import org.apache.spark.serializer.JavaSerializer
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression, GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * Quick size numbers, stock vs compact, on synthetic build sides (not a JMH benchmark). Printed as
 * MEASURE lines.
 *
 * The stock `estimatedSize` is what stock Spark reports in this JVM: it includes the slack of the last
 * memory page (16 MiB pages here).
 */
class CompactRelationSizeSuite extends AnyFunSuite {
  import CompactRelationTestSupport._

  private val conf = CompactBuildConf(minRowsLong = 0)
  private val rows = 500000

  private def serializedBytes(relation: HashedRelation): Long = {
    val bytes = new ByteArrayOutputStream()
    val out = new ObjectOutputStream(bytes)
    out.writeObject(relation)
    out.close()
    bytes.size().toLong
  }

  private def measure(name: String, shape: Shape, isNullAware: Boolean = false): Unit = {
    val side = new BuildSide(shape, 99L)
    val rowBytes = side.rows.map(_.getSizeInBytes.toLong).sum
    var t0 = System.nanoTime()
    val stock = side.stock(isNullAware)
    val stockMillis = (System.nanoTime() - t0) / 1000000
    t0 = System.nanoTime()
    val compact = side.compact(conf, isNullAware)
    val compactMillis = (System.nanoTime() - t0) / 1000000
    val state = compact match {
      case l: CompactLongHashedRelation => l.relationState
      case b: CompactBytesHashedRelation => b.relationState
      case other => fail(s"$name: ${other.getClass}")
    }
    val index = state.index
    val kind = compact.getClass.getSimpleName.stripPrefix("Compact").stripSuffix("HashedRelation") + "/" +
      Seq("dense", "mphf-long", "mphf-bytes")(index.header().keyMode)
    // scalastyle:off println
    println(String.format(Locale.ROOT,
      "MEASURE relation %s: rows=%d keys=%d kind=%s layout=%s input_row_bytes=%d stock_estimated=%d " +
        "compact_estimated=%d compact/stock=%.3f index_bytes_per_key=%.2f arena_bytes=%d " +
        "stock_serialized=%d compact_serialized=%d stock_build_ms=%d compact_build_ms=%d",
      name, Int.box(shape.rows), Long.box(index.numKeys()), kind, state.layout.toString.takeWhile(_ != '('),
      Long.box(rowBytes), Long.box(stock.estimatedSize), Long.box(compact.estimatedSize),
      Double.box(compact.estimatedSize.toDouble / stock.estimatedSize),
      Double.box(index.indexSizeInBytes().toDouble / math.max(1, index.numKeys())),
      Long.box(index.arena().sizeInBytes()), Long.box(serializedBytes(stock)), Long.box(serializedBytes(compact)),
      Long.box(stockMillis), Long.box(compactMillis)))
    // scalastyle:on println
    assert(compact.estimatedSize < stock.estimatedSize, name)
    // spot check that the measured relation answers like stock
    val sample = side.probeKeys.take(2000)
    sample.foreach { key =>
      assert((compact.getValue(key) == null) == (stock.getValue(key) == null), s"$name key $key")
    }
    stock.close()
  }

  test("sizes: long keys") {
    measure("long sparse unique, 2 fixed columns", Shape(Seq(LongType), Seq(IntegerType, LongType), rows))
    measure("long dense unique, 2 fixed columns",
      Shape(Seq(LongType), Seq(IntegerType, LongType), rows, keyDomain = rows * 2))
    measure("long sparse 50% duplicates, string value",
      Shape(Seq(LongType), Seq(StringType), rows, duplicates = 1))
    measure("packed int,int unique, 1 string column", Shape(Seq(IntegerType, IntegerType), Seq(StringType), rows))
  }

  test("sizes: bytes keys") {
    measure("string key unique, long + string value", Shape(Seq(StringType), Seq(LongType, StringType), rows))
    measure("long,long key unique, int value", Shape(Seq(LongType, LongType), Seq(IntegerType), rows))
    measure("date key 50% duplicates, 3 columns",
      Shape(Seq(DateType), Seq(LongType, StringType, DecimalType(18, 0)), rows, duplicates = 1))
    measure("decimal(18) key unique, 2 fixed columns",
      Shape(Seq(DecimalType(18, 0)), Seq(IntegerType, LongType), rows))
  }

  test("sizes: key-only and null-aware") {
    measure("int key-only sparse", Shape(Seq(IntegerType), Nil, rows))
    measure("int key-only dense", Shape(Seq(IntegerType), Nil, rows, keyDomain = rows * 2))
    measure("string key-only", Shape(Seq(StringType), Nil, rows))
    measure("date key-only dense", Shape(Seq(DateType), Nil, 30000, keyDomain = 40000))
    measure("null-aware long", Shape(Seq(LongType), Seq(StringType, LongType), rows), isNullAware = true)
    measure("null-aware string", Shape(Seq(StringType), Seq(StringType, LongType), rows), isNullAware = true)
  }

  // ------------------------------------------------------------------ estimatedSize against the object graph

  private def stateOf(relation: HashedRelation): CompactRelationState = relation match {
    case l: CompactLongHashedRelation => l.relationState
    case b: CompactBytesHashedRelation => b.relationState
    case other => fail(s"expected a compact relation, got ${other.getClass.getName}")
  }

  /** JOL: heap bytes of everything reachable from the roots. */
  private def retained(roots: AnyRef*): Long = GraphLayout.parseInstance(roots: _*).totalSize()

  test("estimatedSize counts the v2 format: a small relation of 200 columns, against JOL") {
    val javaSer = new JavaSerializer(new SparkConf(false)).newInstance()
    for (stringKey <- Seq(false, true)) {
      // one row, one key column and 199 constant long columns
      val keyType: DataType = if (stringKey) StringType else LongType
      val schema = StructType((0 until 200).map(i => StructField(s"c$i", if (i == 0) keyType else LongType)))
      val values: Seq[Any] =
        (if (stringKey) UTF8String.fromString("key") else 1L) +: (1 until 200).map(i => i * 1000003L)
      val rows = Array(UnsafeProjection.create(schema)(new GenericInternalRow(values.toArray)).copy())
      val key = Seq[Expression](BoundReference(0, keyType, nullable = true))
      val relation = CompactRelationBuilder.build(rows.iterator, key, Some(1L), isNullAware = false,
        CompactBuildConf(), Some(schema.map(_.dataType)))
      val state = stateOf(relation)
      val format = state.layout match {
        case ValueLayout.EncodedRows(f) => f
        case other => fail(s"expected v2 rows, got $other")
      }
      assert(format.recordBytes == 0)
      val estimated = relation.estimatedSize
      // what every copy shares and what is serialized: the index with its arena, and the format
      val shared = retained(state.index, format)
      // everything reachable from the instance: also its reader with the buffer rows are decoded into
      val whole = retained(relation)
      // scalastyle:off println
      println(s"MEASURE v2 wide small stringKey=$stringKey estimated=$estimated index=${state.index.sizeInBytes()} " +
        s"format=${format.sizeInBytes} jol_shared=$shared jol_instance=$whole max_row_bytes=${format.maxRowBytes}")
      // scalastyle:on println
      // six arrays of 200 elements: 1 + 4 * 4 + 8 bytes per column
      assert(estimated >= state.index.sizeInBytes() + 200 * 25, s"stringKey=$stringKey")
      assert(format.sizeInBytes == retained(format), s"stringKey=$stringKey")
      // the small objects of the index (header, layout, arena, tables) are counted as a flat 96 bytes
      assert(math.abs(estimated - shared) <= 256, s"stringKey=$stringKey: estimated $estimated, JOL $shared")
      // Not counted, like the result row and the iterators of any copy: the per-instance reader, and the
      // decoder it resolves when it is made (shared by the copies; it holds its own copy of the frames of
      // reference, 8 bytes per column). Bounded by one decoded row and that copy.
      val decoderBase = 16L + 8L * format.numFields
      assert(whole - estimated >= format.maxRowBytes &&
        whole - estimated <= format.maxRowBytes + decoderBase + 1024,
        s"stringKey=$stringKey: instance $whole, estimated $estimated, row ${format.maxRowBytes}")
      assert(relation.asReadOnlyCopy().estimatedSize == estimated)
      assert(javaSer.deserialize[HashedRelation](javaSer.serialize(relation)).estimatedSize == estimated)
      assert(relation.getValue(UnsafeProjection.create(key)(rows(0))) != null)
    }
  }

  test("estimatedSize is the JOL retained size within 0.1% on large relations, v1 and v2") {
    val cases = Seq(
      ("v2 long key", Shape(Seq(LongType), Seq(IntegerType, LongType, DateType), 200000), true),
      ("v2 long dense, duplicates", Shape(Seq(LongType), Seq(IntegerType, LongType), 200000, 1, keyDomain = 150000),
        true),
      ("v2 string key", Shape(Seq(StringType), Seq(IntegerType, LongType), 200000), true),
      ("v1 long key, string value", Shape(Seq(LongType), Seq(StringType), 200000, 1), false),
      ("v1 string key", Shape(Seq(StringType), Seq(LongType, StringType), 200000), false))
    for ((name, shape, v2) <- cases) {
      val side = new BuildSide(shape, 7L)
      val relation = side.compactTyped(conf)
      assert(stateOf(relation).layout.isInstanceOf[ValueLayout.EncodedRows] == v2, name)
      val estimated = relation.estimatedSize
      val whole = retained(relation)
      // scalastyle:off println
      println(String.format(Locale.ROOT, "MEASURE jol %s: estimated=%d jol=%d diff=%.4f%%", name,
        Long.box(estimated), Long.box(whole), Double.box(100.0 * (whole - estimated) / whole)))
      // scalastyle:on println
      assert(math.abs(whole - estimated) <= whole / 1000, s"$name: estimated $estimated, JOL $whole")
    }
  }
}
