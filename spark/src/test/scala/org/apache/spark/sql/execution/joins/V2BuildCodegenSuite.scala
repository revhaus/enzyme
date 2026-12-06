/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.{ByteArrayOutputStream, DataOutputStream}

import scala.util.Random

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.Platform

/**
 * The v2 build with generated statistics and encoder code gives exactly the
 * relation the interpreted build gives (same format, same index bytes), whether the generated code takes over
 * from the first row, in the middle of the input, or never.
 */
class V2BuildCodegenSuite extends AnyFunSuite with BeforeAndAfterAll {
  import CompactRelationTestSupport._

  private val generated = CompactBuildConf(v2BuildCodegenMinRows = 0)
  private val interpreted = CompactBuildConf(v2BuildCodegenMinRows = -1)

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    V2BuildCodegen.synchronous = true
  }

  override protected def afterAll(): Unit = {
    V2BuildCodegen.synchronous = false
    super.afterAll()
  }

  private val fixedTypes: Seq[DataType] = Seq(
    BooleanType, ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType, DecimalType(10, 2),
    DecimalType(18, 0), DateType, TimestampType, TimestampNTZType, YearMonthIntervalType(),
    DayTimeIntervalType())

  private def state(relation: HashedRelation): CompactRelationState = relation match {
    case l: CompactLongHashedRelation => l.relationState
    case b: CompactBytesHashedRelation => b.relationState
    case other => fail(s"expected a compact relation, got ${other.getClass.getName}")
  }

  private def indexBytes(relation: HashedRelation): Array[Byte] = {
    val bytes = new ByteArrayOutputStream()
    val out = new DataOutputStream(bytes)
    state(relation).index.writeTo(out)
    out.flush()
    bytes.toByteArray
  }

  private def v2Format(relation: HashedRelation): Option[V2Format] = state(relation).layout match {
    case ValueLayout.EncodedRows(f) => Some(f)
    case _ => None
  }

  /**
   * Builds `side` with and without generated build code; both must be the same relation, byte for byte.
   * `encoderRequired`: the generated encoder must have done the work (only when compiles are synchronous).
   */
  private def sameRelation(
      clue: String,
      side: BuildSide,
      conf: CompactBuildConf = generated,
      encoderRequired: Boolean = true): HashedRelation = {
    val e0 = V2BuildCodegen.stats.value("encoder")
    val withCode = side.compactTyped(conf)
    val usedEncoder = V2BuildCodegen.stats.value("encoder") > e0
    val without = side.compactTyped(interpreted.copy(chunkShift = conf.chunkShift, tuneIndex = conf.tuneIndex))
    assert(v2Format(withCode) == v2Format(without), clue)
    assert(java.util.Arrays.equals(indexBytes(withCode), indexBytes(without)), s"$clue: index bytes differ")
    if (encoderRequired && v2Format(withCode).isDefined && conf.v2Codegen && conf.v2BuildCodegenMinRows == 0) {
      assert(usedEncoder, clue)
    }
    assertSameAnswers(clue, side.stock(), withCode.asReadOnlyCopy(), side)
    withCode
  }

  test("generated and interpreted build code give the same relation: key shapes, types, nulls, duplicates") {
    val keyShapes: Seq[(Seq[DataType], Int)] = Seq(
      Seq(LongType) -> 0, Seq(LongType) -> 3000, Seq(IntegerType, IntegerType) -> 0, Seq(StringType) -> 0,
      Seq(StringType, IntegerType) -> 0, Seq(LongType, LongType) -> 0, Seq(DateType) -> 0,
      Seq(TimestampType) -> 0, Seq(DecimalType(18, 0)) -> 0)
    var v2 = 0
    for (seed <- Seq(3L, 19L); (keyTypes, domain) <- keyShapes; dup <- 0 to 2) {
      val r = new Random(seed * 31 + dup)
      val extras = Seq.fill(1 + r.nextInt(18))(fixedTypes(r.nextInt(fixedTypes.length)))
      val side = new BuildSide(Shape(keyTypes, extras, 1200, dup, nullKeyShare = 0.05,
        nullValueShare = Seq(0.0, 0.1, 0.5)(r.nextInt(3)), keyDomain = domain, shuffleColumns = r.nextBoolean()),
        seed)
      val relation = sameRelation(side.describe, side, if (dup == 2) generated.copy(chunkShift = 10) else generated)
      if (v2Format(relation).isDefined) v2 += 1
    }
    assert(v2 >= 40, s"only $v2 v2 relations")
  }

  test("wide rows: more than 64 stored columns, with and without nulls") {
    for (seed <- Seq(5L, 6L); columns <- Seq(63, 64, 65, 130, 200); nulls <- Seq(0.0, 0.2)) {
      val r = new Random(seed + columns)
      val extras = Seq.fill(columns)(fixedTypes(r.nextInt(fixedTypes.length)))
      for (keyTypes <- Seq(Seq(LongType), Seq(StringType))) {
        val side = new BuildSide(Shape(keyTypes, extras, 300, r.nextInt(2), nullValueShare = nulls,
          shuffleColumns = true), seed)
        val relation = sameRelation(s"$columns columns ${side.describe}", side)
        assert(v2Format(relation).isDefined)
      }
    }
  }

  test("the generated encoder writes the words of the interpreted one, row by row") {
    for (seed <- Seq(1L, 2L, 3L); columns <- Seq(3, 17, 70)) {
      val r = new Random(seed)
      val extras = Seq.fill(columns)(fixedTypes(r.nextInt(fixedTypes.length)))
      val side = new BuildSide(Shape(Seq(LongType), extras, 500, 0, nullValueShare = 0.25), seed)
      val format = v2Format(side.compactTyped(interpreted)).get
      val slow = new V2Encoder(format)
      val fast = V2BuildCodegen.newEncoder(
        V2BuildCodegen.ready(V2BuildCodegen.encoder(format, V2BuildCodegenSettings(enabled = true, 0L), 1L)
          .asInstanceOf[PendingV2Encoder].future), format)
      assert(fast.words() == slow.words() && fast.rowBytes() == slow.rowBytes())
      for (row <- side.rows if !side.keyOf(row).isNullAt(0)) {
        val words = (row.getSizeInBytes + 7) / 8
        val src = new Array[Long](words + 3)
        Platform.copyMemory(row.getBaseObject, row.getBaseOffset, src, Platform.LONG_ARRAY_OFFSET + 16,
          row.getSizeInBytes)
        val a = new Array[Long](slow.words() + 5)
        val b = new Array[Long](slow.words() + 5)
        slow.apply(src, 2, a, 3)
        fast.apply(src, 2, b, 3)
        assert(a.sameElements(b), s"$format")
      }
    }
  }

  test("generated statistics: the same format, and a row that is not canonical is noticed") {
    for (seed <- Seq(7L, 8L)) {
      val r = new Random(seed)
      val extras = Seq(IntegerType, ShortType, LongType, FloatType, DoubleType, BooleanType, DecimalType(10, 2)) ++
        Seq.fill(5)(fixedTypes(r.nextInt(fixedTypes.length)))
      for (keyTypes <- Seq(Seq(LongType), Seq(LongType, LongType), Seq(IntegerType, IntegerType), Seq(StringType),
          Seq(StringType, IntegerType))) {
        val side = new BuildSide(Shape(keyTypes, extras, 2000, 1, nullValueShare = 0.05), seed)
        val longKey = side.longKey
        val plan = V2Plan.analyze(side.modeKey, side.schema.map(_.dataType),
          CompactRelationState.NativeKey, longKey, fromKey = true)
        assert(plan != null)
        // switch to the generated observer after 700 rows (a compile started there and waited for)
        def observeAll(stats: V2Stats, rows: Seq[UnsafeRow]): Unit = rows.foreach { row =>
          val key = side.keyOf(row)
          if (!key.anyNull()) stats.observe(row, if (longKey) key.getLong(0) else 0L, if (longKey) null else key)
        }
        V2BuildCodegen.clearCache()
        val slow = new V2Stats(plan)
        val fast = new V2Stats(plan, V2BuildCodegenSettings(enabled = true, minRows = 700))
        observeAll(slow, side.rows.toSeq)
        observeAll(fast, side.rows.toSeq)
        assert(fast.generated, side.describe)
        assert(slow.format() == fast.format(), side.describe)

        // a narrow column whose slot has bits above its width: not what UnsafeRowWriter writes
        val ordinal = side.schema.fields.indexWhere(_.dataType == IntegerType)
        val bad = side.rows.map(_.copy())
        val victim = bad.indexWhere(row => !row.isNullAt(ordinal) && !side.keyOf(row).anyNull() &&
          (0 until row.numFields).forall(!row.isNullAt(_)), 1500)
        assume(victim >= 0)
        Platform.putLong(bad(victim).getBaseObject, bad(victim).getBaseOffset +
          UnsafeRow.calculateBitSetWidthInBytes(bad(victim).numFields) + 8L * ordinal, 1L << 40)
        val slowBad = new V2Stats(plan)
        val fastBad = new V2Stats(plan, V2BuildCodegenSettings(enabled = true, minRows = 700))
        observeAll(slowBad, bad.toSeq)
        observeAll(fastBad, bad.toSeq)
        assert(fastBad.generated)
        assert(slowBad.format().isEmpty && !slowBad.canonical)
        assert(fastBad.format().isEmpty && !fastBad.canonical, side.describe)

        // a string key column whose padding is not zero
        val stringKey = side.schema.fields.indexWhere(_.dataType == StringType)
        if (stringKey >= 0 && side.keyOrdinals.contains(stringKey)) {
          val padded = side.rows.map(_.copy())
          val i = padded.indexWhere(row => !side.keyOf(row).anyNull() && (row.getUTF8String(stringKey).numBytes() & 7) != 0 &&
            (0 until row.numFields).forall(!row.isNullAt(_)), 1500)
          assume(i >= 0)
          val row = padded(i)
          val slotWord = Platform.getLong(row.getBaseObject, row.getBaseOffset +
            UnsafeRow.calculateBitSetWidthInBytes(row.numFields) + 8L * stringKey)
          val last = (slotWord >>> 32) + ((slotWord.toInt + 7) & ~7) - 1
          Platform.putByte(row.getBaseObject, row.getBaseOffset + last, 1.toByte)
          val slowPad = new V2Stats(plan)
          val fastPad = new V2Stats(plan, V2BuildCodegenSettings(enabled = true, minRows = 700))
          observeAll(slowPad, padded.toSeq)
          observeAll(fastPad, padded.toSeq)
          assert(fastPad.generated && slowPad.format().isEmpty && fastPad.format().isEmpty, side.describe)
        }
      }
    }
  }

  test("below minRows nothing is compiled; a class compiled before is used at any size") {
    val side = new BuildSide(Shape(Seq(LongType), Seq(IntegerType, LongType, DoubleType, DateType), 900, 0,
      nullValueShare = 0.0), 77L)
    V2BuildCodegen.clearCache()
    val g0 = V2BuildCodegen.stats.value("generated")
    val o0 = V2BuildCodegen.stats.value("observer")
    sameRelation("large minRows", side, generated.copy(v2BuildCodegenMinRows = 100000))
    assert(V2BuildCodegen.stats.value("generated") == g0)
    assert(V2BuildCodegen.stats.value("observer") == o0)
    sameRelation("minRows 0", side)
    assert(V2BuildCodegen.stats.value("generated") == g0 + 2, "statistics and encoder")
    val e1 = V2BuildCodegen.stats.value("encoder")
    val o1 = V2BuildCodegen.stats.value("observer")
    sameRelation("large minRows, cached", side, generated.copy(v2BuildCodegenMinRows = 100000))
    assert(V2BuildCodegen.stats.value("generated") == g0 + 2)
    assert(V2BuildCodegen.stats.value("encoder") == e1 + 1 && V2BuildCodegen.stats.value("observer") == o1 + 1)
    // values.v2.codegen = false turns the build code off as well
    val e2 = V2BuildCodegen.stats.value("encoder")
    sameRelation("codegen off", side, generated.copy(v2Codegen = false))
    assert(V2BuildCodegen.stats.value("encoder") == e2)
  }

  test("a compile that fails leaves the interpreted build code, and is counted") {
    val side = new BuildSide(Shape(Seq(StringType), Seq(IntegerType, LongType, DoubleType), 600, 1), 9L)
    V2BuildCodegen.clearCache()
    val failed = V2BuildCodegen.stats.value("failed")
    V2BuildCodegen.breakCodegenForTests = true
    try {
      val e0 = V2BuildCodegen.stats.value("encoder")
      val relation = side.compactTyped(generated)
      assert(V2BuildCodegen.stats.value("encoder") == e0)
      assert(v2Format(relation).isDefined)
      assertSameAnswers(side.describe, side.stock(), relation.asReadOnlyCopy(), side)
      // statistics and encoder
      assert(V2BuildCodegen.stats.value("failed") >= failed + 2)
    } finally {
      V2BuildCodegen.breakCodegenForTests = false
      V2BuildCodegen.clearCache()
    }
  }

  test("background compiles: whichever code a build ends up with, the relation is the same") {
    V2BuildCodegen.synchronous = false
    try {
      for (seed <- Seq(1L, 2L)) {
        V2BuildCodegen.clearCache()
        val side = new BuildSide(Shape(Seq(LongType), Seq.fill(12)(LongType) ++ Seq(IntegerType, DoubleType),
          30000, 1, nullValueShare = 0.01), seed)
        // the compile may or may not be ready when the records are written
        sameRelation(side.describe, side, generated.copy(v2BuildCodegenMinRows = 0), encoderRequired = false)
      }
    } finally {
      V2BuildCodegen.synchronous = true
    }
  }

  test("the generated sources") {
    val side = new BuildSide(Shape(Seq(LongType), Seq(IntegerType, ShortType, DoubleType, FloatType), 300, 0,
      nullValueShare = 0.3), 4L)
    val format = v2Format(side.compactTyped(interpreted)).get
    val encoder = V2BuildCodegen.encoderSource(format)
    info(encoder)
    assert(encoder.contains("extends org.apache.spark.sql.execution.joins.V2GeneratedEncoder"))
    assert(encoder.contains("dst[di + 0] = r0;"))
    assert(!encoder.contains("|= d >>> 64"))
    val plan = V2Plan.analyze(side.modeKey, side.schema.map(_.dataType), CompactRelationState.NativeKey,
      indexByLong = true, fromKey = true)
    val stats = V2BuildCodegen.statsSource(plan)
    info(stats)
    assert(stats.contains("extends org.apache.spark.sql.execution.joins.V2StatsObserver"))
    assert(stats.contains("if (size != "))
  }
}
