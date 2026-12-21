/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.SparkConf
import org.apache.spark.serializer.{JavaSerializer, KryoSerializer}
import org.apache.spark.sql.types._

import io.github.revhaus.enzyme.core.FormatHeader

/**
 * Stock vs compact relations built from the same rows and the same mode key: `get`, `getValue`,
 * `keyIsUnique`, `keys()` on hit and miss keys. Randomized with fixed seeds; a failure message carries the
 * seed and the shape.
 */
class CompactRelationEquivalenceSuite extends AnyFunSuite {
  import CompactRelationTestSupport._

  private val seeds = Seq(11L, 23L, 37L)
  private val conf = CompactBuildConf(minRowsLong = 0)
  /** 32 KiB chunks: groups and duplicate runs cross chunk boundaries all the time. */
  private val smallChunks = conf.copy(chunkShift = 12)

  private def compactState(relation: HashedRelation): CompactRelationState = relation match {
    case l: CompactLongHashedRelation => l.relationState
    case b: CompactBytesHashedRelation => b.relationState
    case other => fail(s"expected a compact relation, got ${other.getClass.getName}")
  }

  /** Builds both, checks the class and (optionally) the layout, compares the answers. */
  private def compare(shape: Shape, seed: Long, buildConf: CompactBuildConf = conf,
      expectLayout: Option[ValueLayout => Boolean] = None): CompactRelationState = {
    val side = new BuildSide(shape, seed)
    val stock = side.stock()
    val compact = side.compact(buildConf)
    try {
      val state = compactState(compact)
      assert(compact.isInstanceOf[CompactLongHashedRelation] == side.longKey, side.describe)
      assert(compact.isInstanceOf[LongHashedRelation] == stock.isInstanceOf[LongHashedRelation], side.describe)
      expectLayout.foreach(p => assert(p(state.layout), s"${side.describe}: layout ${state.layout}"))
      assertSameAnswers(side.describe, stock, compact, side)
      // a read-only copy answers the same; on the long path it is a class specialised for the layout, the
      // built instance and `genericCopy` answer through the generic code
      assertSameAnswers(side.describe + " (copy)", stock, compact.asReadOnlyCopy(), side)
      compact match {
        case l: CompactLongHashedRelation =>
          // a strided dense table is read through the generic class
          val strided = state.index.longIndex().isStrided
          assert(l.getClass == classOf[CompactLongHashedRelation] &&
            (l.asReadOnlyCopy().getClass != l.getClass) != strided)
          assert(l.genericCopy().getClass == classOf[CompactLongHashedRelation])
          assertSameAnswers(side.describe + " (generic copy)", stock, l.genericCopy(), side)
        case _ =>
      }
      state
    } finally {
      stock.close()
      compact.close()
    }
  }

  private val isRows: ValueLayout => Boolean = _ == ValueLayout.Rows
  private val isKeyOnlyLong: ValueLayout => Boolean = _.isInstanceOf[ValueLayout.KeyOnlyLong]
  private val isKeyOnlyBytes: ValueLayout => Boolean = _ == ValueLayout.KeyOnlyBytes

  private val keyShapes: Seq[(String, Seq[DataType])] = Seq(
    "long" -> Seq(LongType),
    "int" -> Seq(IntegerType),
    "short" -> Seq(ShortType),
    "packed int,int" -> Seq(IntegerType, IntegerType),
    "packed int,short,byte" -> Seq(IntegerType, ShortType, ByteType),
    "packed byte,short,int,byte" -> Seq(ByteType, ShortType, IntegerType, ByteType),
    "string" -> Seq(StringType),
    "binary" -> Seq(BinaryType),
    "decimal(10,2)" -> Seq(DecimalType(10, 2)),
    "decimal(38,10)" -> Seq(DecimalType(38, 10)),
    "date" -> Seq(DateType),
    "timestamp" -> Seq(TimestampType),
    "double" -> Seq(DoubleType),
    "float" -> Seq(FloatType),
    "boolean,string" -> Seq(BooleanType, StringType),
    "composite int,string" -> Seq(IntegerType, StringType),
    "composite string,long,date" -> Seq(StringType, LongType, DateType),
    "composite long,long" -> Seq(LongType, LongType),
    "composite decimal(38),timestamp,string" -> Seq(DecimalType(38, 10), TimestampType, StringType))

  private val someExtras: Seq[Seq[DataType]] = Seq(
    Seq(IntegerType),
    Seq(StringType, LongType, DecimalType(38, 10)),
    Seq(DoubleType, DateType, BooleanType, ShortType),
    valueTypes)

  for ((name, keyTypes) <- keyShapes; duplicates <- 0 to 2) {
    test(s"$name keys, ${Seq("unique", "50% duplicates", "skewed duplicates")(duplicates)}") {
      for (seed <- seeds; (extras, i) <- someExtras.zipWithIndex) {
        val rows = Seq(1, 2, 60, 1500)((seed.toInt + i + duplicates) % 4)
        val shape = Shape(keyTypes, extras, rows, duplicates, nullKeyShare = if (i % 2 == 0) 0.0 else 0.1,
          shuffleColumns = i >= 2)
        compare(shape, seed, if (i % 2 == 0) conf else smallChunks, Some(isRows))
      }
    }
  }

  test("dense and sparse long keys pick the dense table and the perfect hash") {
    var denseSeen = 0
    var sparseSeen = 0
    for (seed <- seeds; keyType <- Seq(LongType, IntegerType); duplicates <- 0 to 2;
        domain <- Seq(0, 1000, 3000, 9000, 20000)) {
      val shape = Shape(Seq(keyType), Seq(StringType, IntegerType), 3000, duplicates, 0.05, keyDomain = domain)
      val side = new BuildSide(shape, seed)
      val keys = side.rows.map(side.keyOf).filterNot(_.isNullAt(0)).map(_.getLong(0)).distinct
      // the dense rule (density above 0.3), written out independently of the implementation
      val range = BigInt(keys.max) - BigInt(keys.min)
      val expectDense = range < 1024 || BigDecimal(range + 1) * BigDecimal("0.3") < BigDecimal(keys.length)
      val state = compare(shape, seed, smallChunks)
      val expected = if (expectDense) FormatHeader.KEY_LONG_DENSE else FormatHeader.KEY_LONG_MPHF
      assert(state.index.header().keyMode == expected, s"${side.describe} range=$range distinct=${keys.length}")
      if (expectDense) denseSeen += 1 else sparseSeen += 1
    }
    assert(denseSeen >= 20 && sparseSeen >= 20, s"dense=$denseSeen sparse=$sparseSeen")
    // a small range is always dense, however few keys
    for (seed <- seeds) {
      val tiny = compare(Shape(Seq(LongType), Seq(LongType), 3, keyDomain = 1000), seed)
      assert(tiny.index.header().keyMode == FormatHeader.KEY_LONG_DENSE)
    }
  }

  test("dense direct records and presence bitmaps answer like stock, also after serialization") {
    val kryoConf = new SparkConf(false)
      .set("spark.kryo.registrationRequired", "true")
      .set("spark.kryo.registrator", "io.github.revhaus.enzyme.EnzymeKryoRegistrator")
    val serializers = Seq(new JavaSerializer(new SparkConf(false)).newInstance(), new KryoSerializer(kryoConf).newInstance())
    val seen = scala.collection.mutable.Map[String, Int]().withDefaultValue(0)
    for (seed <- seeds; keyType <- Seq(LongType, IntegerType, DateType, TimestampType, DecimalType(18, 0));
        extras <- Seq(Seq(LongType), Seq(IntegerType, DoubleType, DateType, BooleanType), Nil);
        fill <- Seq(1.0, 0.8, 0.4); typed <- Seq(false, true)) {
      val rows = 1500
      // null-aware builds (key-only here) with a null key are Spark's all-null-keys singleton: no null keys
      val shape = Shape(Seq(keyType), extras, rows, 0, nullKeyShare = if (extras.isEmpty) 0.0 else 0.02,
        nullValueShare = 0.1,
        keyDomain = (rows / fill).toInt)
      val side = new BuildSide(shape, seed)
      for ((variant, c) <- Seq(
          "default" -> conf,
          "small chunks" -> smallChunks.copy(chunkShift = 6),
          "forced" -> conf.copy(tuneIndex = _.forceDenseDirect = true),
          "off" -> conf.copy(denseDirect = false));
          nullAware <- Seq(false, true) if !nullAware || extras.isEmpty) {
        val clue = s"${side.describe} fill=$fill typed=$typed $variant nullAware=$nullAware"
        val stock = side.stock(nullAware)
        val compact = if (typed) side.compactTyped(c, nullAware) else side.compact(c, nullAware)
        val state = compactState(compact)
        val index = state.index.longIndex()
        assert(index != null && index.isDense && !index.isStrided, clue)
        val records = state.index.header().valueMode != FormatHeader.VALUE_NONE
        if (variant == "off") {
          assert(!index.isDirect, clue)
        } else if (variant == "forced" || !records) {
          // forced: every unique build of records of one size; no stored values: always (the bitmap is smaller)
          assert(index.isDirect, clue)
        }
        if (index.isDirect) {
          seen(if (records) "records" else "bitmap") += 1
          if (index.hasPresence) seen("presence") += 1
          assert(index.hasPresence == (state.index.numKeys() < state.index.header().denseMax -
            state.index.header().denseMin + 1), clue)
        } else {
          seen("table") += 1
        }
        val copies = Seq(compact, compact.asReadOnlyCopy()) ++ (compact match {
          case l: CompactLongHashedRelation =>
            if (index.isDirect) assert(l.asReadOnlyCopy().getClass.getSimpleName.startsWith("Direct"), clue)
            Seq(l.genericCopy())
          case _ => Nil
        }) ++ serializers.map(ser => ser.deserialize[HashedRelation](ser.serialize(compact)))
        for ((relation, i) <- copies.zipWithIndex) {
          assertSameAnswers(s"$clue (relation $i)", stock, relation, side, valuesMatter = !nullAware)
        }
        stock.close()
        compact.close()
      }
    }
    assert(seen("records") >= 50 && seen("bitmap") >= 50 && seen("presence") >= 50 && seen("table") >= 50, seen)
  }

  test("strided keys (hourly timestamps, scaled decimals) use a strided dense table") {
    var seen = 0
    for (seed <- seeds; (keyType, stride) <- Seq(LongType -> 7L, LongType -> 100L, IntegerType -> 10L,
        TimestampType -> 3600000000L, TimestampType -> 86400000000L, DecimalType(18, 2) -> 100L,
        DecimalType(12, 4) -> 10000L); duplicates <- 0 to 2; strided <- Seq(true, false)) {
      // about half of the slots used: dense by the 0.3 rule after dividing by the stride, not before
      val distinct = Seq(1500, 750, 150)(duplicates)
      val shape = Shape(Seq(keyType), Seq(StringType, LongType), 1500, duplicates, 0.05,
        keyDomain = 2 * distinct, keyStride = stride)
      val c = if (strided) smallChunks else smallChunks.copy(tuneIndex = _.allowStrided = false)
      val state = compare(shape, seed, c)
      val index = state.index
      if (strided) {
        assert(index.header().keyMode == FormatHeader.KEY_LONG_DENSE, s"${shape} seed=$seed")
        assert(index.longIndex().stride() % stride == 0 && index.longIndex().stride() >= stride, s"$shape")
        seen += 1
      } else {
        assert(index.header().keyMode == FormatHeader.KEY_LONG_MPHF, s"$shape seed=$seed")
      }
    }
    assert(seen == 3 * 7 * 3)
  }

  test("fixed-width build rows are stored without a length word, others with one") {
    for (seed <- seeds; keyTypes <- Seq(Seq(LongType), Seq(StringType), Seq(IntegerType, IntegerType))) {
      val fixed = compare(Shape(keyTypes, Seq(IntegerType, DoubleType, DecimalType(18, 0), DateType), 500,
        duplicates = 1, nullValueShare = 0.3), seed, smallChunks, Some(isRows))
      // a string key column makes the row variable-length
      val expected = if (keyTypes.contains(StringType)) FormatHeader.VALUE_VAR else FormatHeader.VALUE_FIXED
      assert(fixed.index.header().valueMode == expected)
      val variable = compare(Shape(keyTypes, Seq(IntegerType, StringType), 500, duplicates = 1), seed,
        smallChunks, Some(isRows))
      assert(variable.index.header().valueMode == FormatHeader.VALUE_VAR)
    }
  }

  test("strings of 0..1000 bytes as keys and as values") {
    for (seed <- seeds; duplicates <- 0 to 2) {
      compare(Shape(Seq(StringType), Seq(StringType, BinaryType), 400, duplicates, 0.05, maxLength = 1000), seed,
        smallChunks, Some(isRows))
      compare(Shape(Seq(LongType), Seq(StringType, StringType), 400, duplicates, 0.05, maxLength = 1000), seed,
        smallChunks, Some(isRows))
      compare(Shape(Seq(StringType, StringType), Seq(IntegerType), 400, duplicates, maxLength = 1000), seed)
    }
  }

  test("every column type as a value, with nulls") {
    for (seed <- seeds; keyTypes <- Seq(Seq(LongType), Seq(StringType, IntegerType))) {
      compare(Shape(keyTypes, valueTypes ++ valueTypes, 300, duplicates = 1, nullKeyShare = 0.1,
        nullValueShare = 0.4, shuffleColumns = true), seed, smallChunks, Some(isRows))
      // all values null
      compare(Shape(keyTypes, valueTypes, 100, nullValueShare = 1.0), seed, conf, Some(isRows))
    }
  }

  test("key-only builds on the long path: rows rebuilt from the key equal the stock rows byte for byte") {
    val shapes = Seq(Seq(LongType), Seq(IntegerType), Seq(ShortType), Seq(ByteType),
      Seq(IntegerType, IntegerType), Seq(IntegerType, ShortType, ByteType),
      Seq(ByteType, ShortType, IntegerType, ByteType), Seq(ShortType, ShortType, ShortType, ShortType),
      Seq(ByteType, ByteType, ByteType, ByteType, ByteType, ByteType, ByteType, ByteType))
    for (seed <- seeds; keyTypes <- shapes; duplicates <- 0 to 2; shuffle <- Seq(false, true)) {
      val rows = if (keyTypes == Seq(ByteType)) 200 else 1200
      val state = compare(Shape(keyTypes, Nil, rows, duplicates, nullKeyShare = 0.1, shuffleColumns = shuffle),
        seed, smallChunks, Some(isKeyOnlyLong))
      assert(state.index.header().valueMode == FormatHeader.VALUE_NONE)
    }
    // dense table + key-only: nothing but the table (and row counts for duplicates)
    for (seed <- seeds; duplicates <- 0 to 2) {
      val state = compare(Shape(Seq(IntegerType), Nil, 3000, duplicates, keyDomain = 900), seed, conf,
        Some(isKeyOnlyLong))
      assert(state.index.header().keyMode == FormatHeader.KEY_LONG_DENSE)
    }
  }

  test("key-only builds on the bytes path: the stored key row is the stock value row") {
    val shapes = Seq(Seq(StringType), Seq(DecimalType(19, 0)), Seq(DecimalType(38, 10)),
      Seq(LongType, LongType), Seq(IntegerType, StringType), Seq(StringType, LongType, DateType, BinaryType),
      Seq(BooleanType, TimestampType))
    for (seed <- seeds; keyTypes <- shapes; duplicates <- 0 to 2) {
      val state = compare(Shape(keyTypes, Nil, 800, duplicates, nullKeyShare = 0.1, maxLength = 60), seed,
        smallChunks, Some(isKeyOnlyBytes))
      assert(state.index.header().valueMode == FormatHeader.VALUE_NONE)
    }
  }

  private val fixedKeyTypes: Seq[DataType] =
    Seq(DateType, TimestampType, TimestampNTZType, DecimalType(18, 0), DecimalType(10, 2), DecimalType(5, 2))

  test("single date / timestamp / decimal(p <= 18) keys are indexed as longs in the bytes relation") {
    for (seed <- seeds; keyType <- fixedKeyTypes; duplicates <- 0 to 2) {
      val shape = Shape(Seq(keyType), Seq(StringType, IntegerType), 800, duplicates, nullKeyShare = 0.1)
      val side = new BuildSide(shape, seed)
      assert(!side.longKey && side.stock().isInstanceOf[UnsafeHashedRelation])
      val state = compare(shape, seed, smallChunks, Some(isRows))
      val expectedEncoding =
        if (keyType == DateType) CompactRelationState.IntField else CompactRelationState.LongField
      assert(state.keyEncoding == expectedEncoding, side.describe)
      assert(state.index.header().keyMode != FormatHeader.KEY_BYTES, side.describe)
      // key-only: the one-column row is rebuilt from the long
      val keyOnly = compare(shape.copy(extraTypes = Nil), seed, smallChunks, Some(isKeyOnlyLong))
      assert(keyOnly.index.header().valueMode == FormatHeader.VALUE_NONE)
      // the flag off: the plain bytes path
      val off = compare(shape, seed, smallChunks.copy(longIndexForFixedKeys = false), Some(isRows))
      assert(off.keyEncoding == CompactRelationState.NativeKey)
      assert(off.index.header().keyMode == FormatHeader.KEY_BYTES)
      val offKeyOnly = compare(shape.copy(extraTypes = Nil), seed,
        smallChunks.copy(longIndexForFixedKeys = false), Some(isKeyOnlyBytes))
      assert(offKeyOnly.index.header().keyMode == FormatHeader.KEY_BYTES)
    }
  }

  test("a date dimension (dates before and after 1970) and a timestamp range get the dense table") {
    for (seed <- seeds; keyType <- Seq(DateType, TimestampType); duplicates <- 0 to 1) {
      val shape = Shape(Seq(keyType), Seq(StringType), 2000, duplicates, keyDomain = 900)
      val state = compare(shape, seed, smallChunks, Some(isRows))
      assert(state.index.header().keyMode == FormatHeader.KEY_LONG_DENSE)
      val keyOnly = compare(shape.copy(extraTypes = Nil), seed, conf, Some(isKeyOnlyLong))
      assert(keyOnly.index.header().keyMode == FormatHeader.KEY_LONG_DENSE)
    }
    // some of these dimensions do straddle the epoch
    assert(seeds.exists { seed =>
      val days = new BuildSide(Shape(Seq(DateType), Nil, 2000, keyDomain = 900), seed).rows.map(_.getInt(0))
      days.min < 0 && days.max > 0
    })
  }

  test("the long index does not apply to wider decimals, composite keys or other types") {
    for (seed <- seeds; keyTypes <- Seq(Seq(DecimalType(19, 0)), Seq(DecimalType(38, 10)), Seq(DateType, DateType),
        Seq(StringType), Seq(DoubleType), Seq(BooleanType))) {
      val state = compare(Shape(keyTypes, Seq(IntegerType), 300, 1), seed)
      assert(state.keyEncoding == CompactRelationState.NativeKey)
      assert(state.index.header().keyMode == FormatHeader.KEY_BYTES)
    }
  }

  test("builds that look key-only but are not exactly invertible keep their rows") {
    for (seed <- seeds) {
      // float and double keys
      compare(Shape(Seq(DoubleType), Nil, 300, duplicates = 1), seed, conf, Some(isRows))
      compare(Shape(Seq(FloatType, IntegerType), Nil, 300, duplicates = 1), seed, conf, Some(isRows))
      // key columns in another order than the build columns (bytes path)
      val side = new BuildSide(Shape(Seq(StringType, LongType, DateType), Nil, 50, shuffleColumns = true), seed)
      if (side.keyOrdinals != Seq(0, 1, 2)) {
        compare(side.shape, seed, conf, Some(isRows))
      }
      // key-only switched off
      compare(Shape(Seq(IntegerType, IntegerType), Nil, 300), seed, conf.copy(keyOnlyEnabled = false),
        Some(isRows))
      compare(Shape(Seq(StringType), Nil, 300), seed, conf.copy(keyOnlyEnabled = false), Some(isRows))
    }
  }

  test("build sides whose keys are all null") {
    for (seed <- seeds; keyTypes <- Seq(Seq(LongType), Seq(IntegerType, IntegerType), Seq(StringType))) {
      val state = compare(Shape(keyTypes, Seq(StringType), 40, nullKeyShare = 1.0), seed)
      assert(state.index.numKeys() == 0)
    }
  }

  test("larger build sides: 200k rows, long and string keys") {
    val long = compare(Shape(Seq(LongType), Seq(IntegerType, StringType), 200000, duplicates = 1,
      nullKeyShare = 0.01), 5L, conf.copy(chunkShift = 16))
    assert(long.index.arena().chunks().length > 10)
    val string = compare(Shape(Seq(StringType), Seq(LongType), 200000, duplicates = 0), 6L,
      conf.copy(chunkShift = 16))
    assert(string.index.arena().chunks().length > 10)
  }
}
