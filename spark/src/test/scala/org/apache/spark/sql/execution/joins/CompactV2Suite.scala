/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import scala.util.Random

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.SparkConf
import org.apache.spark.serializer.{JavaSerializer, KryoSerializer}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Add, BoundReference, Expression, GenericInternalRow, Literal, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import io.github.revhaus.enzyme.core.{CompactIndexBuilder, FormatHeader}

/**
 * v2 values: build sides whose stored value columns are all fixed-width.
 * The property under test is always the same: every row a v2 relation returns is byte for byte the row the
 * stock relation returns, in the same order, through every way a relation is used (the instance the driver
 * built, read-only copies, the generic code, Java and Kryo round trips, generated and interpreted decoders).
 */
class CompactV2Suite extends AnyFunSuite with BeforeAndAfterAll {
  import CompactRelationTestSupport._

  private val seeds = Seq(5L, 17L, 29L)
  /**
   * Generated statistics and encoder from the first row, compiled synchronously: every relation `check` builds
   * with this conf uses the generated build code, the `interpreted` variant (values.v2.codegen = false) the
   * interpreted one.
   */
  private val conf = CompactBuildConf(v2BuildCodegenMinRows = 0)

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    V2BuildCodegen.synchronous = true
  }

  override protected def afterAll(): Unit = {
    V2BuildCodegen.synchronous = false
    super.afterAll()
  }

  private def tuned(base: CompactBuildConf)(f: CompactIndexBuilder.Options => Unit): CompactBuildConf =
    base.copy(tuneIndex = (o: CompactIndexBuilder.Options) => f(o))

  private def state(relation: HashedRelation): CompactRelationState = relation match {
    case l: CompactLongHashedRelation => l.relationState
    case b: CompactBytesHashedRelation => b.relationState
    case other => fail(s"expected a compact relation, got ${other.getClass.getName}")
  }

  private def format(relation: HashedRelation): V2Format = state(relation).layout match {
    case ValueLayout.EncodedRows(f) => f
    case other => fail(s"expected v2 rows, got $other")
  }

  private def isV2(relation: HashedRelation): Boolean = state(relation).layout.isInstanceOf[ValueLayout.EncodedRows]

  private val javaSer = new JavaSerializer(new SparkConf(false)).newInstance()
  private val kryo = new KryoSerializer(new SparkConf(false)).newInstance()

  /** Every fixed-width type (`UnsafeRow.isFixedLength`). */
  private val fixedTypes: Seq[DataType] = Seq(
    BooleanType, ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType, DecimalType(10, 2),
    DecimalType(18, 0), DateType, TimestampType, TimestampNTZType, YearMonthIntervalType(),
    DayTimeIntervalType())

  /**
   * Builds the side with the column types (so v2 can apply), with generated and with interpreted decoding,
   * and compares every access path with the stock relation. Returns the relation the driver built.
   */
  private def check(clue: String, side: BuildSide, buildConf: CompactBuildConf, expectV2: Option[Boolean])
      : HashedRelation = {
    val stock = side.stock()
    val compact = side.compactTyped(buildConf)
    expectV2.foreach(e => assert(isV2(compact) == e, s"$clue: ${state(compact).layout}"))
    val interpreted = side.compactTyped(buildConf.copy(v2Codegen = false))
    assert(state(interpreted).layout == state(compact).layout, clue)
    val generic = compact match {
      case l: CompactLongHashedRelation => Seq("generic code" -> l.genericCopy())
      case _ => Nil
    }
    val variants: Seq[(String, HashedRelation)] = Seq(
      "as built" -> compact,
      "read-only copy" -> compact.asReadOnlyCopy(),
      "java" -> javaSer.deserialize[HashedRelation](javaSer.serialize(compact)).asReadOnlyCopy(),
      "kryo" -> kryo.deserialize[HashedRelation](kryo.serialize(compact)).asReadOnlyCopy(),
      "interpreted" -> interpreted.asReadOnlyCopy(),
      "interpreted, java" -> javaSer.deserialize[HashedRelation](javaSer.serialize(interpreted))) ++ generic
    variants.foreach { case (name, relation) =>
      assertSameAnswers(s"$clue [$name]", stock, relation, side)
    }
    val back = javaSer.deserialize[HashedRelation](javaSer.serialize(compact))
    assert(state(back).layout == state(compact).layout, clue)
    assert(back.estimatedSize == compact.estimatedSize, clue)
    compact
  }

  // ------------------------------------------------------------------ the matrix

  /** Keys whose columns are rebuilt from the key: with them every eligible build side saves bytes. */
  private val keyShapes: Seq[(String, Seq[DataType], Int)] = Seq(
    ("long", Seq(LongType), 0),
    ("long dense", Seq(LongType), 4000),
    ("int", Seq(IntegerType), 0),
    ("int dense", Seq(IntegerType), 4000),
    ("packed int,int", Seq(IntegerType, IntegerType), 0),
    ("packed short,byte", Seq(ShortType, ByteType), 0),
    ("string", Seq(StringType), 0),
    ("string,int", Seq(StringType, IntegerType), 0),
    ("binary,string", Seq(BinaryType, StringType), 0),
    ("long,long", Seq(LongType, LongType), 0),
    ("boolean,long", Seq(BooleanType, LongType), 0),
    ("date", Seq(DateType), 0),
    ("date dense", Seq(DateType), 4000),
    ("timestamp", Seq(TimestampType), 0),
    ("decimal(18,0)", Seq(DecimalType(18, 0)), 0),
    ("decimal(10,2)", Seq(DecimalType(10, 2)), 0))

  test("every fixed-width type as a stored value: both key paths, nulls, duplicates, column order, chunks") {
    var encoded = 0
    for (seed <- seeds; ((name, keyTypes, domain), k) <- keyShapes.zipWithIndex; duplicates <- 0 to 2) {
      val r = new Random(seed * 31 + k * 7 + duplicates)
      val extras = r.shuffle(fixedTypes).take(1 + r.nextInt(fixedTypes.length))
      val shape = Shape(keyTypes, extras, 700, duplicates,
        nullKeyShare = if (r.nextBoolean()) 0.1 else 0.0,
        nullValueShare = Seq(0.0, 0.15, 0.6)(r.nextInt(3)),
        keyDomain = domain, maxLength = 20, shuffleColumns = r.nextBoolean())
      val side = new BuildSide(shape, seed)
      val buildConf = if (r.nextBoolean()) conf.copy(chunkShift = 7) else conf
      // v2 applies whenever the records are smaller than the rows; a single incompressible column next to a
      // perfect-hash long key is not (the key word comes back), so the layout is not asserted per shape
      val relation = check(s"$name ${side.describe}", side, buildConf, None)
      if (isV2(relation)) {
        encoded += 1
        val f = format(relation)
        // key columns take no bytes; float and double are stored as they are
        side.keyOrdinals.foreach(o => assert(!f.stored(o), s"$name ${side.describe}: $f"))
        side.schema.zipWithIndex.foreach { case (field, o) =>
          if (field.dataType == DoubleType) assert(f.kinds(o) == V2Kind.Raw8)
          if (field.dataType == FloatType) assert(f.kinds(o) == V2Kind.Raw4)
        }
      } else {
        assert(state(relation).layout == ValueLayout.Rows && extras.length <= 2, s"$name ${side.describe}")
      }
    }
    assert(encoded >= seeds.length * keyShapes.length * 3 * 9 / 10, s"$encoded build sides got v2")
  }

  test("keys that are not rebuilt (double, computed) are stored like any other column") {
    for (seed <- seeds; duplicates <- 0 to 1) {
      // a double key: join keys normalize -0.0 and NaN, so the column cannot come from the key
      val doubles = new BuildSide(Shape(Seq(DoubleType), Seq(ByteType, IntegerType, BooleanType), 600, duplicates,
        nullValueShare = 0.0), seed)
      val relation = check(s"double key ${doubles.describe}", doubles, conf, Some(true))
      assert(format(relation).kinds(0) == V2Kind.Raw8)

      // a computed long key: `c0 + 1`
      val side = new BuildSide(Shape(Seq(LongType), Seq(IntegerType, ShortType), 900, duplicates, 0.1,
        keyDomain = 1000000), seed)
      val key = Seq[Expression](Add(BoundReference(0, LongType, nullable = true), Literal(1L)))
      val types = Some(side.schema.map(_.dataType))
      val stock = SparkShims.instance.stockRelation(side.rows.iterator, key, Some(900L), isNullAware = false)
      for (dense <- Seq(false, true)) {
        val c = tuned(conf)(o => if (dense) o.forceDense = false else o.allowDense = false)
        val compact = CompactRelationBuilder.build(side.rows.iterator, key, Some(900L), isNullAware = false, c, types)
        val f = format(compact)
        assert(f.kinds(0) == V2Kind.For, f.toString)
        val copy = compact.asReadOnlyCopy()
        side.rows.foreach { row =>
          if (!row.isNullAt(0)) {
            for (probe <- Seq(row.getLong(0) + 1, row.getLong(0), row.getLong(0) + 2)) {
              assert(group(copy.get(probe)) == group(stock.get(probe)), s"${side.describe} key $probe")
            }
          }
        }
      }
    }
  }

  // ------------------------------------------------------------------ encodings

  private def rowsOf(schema: StructType, values: Seq[Seq[Any]]): Array[UnsafeRow] = {
    val projection = UnsafeProjection.create(schema)
    values.map(v => projection(new GenericInternalRow(v.toArray)).copy()).toArray
  }

  private def longColumn(ordinal: Int): Expression = BoundReference(ordinal, LongType, nullable = true)

  /** Builds from explicit rows keyed by column 0 (a long) and compares all rows with stock. */
  private def buildExplicit(schema: StructType, values: Seq[Seq[Any]], buildConf: CompactBuildConf = conf)
      : HashedRelation = {
    val rows = rowsOf(schema, values)
    val key = Seq(longColumn(0))
    val types = Some(schema.map(_.dataType))
    val stock = SparkShims.instance.stockRelation(rows.iterator, key, Some(rows.length.toLong), isNullAware = false)
    val results = for (codegen <- Seq(true, false)) yield {
      val compact = CompactRelationBuilder.build(rows.iterator, key, Some(rows.length.toLong), isNullAware = false,
        buildConf.copy(v2Codegen = codegen), types)
      for (relation <- Seq(compact.asReadOnlyCopy(),
          javaSer.deserialize[HashedRelation](javaSer.serialize(compact)).asReadOnlyCopy())) {
        values.map(_.head.asInstanceOf[Long]).distinct.foreach { k =>
          assert(group(relation.get(k)) == group(stock.get(k)), s"key $k codegen=$codegen")
          assert(bytesOf(relation.getValue(k)) == bytesOf(stock.getValue(k)), s"key $k codegen=$codegen")
        }
        assert(relation.getValue(Long.MinValue + 12345) == null)
      }
      compact
    }
    results.head
  }

  test("per-column encoding follows the statistics: frame of reference in whole bytes, null bits on demand") {
    val schema = new StructType()
      .add("k", LongType).add("const", IntegerType).add("small", LongType).add("negative", IntegerType)
      .add("wide", LongType).add("nulls", ShortType).add("allNull", LongType).add("flag", BooleanType)
      .add("f", FloatType).add("d", DoubleType).add("dec", DecimalType(18, 2)).add("day", DateType)
      .add("three", LongType)
    val nan = java.lang.Double.longBitsToDouble(0x7ff8000000000123L)
    val fnan = java.lang.Float.intBitsToFloat(0x7fc00042)
    val values = (0 until 3000).map { i =>
      Seq[Any](i * 1000003L, 77, 5000L + i % 200, -1000000 - i, if (i == 7) Long.MinValue else Long.MaxValue - i,
        if (i % 3 == 0) null else (i % 100 - 50).toShort, null, i % 2 == 0,
        if (i % 5 == 0) -0.0f else if (i % 5 == 1) fnan else i.toFloat,
        if (i % 7 == 0) -0.0 else if (i % 7 == 1) nan else i * 0.5,
        Decimal(BigDecimal(i - 1500, 2), 18, 2), 19000 + i % 400, (1L << 40) + i * 5000L)
    }
    val relation = buildExplicit(schema, values, tuned(conf)(_.allowDense = false))
    val f = format(relation)
    assert(f.kinds(0) == V2Kind.KeyLong && f.a(0) == 0 && f.b(0) == 64)
    // (kind, bytes, base) per column
    def enc(o: Int) = (f.kinds(o).toInt, f.a(o), f.base(o))
    assert(enc(1) == ((V2Kind.For, 0, 77L)))                  // constant: no bytes
    assert(enc(2) == ((V2Kind.For, 1, 5000L)))                // 0..199
    assert(enc(3) == ((V2Kind.For, 2, -1002999L)))            // a negative base, range 2999
    assert(enc(4) == ((V2Kind.For, 8, Long.MinValue)))        // the whole long range
    assert(enc(5) == ((V2Kind.For, 1, -50L)))
    assert(enc(6) == ((V2Kind.For, 0, 0L)))                   // always null: no bytes
    assert(enc(7) == ((V2Kind.For, 1, 0L)))
    assert(f.kinds(8) == V2Kind.Raw4 && f.kinds(9) == V2Kind.Raw8)
    assert(enc(10) == ((V2Kind.For, 2, -1500L)))
    assert(enc(11) == ((V2Kind.For, 2, 19000L)))
    assert(enc(12) == ((V2Kind.For, 3, 1L << 40)))            // 3000 * 5000 < 2^24
    // null bits only where a null was seen
    assert(f.nullBit.toSeq == Seq(-1, -1, -1, -1, -1, 0, 1, -1, -1, -1, -1, -1, -1))
    // 1 byte of null bits + 0 + 1 + 2 + 8 + 1 + 0 + 1 + 4 + 8 + 2 + 2 + 3
    assert(f.recordBytes == 33 && f.recordWords == 5)
    val header = state(relation).index.header()
    assert(header.valueMode == FormatHeader.VALUE_ENCODED && header.fixedRowWords == 5)
    // v1 keeps the 112-byte rows and reads the key from them; v2 stores the key word and 40 bytes
    val v1 = buildExplicit(schema, values, tuned(conf.copy(valuesV2 = "off"))(_.allowDense = false))
    assert(state(v1).layout == ValueLayout.Rows)
    // (the size of a v2 relation includes its format)
    assert(v1.estimatedSize - (relation.estimatedSize - format(relation).sizeInBytes) == 3000L * (112 - 48))
  }

  test("constant and always-null columns: records without bytes, with unique and duplicate keys") {
    val schema = new StructType().add("k", LongType).add("a", IntegerType).add("b", LongType).add("c", DateType)
    for (dense <- Seq(true, false); copies <- Seq(1, 3); rows <- Seq(1, 2, 5000)) {
      val values = (0 until rows).flatMap { i =>
        Seq.fill(copies)(Seq[Any](if (dense) 10L + i else i * 7919L * 104729L, 42, null, 19999))
      }
      val buildConf = tuned(conf)(o => if (dense) o.forceDense = true else o.allowDense = false)
      val relation = buildExplicit(schema, values, buildConf)
      val f = format(relation)
      assert(f.recordBytes == 1 && f.nullBit(2) == 0, f.toString)
      // without the always-null column nothing is stored per row at all
      val bare = buildExplicit(new StructType().add("k", LongType).add("a", IntegerType).add("c", DateType),
        values.map(v => Seq(v(0), v(1), v(3))), buildConf)
      assert(format(bare).recordBytes == 0 && state(bare).index.header().fixedRowWords == 0)
      assert(bare.keyIsUnique == (copies == 1))
      if (dense && copies == 1) {
        // the arena holds its header word only: the relation is the dense table
        assert(state(bare).index.arena().usedWords() == 1)
      }
    }
  }

  test("records without bytes: a group that ends exactly at a chunk end") {
    // 64-byte chunks. A record of no words has no place of its own: behind the last group of a full last
    // chunk its position is the first word of a chunk that does not exist.
    val tiny = conf.copy(chunkShift = 3)
    var atChunkEnd = 0

    def run(clue: String, schema: StructType, key: Seq[Expression], values: Seq[Seq[Any]], dense: Option[Boolean])
        : Unit = {
      val rows = rowsOf(schema, values)
      val types = Some(schema.map(_.dataType))
      val stock = SparkShims.instance.stockRelation(rows.iterator, key, Some(rows.length.toLong), isNullAware = false)
      val keyProjection = UnsafeProjection.create(key)
      val probes = rows.map(r => keyProjection(r).copy()).toSeq
      for (codegen <- Seq(true, false)) {
        val buildConf = tuned(tiny.copy(v2Codegen = codegen)) { o =>
          dense.foreach(d => if (d) o.forceDense = true else o.allowDense = false)
        }
        val compact = CompactRelationBuilder.build(rows.iterator, key, Some(rows.length.toLong), isNullAware = false,
          buildConf, types)
        assert(format(compact).recordBytes == 0, clue)
        val arena = state(compact).index.arena()
        if (arena.chunks().last.length == 8) atChunkEnd += 1
        val generic = compact match {
          case l: CompactLongHashedRelation => Seq("generic code" -> l.genericCopy())
          case _ => Nil
        }
        val variants: Seq[(String, HashedRelation)] = Seq(
          "as built" -> compact,
          "read-only copy" -> compact.asReadOnlyCopy(),
          "java" -> javaSer.deserialize[HashedRelation](javaSer.serialize(compact)),
          "kryo, read-only copy" -> kryo.deserialize[HashedRelation](kryo.serialize(compact)).asReadOnlyCopy()) ++
          generic
        for ((name, relation) <- variants; probe <- probes) {
          val c = s"$clue codegen=$codegen [$name] key=$probe"
          assert(group(relation.get(probe)) == group(stock.get(probe)), c)
          assert(bytesOf(relation.getValue(probe)) == bytesOf(stock.getValue(probe)), c)
          if (relation.isInstanceOf[CompactLongHashedRelation]) {
            val k = probe.getLong(0)
            assert(group(relation.get(k)) == group(stock.get(k)), c)
            assert(bytesOf(relation.getValue(k)) == bytesOf(stock.getValue(k)), c)
          }
        }
      }
    }

    // seven dates, each twice, one constant value; the header word and seven row counts
    // fill the only chunk
    val dates = new StructType().add("d", DateType).add("v", IntegerType)
    val dateKey = Seq[Expression](BoundReference(0, DateType, nullable = true))
    val before = atChunkEnd
    run("7 dates twice", dates, dateKey, (0 until 7).flatMap(d => Seq.fill(2)(Seq[Any](d, 42))), None)
    assert(atChunkEnd == before + 2, "the case must end at the chunk end")

    val longs = new StructType().add("k", LongType).add("v", IntegerType)
    val pairs = new StructType().add("a", LongType).add("b", LongType).add("v", IntegerType)
    val pairKey = Seq[Expression](longColumn(0), longColumn(1))
    for (keys <- 1 to 24; copies <- 1 to 3; dense <- Seq(true, false)) {
      val clue = s"keys=$keys copies=$copies dense=$dense"
      // dense, unique: no words per key at all; dense, duplicates: the row count; perfect hash: the key word too
      run(s"long $clue", longs, Seq(longColumn(0)),
        (0 until keys).flatMap(i => Seq.fill(copies)(Seq[Any](if (dense) 100L + i else i * 7919L * 104729L, 42))),
        Some(dense))
      // the bytes relation over the long index
      run(s"date $clue", dates, dateKey,
        (0 until keys).flatMap(i => Seq.fill(copies)(Seq[Any](if (dense) i else i * 104729, 42))), Some(dense))
      // a key row: the key bytes are the last words of the group
      if (dense) {
        run(s"long,long $clue", pairs, pairKey,
          (0 until keys).flatMap(i => Seq.fill(copies)(Seq[Any](i.toLong, -i.toLong, 42))), None)
      }
    }
    assert(atChunkEnd >= 20, s"$atChunkEnd builds ended at a chunk end")
  }

  test("frame of reference at the type boundaries") {
    val schema = new StructType().add("k", LongType).add("b", ByteType).add("s", ShortType).add("i", IntegerType)
      .add("l", LongType).add("ym", YearMonthIntervalType()).add("dt", DayTimeIntervalType())
      .add("ts", TimestampNTZType).add("dec", DecimalType(18, 0))
    val longs = Seq(Long.MinValue, Long.MaxValue, 0L, -1L, 1L, Long.MinValue + 1, Long.MaxValue - 1)
    val maxDecimal = Decimal(BigDecimal("999999999999999999"), 18, 0)
    val minDecimal = Decimal(BigDecimal("-999999999999999999"), 18, 0)
    for (seed <- seeds) {
      val r = new Random(seed)
      def pick[T](xs: Seq[T]): T = xs(r.nextInt(xs.length))
      val values = (0 until 500).map { i =>
        Seq[Any](i.toLong, pick(Seq(Byte.MinValue, Byte.MaxValue, 0.toByte, (-1).toByte)),
          pick(Seq(Short.MinValue, Short.MaxValue, 0.toShort, (-1).toShort)),
          pick(Seq(Int.MinValue, Int.MaxValue, 0, -1)), pick(longs), pick(Seq(Int.MinValue, Int.MaxValue, -7)),
          pick(longs), pick(longs), pick(Seq(maxDecimal, minDecimal, Decimal(0L, 18, 0))))
      }
      val f = format(buildExplicit(schema, values))
      assert((1 to 8).map(f.a(_)) == Seq(1, 2, 4, 8, 4, 8, 8, 8), f.toString)
      assert(f.base(1) == Byte.MinValue && f.base(2) == Short.MinValue && f.base(3) == Int.MinValue &&
        f.base(4) == Long.MinValue)
      // one value at a boundary: a constant column
      val single = (0 until 100).map(i => Seq[Any](i.toLong, Byte.MinValue, Short.MaxValue, Int.MinValue,
        Long.MinValue, Int.MaxValue, Long.MaxValue, -1L, minDecimal))
      val constant = format(buildExplicit(schema, single))
      assert(constant.recordBytes == 0, constant.toString)
    }
  }

  test("wide rows: more than 64 columns, more than 64 columns with nulls") {
    for (seed <- seeds; columns <- Seq(63, 64, 65, 130, 200)) {
      val r = new Random(seed + columns)
      val extras = Seq.fill(columns)(fixedTypes(r.nextInt(fixedTypes.length)))
      val side = new BuildSide(Shape(Seq(LongType), extras, 150, r.nextInt(2), nullValueShare = 0.2,
        shuffleColumns = true), seed)
      val relation = check(s"$columns columns ${side.describe}", side, conf, Some(true))
      val f = format(relation)
      assert(f.nullBit.count(_ >= 0) >= math.min(columns, 60), "the generator should have put nulls everywhere")
      if (columns >= 130) assert(f.nullBit.max >= 64)
      // string key: the key column is rebuilt behind 100+ slots
      val strings = new BuildSide(Shape(Seq(StringType), extras, 150, r.nextInt(2), nullValueShare = 0.2,
        shuffleColumns = true), seed)
      check(s"$columns columns, string key ${strings.describe}", strings, conf, Some(true))
    }
  }

  // ------------------------------------------------------------------ key-only interactions and eligibility

  test("key-only builds, null-aware builds and build sides with variable-length values keep their layouts") {
    for (seed <- seeds) {
      // every column is a key column in key order: the key-only layouts, nothing to encode
      val longOnly = new BuildSide(Shape(Seq(IntegerType, ShortType), Nil, 800, 1), seed)
      assert(state(check("key-only long", longOnly, conf, Some(false))).layout.isInstanceOf[ValueLayout.KeyOnlyLong])
      val bytesOnly = new BuildSide(Shape(Seq(StringType, LongType), Nil, 800, 1), seed)
      assert(state(check("key-only bytes", bytesOnly, conf, Some(false))).layout == ValueLayout.KeyOnlyBytes)
      // null-aware: no values at all
      val nullAware = new BuildSide(Shape(Seq(LongType), Seq(IntegerType), 800, 1), seed)
      assert(state(nullAware.compactTyped(conf, isNullAware = true)).layout == ValueLayout.NoValues)
      // a string, a wide decimal, a struct among the stored values: not encoded yet
      for (extra <- Seq[DataType](StringType, DecimalType(38, 10), BinaryType,
          new StructType().add("a", IntegerType), ArrayType(IntegerType), CalendarIntervalType)) {
        val side = new BuildSide(Shape(Seq(LongType), Seq(IntegerType, extra, LongType), 400, 1), seed)
        assert(state(check(s"with $extra", side, conf, Some(false))).layout == ValueLayout.Rows)
        val bytes = new BuildSide(Shape(Seq(StringType), Seq(extra, IntegerType), 400, 1), seed)
        assert(state(check(s"string key with $extra", bytes, conf, Some(false))).layout == ValueLayout.Rows)
      }
    }
  }

  test("all columns are key columns but not a key-only layout: v2 records without bytes") {
    for (seed <- seeds; duplicates <- 0 to 2) {
      // key (c1, c0) over rows (c0, c1): the stored key row is not the value row
      val side = new BuildSide(Shape(Seq(LongType, LongType), Nil, 600, duplicates), seed)
      val swapped = Seq[Expression](longColumn(1), longColumn(0))
      val types = Some(side.schema.map(_.dataType))
      val stock = SparkShims.instance.stockRelation(side.rows.iterator, swapped, Some(600L), isNullAware = false)
      val compact = CompactRelationBuilder.build(side.rows.iterator, swapped, Some(600L), isNullAware = false, conf,
        types)
      val f = format(compact)
      assert(f.recordBytes == 0 && f.kinds.toSeq == Seq(V2Kind.KeyFixed.toByte, V2Kind.KeyFixed.toByte) &&
        f.a.toSeq == Seq(1, 0), f.toString)
      val keyProjection = UnsafeProjection.create(swapped)
      for (relation <- Seq(compact.asReadOnlyCopy(),
          kryo.deserialize[HashedRelation](kryo.serialize(compact)).asReadOnlyCopy())) {
        side.rows.foreach { row =>
          val key = keyProjection(row)
          assert(group(relation.get(key)) == group(stock.get(key)), side.describe)
        }
      }
      // the same column twice in a string key, and a key column that is also stored nowhere else
      val strings = new BuildSide(Shape(Seq(StringType, IntegerType), Nil, 600, duplicates, shuffleColumns = true),
        seed)
      val twice = strings.joinKeys :+ strings.joinKeys.head
      val stock2 = SparkShims.instance.stockRelation(strings.rows.iterator, twice, Some(600L), isNullAware = false)
      val compact2 = CompactRelationBuilder.build(strings.rows.iterator, twice, Some(600L), isNullAware = false,
        conf, Some(strings.schema.map(_.dataType)))
      assert(format(compact2).recordBytes == 0)
      val projection2 = UnsafeProjection.create(twice)
      val copy2 = compact2.asReadOnlyCopy()
      strings.rows.foreach { row =>
        val key = projection2(row)
        assert(group(copy2.get(key)) == group(stock2.get(key)), strings.describe)
      }
    }
  }

  test("spark.enzyme.broadcast.keyOnly.enabled = false: no column is rebuilt from the key, the answers are the same") {
    for (seed <- seeds; (name, keyTypes, domain) <- keyShapes.take(8)) {
      val side = new BuildSide(Shape(keyTypes, Seq(ShortType, LongType, DateType), 500, 1,
        nullValueShare = 0.0, keyDomain = domain), seed)
      val stock = side.stock()
      val compact = side.compactTyped(conf.copy(keyOnlyEnabled = false))
      val clue = s"$name ${side.describe}"
      if (isV2(compact)) {
        val f = format(compact)
        assert(side.keyOrdinals.forall(f.stored), s"$clue $f")
      } else {
        // a string key column is a variable-length stored column then
        assert(keyTypes.exists(t => !UnsafeRow.isFixedLength(t)), clue)
      }
      assertSameAnswers(clue, stock, compact.asReadOnlyCopy(), side)
    }
  }

  test("spark.enzyme.broadcast.values.v2: off keeps v1; auto and all behave as fixed") {
    val side = new BuildSide(Shape(Seq(LongType), Seq(IntegerType, DateType), 500, 1), 3L)
    assert(state(side.compactTyped(conf.copy(valuesV2 = "off"))).layout == ValueLayout.Rows)
    assert(isV2(side.compactTyped(conf)))
    // without the column types (a caller that is not the rule) nothing is known about the values
    assert(state(side.compact(conf)).layout == ValueLayout.Rows)
    val sqlConf = new SQLConf
    assert(CompactConf.snapshot(sqlConf).valuesV2 == "fixed" && CompactConf.snapshot(sqlConf).v2Codegen)
    for ((value, expected) <- Seq("off" -> "off", "fixed" -> "fixed", "auto" -> "fixed", "ALL" -> "fixed")) {
      sqlConf.setConfString("spark.enzyme.broadcast.values.v2", value)
      assert(CompactConf.snapshot(sqlConf).valuesV2 == expected, value)
    }
    intercept[IllegalArgumentException](sqlConf.setConfString("spark.enzyme.broadcast.values.v2", "strings"))
    sqlConf.setConfString("spark.enzyme.broadcast.values.v2.codegen", "false")
    assert(!CompactConf.snapshot(sqlConf).v2Codegen)
  }

  test("values.v2.longKey.maxColumns keeps v1 rows for wide long-keyed build sides") {
    val extras = Seq(LongType, LongType, IntegerType, IntegerType, DateType, DoubleType, BooleanType, ShortType)
    for (seed <- seeds; (keyTypes, affected) <- Seq(Seq[DataType](LongType) -> true,
        Seq[DataType](IntegerType, IntegerType) -> true, Seq[DataType](TimestampType) -> true,
        Seq[DataType](StringType) -> false)) {
      val side = new BuildSide(Shape(keyTypes, extras, 800, 1, nullValueShare = 0.1), seed)
      val clue = side.describe
      assert(isV2(check(clue, side, conf.copy(v2LongKeyMaxColumns = 8), Some(true))))
      val before = CompactBuildStats.value("v2TooWide")
      val narrowLimit = check(clue, side, conf.copy(v2LongKeyMaxColumns = 7), Some(!affected))
      assert(CompactBuildStats.value("v2TooWide") > before == affected, clue)
      if (affected) assert(state(narrowLimit).layout == ValueLayout.Rows, clue)
      assert(isV2(check(clue, side, conf.copy(v2LongKeyMaxColumns = 0), Some(true))))
    }
  }

  test("a record that would not be smaller than the row keeps v1") {
    // one double per row: 8 bytes of record + the stored key = the 24-byte row minus nothing worth a decode
    val schema = new StructType().add("k", LongType).add("d", DoubleType)
    val values = (0 until 2000).map(i => Seq[Any](i * 1000003L, if (i % 9 == 0) null else i * 1.5))
    val before = CompactBuildStats.value("v2NoSaving")
    val relation = buildExplicit(schema, values, tuned(conf)(_.allowDense = false))
    // null bits (1 byte) + 8 bytes = 2 words, + the key word = the 3 words of the row
    assert(state(relation).layout == ValueLayout.Rows)
    assert(CompactBuildStats.value("v2NoSaving") > before)
  }

  // ------------------------------------------------------------------ rows that are not canonical

  test("a row that would not decode to its own bytes keeps the whole relation on v1") {
    val schema = new StructType().add("k", LongType).add("i", IntegerType).add("f", FloatType)
      .add("b", BooleanType).add("s", StringType)
    val fixed = StructType(schema.take(4))
    def build(rows: Array[UnsafeRow], key: Seq[Expression], types: Seq[DataType]): HashedRelation = {
      val stock = SparkShims.instance.stockRelation(rows.iterator, key, Some(rows.length.toLong), isNullAware = false)
      val compact = CompactRelationBuilder.build(rows.iterator, key, Some(rows.length.toLong), isNullAware = false,
        conf, Some(types))
      val projection = UnsafeProjection.create(key)
      val copy = compact.asReadOnlyCopy()
      rows.foreach { row =>
        val k = projection(row)
        assert(group(copy.get(k)) == group(stock.get(k)))
      }
      compact
    }
    val values = (0 until 300).map(i => Seq[Any](i * 7919L, i - 150, i * 0.25f, i % 2 == 0))
    val key = Seq(longColumn(0))
    val types = fixed.map(_.dataType)
    def fresh(): Array[UnsafeRow] = rowsOf(fixed, values)
    assert(isV2(build(fresh(), key, types)))

    val before = CompactBuildStats.value("v2NotCanonical")
    // (what, a change to row 100 that Spark's projections never produce)
    val damage: Seq[(String, UnsafeRow => Unit)] = Seq(
      "garbage above an int" -> (row => row.setLong(1, 0x1234567800000001L)),
      "a sign-extended int" -> (row => row.setLong(1, -5L)),
      "garbage above a float" -> (row => row.setLong(2, (1L << 40) | 1L)),
      "a boolean that is not 0 or 1 in its byte, with garbage above" -> (row => row.setLong(3, 0x100L)),
      "a null with a value left in its slot" -> { row =>
        row.setNullAt(1)
        org.apache.spark.unsafe.Platform.putLong(row.getBaseObject, row.getBaseOffset + 8 + 8, 99L)
      },
      "a null bit of no column" -> (row => org.apache.spark.unsafe.Platform.putLong(
        row.getBaseObject, row.getBaseOffset, 1L << 20)))
    damage.zipWithIndex.foreach { case ((what, change), i) =>
      val rows = fresh()
      change(rows(100))
      assert(state(build(rows, key, types)).layout == ValueLayout.Rows, what)
      assert(CompactBuildStats.value("v2NotCanonical") == before + i + 1, what)
    }
    // a row longer than its columns need
    val padded = fresh()
    val bytes = java.util.Arrays.copyOf(padded(5).getBytes, padded(5).getSizeInBytes + 8)
    padded(5).pointTo(bytes, bytes.length)
    assert(state(build(padded, key, types)).layout == ValueLayout.Rows)

    // a string key column that is not laid out as the key row lays it out
    val stringKey = Seq[Expression](BoundReference(4, StringType, nullable = true))
    val withStrings = (0 until 300).map(i => values(i) :+ UTF8String.fromString("key-" + i * 31))
    assert(isV2(build(rowsOf(schema, withStrings), stringKey, schema.map(_.dataType))))
    val shifted = rowsOf(schema, withStrings)
    // the same string, 8 bytes further back, with a hole in front of it
    val old = shifted(7)
    val grown = java.util.Arrays.copyOf(old.getBytes, old.getSizeInBytes + 8)
    val fixedSize = 8 + 8 * 5
    System.arraycopy(old.getBytes, fixedSize, grown, fixedSize + 8, old.getSizeInBytes - fixedSize)
    java.util.Arrays.fill(grown, fixedSize, fixedSize + 8, 0.toByte)
    val length = old.getUTF8String(4).numBytes()
    org.apache.spark.unsafe.Platform.putLong(grown, org.apache.spark.unsafe.Platform.BYTE_ARRAY_OFFSET + 8 + 8 * 4,
      ((fixedSize + 8).toLong << 32) | length)
    shifted(7).pointTo(grown, grown.length)
    assert(shifted(7).getUTF8String(4) == old.getUTF8String(4))
    assert(state(build(shifted, stringKey, schema.map(_.dataType))).layout == ValueLayout.Rows)
  }

  // ------------------------------------------------------------------ the decoder

  test("generated decoders are cached per format signature; the frames of reference are data") {
    val schema = new StructType().add("k", LongType).add("a", IntegerType).add("b", ShortType)
    def values(base: Int): Seq[Seq[Any]] =
      (0 until 1000).map(i => Seq[Any](i * 7919L, base + i % 300, if (i % 4 == 0) null else (i % 50).toShort))
    // an unusual chunk size makes no difference to the signature; a unique column mix does
    val first = buildExplicit(schema, values(1000))
    val g0 = V2Decoders.stats.value("generated")
    val c0 = V2Decoders.stats.value("cached")
    val second = buildExplicit(schema, values(-123456))
    assert(format(first).signature == format(second).signature && format(first).base(1) != format(second).base(1))
    assert(V2Decoders.stats.value("generated") == g0, "the same signature must not be compiled again")
    assert(V2Decoders.stats.value("cached") > c0)
    assert(V2Decoders.source(format(first)).contains("extends org.apache.spark.sql.execution.joins.V2Decoder"))
    // another width is another signature
    val third = buildExplicit(schema, (0 until 1000).map(i => Seq[Any](i * 7919L, i * 100000, null)))
    assert(format(third).signature != format(first).signature)
  }

  test("the generated source: straight-line code, reads inside the record, frames of reference as data") {
        val schema = new StructType().add("k", LongType).add("a", IntegerType).add("b", ShortType)
    val values = (0 until 1000).map(i =>
      Seq[Any](i * 7919L, -70000 + i * 60, if (i % 4 == 0) null else (i % 200 - 100).toShort))
    val f = format(buildExplicit(schema, values, tuned(conf)(_.allowDense = false)))
    assert(f.recordBytes == 4 && f.a.toSeq == Seq(0, 2, 1) && f.nullBit.toSeq == Seq(-1, -1, 0), f.toString)
    val source = V2Decoders.source(f)
    info(source)
    assert(source.contains("(key >>> 0)"))
    assert(source.contains("+ base[1]") && source.contains("+ base[2]"))
    assert(!source.contains(f.base(1).toString), "the frame of reference must not be in the code")
    // a record of one word: every field is read from that word, nothing beyond it
    assert(!source.contains("rec + 8L"))
    assert(source.contains("& (z - 1L)"))
  }

  test("when the generated decoder does not compile the interpreted one is used and the failure is counted") {
    val side = new BuildSide(Shape(Seq(LongType), Seq(IntegerType, DoubleType, DateType), 700, 1), 41L)
    val stock = side.stock()
    val failed = V2Decoders.stats.value("failed")
    V2Decoders.breakCodegenForTests = true
    try {
      val compact = side.compactTyped(conf)
      assert(isV2(compact))
      assertSameAnswers(side.describe, stock, compact.asReadOnlyCopy(), side)
      assertSameAnswers(side.describe, stock, javaSer.deserialize[HashedRelation](javaSer.serialize(compact)), side)
      assert(V2Decoders.stats.value("failed") >= failed + 2)
    } finally {
      V2Decoders.breakCodegenForTests = false
    }
    val interpreted = V2Decoders.stats.value("interpreted")
    assertSameAnswers(side.describe, stock, side.compactTyped(conf.copy(v2Codegen = false)).asReadOnlyCopy(), side)
    assert(V2Decoders.stats.value("interpreted") > interpreted)
  }

  test("read-only copies of a v2 relation decode from several threads at once") {
    for ((keyTypes, name) <- Seq(Seq[DataType](LongType) -> "long", Seq[DataType](StringType) -> "string")) {
      val side = new BuildSide(Shape(keyTypes, Seq(IntegerType, LongType, DoubleType, DateType), 3000, 1), 7L)
      val stock = side.stock()
      val compact = javaSer.deserialize[HashedRelation](javaSer.serialize(side.compactTyped(conf.copy(chunkShift = 9))))
      assert(isV2(compact))
      val expected = side.probeKeys.map(k => group(stock.get(k)))
      val errors = new java.util.concurrent.ConcurrentLinkedQueue[Throwable]()
      val threads = (0 until 6).map { t =>
        new Thread(() => {
          try {
            val copy = compact.asReadOnlyCopy()
            for (_ <- 0 until 5; (key, i) <- side.probeKeys.zipWithIndex) {
              assert(group(copy.get(key)) == expected(i), s"$name thread $t")
            }
          } catch {
            case e: Throwable => errors.add(e)
          }
        })
      }
      threads.foreach(_.start())
      threads.foreach(_.join())
      assert(errors.isEmpty, String.valueOf(errors.peek()))
    }
  }

  // ------------------------------------------------------------------ classes and sizes

  test("v2 relations of the long path have their own read-only copy classes") {
    for ((className, dense) <- Seq("DenseEncodedRows" -> true, "StoredKeyEncodedRows" -> false);
        duplicates <- 0 to 2; seed <- seeds) {
      val side = new BuildSide(Shape(Seq(LongType), Seq(IntegerType, LongType), 1200, duplicates, 0.1,
        keyDomain = if (dense) 2500 else 0), seed)
      val buildConf = tuned(conf.copy(chunkShift = 10))(o => if (dense) o.forceDense = true else o.allowDense = false)
      val compact = side.compactTyped(buildConf).asInstanceOf[CompactLongHashedRelation]
      val copy = compact.asReadOnlyCopy()
      assert(compact.getClass == classOf[CompactLongHashedRelation])
      assert(copy.getClass.getSimpleName == className, side.describe)
      assert(copy.asReadOnlyCopy().getClass == copy.getClass && (copy.asReadOnlyCopy() ne copy))
      val generic = compact.genericCopy()
      side.probeKeys.filterNot(_.isNullAt(0)).foreach { key =>
        val k = key.getLong(0)
        assert(group(copy.get(k)) == group(generic.get(k)), s"$className key $k")
        assert(Option(copy.getValue(k)).map(bytesOf) == Option(generic.getValue(k)).map(bytesOf))
      }
      val back = javaSer.deserialize[HashedRelation](javaSer.serialize(copy))
      assert(back.getClass == classOf[CompactLongHashedRelation])
      assertSameAnswers(side.describe, side.stock(), back, side)
    }
  }

  test("sizes: v2 against v1 on synthetic row shapes") {
    // (key, a bigint < 10^6): 24-byte rows -> 3-byte records
    val narrow = new StructType().add("k", LongType).add("a", LongType)
    val values = (0 until 100000).map(i => Seq[Any](i * 1000003L * 7919L, (i * 31L) % 1000000))
    for (dense <- Seq(false, true)) {
      val rows = if (dense) values.zipWithIndex.map { case (v, i) => Seq[Any](1000L + i, v(1)) } else values
      val c = tuned(conf)(o => if (!dense) o.allowDense = false)
      val v2 = buildExplicit(narrow, rows, c)
      val v1 = buildExplicit(narrow, rows, c.copy(valuesV2 = "off"))
      val perRow = (v1.estimatedSize - v2.estimatedSize) / 100000.0
      // perfect hash: 24 B row -> 8 B key + 8 B record; dense: 24 B row -> 8 B record
      assert(math.abs(perRow - (if (dense) 16.0 else 8.0)) < 0.1, s"dense=$dense saved $perRow B per row")
    }
  }

  test("a large v2 relation: records and duplicate groups across many chunks, both key paths") {
    for ((keyTypes, name) <- Seq(Seq[DataType](LongType) -> "long", Seq[DataType](StringType) -> "string",
        Seq[DataType](IntegerType, IntegerType) -> "packed")) {
      val side = new BuildSide(Shape(keyTypes, Seq(IntegerType, LongType, DoubleType, BooleanType, DateType),
        120000, 1, nullKeyShare = 0.02, maxLength = 12), 13L)
      val relation = check(s"large $name", side, conf.copy(chunkShift = 12), Some(true))
      assert(state(relation).index.arena().chunks().length > 50)
      assert(!relation.keyIsUnique)
    }
  }
}
