/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, IOException, ObjectInputStream, ObjectOutputStream}

import scala.collection.mutable
import scala.util.Random

import com.esotericsoftware.kryo.io.{Input, Output}

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.SparkConf
import org.apache.spark.serializer.{JavaSerializer, KryoSerializer}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Add, BoundReference, Cast, Expression, Literal, UnsafeRow}
import org.apache.spark.sql.types._

import io.github.revhaus.enzyme.core.{CompactIndexBuilder, FormatHeader}

/**
 * The per-relation layout variants, against the stock relations built from the same rows:
 *  - the rows of a duplicate key come back in stock's order on both paths and in every layout;
 *  - a perfect-hash long key verified from the stored row matches exactly what the stored-key layout
 *    matches;
 *  - every specialised read-only copy answers like the generic code;
 *  - the dense rule and its density setting;
 *  - the stock-like size is the stock `estimatedSize`, byte for byte.
 */
class CompactLayoutVariantsSuite extends AnyFunSuite {
  import CompactRelationTestSupport._

  private val seeds = Seq(11L, 23L, 37L)
  private val conf = CompactBuildConf()
  private val smallChunks = conf.copy(chunkShift = 12)

  private def tuned(base: CompactBuildConf)(f: CompactIndexBuilder.Options => Unit): CompactBuildConf =
    base.copy(tuneIndex = (o: CompactIndexBuilder.Options) => f(o))

  private def state(relation: HashedRelation): CompactRelationState = relation match {
    case l: CompactLongHashedRelation => l.relationState
    case b: CompactBytesHashedRelation => b.relationState
    case other => fail(s"expected a compact relation, got ${other.getClass.getName}")
  }

  private def actualSize(relation: HashedRelation): Long = relation match {
    case l: CompactLongHashedRelation => l.actualSize
    case b: CompactBytesHashedRelation => b.actualSize
    case other => fail(s"expected a compact relation, got ${other.getClass.getName}")
  }

  private val java = new JavaSerializer(new SparkConf(false)).newInstance()

  private def roundTrip(relation: HashedRelation): HashedRelation =
    java.deserialize[HashedRelation](java.serialize(relation))

  // ------------------------------------------------------------------ duplicate order

  /**
   * The expectation is written from the arrival order of the build rows, not from either implementation:
   * `get` returns the rows of a key latest first, `getValue` the latest one. Checked on the stock relation
   * too, so the test fails if stock Spark's order is not the one expected.
   */
  private def assertStockOrder(side: BuildSide, buildConf: CompactBuildConf, isNullAware: Boolean = false)
      : CompactRelationState = {
    val stock = side.stock()
    val compact = side.compact(buildConf)
    val st = state(compact)
    val arrival = mutable.LinkedHashMap[String, (UnsafeRow, mutable.ArrayBuffer[String])]()
    side.rows.foreach { row =>
      val key = side.keyOf(row)
      if (!key.anyNull()) {
        arrival.getOrElseUpdate(bytesOf(key), (key, mutable.ArrayBuffer[String]()))._2 += bytesOf(row)
      }
    }
    val relations: Seq[(String, HashedRelation)] = Seq(
      "stock" -> stock,
      "stock after a round trip" -> roundTrip(stock),
      "compact as built" -> compact,
      "compact read-only copy" -> compact.asReadOnlyCopy(),
      "compact after a round trip" -> roundTrip(compact).asReadOnlyCopy(),
      "compact after two round trips" -> roundTrip(roundTrip(compact)))
    var groupsOfThree = 0
    arrival.values.foreach { case (key, rows) =>
      val expected = rows.reverse.toList
      if (expected.length >= 3 && expected.distinct.length >= 3) groupsOfThree += 1
      relations.foreach { case (name, relation) =>
        val clue = s"${side.describe} $name key=$key"
        assert(group(relation.get(key)) == expected, clue)
        assert(bytesOf(relation.getValue(key)) == expected.head, clue)
        if (side.longKey) {
          assert(group(relation.get(key.getLong(0))) == expected, clue)
          assert(bytesOf(relation.getValue(key.getLong(0))) == expected.head, clue)
        }
      }
    }
    assert(groupsOfThree >= 5, s"${side.describe}: only $groupsOfThree keys with three or more distinct rows")
    st
  }

  private val orderCases: Seq[(String, Shape, CompactBuildConf, CompactRelationState => Boolean)] = {
    def keyMode(st: CompactRelationState): Int = st.index.header().keyMode
    def rowKeyed(st: CompactRelationState): Boolean = st.index.header().rowKey != null
    val values = Seq(StringType, IntegerType, LongType)
    val fixedValues = Seq(IntegerType, LongType, DoubleType)
    val sparse = tuned(conf)(_.allowDense = false)
    val sparseSmall = tuned(smallChunks)(_.allowDense = false)
    val forceDense = tuned(smallChunks)(_.forceDense = true)
    Seq(
      ("long path, dense table, rows with a length word",
        Shape(Seq(LongType), values, 2000, 2, 0.05, keyDomain = 600), smallChunks,
        st => keyMode(st) == FormatHeader.KEY_LONG_DENSE && st.index.header().valueMode == FormatHeader.VALUE_VAR),
      ("long path, dense table, fixed-size rows",
        Shape(Seq(IntegerType), fixedValues, 2000, 2, 0.05, keyDomain = 600), conf,
        st => keyMode(st) == FormatHeader.KEY_LONG_DENSE && st.index.header().valueMode == FormatHeader.VALUE_FIXED),
      ("long path, forceDense over a sparse range",
        Shape(Seq(LongType), values, 2000, 2, 0.05, keyDomain = 100000), forceDense,
        st => keyMode(st) == FormatHeader.KEY_LONG_DENSE),
      ("long path, perfect hash, key stored",
        Shape(Seq(LongType), values, 2000, 2, 0.05), sparseSmall.copy(keyFromRowEnabled = false),
        st => keyMode(st) == FormatHeader.KEY_LONG_MPHF && !rowKeyed(st)),
      ("long path, perfect hash, key stored, fixed-size rows",
        Shape(Seq(LongType), fixedValues, 2000, 2, 0.05), sparse.copy(keyFromRowEnabled = false),
        st => keyMode(st) == FormatHeader.KEY_LONG_MPHF && !rowKeyed(st)),
      ("long path, perfect hash, key from the row (one long column)",
        Shape(Seq(LongType), values, 2000, 2, 0.05, shuffleColumns = true), sparseSmall,
        st => rowKeyed(st) && st.index.header().rowKey.plainWord() >= 0),
      ("long path, perfect hash, key from the row, fixed-size rows",
        Shape(Seq(LongType), fixedValues, 2000, 2, 0.05), sparse,
        st => rowKeyed(st) && st.index.header().valueMode == FormatHeader.VALUE_FIXED),
      ("long path, perfect hash, key from the row (packed int, short)",
        Shape(Seq(IntegerType, ShortType), values, 2000, 2, 0.05, shuffleColumns = true), sparseSmall,
        st => rowKeyed(st) && st.index.header().rowKey.plainWord() < 0),
      ("bytes path, string key",
        Shape(Seq(StringType), values, 2000, 2, 0.05), smallChunks,
        st => keyMode(st) == FormatHeader.KEY_BYTES),
      ("bytes path, composite key, fixed-size rows",
        Shape(Seq(LongType, LongType), fixedValues, 2000, 2, 0.05), conf,
        st => keyMode(st) == FormatHeader.KEY_BYTES && st.index.header().valueMode == FormatHeader.VALUE_FIXED),
      ("bytes path, composite key with a string",
        Shape(Seq(IntegerType, StringType, DateType), values, 2000, 2, 0.05, shuffleColumns = true), smallChunks,
        st => keyMode(st) == FormatHeader.KEY_BYTES),
      ("bytes path, date key indexed as a long, key from the row",
        Shape(Seq(DateType), values, 2000, 2, 0.05), sparseSmall,
        st => keyMode(st) == FormatHeader.KEY_LONG_MPHF && rowKeyed(st)),
      ("bytes path, timestamp key indexed as a long, forceDense",
        Shape(Seq(TimestampType), values, 2000, 2, 0.05, keyDomain = 50000), forceDense,
        st => keyMode(st) == FormatHeader.KEY_LONG_DENSE),
      ("bytes path, decimal key indexed as a long, key stored",
        Shape(Seq(DecimalType(18, 2)), values, 2000, 2, 0.05), sparse.copy(keyFromRowEnabled = false),
        st => keyMode(st) == FormatHeader.KEY_LONG_MPHF && !rowKeyed(st)))
  }

  for ((name, shape, buildConf, expected) <- orderCases) {
    test(s"duplicate rows in stock's order: $name") {
      for (seed <- seeds) {
        val side = new BuildSide(shape, seed)
        val st = assertStockOrder(side, buildConf)
        assert(expected(st), s"${side.describe}: not the layout this case is about: ${st.index.header().keyMode}")
        assert(!st.index.header().unique)
      }
    }
  }

  test("key-only builds return a key's row as often as stock does") {
    // all rows of a key are equal here, so only the count can differ
    for (seed <- seeds; (keyTypes, domain) <- Seq(
        (Seq[DataType](IntegerType, ShortType), 0), (Seq[DataType](LongType), 500),
        (Seq[DataType](StringType, IntegerType), 0), (Seq[DataType](DateType), 0))) {
      val side = new BuildSide(Shape(keyTypes, Nil, 1500, 2, 0.05, keyDomain = domain), seed)
      val stock = side.stock()
      val compact = side.compact(smallChunks)
      assert(state(compact).layout != ValueLayout.Rows, side.describe)
      assertSameAnswers(side.describe, stock, compact, side)
      assertSameAnswers(side.describe, stock, roundTrip(compact).asReadOnlyCopy(), side)
    }
  }

  // ------------------------------------------------------------------ key verified from the row

  private def probeLong(relation: HashedRelation, side: BuildSide, template: UnsafeRow, key: Long)
      : (Seq[String], String) = {
    // the long relation takes the key itself; the bytes relation a key row with that field
    if (side.longKey) {
      (group(relation.get(key)), Option(relation.getValue(key)).map(bytesOf).orNull)
    } else {
      val row = template.copy()
      if (side.shape.keyTypes.head == DateType) row.setInt(0, key.toInt) else row.setLong(0, key)
      (group(relation.get(row)), Option(relation.getValue(row)).map(bytesOf).orNull)
    }
  }

  private val rowKeyShapes: Seq[(String, Seq[DataType], Boolean)] = Seq(
    ("long", Seq(LongType), true),
    ("int", Seq(IntegerType), false),
    ("short", Seq(ShortType), false),
    ("byte", Seq(ByteType), false),
    ("packed int,int", Seq(IntegerType, IntegerType), false),
    ("packed int,short,byte", Seq(IntegerType, ShortType, ByteType), false),
    ("packed byte,short,int,byte", Seq(ByteType, ShortType, IntegerType, ByteType), false),
    ("packed short,short,short,short", Seq(ShortType, ShortType, ShortType, ShortType), false),
    ("packed byte x 8", Seq.fill(8)(ByteType), false),
    ("date", Seq(DateType), false),
    ("timestamp", Seq(TimestampType), true),
    ("timestamp_ntz", Seq(TimestampNTZType), true),
    ("decimal(18,0)", Seq(DecimalType(18, 0)), true),
    ("decimal(10,2)", Seq(DecimalType(10, 2)), true))

  for ((name, keyTypes, plain) <- rowKeyShapes) {
    test(s"key from the row gives the same matches as the stored key: $name") {
      val extraSets: Seq[Seq[DataType]] = Seq(
        Seq(IntegerType, LongType),                      // fixed-size rows
        Seq(StringType, LongType, DecimalType(38, 10)),  // rows with a length word
        valueTypes)
      var collisions = 0
      for (seed <- seeds; duplicates <- 0 to 2; (extras, i) <- extraSets.zipWithIndex) {
        val rows = Seq(1, 2, 300, 1500)((seed.toInt + i + duplicates) % 4)
        val side = new BuildSide(Shape(keyTypes, extras, rows, duplicates, nullKeyShare = if (i == 0) 0.0 else 0.1,
          shuffleColumns = i > 0), seed)
        val base = tuned(if (i == 1) smallChunks else conf)(_.allowDense = false)
        val stock = side.stock()
        val fromRow = side.compact(base)
        val stored = side.compact(base.copy(keyFromRowEnabled = false))
        val clue = side.describe
        val header = state(fromRow).index.header()
        assert(header.keyMode == FormatHeader.KEY_LONG_MPHF, clue)
        // (a build side whose only rows have a null key stores nothing, so there is no layout to choose)
        val anyKey = side.rows.exists(r => !side.keyOf(r).anyNull())
        assert((header.rowKey != null) == anyKey, clue)
        if (anyKey) assert((header.rowKey.plainWord() >= 0) == plain, s"$clue: ${header.rowKey}")
        assert(state(stored).index.header().rowKey == null, clue)
        assert(state(stored).layout == ValueLayout.Rows && state(fromRow).layout == ValueLayout.Rows, clue)
        // one 8-byte word per distinct key is gone (one chunk here, so no chunk padding in between)
        if (i != 1) {
          assert(actualSize(stored) - actualSize(fromRow) == 8L * state(fromRow).index.numKeys(), clue)
        }

        // the same answers as stock, through the built instance, the specialised copy and a round trip
        for ((what, relation) <- Seq("fromRow" -> fromRow, "stored" -> stored)) {
          assertSameAnswers(s"$clue $what", stock, relation, side)
          assertSameAnswers(s"$clue $what copy", stock, relation.asReadOnlyCopy(), side)
          assertSameAnswers(s"$clue $what round trip", stock, roundTrip(relation).asReadOnlyCopy(), side)
        }
        assert(String.valueOf(state(roundTrip(fromRow)).index.header().rowKey) == String.valueOf(header.rowKey), clue)

        // keys that are not in the build side but pass the perfect hash and the fingerprint, so that the
        // comparison with the key decides: the layouts must agree with each other and with stock
        val index = state(fromRow).index.longIndex()
        val random = new Random(seed * 31 + i)
        val isDate = keyTypes.head == DateType && keyTypes.length == 1
        def candidate(): Long = if (isDate) random.nextInt().toLong else random.nextLong()
        val colliding = Iterator.continually(candidate()).take(400000).filter(index.mphfCandidate(_) != 0)
          .take(200).toSeq
        if (rows >= 300) assert(colliding.length == 200, clue)
        val present = side.rows.toSeq.map(side.keyOf).filterNot(_.anyNull()).take(100).map { k =>
          if (isDate) k.getInt(0).toLong else k.getLong(0)
        }
        val near = present.flatMap(k => Seq(k + 1, k - 1, k ^ (1L << 31), k ^ (1L << 32), k ^ (1L << 15), ~k))
          .filter(k => !isDate || k == k.toInt)
        val template = side.probeKeys.head
        val copies = Seq(stock, fromRow.asReadOnlyCopy(), stored.asReadOnlyCopy(), fromRow, stored)
        (colliding ++ present ++ near).foreach { k =>
          val answers = copies.map(probeLong(_, side, template, k))
          assert(answers.distinct.length == 1, s"$clue key=$k: stock, fromRow copy, stored copy, built differ")
          if (answers.head._1 == null && index.mphfCandidate(k) != 0) collisions += 1
        }
        Seq(stock, fromRow, stored).foreach(_.close())
      }
      assert(collisions >= 1000, s"only $collisions misses reached the key comparison")
    }
  }

  test("which keys can be read back from the row") {
    def longCol(i: Int): Expression = BoundReference(i, LongType, nullable = true)
    def intCol(i: Int): Expression = BoundReference(i, IntegerType, nullable = true)
    def rowKey(key: Seq[Expression], numFields: Int, encoding: Byte = CompactRelationState.NativeKey) =
      ValueLayout.rowKey(key, numFields, encoding).map(_.toString)

    // bits@word/field width; the fields start after the null-bit words (1 word up to 64 columns)
    assert(rowKey(Seq(longCol(2)), 4) == Some("RowKey(64@3/64)"))
    assert(rowKey(HashJoin.rewriteKeyExpr(Seq(intCol(0))), 3) == Some("RowKey(32@1/64)"))
    assert(rowKey(HashJoin.rewriteKeyExpr(Seq(intCol(1), intCol(0))), 3) == Some("RowKey(32@2/64,32@1/32)"))
    assert(rowKey(HashJoin.rewriteKeyExpr(Seq(BoundReference(0, ShortType, true), BoundReference(4, ByteType, true),
      intCol(2))), 70) == Some("RowKey(16@2/64,8@6/8,32@4/32)"))
    // a widening cast below the key is still the column
    assert(rowKey(HashJoin.rewriteKeyExpr(Seq(Cast(BoundReference(1, ShortType, true), IntegerType), intCol(0))), 2)
      == Some("RowKey(16@2/64,32@1/32)"))
    // long-indexed key row: one bare column of the key row's type
    assert(rowKey(Seq(BoundReference(1, DateType, true)), 2, CompactRelationState.IntField) ==
      Some("RowKey(32@2/64)"))
    assert(rowKey(Seq(BoundReference(0, TimestampType, true)), 2, CompactRelationState.LongField) ==
      Some("RowKey(64@1/64)"))

    // not recognized: the key stays stored
    assert(rowKey(Seq(Add(longCol(0), Literal(1L))), 2).isEmpty)
    assert(rowKey(Seq(Cast(Cast(longCol(0), IntegerType), LongType)), 2).isEmpty)       // narrowing
    assert(rowKey(Seq(Cast(BoundReference(0, DoubleType, true), LongType)), 2).isEmpty)
    assert(rowKey(Seq(Cast(BoundReference(0, StringType, true), LongType)), 2).isEmpty)
    assert(rowKey(Seq(longCol(0), longCol(1)), 2).isEmpty)                               // not a single long
    assert(rowKey(Seq(longCol(5)), 2).isEmpty)                                           // not a build column
    assert(rowKey(Seq(Add(BoundReference(0, DateType, true), Literal(1))), 2, CompactRelationState.IntField).isEmpty)
    assert(rowKey(Seq(BoundReference(0, StringType, true)), 2).isEmpty)
  }

  test("keys that cannot be read back, key-only builds and dense tables keep their layout") {
    for (seed <- seeds) {
      // a computed key: `c0 + 1`
      val side = new BuildSide(Shape(Seq(LongType), Seq(StringType, IntegerType), 1500, 1, 0.1,
        keyDomain = 1000000), seed)
      val key = Seq[Expression](Add(BoundReference(0, LongType, nullable = true), Literal(1L)))
      val sparse = tuned(conf)(_.allowDense = false)
      val stock = SparkShims.instance.stockRelation(side.rows.iterator, key, Some(1500L), isNullAware = false)
      val compact = CompactRelationBuilder.build(side.rows.iterator, key, Some(1500L), isNullAware = false, sparse)
      assert(state(compact).index.header().keyMode == FormatHeader.KEY_LONG_MPHF)
      assert(state(compact).index.header().rowKey == null)
      val copy = compact.asReadOnlyCopy()
      side.rows.foreach { row =>
        if (!row.isNullAt(0)) {
          for (k <- Seq(row.getLong(0) + 1, row.getLong(0), row.getLong(0) + 2)) {
            assert(group(copy.get(k)) == group(stock.get(k)), s"${side.describe} key $k")
          }
        }
      }

      // key-only: nothing is stored to read the key from
      val keyOnly = new BuildSide(Shape(Seq(LongType), Nil, 1500, 1, 0.1), seed)
      val keyOnlyState = state(keyOnly.compact(sparse))
      assert(keyOnlyState.layout.isInstanceOf[ValueLayout.KeyOnlyLong])
      assert(keyOnlyState.index.header().rowKey == null && keyOnlyState.index.layout().longKeyWords == 1)
      // null-aware: no values either
      val nullAware = new BuildSide(Shape(Seq(LongType), Seq(LongType), 1500, 1), seed)
      val nullAwareState = state(nullAware.compact(sparse, isNullAware = true))
      assert(nullAwareState.layout == ValueLayout.NoValues && nullAwareState.index.header().rowKey == null)
      // dense: the slot is the key
      val dense = new BuildSide(Shape(Seq(LongType), Seq(LongType), 1500, 1, keyDomain = 2000), seed)
      val denseState = state(dense.compact(conf))
      assert(denseState.index.header().keyMode == FormatHeader.KEY_LONG_DENSE)
      assert(denseState.index.header().rowKey == null)
    }
  }

  // ------------------------------------------------------------------ one class per layout

  /** Dense direct records and key-only bitmaps need unique keys (null-aware builds keep one row per key anyway). */
  private def duplicatesFor(className: String, upTo: Int): Seq[Int] =
    if (className.startsWith("Direct") && className != "DirectNoValues") Seq(0) else 0 to upTo

  /** (expected class, key types, extras, key domain, conf, null-aware): the v1 layouts of the long path. */

  private lazy val copyCases: Seq[(String, Seq[DataType], Seq[DataType], Int, CompactBuildConf, Boolean)] = {
    val sparse = tuned(conf)(_.allowDense = false)
    val stored = sparse.copy(keyFromRowEnabled = false)
    val fixed = Seq(IntegerType, LongType)
    val variable = Seq(StringType, LongType)
    // the dense table; dense direct records / presence bitmaps (forced: the classes are what is tested here)
    val dense = tuned(conf) { o => o.forceDense = true; o.denseDirect = false }
    val direct = tuned(conf) { o => o.forceDense = true; o.forceDenseDirect = true }
    Seq(
      ("DenseFixedRows", Seq(LongType), fixed, 2500, dense, false),
      ("DenseVarRows", Seq(LongType), variable, 2500, dense, false),
      ("DenseKeyOnly", Seq(LongType), Nil, 2500, dense, false),
      ("DenseNoValues", Seq(LongType), fixed, 2500, dense, true),
      ("DirectFixedRows", Seq(LongType), fixed, 2500, direct, false),
      ("DirectKeyOnly", Seq(LongType), Nil, 2500, direct, false),
      ("DirectNoValues", Seq(LongType), fixed, 2500, direct, true),
      ("StoredKeyFixedRows", Seq(LongType), fixed, 0, stored, false),
      ("StoredKeyVarRows", Seq(LongType), variable, 0, stored, false),
      ("StoredKeyKeyOnly", Seq(IntegerType, ShortType), Nil, 0, sparse, false),
      ("StoredKeyNoValues", Seq(LongType), variable, 0, sparse, true),
      ("PlainRowKeyFixedRows", Seq(LongType), fixed, 0, sparse, false),
      ("PlainRowKeyVarRows", Seq(LongType), variable, 0, sparse, false),
      ("PackedRowKeyFixedRows", Seq(IntegerType, ShortType), fixed, 0, sparse, false),
      ("PackedRowKeyVarRows", Seq(IntegerType), variable, 0, sparse, false))
  }

  test("every layout of the long path has its own read-only copy class, equal to the generic code") {
    for ((className, keyTypes, extras, domain, buildConf, nullAware) <- copyCases;
        duplicates <- duplicatesFor(className, 2); seed <- seeds; chunky <- Seq(false, true)) {
      val side = new BuildSide(Shape(keyTypes, extras, 1200, duplicates,
        nullKeyShare = if (nullAware) 0.0 else 0.1, keyDomain = domain), seed)
      val stock = side.stock(nullAware)
      val compact = side.compact(if (chunky) buildConf.copy(chunkShift = 10) else buildConf, nullAware)
        .asInstanceOf[CompactLongHashedRelation]
      val copy = compact.asReadOnlyCopy()
      val clue = s"$className ${side.describe} chunky=$chunky"
      assert(compact.getClass == classOf[CompactLongHashedRelation], clue)
      assert(copy.getClass.getSimpleName == className, clue)
      assert(copy.asReadOnlyCopy().getClass == copy.getClass && (copy.asReadOnlyCopy() ne copy), clue)
      assertSameAnswers(clue, stock, copy, side, valuesMatter = !nullAware)
      assertSameAnswers(clue + " generic", stock, compact.genericCopy(), side, valuesMatter = !nullAware)
      // the copy against the generic code directly, also where stock's values do not matter
      val generic = compact.genericCopy()
      side.probeKeys.filterNot(_.isNullAt(0)).foreach { key =>
        val k = key.getLong(0)
        assert(group(copy.get(k)) == group(generic.get(k)), s"$clue key $k")
        assert(Option(copy.getValue(k)).map(bytesOf) == Option(generic.getValue(k)).map(bytesOf), s"$clue key $k")
        assert(group(copy.get(key)) == group(generic.get(key)), s"$clue key $k")
      }
      // copies are not what is broadcast; serialized anyway, one comes back as the generic class
      val back = roundTrip(copy)
      assert(back.getClass == classOf[CompactLongHashedRelation], clue)
      assert(copy.estimatedSize == compact.estimatedSize && back.estimatedSize == compact.estimatedSize, clue)
      assertSameAnswers(clue + " serialized copy", stock, back, side, valuesMatter = !nullAware)
    }
  }

  test("a specialised copy through Java, Kryo and readExternal / read into a copy that holds other data") {
    val kryoSerializer = new KryoSerializer(new SparkConf(false))
    val kryo = kryoSerializer.newInstance()
    val rawKryo = kryoSerializer.newKryo()

    def externalBytes(relation: CompactLongHashedRelation): Array[Byte] = {
      val bytes = new ByteArrayOutputStream()
      val out = new ObjectOutputStream(bytes)
      relation.writeExternal(out)
      out.close()
      bytes.toByteArray
    }
    def kryoBytes(relation: CompactLongHashedRelation): Array[Byte] = {
      val out = new Output(1 << 16, -1)
      relation.write(rawKryo, out)
      out.toBytes
    }

    // the v2 layouts need the column types
    val v2Cases = Seq(
      ("DenseEncodedRows", Seq[DataType](LongType), Seq[DataType](IntegerType, LongType), 2500,
        tuned(conf) { o => o.forceDense = true; o.denseDirect = false }, false),
      ("DirectEncodedRows", Seq[DataType](LongType), Seq[DataType](IntegerType, LongType), 2500,
        tuned(conf) { o => o.forceDense = true; o.forceDenseDirect = true }, false),
      ("StoredKeyEncodedRows", Seq[DataType](LongType), Seq[DataType](IntegerType, LongType), 0,
        tuned(conf)(_.allowDense = false), false))
    val all = copyCases.map(c => (c, false)) ++ v2Cases.map(c => (c, true))
    assert(all.map(_._1._1).toSet.size == 18 && all.size == CompactLongCopies.classes.size)

    def build(side: BuildSide, buildConf: CompactBuildConf, nullAware: Boolean, typed: Boolean)
        : CompactLongHashedRelation =
      (if (typed) side.compactTyped(buildConf, nullAware) else side.compact(buildConf, nullAware))
        .asInstanceOf[CompactLongHashedRelation]

    // a relation of another layout for every class: its data cannot be read into the copy
    val denseFixed = build(new BuildSide(Shape(Seq(LongType), Seq(IntegerType, LongType), 300, keyDomain = 600), 5L),
      tuned(conf) { o => o.forceDense = true; o.denseDirect = false }, nullAware = false, typed = false)
    val storedVar = build(new BuildSide(Shape(Seq(LongType), Seq(StringType, LongType), 300), 5L),
      tuned(conf)(_.allowDense = false).copy(keyFromRowEnabled = false), nullAware = false, typed = false)

    for (((className, keyTypes, extras, domain, buildConf, nullAware), typed) <- all;
        duplicates <- duplicatesFor(className, 1); chunky <- Seq(false, true)) {
      val shape = Shape(keyTypes, extras, 1200, duplicates, nullKeyShare = if (nullAware) 0.0 else 0.1,
        keyDomain = domain)
      val c = if (chunky) buildConf.copy(chunkShift = 10) else buildConf
      val side = new BuildSide(shape, 11L)
      val stock = side.stock(nullAware)
      val compact = build(side, c, nullAware, typed)
      val copy = compact.asReadOnlyCopy()
      val clue = s"$className ${side.describe} chunky=$chunky"
      assert(copy.getClass.getSimpleName == className, clue)

      // Java: the copy travels as the generic class
      val java1 = roundTrip(copy)
      assert(java1.getClass == classOf[CompactLongHashedRelation], clue)
      assertSameAnswers(clue + " java", stock, java1, side, valuesMatter = !nullAware)
      assertSameAnswers(clue + " java, copy", stock, java1.asReadOnlyCopy(), side, valuesMatter = !nullAware)

      // Kryo: whatever class comes back, it answers and reports like the copy
      val kryo1 = kryo.deserialize[HashedRelation](kryo.serialize[HashedRelation](copy))
      assert(kryo1.isInstanceOf[CompactLongHashedRelation], clue)
      assert(kryo1.estimatedSize == compact.estimatedSize && kryo1.keyIsUnique == compact.keyIsUnique, clue)
      assertSameAnswers(clue + " kryo", stock, kryo1, side, valuesMatter = !nullAware)
      assertSameAnswers(clue + " kryo, copy", stock, kryo1.asReadOnlyCopy(), side, valuesMatter = !nullAware)
      assertSameAnswers(clue + " kryo twice", stock,
        kryo.deserialize[HashedRelation](kryo.serialize[HashedRelation](kryo1)), side, valuesMatter = !nullAware)

      // other data of the same layout, read into copies that hold `side`
      val other = new BuildSide(shape.copy(rows = 900), 12L)
      val otherStock = other.stock(nullAware)
      val otherCompact = build(other, c, nullAware, typed)
      assert(otherCompact.asReadOnlyCopy().getClass == copy.getClass, clue)

      val viaExternal = compact.asReadOnlyCopy()
      assertSameAnswers(clue + " before readExternal", stock, viaExternal, side, valuesMatter = !nullAware)
      viaExternal.readExternal(new ObjectInputStream(new ByteArrayInputStream(externalBytes(otherCompact))))
      assertSameAnswers(clue + " readExternal", otherStock, viaExternal, other, valuesMatter = !nullAware)
      assert(viaExternal.estimatedSize == otherCompact.estimatedSize, clue)
      assertSameAnswers(clue + " readExternal, copy", otherStock, viaExternal.asReadOnlyCopy(), other,
        valuesMatter = !nullAware)

      val viaKryo = compact.asReadOnlyCopy()
      viaKryo.read(rawKryo, new Input(kryoBytes(otherCompact)))
      assertSameAnswers(clue + " kryo read", otherStock, viaKryo, other, valuesMatter = !nullAware)
      assert(viaKryo.estimatedSize == otherCompact.estimatedSize, clue)

      // The class of a copy is the code of one layout. Data of another layout is refused before anything
      // changes: the copy keeps answering from what it held.
      val wrong = if (className == "DenseFixedRows") storedVar else denseFixed
      val refused = compact.asReadOnlyCopy()
      val e = intercept[IOException] {
        refused.readExternal(new ObjectInputStream(new ByteArrayInputStream(externalBytes(wrong))))
      }
      assert(e.getMessage.contains(className), s"$clue: ${e.getMessage}")
      intercept[IOException](refused.read(rawKryo, new Input(kryoBytes(wrong))))
      assertSameAnswers(clue + " after a refused read", stock, refused, side, valuesMatter = !nullAware)

      // the generic class takes any layout
      val generic = compact.genericCopy()
      generic.readExternal(new ObjectInputStream(new ByteArrayInputStream(externalBytes(otherCompact))))
      assertSameAnswers(clue + " generic readExternal", otherStock, generic, other, valuesMatter = !nullAware)
      Seq(stock, otherStock).foreach(_.close())
    }
  }

  // ------------------------------------------------------------------ dense rule

  test("spark.enzyme.broadcast.dense.minDensity moves the dense / perfect-hash boundary; small ranges stay dense") {
    for (seed <- seeds) {
      def keyMode(domain: Int, rows: Int, buildConf: CompactBuildConf): (Int, Double) = {
        val side = new BuildSide(Shape(Seq(LongType), Seq(LongType), rows, keyDomain = domain), seed)
        val keys = side.rows.map(side.keyOf).map(_.getLong(0)).distinct
        val density = keys.length.toDouble / (keys.max - keys.min + 1)
        val compact = side.compact(buildConf)
        assertSameAnswers(side.describe, side.stock(), compact.asReadOnlyCopy(), side)
        (state(compact).index.header().keyMode, density)
      }
      // about 14% of the range used
      val (sparseDefault, d1) = keyMode(20000, 3000, conf)
      assert(d1 > 0.11 && d1 < 0.29, s"density $d1")
      assert(sparseDefault == FormatHeader.KEY_LONG_MPHF)
      assert(keyMode(20000, 3000, conf.copy(denseMinDensity = 0.1))._1 == FormatHeader.KEY_LONG_DENSE)
      // about 45% of the range used
      val (denseDefault, d2) = keyMode(7000, 3000, conf)
      assert(d2 > 0.31 && d2 < 0.49, s"density $d2")
      assert(denseDefault == FormatHeader.KEY_LONG_DENSE)
      assert(keyMode(7000, 3000, conf.copy(denseMinDensity = 0.5))._1 == FormatHeader.KEY_LONG_MPHF)
      assert(keyMode(7000, 3000, conf.copy(denseMinDensity = 1.0))._1 == FormatHeader.KEY_LONG_MPHF)
      // a range below 1024 is dense at any setting, as in stock Spark
      assert(keyMode(1000, 5, conf.copy(denseMinDensity = 1.0))._1 == FormatHeader.KEY_LONG_DENSE)
    }
  }

  test("spark.enzyme.broadcast.dense.maxGrowth takes the dense table below minDensity") {
    for (seed <- seeds) {
      def build(extras: Seq[DataType], growth: Double): (Int, HashedRelation, BuildSide) = {
        val side = new BuildSide(Shape(Seq(LongType), extras, 3000, keyDomain = 20000, nullValueShare = 0.0), seed)
        val compact = side.compact(conf.copy(denseMaxGrowth = growth))
        assertSameAnswers(side.describe, side.stock(), compact.asReadOnlyCopy(), side)
        (state(compact).index.header().keyMode, compact, side)
      }
      // rows (key, bigint) of 24 bytes, 3000 keys in a range of 20000 (15%): dense table 80 KB + rows 72 KB
      // against 16 KB + 72 KB with the perfect hash, about 1.7 times
      assert(build(Seq(LongType), 0.0)._1 == FormatHeader.KEY_LONG_MPHF)
      assert(build(Seq(LongType), 0.5)._1 == FormatHeader.KEY_LONG_MPHF)
      val (mode, relation, side) = build(Seq(LongType), 1.0)
      assert(mode == FormatHeader.KEY_LONG_DENSE, side.describe)
      val hash = side.compact(conf)
      assert(relation.estimatedSize > hash.estimatedSize && relation.estimatedSize < 2 * hash.estimatedSize,
        s"${relation.estimatedSize} against ${hash.estimatedSize}")
      // key only: dense 80 KB against 3000 * (5.4 + 8) = 40 KB, 2.0 times
      assert(build(Nil, 0.9)._1 == FormatHeader.KEY_LONG_MPHF)
      assert(build(Nil, 1.1)._1 == FormatHeader.KEY_LONG_DENSE)
      assert(build(Nil, 0.0)._1 == FormatHeader.KEY_LONG_MPHF)
    }
    // the size rule itself
    import io.github.revhaus.enzyme.core.LongIndex
    assert(!LongIndex.denseWithinGrowth(1000, 100, 0, 0, 0.0))
    assert(!LongIndex.denseWithinGrowth(1000, 100, 0, 3400, 0.0001))
    // 4000 + 1000 <= 2 * (540 + 2000)
    assert(LongIndex.denseWithinGrowth(1000, 100, 1000, 2000, 1.0))
    assert(!LongIndex.denseWithinGrowth(1000, 100, 1000, 1900, 1.0))
    assert(!LongIndex.denseWithinGrowth(Int.MaxValue.toLong, 100, 0, 0, 1e9))
  }

  // ------------------------------------------------------------------ stock-like size

  private val sizeCases: Seq[(String, Shape)] = Seq(
    "long sparse, wide rows (the page grows)" ->
      Shape(Seq(LongType), Seq(StringType, LongType, StringType), 30000, 0, 0.05, maxLength = 120),
    "long sparse, skewed duplicates" -> Shape(Seq(LongType), Seq(IntegerType), 20000, 2, 0.1),
    "long dense" -> Shape(Seq(LongType), Seq(StringType), 20000, 1, 0.0, keyDomain = 30000),
    "long, small range" -> Shape(Seq(LongType), Seq(LongType), 700, 1, 0.0, keyDomain = 900),
    "long, three rows" -> Shape(Seq(LongType), Seq(LongType), 3),
    "long, one row" -> Shape(Seq(IntegerType), Seq(LongType), 1),
    "long, growing hash array (many null keys shrink nothing)" -> Shape(Seq(LongType), Seq(LongType), 5000, 0, 0.6),
    "packed int,short, key-only" -> Shape(Seq(IntegerType, ShortType), Nil, 9000, 1, 0.1),
    "string key, several data pages" ->
      Shape(Seq(StringType), Seq(StringType, LongType, StringType), 50000, 1, 0.05, maxLength = 400),
    "string key, unique" -> Shape(Seq(StringType), Seq(IntegerType), 20000, 0, 0.0),
    "string key, 1024 keys (the pointer array grows exactly here)" -> Shape(Seq(StringType), Seq(IntegerType), 1024),
    "string key, 1023 keys" -> Shape(Seq(StringType), Seq(IntegerType), 1023),
    "composite key-only" -> Shape(Seq(StringType, IntegerType), Nil, 5000, 2, 0.1),
    "date key (stock: bytes relation)" -> Shape(Seq(DateType), Seq(StringType), 8000, 1, 0.1),
    "decimal key, one row" -> Shape(Seq(DecimalType(10, 2)), Seq(LongType), 1))

  for ((name, shape) <- sizeCases) {
    test(s"the stock-like size is exactly stock's estimatedSize: $name") {
      val stockLike = conf.copy(stockLikeSize = true)
      for (seed <- seeds.take(2); hint <- Seq(true, false); nullAware <- Seq(false, true)) {
        val side = new BuildSide(if (nullAware) shape.copy(nullKeyShare = 0.0) else shape, seed)
        val sizeHint = if (hint) Some(side.rows.length.toLong) else None
        val stock = SparkShims.instance.stockRelation(side.rows.iterator, side.modeKey, sizeHint, nullAware)
        val compact = CompactRelationBuilder.build(side.rows.iterator, side.modeKey, sizeHint, nullAware, stockLike)
        val honest = CompactRelationBuilder.build(side.rows.iterator, side.modeKey, sizeHint, nullAware, conf)
        val clue = s"${side.describe} hint=$hint nullAware=$nullAware"
        assert(compact.estimatedSize == stock.estimatedSize, clue)
        // the flag changes only what the driver's instance reports
        assert(actualSize(compact) == actualSize(honest) && honest.estimatedSize == actualSize(honest), clue)
        assert(actualSize(compact) < stock.estimatedSize, clue)
        assert(compact.asReadOnlyCopy().estimatedSize == actualSize(compact), clue)
        assert(roundTrip(compact).estimatedSize == actualSize(compact), clue)
        Seq(stock, compact, honest).foreach(_.close())
      }
    }
  }

  test("fallbacks and the stock singletons report what they are") {
    val stockLike = conf.copy(stockLikeSize = true)
    val side = new BuildSide(Shape(Seq(LongType), Seq(LongType), 300), 1L)
    val fallback = side.compact(stockLike.copy(minRowsLong = 1000))
    assert(fallback.getClass == classOf[LongHashedRelation] && fallback.estimatedSize == side.stock().estimatedSize)
    val empty = new BuildSide(Shape(Seq(LongType), Seq(LongType), 0), 1L)
    assert((empty.compact(stockLike) eq EmptyHashedRelation) && EmptyHashedRelation.estimatedSize == 0)
    // a build side whose keys are all null: compact, an empty table; stock reports its empty map
    val allNull = new BuildSide(Shape(Seq(LongType), Seq(LongType), 50, nullKeyShare = 1.0), 1L)
    assert(allNull.compact(stockLike).estimatedSize == allNull.stock().estimatedSize)
    val allNullBytes = new BuildSide(Shape(Seq(StringType), Seq(LongType), 50, nullKeyShare = 1.0), 1L)
    assert(allNullBytes.compact(stockLike).estimatedSize == allNullBytes.stock().estimatedSize)
  }
}
