/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.util.HexFormat

import scala.collection.mutable
import scala.util.Random

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression, GenericInternalRow, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}

/** Random build sides and the stock-vs-compact comparison shared by the suites. */
object CompactRelationTestSupport {
  private val hex = HexFormat.of()

  /**
   * The running Spark is `major.minor` or later: for the few tests of a feature that older Spark versions lack
   * (collations: 4.0; `spark.sql.maxBroadcastTableSize`: 4.1). Such tests are registered
   * only where the feature exists.
   */
  def sparkAtLeast(major: Int, minor: Int): Boolean = {
    val parts = org.apache.spark.SPARK_VERSION.split("[.-]")
    val (ma, mi) = (parts(0).toInt, parts(1).toInt)
    ma > major || (ma == major && mi >= minor)
  }

  def bytesOf(row: InternalRow): String = hex.formatHex(row.asInstanceOf[UnsafeRow].getBytes)

  /** Every column type a build side can carry. */
  val valueTypes: Seq[DataType] = Seq(
    BooleanType, ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType,
    DecimalType(10, 2), DecimalType(18, 0), DecimalType(38, 10),
    StringType, BinaryType, DateType, TimestampType, TimestampNTZType, CalendarIntervalType,
    new StructType().add("a", IntegerType).add("b", StringType),
    ArrayType(IntegerType), ArrayType(StringType), MapType(StringType, LongType),
    new StructType().add("x", DecimalType(38, 10)).add("y", ArrayType(LongType))
      .add("z", new StructType().add("m", MapType(IntegerType, StringType))))

  private def pick[T](r: Random, values: T*): T = values(r.nextInt(values.length))

  /** A non-null catalyst value; integral types hit their boundaries often. */
  def value(dt: DataType, r: Random, maxLength: Int): Any = dt match {
    case BooleanType => r.nextBoolean()
    case ByteType => if (r.nextInt(5) == 0) pick[Byte](r, Byte.MinValue, Byte.MaxValue, 0, -1) else r.nextInt().toByte
    case ShortType =>
      if (r.nextInt(5) == 0) pick[Short](r, Short.MinValue, Short.MaxValue, 0, -1) else r.nextInt().toShort
    case IntegerType | DateType | _: YearMonthIntervalType =>
      if (r.nextInt(5) == 0) pick(r, Int.MinValue, Int.MaxValue, 0, -1, 1) else r.nextInt()
    case LongType | TimestampType | TimestampNTZType | _: DayTimeIntervalType =>
      if (r.nextInt(5) == 0) pick(r, Long.MinValue, Long.MaxValue, 0L, -1L, 1L) else r.nextLong()
    case FloatType => pick(r, r.nextFloat(), 0.0f, -0.0f, Float.NaN, Float.MaxValue, r.nextInt().toFloat)
    case DoubleType => pick(r, r.nextDouble(), 0.0, -0.0, Double.NaN, Double.MinValue, r.nextLong().toDouble)
    case d: DecimalType =>
      val digits = 1 + r.nextInt(d.precision)
      var unscaled = BigInt((1 to digits).map(_ => ('0' + r.nextInt(10)).toChar).mkString)
      if (r.nextBoolean()) unscaled = -unscaled
      Decimal(BigDecimal(unscaled, d.scale), d.precision, d.scale)
    case _: StringType =>
      UTF8String.fromBytes(Array.fill(r.nextInt(maxLength + 1))(('a' + r.nextInt(26)).toByte))
    case BinaryType =>
      val bytes = new Array[Byte](r.nextInt(maxLength + 1))
      r.nextBytes(bytes)
      bytes
    case CalendarIntervalType => new CalendarInterval(r.nextInt(100), r.nextInt(1000), r.nextLong())
    case s: StructType =>
      new GenericInternalRow(s.fields.map(f => if (r.nextInt(6) == 0) null else value(f.dataType, r, maxLength)))
    case ArrayType(element, _) =>
      new GenericArrayData(
        Array.fill[Any](r.nextInt(6))(if (r.nextInt(6) == 0) null else value(element, r, maxLength)))
    case MapType(keyType, valueType, _) =>
      val keys = mutable.LinkedHashMap[String, Any]()
      (0 until r.nextInt(5)).foreach { _ =>
        val k = value(keyType, r, maxLength)
        keys.getOrElseUpdate(k.toString, k)
      }
      new ArrayBasedMapData(
        new GenericArrayData(keys.values.toArray),
        new GenericArrayData(Array.fill[Any](keys.size)(
          if (r.nextInt(6) == 0) null else value(valueType, r, maxLength))))
    case other => throw new IllegalArgumentException(s"no generator for $other")
  }

  /**
   * @param keyTypes types of the join key columns, in key order
   * @param extraTypes the other build columns
   * @param duplicates 0 = unique keys, 1 = about half the rows repeat a key, 2 = heavily skewed
   * @param nullKeyShare share of rows with a null in a key column
   * @param keyDomain when > 0, a single integral key takes values from a range of this size (dense index)
   * @param keyStride with keyDomain: the key values are `base + i * keyStride`, i below keyDomain (a strided
   *                  dense index); also for timestamp and decimal(p <= 18) keys (unscaled value)
   * @param shuffleColumns key columns at random ordinals instead of the first ones
   */
  case class Shape(
      keyTypes: Seq[DataType],
      extraTypes: Seq[DataType],
      rows: Int,
      duplicates: Int = 0,
      nullKeyShare: Double = 0.0,
      nullValueShare: Double = 0.15,
      keyDomain: Int = 0,
      maxLength: Int = 24,
      keyStride: Long = 1,
      shuffleColumns: Boolean = false)

  /** A generated build side: rows, the bound mode key (after `HashJoin.rewriteKeyExpr`) and probe keys. */
  class BuildSide(val shape: Shape, seed: Long) {
    private val r = new Random(seed)
    private val numColumns = shape.keyTypes.length + shape.extraTypes.length
    /** Ordinal of every key column. */
    val keyOrdinals: Seq[Int] =
      if (shape.shuffleColumns) r.shuffle((0 until numColumns).toList).take(shape.keyTypes.length)
      else shape.keyTypes.indices
    val schema: StructType = {
      val types = new Array[DataType](numColumns)
      shape.keyTypes.zip(keyOrdinals).foreach { case (t, o) => types(o) = t }
      val extras = shape.extraTypes.iterator
      types.indices.foreach(i => if (types(i) == null) types(i) = extras.next())
      StructType(types.zipWithIndex.map { case (t, i) => StructField(s"c$i", t, nullable = true) })
    }
    /** The join keys as the planner binds them, then rewritten exactly as BroadcastHashJoinExec does. */
    val joinKeys: Seq[Expression] =
      shape.keyTypes.zip(keyOrdinals).map { case (t, o) => BoundReference(o, t, nullable = true) }
    val modeKey: Seq[Expression] = HashJoin.rewriteKeyExpr(joinKeys)
    val longKey: Boolean = modeKey.length == 1 && modeKey.head.dataType == LongType

    private val toUnsafe = UnsafeProjection.create(schema)
    private val keyProjection = UnsafeProjection.create(modeKey)

    private val domainBase: Long = if (r.nextBoolean()) r.nextInt(1000) - 500 else r.nextInt(1000000) * 1000L
    private def keyValues(): Seq[Any] = shape.keyTypes.map { t =>
      if (shape.keyDomain > 0) {
        val v = domainBase + r.nextInt(shape.keyDomain) * shape.keyStride
        t match {
          case LongType => v
          case IntegerType | DateType => v.toInt
          case TimestampType => v
          case d: DecimalType if d.precision <= Decimal.MAX_LONG_DIGITS => Decimal(v, d.precision, d.scale)
          case other => throw new IllegalArgumentException(s"keyDomain with $other")
        }
      } else {
        value(t, r, shape.maxLength)
      }
    }

    private def makeRow(keys: Seq[Any], nullKey: Boolean): UnsafeRow = {
      val values = new Array[Any](numColumns)
      keys.zip(keyOrdinals).foreach { case (k, o) => values(o) = k }
      if (nullKey) values(keyOrdinals(r.nextInt(keyOrdinals.length))) = null
      schema.indices.filterNot(keyOrdinals.contains).foreach { i =>
        values(i) = if (r.nextDouble() < shape.nullValueShare) null else value(schema(i).dataType, r, shape.maxLength)
      }
      toUnsafe(new GenericInternalRow(values)).copy()
    }

    private def distinctKeys(count: Int): IndexedSeq[Seq[Any]] = {
      val seen = mutable.LinkedHashMap[String, Seq[Any]]()
      var attempts = 0
      while (seen.size < count && attempts < count * 20 + 100) {
        val k = keyValues()
        seen.getOrElseUpdate(k.map {
          case b: Array[Byte] => hex.formatHex(b)
          case other => String.valueOf(other)
        }.mkString("|"), k)
        attempts += 1
      }
      seen.values.toIndexedSeq
    }

    val rows: Array[UnsafeRow] = {
      val poolSize = shape.duplicates match {
        case 0 => shape.rows
        case 1 => math.max(1, shape.rows / 2)
        case _ => math.max(1, shape.rows / 10)
      }
      val pool = distinctKeys(poolSize)
      Array.tabulate(shape.rows) { i =>
        val keys = shape.duplicates match {
          case 0 => pool(i % pool.length)
          case 1 => pool(r.nextInt(pool.length))
          // a third of the rows share one key, the rest are spread
          case _ => if (r.nextInt(3) == 0) pool(0) else pool(r.nextInt(pool.length))
        }
        makeRow(keys, nullKey = r.nextDouble() < shape.nullKeyShare)
      }
    }

    def keyOf(row: UnsafeRow): UnsafeRow = keyProjection(row).copy()

    /** Key rows to probe with: every build key, keys of other random rows, keys with a null. */
    val probeKeys: Seq[UnsafeRow] = {
      val hits = rows.toSeq.map(keyOf)
      val others = (0 until math.min(400, 50 + shape.rows)).map { i =>
        keyOf(makeRow(keyValues(), nullKey = i % 10 == 0))
      }
      // keys next to the build keys, for every key held in one 8-byte slot of the key row
      val oneLongSlot = longKey || (modeKey.length == 1 && (modeKey.head.dataType match {
        case TimestampType | TimestampNTZType => true
        case d: DecimalType => d.precision <= Decimal.MAX_LONG_DIGITS
        case _ => false
      }))
      val near = if (oneLongSlot) {
        hits.filterNot(_.isNullAt(0)).take(200).flatMap { k =>
          val strided = if (shape.keyStride > 1) {
            Seq(k.getLong(0) + shape.keyStride / 2, k.getLong(0) - shape.keyStride / 2 - 1,
              k.getLong(0) + shape.keyStride * shape.keyDomain, k.getLong(0) - shape.keyStride * shape.keyDomain)
          } else {
            Nil
          }
          (Seq(k.getLong(0) + 1, k.getLong(0) - 1, k.getLong(0) ^ Long.MinValue, ~k.getLong(0)) ++ strided).map { v =>
            val row = k.copy()
            row.setLong(0, v)
            row
          }
        }
      } else {
        Nil
      }
      hits ++ others ++ near
    }

    def stock(isNullAware: Boolean = false): HashedRelation =
      SparkShims.instance.stockRelation(rows.iterator, modeKey, Some(rows.length.toLong), isNullAware)

    def compact(conf: CompactBuildConf, isNullAware: Boolean = false): HashedRelation =
      CompactRelationBuilder.build(rows.iterator, modeKey, Some(rows.length.toLong), isNullAware, conf)

    /** With the types of the build columns, as the rule passes them: the v2 value format can apply. */
    def compactTyped(conf: CompactBuildConf, isNullAware: Boolean = false): HashedRelation =
      CompactRelationBuilder.build(rows.iterator, modeKey, Some(rows.length.toLong), isNullAware, conf,
        Some(schema.map(_.dataType)))

    def describe: String = s"seed=$seed keys=${shape.keyTypes.map(_.simpleString).mkString(",")} " +
      s"extras=${shape.extraTypes.map(_.simpleString).mkString(",")} rows=${shape.rows} dup=${shape.duplicates} " +
      s"nullKeys=${shape.nullKeyShare} domain=${shape.keyDomain} stride=${shape.keyStride} keyOrdinals=${keyOrdinals.mkString(",")}"
  }

  /**
   * The rows of an iterator returned by `get`, as byte strings in the order they are returned (null stays
   * null). Stock and compact relations return the rows of a key in the same order.
   */
  def group(rows: Iterator[InternalRow]): Seq[String] =
    if (rows == null) null else rows.map(bytesOf).toList

  /**
   * Full comparison of two relations on the probe keys: `get` (the same rows in the same order), `getValue`
   * (the same row, also for a key with several rows: the first one of `get`), both key forms on the long path,
   * `keyIsUnique` and `keys()` as sets. With `valuesMatter = false` (null-aware relations) only null-ness
   * is compared.
   */
  def assertSameAnswers(
      clue: String,
      stock: HashedRelation,
      other: HashedRelation,
      side: BuildSide,
      valuesMatter: Boolean = true): Unit = {
    def check(what: String, key: UnsafeRow, expected: Iterator[InternalRow], actual: Iterator[InternalRow],
        expectedValue: InternalRow, actualValue: InternalRow): Unit = {
      val e = group(expected)
      val a = group(actual)
      // getValue results are read before the next lookup re-points the shared row
      def fail(msg: String) = throw new AssertionError(s"$clue: $what key=$key: $msg")
      if (!valuesMatter) {
        if ((e == null) != (a == null)) fail(s"get: stock ${if (e == null) "misses" else "hits"}, compact not")
      } else if (e != a) {
        fail(s"get differs (rows or their order): stock=$e compact=$a")
      }
      if ((expectedValue == null) != (actualValue == null)) {
        fail(s"getValue: stock=${expectedValue == null} compact=${actualValue == null} (true = miss)")
      }
      if (valuesMatter && actualValue != null) {
        if (bytesOf(expectedValue) != bytesOf(actualValue)) fail("getValue differs")
        if (e.head != bytesOf(actualValue)) fail("getValue is not the first row of get")
      }
    }
    side.probeKeys.foreach { key =>
      val stockValue = Option(stock.getValue(key)).map(_.copy()).orNull
      val otherValue = Option(other.getValue(key)).map(_.copy()).orNull
      check("row-key", key, stock.get(key), other.get(key), stockValue, otherValue)
      if (side.longKey && !key.isNullAt(0)) {
        val k = key.getLong(0)
        val stockLong = Option(stock.getValue(k)).map(_.copy()).orNull
        val otherLong = Option(other.getValue(k)).map(_.copy()).orNull
        check("long-key", key, stock.get(k), other.get(k), stockLong, otherLong)
      }
    }
    if (valuesMatter) {
      assert(stock.keyIsUnique == other.keyIsUnique, s"$clue: keyIsUnique")
    }
    // The stock long relation returns its keys as GenericInternalRow(long), the bytes one as key UnsafeRows.
    def keyText(row: InternalRow): String = if (side.longKey) row.getLong(0).toString else bytesOf(row)
    val stockKeys = stock.keys().map(keyText).toSet
    val otherKeys = other.keys().map(keyText).toList
    assert(otherKeys.toSet == stockKeys, s"$clue: keys()")
    if (other.isInstanceOf[CompactLongHashedRelation] || other.isInstanceOf[CompactBytesHashedRelation]) {
      assert(otherKeys.distinct.length == otherKeys.length, s"$clue: keys() of a compact relation are distinct")
    }
  }
}
