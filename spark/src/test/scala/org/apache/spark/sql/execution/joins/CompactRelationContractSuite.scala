/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}
import java.lang.reflect.Modifier
import java.util.concurrent.{Callable, Executors}

import scala.reflect.ClassTag

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.SparkConf
import org.apache.spark.serializer.{JavaSerializer, KryoSerializer}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Add, BitwiseAnd, BitwiseOr, BoundReference, Cast, Expression, GenericInternalRow, Literal, ShiftLeft, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.UTF8String

import io.github.revhaus.enzyme.core.{CompactIndexBuilder, FormatHeader}

/**
 * The class contract, serialization, read-only copies under threads, null-aware builds, fallbacks, key
 * comparison without the null-bit word, and the key-only analysis.
 */
class CompactRelationContractSuite extends AnyFunSuite {
  import CompactRelationTestSupport._

  private val seeds = Seq(11L, 23L, 37L)
  private val conf = CompactBuildConf(minRowsLong = 0)
  private val smallChunks = conf.copy(chunkShift = 12)

  // ------------------------------------------------------------------ nothing reaches the parent

  /**
   * Accessors of plain fields of the stock class; they do not touch the (absent) map. Names with "$$" are
   * scalac's public accessors of private members (e.g. `numKeys`), unreachable from Scala and Java sources.
   */
  private val harmlessAccessors = Set("resultRow", "resultRow_$eq", "valueRowWithKeyIndex")

  private def assertOverridesEverything(parent: Class[_], compact: Class[_]): Unit = {
    val hashedRelation = classOf[HashedRelation]
    val inherited = parent.getMethods.filter { m =>
      !Modifier.isStatic(m.getModifiers) &&
        (m.getDeclaringClass == parent || m.getDeclaringClass.isAssignableFrom(hashedRelation) &&
          m.getDeclaringClass != classOf[Object]) &&
        !harmlessAccessors.contains(m.getName) && !m.getName.contains("$$")
    }
    // get, getValue, the four key-index methods, keyIsUnique, keys, asReadOnlyCopy, close, estimatedSize,
    // writeExternal, readExternal (+ Kryo write/read for the bytes relation)
    val names = inherited.map(_.getName).toSet
    assert(names.size >= 13 && Set("get", "getValue", "keys", "estimatedSize", "maxNumKeysIndex",
      "readExternal").subsetOf(names), s"the reflection filter lost the contract methods: $names")
    assert(inherited.count(_.getName == "get") >= 2 && inherited.count(_.getName == "getValue") >= 2)
    val notOverridden = inherited.filter { m =>
      compact.getMethod(m.getName, m.getParameterTypes: _*).getDeclaringClass != compact
    }
    assert(notOverridden.isEmpty, s"${compact.getSimpleName} inherits from ${parent.getSimpleName}: " +
      notOverridden.map(_.toString).mkString("; "))
  }

  test("every public method of LongHashedRelation is overridden") {
    assertOverridesEverything(classOf[LongHashedRelation], classOf[CompactLongHashedRelation])
  }

  test("every public method of UnsafeHashedRelation is overridden") {
    assertOverridesEverything(classOf[UnsafeHashedRelation], classOf[CompactBytesHashedRelation])
  }

  test("asReadOnlyCopy returns the concrete class (generated code assigns it to a typed field)") {
    assert(classOf[CompactLongHashedRelation].getDeclaredMethods.exists(m =>
      m.getName == "asReadOnlyCopy" && m.getReturnType == classOf[CompactLongHashedRelation]))
    assert(classOf[CompactBytesHashedRelation].getDeclaredMethods.exists(m =>
      m.getName == "asReadOnlyCopy" && m.getReturnType == classOf[CompactBytesHashedRelation]))
    // public classes with public no-arg constructors: loadable by generated code and by deserialization
    for (c <- Seq(classOf[CompactLongHashedRelation], classOf[CompactBytesHashedRelation])) {
      assert(Modifier.isPublic(c.getModifiers))
      assert(Modifier.isPublic(c.getConstructor().getModifiers))
    }
  }

  private def longSide(seed: Long = 11L, rows: Int = 500): BuildSide =
    new BuildSide(Shape(Seq(LongType), Seq(StringType, IntegerType), rows, duplicates = 1), seed)

  private def bytesSide(seed: Long = 11L, rows: Int = 500): BuildSide =
    new BuildSide(Shape(Seq(StringType, IntegerType), Seq(LongType, StringType), rows, duplicates = 1), seed)

  test("the key-index methods throw UnsupportedOperationException with a clear message") {
    for (side <- Seq(longSide(), bytesSide())) {
      val relation = side.compact(conf)
      val key = side.probeKeys.head
      val calls: Seq[(String, () => Any)] = Seq(
        "getWithKeyIndex" -> (() => relation.getWithKeyIndex(key)),
        "getValueWithKeyIndex" -> (() => relation.getValueWithKeyIndex(key)),
        "valuesWithKeyIndex" -> (() => relation.valuesWithKeyIndex()),
        "maxNumKeysIndex" -> (() => relation.maxNumKeysIndex))
      calls.foreach { case (name, call) =>
        val e = intercept[UnsupportedOperationException](call())
        assert(e.getMessage.contains("no key index") && e.getMessage.contains(name), e.getMessage)
      }
    }
    // the bytes relation has no long-key access, like its stock parent
    val bytes = bytesSide().compact(conf)
    intercept[UnsupportedOperationException](bytes.get(1L))
    intercept[UnsupportedOperationException](bytes.getValue(1L))
  }

  test("close is a no-op and estimatedSize covers chunks and tables") {
    for (side <- Seq(longSide(rows = 5000), bytesSide(rows = 5000))) {
      val relation = side.compact(smallChunks)
      val state = relation match {
        case l: CompactLongHashedRelation => l.relationState
        case b: CompactBytesHashedRelation => b.relationState
        case other => fail(s"${side.describe}: ${other.getClass}")
      }
      val arena = state.index.arena()
      assert(arena.chunks().length > 3)
      val chunkBytes = arena.chunks().map(c => 16L + 8L * c.length).sum
      assert(relation.estimatedSize == state.index.sizeInBytes())
      assert(relation.estimatedSize >= chunkBytes + state.index.indexSizeInBytes())
      assert(state.index.indexSizeInBytes() >= 5 * state.index.numKeys())
      assert(relation.asReadOnlyCopy().estimatedSize == relation.estimatedSize)
      relation.close()
      relation.close()
      assertSameAnswers(side.describe, side.stock(), relation, side)
    }
  }

  // ------------------------------------------------------------------ no null-bit word in stored keys

  test("a probe key with a null never matches a stored key that differs only in the null bits") {
    val schema = new StructType().add("a", IntegerType).add("b", IntegerType).add("s", StringType)
      .add("v", LongType)
    val toUnsafe = UnsafeProjection.create(schema)
    def row(a: Any, b: Any, s: String, v: Long): UnsafeRow = toUnsafe(new GenericInternalRow(
      Array[Any](a, b, if (s == null) null else UTF8String.fromString(s), v))).copy()
    // (int, string, int) is not packed into a long: the bytes path
    val key: Seq[Expression] = Seq(BoundReference(0, IntegerType, true), BoundReference(2, StringType, true),
      BoundReference(1, IntegerType, true))
    assert(HashJoin.rewriteKeyExpr(key) == key)
    val rows = Seq(row(0, 5, "", 1L), row(7, 0, "x", 2L), row(0, 0, "", 3L), row(1, 2, "abc", 4L),
      row(null, 5, "", 5L), row(7, null, "x", 6L), row(1, 2, null, 7L))
    val keyOf = UnsafeProjection.create(key)
    val stock = HashedRelation(rows.iterator, key, rows.length)
    val compact = CompactRelationBuilder.build(rows.iterator, key, Some(rows.length.toLong), false, conf)
    assert(compact.isInstanceOf[CompactBytesHashedRelation])
    val probes = rows.map(r => keyOf(r).copy()) ++ Seq(
      row(null, 0, "", 0L), row(0, null, "", 0L), row(null, null, "", 0L), row(0, 0, null, 0L),
      row(null, null, null, 0L), row(7, 0, null, 0L), row(null, 0, "x", 0L)).map(r => keyOf(r).copy())
    probes.foreach { probe =>
      val expected = group(stock.get(probe))
      assert(group(compact.get(probe)) == expected, s"probe $probe")
      assert((compact.getValue(probe) == null) == (expected == null), s"probe $probe")
      if (probe.anyNull()) assert(compact.get(probe) == null)
    }
    // setNullAt leaves a zero in the slot: without its null bits this key is byte-identical to the stored
    // (0, "", 0) and must still miss.
    val dirty = keyOf(row(0, 0, "", 0L)).copy()
    assert(compact.getValue(dirty) != null)
    dirty.setNullAt(0)
    assert(compact.getValue(dirty) == null && compact.get(dirty) == null)
    assert(stock.getValue(dirty) == null)
    // long-indexed key row: the key field is read only after the null bit
    for (keyType <- Seq(DateType, TimestampType, DecimalType(10, 2))) {
      val d9 = new BuildSide(Shape(Seq(keyType), Seq(LongType), 50), 3L)
      val relation = d9.compact(conf)
      assert(relation.asInstanceOf[CompactBytesHashedRelation].relationState.keyEncoding != 0)
      val probe = d9.probeKeys.head.copy()
      assert(relation.getValue(probe) != null && relation.get(probe) != null)
      probe.setNullAt(0)   // UnsafeRow.setNullAt zeroes the slot; put the matching value back under the bit
      org.apache.spark.unsafe.Platform.copyMemory(d9.probeKeys.head.getBaseObject,
        d9.probeKeys.head.getBaseOffset + 8, probe.getBaseObject, probe.getBaseOffset + 8, 8)
      assert(probe.isNullAt(0) && probe.getLong(0) == d9.probeKeys.head.getLong(0))
      assert(relation.getValue(probe) == null && relation.get(probe) == null)
    }
    // the same in the key-only layout, where the null word is stored and compared
    val keyOnlySide = new BuildSide(Shape(Seq(LongType, LongType), Nil, 50), 3L)
    val keyOnly = keyOnlySide.compact(conf)
    val hit = keyOnlySide.probeKeys.head.copy()
    assert(keyOnly.getValue(hit) != null)
    hit.setNullAt(1)
    assert(keyOnly.getValue(hit) == null)
  }

  // ------------------------------------------------------------------ serialization

  private def javaRoundTrip[T](value: T): T = {
    val bytes = new ByteArrayOutputStream()
    val out = new ObjectOutputStream(bytes)
    out.writeObject(value)
    out.close()
    new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray)).readObject().asInstanceOf[T]
  }

  private def sparkRoundTrip[T: ClassTag](value: T, kryo: Boolean, registrationRequired: Boolean = false): T = {
    val sparkConf = new SparkConf(false)
    val serializer = if (kryo) {
      if (registrationRequired) {
        sparkConf.set("spark.kryo.registrationRequired", "true")
        sparkConf.set("spark.kryo.classesToRegister",
          Seq(classOf[CompactLongHashedRelation], classOf[CompactBytesHashedRelation]).map(_.getName).mkString(","))
      }
      new KryoSerializer(sparkConf)
    } else {
      new JavaSerializer(sparkConf)
    }
    val instance = serializer.newInstance()
    instance.deserialize[T](instance.serialize(value))
  }

  private val serdeShapes: Seq[(String, Shape, CompactBuildConf)] = Seq(
    ("long dense, rows", Shape(Seq(LongType), Seq(StringType, IntegerType), 4000, 1, 0.05, keyDomain = 3000),
      smallChunks),
    ("long mphf, rows", Shape(Seq(LongType), Seq(StringType, IntegerType), 4000, 1, 0.05), smallChunks),
    ("long mphf, skewed duplicates", Shape(Seq(LongType), Seq(StringType), 600, 2, 0.05), smallChunks),
    ("long mphf, fixed rows", Shape(Seq(IntegerType), Seq(LongType, DateType), 4000, 0), smallChunks),
    ("packed, key-only", Shape(Seq(IntegerType, ShortType), Nil, 4000, 1), conf),
    ("long dense, key-only", Shape(Seq(IntegerType), Nil, 800, 0, keyDomain = 900), conf),
    ("bytes, rows", Shape(Seq(StringType, IntegerType), valueTypes, 1500, 1, 0.05), smallChunks),
    ("bytes, fixed keys and rows", Shape(Seq(LongType, LongType), Seq(IntegerType), 4000, 0), smallChunks),
    ("bytes, key-only", Shape(Seq(StringType, DateType), Nil, 3000, 1), smallChunks),
    ("bytes, skewed duplicates", Shape(Seq(StringType), Seq(LongType, StringType), 600, 2), smallChunks),
    ("date key, rows", Shape(Seq(DateType), Seq(StringType, LongType), 3000, 1, 0.05), smallChunks),
    ("decimal(10,2) key, key-only", Shape(Seq(DecimalType(10, 2)), Nil, 3000, 1, 0.05), conf),
    ("date key, dense, key-only", Shape(Seq(DateType), Nil, 800, 0, keyDomain = 900), conf),
    ("all keys null", Shape(Seq(StringType), Seq(IntegerType), 30, nullKeyShare = 1.0), conf),
    ("single row", Shape(Seq(LongType), Seq(StringType), 1), conf))

  for ((name, shape, buildConf) <- serdeShapes) {
    test(s"Java and Kryo round trips, twice: $name") {
      for (seed <- seeds) {
        val side = new BuildSide(shape, seed)
        val stock = side.stock()
        val built = side.compact(buildConf)
        assert(built.getClass.getName.contains("Compact"), side.describe)
        val viaJava = javaRoundTrip(built)
        val viaJavaTwice = javaRoundTrip(viaJava)
        val viaSparkJava = sparkRoundTrip(built, kryo = false)
        val viaKryo = sparkRoundTrip(built, kryo = true)
        val viaKryoTwice = sparkRoundTrip(viaKryo, kryo = true)
        val viaKryoThenJava = javaRoundTrip(viaKryo)
        val viaKryoRegistered = sparkRoundTrip(built, kryo = true, registrationRequired = true)
        Seq("java" -> viaJava, "java twice" -> viaJavaTwice, "spark java" -> viaSparkJava, "kryo" -> viaKryo,
          "kryo twice" -> viaKryoTwice, "kryo then java" -> viaKryoThenJava,
          "kryo, registration required" -> viaKryoRegistered).foreach { case (how, copy) =>
          assert(copy.getClass == built.getClass, how)
          assert(copy ne built)
          assert(copy.estimatedSize == built.estimatedSize, how)
          assert(copy.keyIsUnique == built.keyIsUnique, how)
          assertSameAnswers(s"${side.describe} [$how]", stock, copy, side)
          assertSameAnswers(s"${side.describe} [$how, read-only copy]", stock, copy.asReadOnlyCopy(), side)
        }
        stock.close()
      }
    }
  }

  test("a broadcast-sized relation survives the round trip chunk by chunk") {
    val side = new BuildSide(Shape(Seq(StringType), Seq(LongType, StringType), 150000, 1), 7L)
    val built = side.compact(conf.copy(chunkShift = 16)).asInstanceOf[CompactBytesHashedRelation]
    assert(built.relationState.index.arena().chunks().length > 20)
    val copy = sparkRoundTrip(sparkRoundTrip(built, kryo = true), kryo = false)
    val chunks = copy.relationState.index.arena().chunks()
    assert(chunks.map(_.length).toSeq == built.relationState.index.arena().chunks().map(_.length).toSeq)
    assert(chunks.forall(_.length <= (1 << 16)))
    assertSameAnswers(side.describe, side.stock(), copy, side)
  }

  // ------------------------------------------------------------------ threads

  test("read-only copies probed from several threads") {
    for ((name, shape, buildConf) <- serdeShapes.take(13)) {
      val side = new BuildSide(shape, 23L)
      val stock = side.stock()
      val expected: Seq[(UnsafeRow, Seq[String])] = side.probeKeys.map(k => k -> group(stock.get(k)))
      stock.close()
      // the shared instance is the deserialized one, as on an executor
      val shared = javaRoundTrip(side.compact(buildConf))
      val pool = Executors.newFixedThreadPool(6)
      try {
        val tasks = (0 until 6).map { t =>
          pool.submit(new Callable[Int] {
            override def call(): Int = {
              var checked = 0
              for (round <- 0 until 20) {
                val copy = shared.asReadOnlyCopy()
                val order = if ((t + round) % 2 == 0) expected else expected.reverse
                order.foreach { case (key, rows) =>
                  val actual = group(copy.get(key))
                  if (actual != rows) throw new AssertionError(s"$name thread $t key $key: $actual != $rows")
                  val value = copy.getValue(key)
                  if ((value == null) != (rows == null)) throw new AssertionError(s"$name thread $t getValue $key")
                  if (value != null && !rows.contains(bytesOf(value))) {
                    throw new AssertionError(s"$name thread $t getValue $key returned a foreign row")
                  }
                  checked += 1
                }
                if (copy.keys().size != shared.keys().size) throw new AssertionError("keys()")
              }
              checked
            }
          })
        }
        tasks.foreach(f => assert(f.get() == 20 * expected.length))
      } finally {
        pool.shutdownNow()
      }
    }
  }

  // ------------------------------------------------------------------ null-aware builds

  private val nullAwareKeys: Seq[Seq[DataType]] = Seq(Seq(LongType), Seq(IntegerType), Seq(StringType),
    Seq(DoubleType), Seq(FloatType), Seq(DecimalType(38, 10)), Seq(DateType), Seq(TimestampType),
    Seq(DecimalType(10, 2)), Seq(IntegerType, IntegerType),
    Seq(StringType, LongType))

  test("null-aware: an empty build side is the stock EmptyHashedRelation") {
    for (keyTypes <- nullAwareKeys) {
      val side = new BuildSide(Shape(keyTypes, Seq(StringType), 0), 1L)
      assert(side.stock(isNullAware = true) eq EmptyHashedRelation)
      assert(side.compact(conf, isNullAware = true) eq EmptyHashedRelation)
      assert(side.compact(conf) eq EmptyHashedRelation)
    }
  }

  test("null-aware: any null key gives the stock HashedRelationWithAllNullKeys") {
    for (seed <- seeds; keyTypes <- nullAwareKeys; share <- Seq(0.02, 0.5, 1.0)) {
      val side = new BuildSide(Shape(keyTypes, Seq(StringType), 300, duplicates = 1, nullKeyShare = share), seed)
      val hasNull = side.rows.exists(r => side.keyOf(r).anyNull())
      val stock = side.stock(isNullAware = true)
      val compact = side.compact(conf, isNullAware = true)
      assert((stock eq HashedRelationWithAllNullKeys) == hasNull, side.describe)
      assert((compact eq HashedRelationWithAllNullKeys) == hasNull, side.describe)
    }
  }

  test("null-aware: without null keys a compact relation with no values, same getValue == null as stock") {
    for (seed <- seeds; keyTypes <- nullAwareKeys; duplicates <- 0 to 2) {
      val side = new BuildSide(Shape(keyTypes, Seq(StringType, IntegerType), 600, duplicates), seed)
      val stock = side.stock(isNullAware = true)
      val compact = side.compact(smallChunks, isNullAware = true)
      val state = compact match {
        case l: CompactLongHashedRelation => l.relationState
        case b: CompactBytesHashedRelation => b.relationState
        case other => fail(s"${side.describe}: ${other.getClass}")
      }
      assert(state.layout == ValueLayout.NoValues)
      assert(state.index.header().valueMode == FormatHeader.VALUE_NONE)
      assert(state.index.header().unique)
      assertSameAnswers(side.describe, stock, compact, side, valuesMatter = false)
      // one shared dummy row on every hit
      val hits = side.probeKeys.map(compact.getValue).filter(_ != null)
      assert(hits.nonEmpty && hits.forall(_ eq hits.head))
      assert(hits.head.asInstanceOf[UnsafeRow].numFields() == side.schema.length)
      val copy = javaRoundTrip(compact)
      assertSameAnswers(side.describe + " [java]", stock, copy, side, valuesMatter = false)
      assertSameAnswers(side.describe + " [kryo]", stock, sparkRoundTrip(compact, kryo = true), side,
        valuesMatter = false)
      // no value bytes at all: far smaller than the stock relation
      assert(compact.estimatedSize < stock.estimatedSize)
      stock.close()
    }
  }

  test("null-aware escape hatch: nullAwareEnabled = false sends null-aware builds to stock") {
    CompactBuildStats.reset()
    for (keyTypes <- Seq(Seq(LongType), Seq(StringType))) {
      val side = new BuildSide(Shape(keyTypes, Seq(StringType), 100), 5L)
      val relation = side.compact(conf.copy(nullAwareEnabled = false), isNullAware = true)
      assert(relation.getClass == side.stock(isNullAware = true).getClass)
      assert(!relation.getClass.getName.contains("Compact"))
      // not null-aware: unaffected by the flag
      assert(side.compact(conf.copy(nullAwareEnabled = false)).getClass.getName.contains("Compact"))
    }
    assert(CompactBuildStats.snapshot() == Map("nullAwareDisabled" -> 2L, "compact" -> 2L))
  }

  // ------------------------------------------------------------------ fallbacks

  private def isCompact(r: HashedRelation): Boolean =
    r.isInstanceOf[CompactLongHashedRelation] || r.isInstanceOf[CompactBytesHashedRelation]

  private val fallbackShapes: Seq[Shape] = Seq(
    Shape(Seq(LongType), Seq(StringType, IntegerType), 700, 1, 0.1),
    Shape(Seq(IntegerType, ShortType), Nil, 700, 1, 0.1),                // key-only, long path
    Shape(Seq(StringType, IntegerType), Seq(LongType), 700, 1, 0.1),
    Shape(Seq(StringType, DateType), Nil, 700, 1, 0.1),                  // key-only, bytes path
    Shape(Seq(DateType), Seq(StringType), 700, 1, 0.1),                  // date key indexed as a long
    Shape(Seq(DecimalType(10, 2)), Nil, 700, 1, 0.1))                    // decimal key indexed as a long, key-only

  test("fallbacks build the stock relation from the staged rows and are counted") {
    val noHash = conf.copy(tuneIndex = (o: CompactIndexBuilder.Options) => {
      o.weakHashMask = 0xFFL << 40
      o.weakSeeds = 100
      o.maxSeeds = 2
      o.allowDense = false
    })
    val tinyArena = conf.copy(tuneIndex = (o: CompactIndexBuilder.Options) => o.maxArenaWords = 64)
    val tinyChunks = conf.copy(chunkShift = 3)
    val cases = Seq("perfectHash" -> noHash, "arenaTooLarge" -> tinyArena, "unitTooLarge" -> tinyChunks,
      "minRows" -> conf.copy(minRowsLong = 1000000, minRowsBytes = 1000000),
      "disabled" -> conf.copy(enabled = false))
    for ((reason, buildConf) <- cases; shape <- fallbackShapes; seed <- seeds) {
      // key-only relations on a dense table store nothing per key and never exceed the arena limits
      val applies = !(shape.extraTypes.isEmpty && Set("arenaTooLarge", "unitTooLarge")(reason))
      if (applies) {
        // long strings: a row that does not fit into a 64-byte chunk whatever the group head is
        val side = new BuildSide(if (reason == "unitTooLarge") shape.copy(maxLength = 200) else shape, seed)
        val stock = side.stock()
        CompactBuildStats.reset()
        val relation = side.compact(buildConf)
        assert(CompactBuildStats.snapshot() == Map(reason -> 1L), s"$reason ${side.describe}")
        assert(relation.getClass == stock.getClass, s"$reason ${side.describe}")
        assertSameAnswers(s"$reason ${side.describe}", stock, relation, side)
        // null-aware builds fall back to a stock relation over the key rows: same hit/miss answers
        val noNulls = new BuildSide(shape.copy(nullKeyShare = 0.0), seed)
        val nullAwareStock = noNulls.stock(isNullAware = true)
        val nullAware = noNulls.compact(buildConf, isNullAware = true)
        // (a null-aware relation stores keys only, so its units still fit into the tiny chunks)
        if (reason != "unitTooLarge") assert(!isCompact(nullAware), s"$reason ${noNulls.describe}")
        assert(nullAware.isInstanceOf[LongHashedRelation] == nullAwareStock.isInstanceOf[LongHashedRelation])
        noNulls.probeKeys.foreach { key =>
          assert((nullAware.getValue(key) == null) == (nullAwareStock.getValue(key) == null),
            s"$reason null-aware ${noNulls.describe} key $key")
        }
        Seq(stock, relation, nullAwareStock, nullAware).foreach(_.close())
      }
    }
  }

  test("a fallback after the rows were staged is the stock relation of the original size hint: the same " +
      "estimatedSize") {
    val shims = SparkShims.instance
    // 100 rows, 98 of them with a null key, the keys 0 and 1000000, a hint of 100 rows.
    // Stock sizes its map by the hint, which counts the rows with null keys too.
    def sparseRows(keyType: DataType, keys: Seq[Any]): (Array[UnsafeRow], Seq[Expression]) = {
      val schema = new StructType().add("k", keyType).add("v", LongType)
      val projection = UnsafeProjection.create(schema)
      val rows = (0 until 100).map { i =>
        val k: Any = if (i == 10) keys(0) else if (i == 60) keys(1) else null
        projection(new GenericInternalRow(Array[Any](k, i.toLong))).copy()
      }.toArray
      (rows, Seq(BoundReference(0, keyType, nullable = true)))
    }
    val small = conf.copy(minRowsLong = 1000, minRowsBytes = 1000)
    val (longRows, longKey) = sparseRows(LongType, Seq(0L, 1000000L))
    val (stringRows, stringKey) = sparseRows(StringType, Seq(UTF8String.fromString("a"), UTF8String.fromString("b")))
    // the 1 MiB page + a 256-slot array; on Spark 4.2+ the page is rounded up to the memory manager's page size
    val stockLongSize = math.max(shims.stockLongMapPageBytes, 1L << 20) + 2048L
    assert(shims.stockRelation(longRows.iterator, longKey, Some(100L), isNullAware = false).estimatedSize ==
      stockLongSize)
    for ((rows, key) <- Seq(longRows -> longKey, stringRows -> stringKey); stockLike <- Seq(true, false);
        hint <- Seq(Some(100L), Some(5000L), None)) {
      val stock = shims.stockRelation(rows.iterator, key, hint, isNullAware = false)
      CompactBuildStats.reset()
      val fallback = CompactRelationBuilder.build(rows.iterator, key, hint, isNullAware = false,
        small.copy(stockLikeSize = stockLike))
      val clue = s"key=${key.head.dataType} stockLike=$stockLike hint=$hint"
      assert(CompactBuildStats.snapshot() == Map("minRows" -> 1L), clue)
      assert(fallback.getClass == stock.getClass, clue)
      assert(fallback.estimatedSize == stock.estimatedSize, clue)
      Seq(stock, fallback).foreach(_.close())
    }

    // every replayed layout and both ways into the replay (the row threshold, a failed build)
    val noHash = conf.copy(tuneIndex = (o: CompactIndexBuilder.Options) => {
      o.weakHashMask = 0xFFL << 40
      o.weakSeeds = 100
      o.maxSeeds = 2
      o.allowDense = false
    })
    val reasons = Seq("minRows" -> conf.copy(minRowsLong = 1000000, minRowsBytes = 1000000), "perfectHash" -> noHash)
    for ((reason, buildConf) <- reasons; shape <- fallbackShapes; stockLike <- Seq(true, false); seed <- seeds) {
      val side = new BuildSide(shape.copy(nullKeyShare = 0.6), seed)
      val stock = side.stock()
      CompactBuildStats.reset()
      val fallback = side.compact(buildConf.copy(stockLikeSize = stockLike))
      val clue = s"$reason stockLike=$stockLike ${side.describe}"
      assert(CompactBuildStats.snapshot() == Map(reason -> 1L), clue)
      assert(fallback.getClass == stock.getClass, clue)
      assert(fallback.estimatedSize == stock.estimatedSize, clue)
      assertSameAnswers(clue, stock, fallback, side)
      Seq(stock, fallback).foreach(_.close())
    }
  }

  test("stockLikeSize: a null-aware fallback is the relation stock builds from the rows, with stock's " +
      "estimatedSize") {
    val shims = SparkShims.instance
    // One row (1, "x" * 1,200,000), a hint of one row, below minRows.long.
    val wide = UnsafeProjection.create(new StructType().add("k", LongType).add("payload", StringType))
      .apply(new GenericInternalRow(Array[Any](1L, UTF8String.fromString("x" * 1200000)))).copy()
    val wideKey = Seq(BoundReference(0, LongType, nullable = true))
    val wideStock = shims.stockRelation(Iterator(wide), wideKey, Some(1L), isNullAware = true)
    // a page grown to 2 MiB (rounded up to the page size on Spark 4.2+) + a one-slot dense array
    assert(wideStock.estimatedSize == math.max(shims.stockLongMapPageBytes, 2097152L) + 8L)
    CompactBuildStats.reset()
    val wideFallback = CompactRelationBuilder.build(Iterator(wide), wideKey, Some(1L), isNullAware = true,
      conf.copy(minRowsLong = 10, stockLikeSize = true))
    assert(CompactBuildStats.snapshot() == Map("minRows" -> 1L))
    assert(wideFallback.getClass == wideStock.getClass)
    assert(wideFallback.estimatedSize == wideStock.estimatedSize)
    assert(wideFallback.getValue(1L) != null && wideFallback.getValue(2L) == null)
    Seq(wideStock, wideFallback).foreach(_.close())

    // A key row that is larger than its build row: an int column compared as decimal(38, 0).
    val ints = (1 to 50).map { i =>
      UnsafeProjection.create(new StructType().add("c", IntegerType)).apply(new GenericInternalRow(Array[Any](i))).copy()
    }
    val decimalKey = Seq(Cast(BoundReference(0, IntegerType, nullable = true), DecimalType(38, 0)))

    val noHash = conf.copy(tuneIndex = (o: CompactIndexBuilder.Options) => {
      o.weakHashMask = 0xFFL << 40
      o.weakSeeds = 100
      o.maxSeeds = 2
      o.allowDense = false
    })
    val reasons = Seq("minRows" -> conf.copy(minRowsLong = 1000000, minRowsBytes = 1000000), "perfectHash" -> noHash)
    val sides = for (shape <- fallbackShapes; seed <- seeds) yield {
      val side = new BuildSide(shape.copy(nullKeyShare = 0.0, duplicates = 2), seed)
      (side.describe, side.rows.toSeq, side.modeKey, side.probeKeys)
    }
    val probe = UnsafeProjection.create(decimalKey)
    val cases = sides :+ (("int column as decimal(38, 0)", ints, decimalKey,
      (ints ++ Seq(0, 51, 1000).map(i => UnsafeProjection.create(new StructType().add("c", IntegerType))
        .apply(new GenericInternalRow(Array[Any](i))).copy())).map(r => probe(r).copy())))
    for ((reason, buildConf) <- reasons; (name, rows, key, probeKeys) <- cases; hint <- Seq(Some(rows.length.toLong), None)) {
      val clue = s"$reason hint=$hint $name"
      val stock = shims.stockRelation(rows.iterator, key, hint, isNullAware = true)
      CompactBuildStats.reset()
      val fallback = CompactRelationBuilder.build(rows.iterator, key, hint, isNullAware = true,
        buildConf.copy(stockLikeSize = true))
      assert(CompactBuildStats.snapshot() == Map(reason -> 1L), clue)
      assert(fallback.getClass == stock.getClass, clue)
      assert(fallback.estimatedSize == stock.estimatedSize, clue)
      probeKeys.foreach { k =>
        assert((fallback.getValue(k) == null) == (stock.getValue(k) == null), s"$clue key $k")
      }
      // with honest sizes (the default) the fallback holds the keys only and is not larger than stock
      val honest = CompactRelationBuilder.build(rows.iterator, key, hint, isNullAware = true, buildConf)
      assert(honest.getClass == stock.getClass, clue)
      assert(honest.estimatedSize <= stock.estimatedSize, clue)
      // a build that does not fall back stores no rows and reports stock's size
      CompactBuildStats.reset()
      val compact = CompactRelationBuilder.build(rows.iterator, key, hint, isNullAware = true,
        conf.copy(stockLikeSize = true))
      assert(CompactBuildStats.snapshot() == Map("compact" -> 1L), clue)
      assert(compact.estimatedSize == stock.estimatedSize, clue)
      val state = compact match {
        case r: CompactLongHashedRelation => r.relationState
        case r: CompactBytesHashedRelation => r.relationState
        case other => fail(s"$clue: $other")
      }
      assert(state.layout == ValueLayout.NoValues && state.index.header().valueMode == FormatHeader.VALUE_NONE, clue)
      Seq(stock, fallback, honest, compact).foreach(_.close())
    }
  }

  test("the non-fallback path is taken and counted; empty input is the stock singleton") {
    CompactBuildStats.reset()
    for (shape <- fallbackShapes) {
      assert(isCompact(new BuildSide(shape, 1L).compact(conf)))
    }
    assert(new BuildSide(fallbackShapes.head.copy(rows = 0), 1L).compact(conf) eq EmptyHashedRelation)
    assert(CompactBuildStats.snapshot() == Map("compact" -> fallbackShapes.length.toLong, "empty" -> 1L))
    // default conf (minRows.long = 0): small build sides are compact on both paths
    CompactBuildStats.reset()
    assert(isCompact(new BuildSide(fallbackShapes(0), 1L).compact(CompactBuildConf())))
    assert(isCompact(new BuildSide(fallbackShapes(0).copy(rows = 3), 1L).compact(CompactBuildConf())))
    assert(isCompact(new BuildSide(fallbackShapes(2), 1L).compact(CompactBuildConf())))
    assert(CompactBuildStats.snapshot() == Map("compact" -> 3L))
    // the threshold still works when set
    assert(!isCompact(new BuildSide(fallbackShapes(0), 1L).compact(CompactBuildConf(minRowsLong = 4096))))
    assert(CompactBuildStats.snapshot() == Map("compact" -> 3L, "minRows" -> 1L))
  }

  // collations exist from Spark 4.0 on
  for (lcase <- VersionTestSupport.collatedString("UTF8_LCASE")) {
    test("a key type that is not byte-comparable is left to stock (cannot come from a broadcast hash join)") {
      CompactBuildStats.reset()
      val side = new BuildSide(Shape(Seq(lcase, IntegerType), Seq(LongType), 200, 1), 3L)
      val relation = side.compact(conf)
      assert(relation.getClass == classOf[UnsafeHashedRelation])
      assert(CompactBuildStats.snapshot() == Map("keyNotBinaryStable" -> 1L))
      assertSameAnswers(side.describe, side.stock(), relation, side)
    }
  }

  test("an input without a size hint and the array overload of the stock call give the same relation") {
    val side = longSide()
    val relation = CompactRelationBuilder.build(side.rows.iterator, side.modeKey, None, false, conf)
    assertSameAnswers(side.describe, side.stock(), relation, side)
  }

  // ------------------------------------------------------------------ the key-only analysis

  private def ref(ordinal: Int, dt: DataType): BoundReference = BoundReference(ordinal, dt, nullable = true)

  test("key-only analysis: what is and what is not a key-only build") {
    import ValueLayout._
    def analyze(key: Seq[Expression], numFields: Int): ValueLayout = ValueLayout.analyze(key, numFields, true)
    def packed(types: DataType*): Seq[Expression] =
      HashJoin.rewriteKeyExpr(types.zipWithIndex.map { case (t, i) => ref(i, t) })

    // bare long, cast int, widening casts in the join key itself
    assert(analyze(Seq(ref(0, LongType)), 1) == KeyOnlyLong(Array(0), Array(64)))
    assert(analyze(packed(IntegerType), 1) == KeyOnlyLong(Array(0), Array(32)))
    assert(analyze(packed(ByteType), 1) == KeyOnlyLong(Array(0), Array(8)))
    assert(analyze(HashJoin.rewriteKeyExpr(Seq(Cast(ref(0, ShortType), IntegerType))), 1) ==
      KeyOnlyLong(Array(0), Array(16)))
    assert(analyze(Seq(Cast(Cast(ref(0, ByteType), IntegerType), LongType)), 1) == KeyOnlyLong(Array(0), Array(8)))
    // packing: the last key is in the low bits
    assert(analyze(packed(IntegerType, IntegerType), 2) == KeyOnlyLong(Array(32, 0), Array(32, 32)))
    assert(analyze(packed(IntegerType, ShortType, ByteType), 3) == KeyOnlyLong(Array(24, 8, 0), Array(32, 16, 8)))
    assert(analyze(packed(ByteType, ShortType, IntegerType, ByteType), 4) ==
      KeyOnlyLong(Array(56, 40, 8, 0), Array(8, 16, 32, 8)))
    // key order differs from the column order: mapped by ordinal
    assert(analyze(HashJoin.rewriteKeyExpr(Seq(ref(1, IntegerType), ref(0, ShortType))), 2) ==
      KeyOnlyLong(Array(0, 16), Array(16, 32)))
    // a packed key with a widening cast inside: the field is 32 bits wide, the column 8
    assert(analyze(HashJoin.rewriteKeyExpr(Seq(ref(0, IntegerType), Cast(ref(1, ByteType), IntegerType))), 2) ==
      KeyOnlyLong(Array(32, 0), Array(32, 8)))

    // not key-only: a build column that is not in the key
    assert(analyze(packed(IntegerType, IntegerType), 3) == Rows)
    assert(analyze(Seq(ref(0, LongType)), 2) == Rows)
    // not invertible: arithmetic, a narrowing cast, a non-integral source
    assert(analyze(Seq(Add(ref(0, LongType), Literal(1L))), 1) == Rows)
    assert(analyze(Seq(Cast(Cast(ref(0, LongType), IntegerType), LongType)), 1) == Rows)
    assert(analyze(Seq(Cast(ref(0, DateType), LongType)), 1) == Rows)
    assert(analyze(Seq(Cast(ref(0, StringType), LongType)), 1) == Rows)
    assert(analyze(Seq(Cast(ref(0, DoubleType), LongType)), 1) == Rows)
    // looks like the packing but loses bits: 64-bit columns in 16-bit fields
    val lookalike = BitwiseOr(ShiftLeft(ref(0, LongType), Literal(16)),
      BitwiseAnd(ref(1, LongType), Literal(65535L)))
    assert(analyze(Seq(lookalike), 2) == Rows)
    // a mask that is not the field mask
    assert(analyze(Seq(BitwiseOr(ShiftLeft(Cast(ref(0, IntegerType), LongType), Literal(16)),
      BitwiseAnd(Cast(ref(1, ShortType), LongType), Literal(255L)))), 2) == Rows)
    // the head does not fit above the fields
    assert(analyze(Seq(BitwiseOr(ShiftLeft(ref(0, LongType), Literal(8)),
      BitwiseAnd(Cast(ref(1, ByteType), LongType), Literal(255L)))), 2) == Rows)

    // bytes path
    assert(analyze(Seq(ref(0, StringType)), 1) == KeyOnlyBytes)
    assert(analyze(Seq(ref(0, DateType)), 1) == KeyOnlyBytes)
    assert(analyze(Seq(ref(0, LongType), ref(1, LongType)), 2) == KeyOnlyBytes)
    assert(analyze(Seq(ref(0, DecimalType(38, 10)), ref(1, BinaryType)), 2) == KeyOnlyBytes)
    assert(analyze(Seq(ref(1, LongType), ref(0, LongType)), 2) == Rows)       // other column order
    assert(analyze(Seq(ref(0, LongType), ref(1, LongType)), 3) == Rows)       // an extra column
    assert(analyze(Seq(ref(0, LongType), ref(0, LongType)), 2) == Rows)
    assert(analyze(Seq(ref(0, DoubleType)), 1) == Rows)                       // float/double
    assert(analyze(Seq(ref(0, FloatType), ref(1, LongType)), 2) == Rows)
    assert(analyze(Seq(ref(0, new StructType().add("d", DoubleType))), 1) == Rows)
    assert(analyze(Seq(ref(0, ArrayType(FloatType)), ref(1, LongType)), 2) == Rows)
    // non-binary collation (Spark 4.0 and later)
    VersionTestSupport.collatedString("UTF8_LCASE").foreach(t => assert(analyze(Seq(ref(0, t)), 1) == Rows))
    VersionTestSupport.collatedString("UNICODE_CI")
      .foreach(t => assert(analyze(Seq(ref(0, t), ref(1, LongType)), 2) == Rows))
    assert(analyze(Seq(Cast(ref(0, IntegerType), StringType)), 1) == Rows)    // an expression
    // switched off
    assert(ValueLayout.analyze(Seq(ref(0, LongType)), 1, keyOnlyEnabled = false) == Rows)
    assert(ValueLayout.analyze(Seq(ref(0, StringType)), 1, keyOnlyEnabled = false) == Rows)
  }

  test("columns rebuilt from a packed key equal HashJoin.extractKeyExprAt on the boundaries") {
    val boundaries: Map[DataType, Seq[Long]] = Map(
      ByteType -> Seq(Byte.MinValue, -1, 0, 1, Byte.MaxValue).map(_.toLong),
      ShortType -> Seq(Short.MinValue, -1, 0, 1, Short.MaxValue).map(_.toLong),
      IntegerType -> Seq(Int.MinValue, -1, 0, 1, Int.MaxValue).map(_.toLong),
      LongType -> Seq(Long.MinValue, -1L, 0L, 1L, Long.MaxValue))
    val shapes = Seq(Seq(LongType), Seq(IntegerType), Seq(ShortType), Seq(ByteType),
      Seq(IntegerType, IntegerType), Seq(ShortType, IntegerType, ShortType), Seq(IntegerType, ByteType),
      Seq(ByteType, ShortType, IntegerType, ByteType), Seq.fill(8)(ByteType), Seq.fill(4)(ShortType))
    for (types <- shapes) {
      val keys = types.zipWithIndex.map { case (t, i) => ref(i, t) }
      val modeKey = HashJoin.rewriteKeyExpr(keys)
      val layout = ValueLayout.analyze(modeKey, types.length, true).asInstanceOf[ValueLayout.KeyOnlyLong]
      val rebuild = new KeyOnlyRows.FromLong(layout)
      val schema = StructType(types.zipWithIndex.map { case (t, i) => StructField(s"c$i", t) })
      val toUnsafe = UnsafeProjection.create(schema)
      val pack = UnsafeProjection.create(modeKey)
      val extract = types.indices.map(i => HashJoin.extractKeyExprAt(keys, i))
      def combinations(rest: Seq[DataType]): Seq[List[Long]] = rest match {
        case Seq() => Seq(Nil)
        case t +: tail => for (v <- boundaries(t); more <- combinations(tail)) yield v :: more
      }
      val all = combinations(types)
      // 5^8 combinations for eight bytes: sample
      val sample = if (all.length > 5000) all.zipWithIndex.filter(_._2 % 79 == 0).map(_._1) else all
      for (values <- sample) {
        // each branch typed Any: Scala 2.12 would widen the numeric branches to their weak lub (Long)
        val typed: Seq[Any] = values.zip(types).map {
          case (v, ByteType) => v.toByte: Any
          case (v, ShortType) => v.toShort: Any
          case (v, IntegerType) => v.toInt: Any
          case (v, _) => v: Any
        }
        val original = toUnsafe(new GenericInternalRow(typed.toArray)).copy()
        val key = pack(original).getLong(0)
        val rebuilt = rebuild(key)
        assert(bytesOf(rebuilt) == bytesOf(original), s"$types $values")
        val keyRow = InternalRow(key)
        types.indices.foreach { i =>
          assert(extract(i).eval(keyRow) == rebuilt.get(i, types(i)), s"$types $values column $i")
        }
      }
    }
  }

  // ------------------------------------------------------------------ rows that are not canonical

  /** An `UnsafeRow` over exactly these 8-byte words. */
  private def rawRow(numFields: Int, words: Long*): UnsafeRow = {
    val array = words.toArray
    val row = new UnsafeRow(numFields)
    row.pointTo(array, Platform.LONG_ARRAY_OFFSET, array.length * 8)
    row
  }

  /** A one-column string row as `UnsafeRowWriter` writes it; the string has at most 8 bytes. */
  private def stringRow(s: String): UnsafeRow = {
    val bytes = s.getBytes("UTF-8")
    var word = 0L
    bytes.indices.foreach(i => word |= (bytes(i) & 0xFFL) << (8 * i))
    rawRow(1, 0L, (16L << 32) | bytes.length, word)
  }

  /**
   * Valid rows that `UnsafeRowWriter` would not have written (a custom physical operator can produce them),
   * each with the canonical rows of the same shape and the key of the broadcast mode.
   */
  private val notCanonicalCases: Seq[(String, Seq[Expression], Seq[UnsafeRow], UnsafeRow)] = {
    def ref(i: Int, dt: DataType): Expression = BoundReference(i, dt, nullable = true)
    Seq(
      // the int 1 in a word whose unused half is not zero
      ("int with garbage in the unused half of its word",
        HashJoin.rewriteKeyExpr(Seq(ref(0, IntegerType))),
        (1 to 5).map(v => rawRow(1, 0L, v.toLong)),
        rawRow(1, 0L, 0x1234567800000001L)),
      // "a" stored at offset 24 instead of 16
      ("string payload at a non-standard offset",
        Seq(ref(0, StringType)),
        Seq("a", "b", "c", "d", "e").map(stringRow),
        rawRow(1, 0L, (24L << 32) | 1L, 0L, 0x61L)),
      ("two packed ints, garbage in the first word",
        HashJoin.rewriteKeyExpr(Seq(ref(0, IntegerType), ref(1, IntegerType))),
        (1 to 5).map(v => rawRow(2, 0L, v.toLong, 2L)),
        rawRow(2, 0L, 0xAB00000001L, 2L)),
      ("date key indexed as a long, garbage in the unused half",
        Seq(ref(0, DateType)),
        (1 to 5).map(v => rawRow(1, 0L, v.toLong)),
        rawRow(1, 0L, 0x7700000001L)),
      ("a null bit that belongs to no column",
        HashJoin.rewriteKeyExpr(Seq(ref(0, LongType))),
        (1 to 5).map(v => rawRow(1, 0L, v.toLong)),
        rawRow(1, 2L, 1L)),
      ("a row longer than its fields",
        HashJoin.rewriteKeyExpr(Seq(ref(0, LongType))),
        (1 to 5).map(v => rawRow(1, 0L, v.toLong)),
        rawRow(1, 0L, 1L, 99L)))
  }

  test("a build row that UnsafeRowWriter would not have written keeps its bytes: full rows instead of " +
      "the key-only layout, also on a fallback") {
    val shims = SparkShims.instance
    for ((name, key, canonical, odd) <- notCanonicalCases) {
      // the odd row alone, first, in the middle (a duplicate of the key 1 /
      // "a", after rows that were staged without values) and last
      val inputs = Seq(Seq(odd), odd +: canonical, canonical.take(3) ++ Seq(odd) ++ canonical.drop(3),
        canonical :+ odd)
      val confs = Seq("compact" -> conf, "minRows" -> conf.copy(minRowsLong = 1000, minRowsBytes = 1000))
      for ((rows, i) <- inputs.zipWithIndex; (outcome, buildConf) <- confs) {
        val clue = s"$name, input $i, $outcome"
        val hint = Some(rows.length.toLong)
        val stock = shims.stockRelation(rows.iterator, key, hint, isNullAware = false)
        CompactBuildStats.reset()
        val relation = CompactRelationBuilder.build(rows.iterator, key, hint, isNullAware = false, buildConf)
        assert(CompactBuildStats.value(outcome) == 1L, s"$clue: ${CompactBuildStats.snapshot()}")
        val keyOf = UnsafeProjection.create(key)
        rows.foreach { row =>
          val k = keyOf(row).copy()
          val expected = group(stock.get(k))
          assert(expected.contains(bytesOf(row)), clue)
          assert(group(relation.get(k)) == expected, s"$clue: key $k")
          assert(bytesOf(relation.getValue(k)) == bytesOf(stock.getValue(k)), s"$clue: key $k")
        }
        if (outcome == "compact") {
          assert(isCompact(relation), clue)
          assert(CompactBuildStats.value("keyOnlyNotCanonical") == 1L, clue)
          relation match {
            case r: CompactLongHashedRelation => assert(r.relationState.layout == ValueLayout.Rows, clue)
            case r: CompactBytesHashedRelation => assert(r.relationState.layout == ValueLayout.Rows, clue)
            case other => fail(s"$clue: $other")
          }
        } else {
          assert(relation.getClass == stock.getClass, clue)
          assert(relation.estimatedSize == stock.estimatedSize, clue)
        }
        assert(relation.keyIsUnique == stock.keyIsUnique, clue)
        // the verify mode agrees
        val verified = CompactRelationVerifier.buildVerified(rows.iterator, key, isNullAware = false, buildConf)
        assert(verified.getClass == relation.getClass, clue)
        Seq(stock, relation, verified).foreach(_.close())
      }
    }
    // canonical rows alone are still key-only builds
    for ((name, key, canonical, _) <- notCanonicalCases) {
      CompactBuildStats.reset()
      val relation = CompactRelationBuilder.build(canonical.iterator, key, None, isNullAware = false, conf)
      assert(CompactBuildStats.snapshot() == Map("compact" -> 1L), name)
      val layout = relation match {
        case r: CompactLongHashedRelation => r.relationState.layout
        case r: CompactBytesHashedRelation => r.relationState.layout
        case other => fail(s"$name: $other")
      }
      assert(layout == ValueLayout.KeyOnlyBytes || layout.isInstanceOf[ValueLayout.KeyOnlyLong], name)
    }
  }

  test("verify mode compares the rows of a fallback with the stock relation, not only its class") {
    val shims = SparkShims.instance
    for ((name, key, canonical, odd) <- notCanonicalCases.take(2)) {
      val rows = canonical :+ odd
      val hint = Some(rows.length.toLong)
      val stock = shims.stockRelation(rows.iterator, key, hint, isNullAware = false)
      // a stock relation of the same class and keys whose rows have other bytes: what a replay that rebuilt
      // the rows from their keys returned
      val rewritten = shims.stockRelation((canonical :+ canonical.head).iterator, key, hint, isNullAware = false)
      assert(rewritten.getClass == stock.getClass, name)
      val e = intercept[IllegalStateException] {
        CompactRelationVerifier.compare(stock, rewritten, isNullAware = false)
      }
      assert(e.getMessage.contains("compact and built-in relations differ"), name)
      // other keys
      val fewer = shims.stockRelation(canonical.take(3).iterator, key, hint, isNullAware = false)
      intercept[IllegalStateException](CompactRelationVerifier.compare(stock, fewer, isNullAware = false))
      // the same rows: accepted, as is a null-aware fallback, which holds the keys only and one row per key
      val same = shims.stockRelation(rows.iterator, key, hint, isNullAware = false)
      CompactRelationVerifier.compare(stock, same, isNullAware = false)
      val small = conf.copy(minRowsLong = 1000, minRowsBytes = 1000)
      assert(!isCompact(CompactRelationVerifier.buildVerified(rows.iterator, key, isNullAware = true, small)), name)
      Seq(stock, rewritten, fewer, same).foreach(_.close())
    }
  }
}
