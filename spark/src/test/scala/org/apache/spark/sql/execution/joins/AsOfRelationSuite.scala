/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}

import scala.util.Random

import org.apache.spark.SparkConf
import org.apache.spark.serializer.KryoSerializer
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.catalyst.expressions.{Add, Ascending, BoundReference, Expression, Literal, SortOrder,
  UnsafeProjection}
import org.apache.spark.sql.types.{DataType, DoubleType, IntegerType, LongType, StringType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * The broadcast value of the broadcast as-of join ([[AsOfRelation]]) on its own: build from rows, probe, and
 * the same after Java and Kryo serialization (in `local` mode a broadcast is never serialized). Right rows
 * are (key, as-of value, id); the expected answers come from a scan of the input.
 */
class AsOfRelationSuite extends CompactSessionTestBase {

  private case class In(key: Any, t: java.lang.Long, id: Int)

  /**
   * How the entries are stored and where the search reads the as-of value: v2 records with the as-of value in
   * the record (`record`), rows with it in the row (`rows`: `values.v2=off`), or an as-of expression that is
   * not a column (`array`, with v2 records).
   */
  private val Layouts = Seq("record", "rows", "array")

  private def build(rows: Seq[In], keyType: Option[DataType], tiesLast: Boolean,
      layout: String = "record", extra: Seq[(String, String)] = Nil): AsOfRelation = {
    val types = Seq(keyType.getOrElse(IntegerType), LongType, IntegerType)
    val toUnsafe = UnsafeProjection.create(types.zipWithIndex.map { case (t, i) => BoundReference(i, t, nullable = true) })
    val input = rows.iterator.map { r =>
      val k = r.key match {
        case s: String => UTF8String.fromString(s)
        case other => other
      }
      toUnsafe(InternalRow(k, r.t, r.id)).copy(): InternalRow
    }
    val keys: Seq[Expression] = keyType.map(t => BoundReference(0, t, nullable = true)).toSeq
    val t = BoundReference(1, LongType, nullable = true)
    // (t + 0 is not a column: the search reads the as-of values from their own array)
    val asOf = if (layout == "array") Add(t, Literal(0L)) else t
    val v2 = if (layout == "rows") "off" else "fixed"
    withSQLConf(("spark.enzyme.broadcast.values.v2" -> v2) +: extra: _*) {
      val mode = AsOfBroadcastMode.create(keys, asOf,
        Seq(SortOrder(BoundReference(2, IntegerType, nullable = true), Ascending)), tiesLast, types,
        spark.sessionState.conf)
      val r = mode.transform(input, Some(rows.size.toLong)).relation
      if (r.numEntries > 0) {
        assert(r.encoded == (layout != "rows"), layout)
        assert(r.asOfSource == (layout match {
          case "record" => AsOfRelation.FromRecord
          case "rows" => AsOfRelation.FromRow
          case _ => AsOfRelation.FromArray
        }), layout)
        // rows of one size are stored without positions; the string keys give rows of two sizes
        if (layout == "rows" && r.numEntries > 20) {
          assert((r.positions != null) == keyType.contains(StringType), "row positions")
        }
      }
      r
    }
  }

  // through the broadcast wrapper, as a broadcast travels
  private def javaCopy(r: AsOfRelation): AsOfRelation = {
    val bytes = new ByteArrayOutputStream()
    val out = new ObjectOutputStream(bytes)
    out.writeObject(new AsOfHashedRelation(r))
    out.close()
    new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray)).readObject()
      .asInstanceOf[AsOfHashedRelation].relation
  }

  private def kryoCopy(r: AsOfRelation): AsOfRelation = {
    val ser = new KryoSerializer(new SparkConf().set("spark.kryo.registrationRequired", "true")
      .set("spark.kryo.registrator", "io.github.revhaus.enzyme.EnzymeKryoRegistrator")).newInstance()
    ser.deserialize[AsOfHashedRelation](ser.serialize(new AsOfHashedRelation(r))).relation
  }

  test("the broadcast wrapper overrides every public method of LongHashedRelation") {
    val parent = classOf[LongHashedRelation]
    val own = classOf[AsOfHashedRelation]
    val inherited = parent.getMethods.filter { m =>
      !java.lang.reflect.Modifier.isStatic(m.getModifiers) && m.getDeclaringClass != classOf[Object] &&
        !m.getName.contains("$$")
    }
    val missing = inherited.filter { m =>
      scala.util.Try(own.getDeclaredMethod(m.getName, m.getParameterTypes: _*)).isFailure
    }.map(_.getName).toSet
    // accessors of the (null) constructor fields are never called on it
    assert(missing.subsetOf(Set("nFields", "map")) , s"not overridden: $missing")
    val wrapper = new AsOfHashedRelation(build(Nil, Some(IntegerType), tiesLast = true))
    assert(wrapper.estimatedSize >= 0 && (wrapper.asReadOnlyCopy() eq wrapper))
    intercept[UnsupportedOperationException](wrapper.getValue(1L))
  }

  /** Every (key, t) probe: floor / ceiling, strict and not, against a scan of the input. */
  private def check(rows: Seq[In], keyType: Option[DataType], relation: AsOfRelation, tiesLast: Boolean,
      probeKeys: Seq[Any], times: Seq[Long]): Unit = {
    val probe = relation.asReadOnlyCopy()
    val types = Seq(keyType.getOrElse(IntegerType), LongType, IntegerType)
    val toUnsafe = UnsafeProjection.create(types.zipWithIndex.map { case (t, i) => BoundReference(i, t, nullable = true) })
    val input: Map[Int, UnsafeRow] = rows.map { r =>
      val k = r.key match {
        case s: String => UTF8String.fromString(s)
        case other => other
      }
      r.id -> toUnsafe(InternalRow(k, r.t, r.id)).copy()
    }.toMap
    val keyRow = keyType.map { t =>
      val rewritten = HashJoin.rewriteKeyExpr(Seq(BoundReference(0, t, nullable = true)))
      UnsafeProjection.create(rewritten)
    }
    val valid = rows.filter(r => r.t != null && (keyType.isEmpty || r.key != null))
    for (k <- probeKeys) {
      val group = valid.filter(r => keyType.isEmpty || r.key == k)
      // the tie rule's winner per as-of value
      val winners = group.groupBy(_.t.longValue).map { case (t, rs) =>
        t -> (if (tiesLast) rs.maxBy(_.id) else rs.minBy(_.id)).id
      }
      val found = probe.seek(keyRow.map { p =>
        val v = k match {
          case s: String => UTF8String.fromString(s)
          case other => other
        }
        p(InternalRow(v)): InternalRow
      }.orNull)
      assert(found == group.nonEmpty, s"key $k")
      if (found) {
        for (t <- times; strict <- Seq(false, true)) {
          val below = winners.keys.filter(v => if (strict) v < t else v <= t)
          val f = probe.floor(t, strict)
          assert((f >= 0) == below.nonEmpty, s"floor key $k t $t strict $strict")
          if (f >= 0) {
            assert(probe.value(f) == below.max && probe.rowAt(f).getInt(2) == winners(below.max))
            assert(probe.rowAt(f).getLong(1) == below.max)
            // the whole row: the input row of the winner, byte for byte (keys rebuilt from the probe key)
            assert(probe.rowAt(f) == input(winners(below.max)), s"row of key $k t $t")
          }
          val above = winners.keys.filter(v => if (strict) v > t else v >= t)
          val c = probe.ceiling(t, strict)
          assert((c >= 0) == above.nonEmpty, s"ceiling key $k t $t strict $strict")
          if (c >= 0) {
            assert(probe.value(c) == above.min && probe.rowAt(c).getInt(2) == winners(above.min))
            assert(probe.rowAt(c) == input(winners(above.min)), s"row of key $k t $t")
          }
        }
      }
    }
  }

  private def data(seed: Int, n: Int, key: Random => Any): Seq[In] = {
    val rnd = new Random(seed)
    Seq.tabulate(n) { i =>
      In(if (rnd.nextInt(20) == 0) null else key(rnd), if (rnd.nextInt(20) == 0) null else Long.box(rnd.nextInt(60).toLong),
        i)
    }
  }

  private val times = (-2L to 62L)

  for ((name, keyType, key, probes) <- Seq[(String, Option[DataType], Random => Any, Seq[Any])](
      ("int key (dense index)", Some(IntegerType), r => r.nextInt(12), (0 to 13).map(i => i: Any)),
      ("sparse long key (perfect hash)", Some(LongType), r => r.nextInt(12) * 1000003L * 7919L,
        (0 to 13).map(i => i * 1000003L * 7919L: Any) :+ 5L),
      // keys of 1 to 12 characters: rows of two sizes (stored with positions when kept as rows)
      ("string key", Some(StringType), r => "s" * (1 + r.nextInt(12)), (0 to 13).map(i => "s" * (1 + i): Any) :+ ""),
      ("no key", None, _ => 0, Seq[Any](0)))) {
    // small chunks: 64-byte arena chunks, so the entries span many chunks (built on several threads)
    for ((tiesLast, small) <- Seq((true, false), (false, false), (true, true)); layout <- Layouts) {
      val chunks = if (small) ", 64-byte chunks" else ""
      test(s"$name, ties ${if (tiesLast) "last" else "first"}, $layout$chunks: build, probe, Java and Kryo round trip") {
        val rows = data(seed = name.length, n = 600, key)
        val relation = build(rows, keyType, tiesLast, layout,
          if (small) Seq("spark.enzyme.broadcast.arena.chunkSize" -> "64", "spark.enzyme.broadcast.build.threads" -> "3")
          else Nil)
        if (small) assert(relation.chunks.length > 4, s"${relation.chunks.length} chunks")
        assert(relation.numInputRows == 600 && relation.estimatedSize > 0)
        // one entry per distinct (key, as-of value)
        val distinct = rows.filter(r => r.t != null && (keyType.isEmpty || r.key != null))
          .map(r => (if (keyType.isEmpty) 0 else r.key, r.t)).distinct.size
        assert(relation.numEntries == distinct)
        check(rows, keyType, relation, tiesLast, probes, times)
        check(rows, keyType, javaCopy(relation), tiesLast, probes, times)
        check(rows, keyType, kryoCopy(relation), tiesLast, probes, times)
      }
    }
  }

  test("string keys whose hashes collide: the runs of different keys are kept apart") {
    val rows = data(seed = 99, n = 600, r => "s" * (1 + r.nextInt(12)))
    val probes = (0 to 13).map(i => "s" * (1 + i): Any)
    AsOfRelationBuilder.collidingHashesForTests = true
    try {
      for (layout <- Layouts; tiesLast <- Seq(true, false)) {
        val relation = build(rows, Some(StringType), tiesLast, layout)
        assert(relation.numKeys == 12)
        check(rows, Some(StringType), relation, tiesLast, probes, times)
      }
    } finally AsOfRelationBuilder.collidingHashesForTests = false
  }

  test("constant columns: a record of no bytes, a constant as-of value") {
    // every stored column constant (and no NULL): a v2 record would have no bytes; the rows are kept
    val types = Seq(IntegerType, LongType, IntegerType)
    val toUnsafe = UnsafeProjection.create(types.zipWithIndex.map { case (t, i) => BoundReference(i, t, nullable = true) })
    def relation(rows: Seq[(Int, Long, Int)], key: Boolean): AsOfRelation = {
      val keys: Seq[Expression] = if (key) Seq(BoundReference(0, IntegerType, nullable = true)) else Nil
      AsOfBroadcastMode.create(keys, BoundReference(1, LongType, nullable = true), Nil, tiesLast = true, types,
        spark.sessionState.conf).transform(rows.iterator.map(r => toUnsafe(InternalRow(r._1, r._2, r._3)).copy(): InternalRow),
        Some(rows.size.toLong)).relation
    }
    for (key <- Seq(true, false)) {
      val one = relation(Seq((1, 10L, 7)), key)
      assert(one.numEntries == 1 && !one.encoded)
      val p = one.asReadOnlyCopy()
      assert(p.seek(if (key) InternalRow(1L) else null))
      assert(p.floor(10, strict = false) == 0 && p.rowAt(0).getInt(2) == 7 && p.floor(10, strict = true) == -1)
      assert(javaCopy(one).asReadOnlyCopy().seek(if (key) InternalRow(1L) else null))
    }
    // the as-of value constant, the last stored column varying: read from an array, not from the record
    val same = relation((0 until 50).map(i => (i % 3, 10L, i)), key = true)
    assert(same.encoded && same.asOfSource == AsOfRelation.FromArray)
    val p = same.asReadOnlyCopy()
    for (k <- 0 until 3) {
      assert(p.seek(InternalRow(k.toLong)))
      val e = p.floor(10, strict = false)
      assert(e >= 0 && p.value(e) == 10L && p.rowAt(e).getInt(0) == k && p.ceiling(11, strict = false) == -1)
    }
  }

  test("a corrupt stream is refused") {
    val relation = build(data(seed = 5, n = 100, r => r.nextInt(5)), Some(IntegerType), tiesLast = true)
    val bytes = new ByteArrayOutputStream()
    val out = new ObjectOutputStream(bytes)
    out.writeObject(new AsOfHashedRelation(relation))
    out.close()
    val good = bytes.toByteArray
    def read(b: Array[Byte]): Unit =
      new ObjectInputStream(new ByteArrayInputStream(b)).readObject()
    read(good)
    // the version: the first int of the relation's own data, behind the class descriptor
    val at = good.indexOfSlice(Array[Byte](0, 0, 0, AsOfRelationSerde.Version.toByte, AsOfRelation.LongKey))
    assert(at > 0)
    val bad = good.clone()
    bad(at + 3) = 9
    val e = intercept[java.io.IOException](read(bad))
    assert(e.getMessage.contains("version 9"), e.getMessage)
  }

  test("empty input; all keys NULL") {
    for (keyType <- Seq[Option[DataType]](Some(IntegerType), None); layout <- Layouts) {
      val empty = build(Nil, keyType, tiesLast = true, layout)
      assert(empty.numEntries == 0)
      check(Nil, keyType, empty, tiesLast = true, Seq[Any](1), Seq(0L))
      check(Nil, keyType, javaCopy(empty), tiesLast = true, Seq[Any](1), Seq(0L))
      check(Nil, keyType, kryoCopy(empty), tiesLast = true, Seq[Any](1), Seq(0L))
    }
    val nulls = Seq(In(null, 1L, 1), In(null, 2L, 2), In(3, null, 3))
    val r = build(nulls, Some(IntegerType), tiesLast = true)
    assert(r.numEntries == 0)
    check(nulls, Some(IntegerType), r, tiesLast = true, Seq[Any](3, 4), Seq(0L, 1L))
  }

  // ---- size against the compact hash relation of the same rows

  /**
   * The as-of relation and the compact hash relation (what a broadcast hash join on the same key builds) of
   * the same tie-free rows: (key, t, v double, n int[, s string]); one row per (key, t), so both hold every row.
   */
  private def sizes(keyType: DataType, key: Int => Any, keys: Int, rowsPerKey: Int, withString: Boolean)
      : (Long, Long) = {
    val types = Seq(keyType, LongType, DoubleType, IntegerType) ++ (if (withString) Seq(StringType) else Nil)
    val toUnsafe = UnsafeProjection.create(types.zipWithIndex.map { case (t, i) => BoundReference(i, t, nullable = true) })
    val rnd = new Random(keys)
    val rows = (0 until keys).flatMap { k =>
      var t = 1700000000000000L + rnd.nextInt(1000)
      (0 until rowsPerKey).map { j =>
        t += 1 + rnd.nextInt(5000000)
        val values = Seq[Any](key(k), t, rnd.nextInt(100000) / 100.0, j) ++
          (if (withString) Seq(UTF8String.fromString("v" * (j % 13))) else Nil)
        toUnsafe(InternalRow.fromSeq(values)).copy(): InternalRow
      }
    }
    val keyExpr = BoundReference(0, keyType, nullable = true)
    val asOf = AsOfBroadcastMode.create(Seq(keyExpr), BoundReference(1, LongType, nullable = true), Nil,
      tiesLast = true, types, spark.sessionState.conf).transform(rows.iterator, Some(rows.size.toLong)).relation
    assert(asOf.numEntries == rows.size)
    val hashKey = HashJoin.rewriteKeyExpr(Seq(keyExpr))
    val compact = CompactRelationBuilder.build(rows.iterator, hashKey, Some(rows.size.toLong), isNullAware = false,
      CompactConf.snapshot(spark.sessionState.conf), Some(types))
    assert(isCompact(compact), compact.getClass.getName)
    (asOf.estimatedSize, compact.estimatedSize)
  }

  for ((name, keyType, key, keys, perKey, withString) <- Seq[(String, DataType, Int => Any, Int, Int, Boolean)](
      ("int key, 1,000 keys x 200 rows", IntegerType, k => k, 1000, 200, false),
      ("int key, 100,000 keys x 2 rows", IntegerType, k => k, 100000, 2, false),
      ("sparse long key, 2,000 keys x 100 rows", LongType, k => k * 1000003L * 7919L, 2000, 100, false),
      ("string key, 500 keys x 400 rows", StringType, k => UTF8String.fromString("SYM" + k), 500, 400, false),
      ("int key, string value column of 0 to 12 characters (rows), 1,000 keys x 200 rows", IntegerType, k => k, 1000, 200, true))) {
    test(s"size: no larger than the compact hash relation of the same rows ($name)") {
      val (asOf, compact) = sizes(keyType, key, keys, perKey, withString)
      val rows = keys.toLong * perKey
      info(f"as-of ${asOf.toDouble / rows}%.2f B/row, compact hash relation ${compact.toDouble / rows}%.2f B/row")
      // per row no larger; per relation a few hundred bytes more (the directory is a relation of its own)
      assert(asOf <= compact + 1024, s"as-of relation $asOf bytes, compact hash relation $compact bytes")
    }
  }
}
