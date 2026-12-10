/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import scala.collection.mutable

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.SparkConf
import org.apache.spark.serializer.{JavaSerializer, KryoSerializer}
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression, GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import io.github.revhaus.enzyme.core.{CompactIndex, FormatHeader}

/**
 * Groups and arena chunks, with chunks small enough that many groups meet a chunk end: rows of one size (and
 * v2 records) continue in the next chunk and the iterator steps there without a branch; a group of rows with
 * length words lies in one chunk, and a relation with a group larger than the configured chunk takes larger
 * chunks. Every case must return exactly stock's rows for fixed-size rows, rows with a length word and v2
 * records, on the long and the bytes path, as built, as read-only copies
 * and after Java and Kryo round trips. The layout is scanned so that the edge cases are known to occur: a
 * group head that starts the next chunk, a group ending exactly at the usable end of a chunk, a group larger
 * than a chunk starting at word 0.
 */
class CompactGroupChunkSuite extends AnyFunSuite {
  import CompactRelationTestSupport._

  private val java = new JavaSerializer(new SparkConf(false)).newInstance()
  private val kryo = new KryoSerializer(new SparkConf(false)).newInstance()

  private def state(relation: HashedRelation): CompactRelationState = relation match {
    case l: CompactLongHashedRelation => l.relationState
    case b: CompactBytesHashedRelation => b.relationState
    case other => fail(s"expected a compact relation, got ${other.getClass.getName}")
  }

  /** What the layout of one relation contains. */
  private case class Edges(crossing: Int, headStartsChunk: Int, endsAtUsable: Int, largerThanChunkAtWord0: Int) {
    def +(o: Edges): Edges = Edges(crossing + o.crossing, headStartsChunk + o.headStartsChunk,
      endsAtUsable + o.endsAtUsable, largerThanChunkAtWord0 + o.largerThanChunkAtWord0)
  }

  private def scan(index: CompactIndex): Edges = {
    val arena = index.arena()
    val layout = index.layout()
    val shift = arena.shift()
    val mask = (1L << shift) - 1
    val usable = arena.usableWords()
    val chunks = arena.chunks()
    var e = Edges(0, 0, 0, 0)
    val cursor = index.keyCursor()
    while (cursor.next()) {
      val position = cursor.position()
      val chunk = (position >>> shift).toInt
      if ((position & mask) == 0 && chunk > 0 && chunks(chunk - 1).length < usable) {
        e = e.copy(headStartsChunk = e.headStartsChunk + 1)
      }
      if (layout.valueMode != FormatHeader.VALUE_NONE) {
        val count = layout.count(arena, position)
        var row = layout.firstRow(arena, position)
        var words = row - position
        var last = row
        var i = 0L
        while (i < count) {
          row = arena.nextUnit(row)
          last = row
          val end = layout.rowEnd(arena, row)
          words += end - row
          row = end
          i += 1
        }
        if ((last >>> shift).toInt != chunk) e = e.copy(crossing = e.crossing + 1)
        if (row - ((last >>> shift) << shift) == usable) e = e.copy(endsAtUsable = e.endsAtUsable + 1)
        if (words > usable && (position & mask) == 0) {
          e = e.copy(largerThanChunkAtWord0 = e.largerThanChunkAtWord0 + 1)
        }
      }
    }
    e
  }

  /** `get` and `getValue` on every distinct probe key (both key forms on the long path), against stock. */
  private def assertSameRows(clue: String, stock: HashedRelation, other: HashedRelation, side: BuildSide,
      valuesMatter: Boolean): Unit = {
    val seen = mutable.HashSet[String]()
    side.probeKeys.foreach { key =>
      if (seen.add(bytesOf(key))) {
        val expected = group(stock.get(key))
        val actual = group(other.get(key))
        if (valuesMatter) {
          assert(actual == expected, s"$clue key=$key")
          assert(Option(other.getValue(key)).map(bytesOf) == Option(expected).map(_.head), s"$clue key=$key")
          if (side.longKey && !key.isNullAt(0)) {
            assert(group(other.get(key.getLong(0))) == expected, s"$clue long key=$key")
          }
        } else {
          assert((actual == null) == (expected == null), s"$clue key=$key")
        }
      }
    }
  }

  private def check(clue: String, side: BuildSide, compact: HashedRelation, nullAware: Boolean = false): Edges = {
    val stock = side.stock(nullAware)
    val viaJava = java.deserialize[HashedRelation](java.serialize(compact))
    val viaKryo = kryo.deserialize[HashedRelation](kryo.serialize(compact))
    Seq(
      "as built" -> compact,
      "read-only copy" -> compact.asReadOnlyCopy(),
      "java" -> viaJava,
      "java, copy" -> viaJava.asReadOnlyCopy(),
      "kryo" -> viaKryo,
      "kryo, copy" -> viaKryo.asReadOnlyCopy()).foreach { case (name, relation) =>
      assertSameRows(s"$clue $name", stock, relation, side, valuesMatter = !nullAware)
      assert(relation.estimatedSize == compact.estimatedSize, s"$clue $name")
    }
    stock.close()
    scan(state(compact).index)
  }

  private case class Format(name: String, extras: Seq[DataType], typed: Boolean, valueMode: Int)

  private val formats = Seq(
    Format("fixed-size rows", Seq(IntegerType, LongType, DoubleType), typed = false, FormatHeader.VALUE_FIXED),
    Format("rows with a length word", Seq(StringType, LongType), typed = false, FormatHeader.VALUE_VAR),
    Format("v2 records", Seq(IntegerType, LongType, DoubleType), typed = true, FormatHeader.VALUE_ENCODED))

  private def paths(chunkShift: Int): Seq[(String, Seq[DataType], Int, CompactBuildConf)] = {
    val conf = CompactBuildConf(chunkShift = chunkShift)
    Seq(
      ("long key, dense table", Seq(LongType), 400, conf.copy(tuneIndex = o => o.forceDense = true)),
      ("long key, perfect hash", Seq(LongType), 0, conf.copy(tuneIndex = o => o.allowDense = false)),
      ("composite key, bytes path", Seq(IntegerType, LongType), 0, conf))
  }

  private def build(format: Format, side: BuildSide, conf: CompactBuildConf): HashedRelation =
    if (format.typed) side.compactTyped(conf) else side.compact(conf)

  for (format <- formats) {
    test(s"groups across chunk ends, small chunks: ${format.name}") {
      var edges = Edges(0, 0, 0, 0)
      for (chunkShift <- Seq(5, 6, 7, 8); (path, keyTypes, domain, conf) <- paths(chunkShift);
          duplicates <- Seq(1, 2); seed <- Seq(3L, 17L, 29L)) {
        // duplicates = 1: about two rows per key; duplicates = 2: a third of the rows share one key (far more
        // than a chunk holds), the others about ten
        val side = new BuildSide(Shape(keyTypes, format.extras, 1500, duplicates, nullKeyShare = 0.02,
          keyDomain = domain), seed)
        val compact = build(format, side, conf)
        val clue = s"${format.name} $path chunkShift=$chunkShift ${side.describe}"
        val index = state(compact).index
        assert(index.header().valueMode == format.valueMode, clue)
        if (format.valueMode == FormatHeader.VALUE_VAR) {
          // a group larger than the configured chunk raises the chunk size of the relation (with duplicates = 1
          // too in the smallest chunks)
          if (duplicates == 2) assert(index.arena().shift() > chunkShift, s"$clue shift ${index.arena().shift()}")
          if (chunkShift == 8 && duplicates == 1) assert(index.arena().shift() == chunkShift, clue)
        } else {
          assert(index.arena().shift() == chunkShift, clue)
        }
        edges += check(clue, side, compact)
      }
      if (format.valueMode == FormatHeader.VALUE_VAR) {
        // the rows of a group with length words lie in one chunk
        assert(edges.crossing == 0 && edges.largerThanChunkAtWord0 == 0 && edges.headStartsChunk > 10, edges)
      } else {
        assert(edges.crossing > 50 && edges.headStartsChunk > 10 && edges.largerThanChunkAtWord0 > 0 &&
          edges.endsAtUsable > 0, edges)
      }
    }

    test(s"groups of about 1 MiB in 1 MiB chunks (usable = chunk words - 2): ${format.name}") {
      // a third of 150,000 rows share one key: 1.2 to 2 MiB of rows, so that group crosses one or two chunk
      // ends; from this chunk size on a chunk holds two words less than 2^shift
      for ((path, keyTypes, domain, conf) <- paths(17)) {
        val side = new BuildSide(Shape(keyTypes, format.extras, 150000, duplicates = 2, keyDomain = domain), 5L)
        val compact = build(format, side, conf)
        val clue = s"${format.name} $path ${side.describe}"
        val arena = state(compact).index.arena()
        val edges = check(clue, side, compact)
        if (format.valueMode == FormatHeader.VALUE_VAR) {
          // larger chunks (2 or 4 MiB) instead, the group in one of them
          assert(arena.shift() > 17 && edges.crossing == 0, s"$clue shift ${arena.shift()} $edges")
        } else {
          assert(arena.usableWords() == (1L << 17) - 2, clue)
          assert(edges.crossing >= 1, s"$clue $edges")
        }
      }
    }
  }

  test("v2 records with a variable-length key part (empty keys too): generated and interpreted decoders") {
    // strings of 0 to 3 characters: about one key in four has an empty string part
    // a generated decoder that does not compile falls back to the interpreted one: that must not happen here
    val failed = V2Decoders.stats.value("failed")
    for (codegen <- Seq(true, false); seed <- Seq(3L, 17L); duplicates <- Seq(0, 2)) {
      val side = new BuildSide(Shape(Seq(StringType, IntegerType), Seq(LongType, DoubleType), 1500, duplicates,
        nullKeyShare = 0.02, maxLength = 3), seed)
      val compact = side.compactTyped(CompactBuildConf(chunkShift = 6, v2Codegen = codegen))
      val clue = s"codegen=$codegen ${side.describe}"
      assert(state(compact).index.header().valueMode == FormatHeader.VALUE_ENCODED, clue)
      assert(side.rows.exists(r => !r.isNullAt(0) && r.getUTF8String(0).numBytes() == 0), clue)
      check(clue, side, compact)
    }
    assert(V2Decoders.stats.value("failed") == failed)
  }

  /**
   * Rows of (the key columns, v long, w double), probed by their keys against stock. Key values: a string for a
   * string column, an Int for an int column.
   */
  private def checkRows(clue: String, keyTypes: Seq[DataType], keyValues: Seq[Seq[Any]], conf: CompactBuildConf)
      : CompactRelationState = {
    val types = keyTypes ++ Seq[DataType](LongType, DoubleType)
    val proj = UnsafeProjection.create(types.toArray)
    val rows = keyValues.zipWithIndex.map { case (k, i) =>
      val keys = k.map {
        case s: String => UTF8String.fromString(s)
        case other => other
      }
      proj(new GenericInternalRow((keys ++ Seq[Any](i.toLong, i * 0.5)).toArray)).copy()
    }.toArray
    val key: Seq[Expression] = keyTypes.zipWithIndex.map { case (t, o) => BoundReference(o, t, nullable = true) }
    val compact = CompactRelationBuilder.build(rows.iterator, key, Some(rows.length.toLong), isNullAware = false,
      conf, Some(types))
    val stock = SparkShims.instance.stockRelation(rows.iterator, key, Some(rows.length.toLong), false)
    val keyProj = UnsafeProjection.create(key)
    val st = state(compact)
    for (relation <- Seq(compact, compact.asReadOnlyCopy(), java.deserialize[HashedRelation](java.serialize(compact)));
        row <- rows) {
      val k = keyProj(row).copy()
      assert(group(relation.get(k)) == group(stock.get(k)), s"$clue key=$k")
      assert(bytesOf(relation.getValue(k)) == bytesOf(stock.getValue(k)), s"$clue key=$k")
    }
    stock.close()
    st
  }

  test("v2 key parts of no bytes at the end of the widest row: the decode buffer has a spare word") {
    // An empty key part zeroes the word at its place instead of testing for "empty"; when it is the last
    // part of the widest row that word is one behind the row. The interpreted decoder writes into a long[]
    // with bounds checks, so a buffer without the spare word fails here.
    val failed = V2Decoders.stats.value("failed")
    val strings = Seq[DataType](StringType, StringType)
    for (codegen <- Seq(false, true)) {
      val conf = CompactBuildConf(v2Codegen = codegen)
      val allEmpty = Seq.fill(9)(Seq[Any]("", ""))
      val st = checkRows(s"all empty codegen=$codegen", strings, allEmpty, conf)
      assert(st.v2 != null && st.v2.maxVarBytes == 0, st.layout)
      // the widest row (the format sizes each part by its longest value) has its full first part, 8 bytes, and
      // the second part, empty in every row, last
      val trailing = Seq(Seq[Any]("abcdefgh", ""), Seq[Any]("abcdefgh", ""), Seq[Any]("abc", ""), Seq[Any]("", ""),
        Seq[Any]("abcdefg", ""), Seq[Any]("abc", ""))
      val st2 = checkRows(s"trailing empty codegen=$codegen", strings, trailing, conf)
      assert(st2.v2 != null && st2.v2.maxVarBytes == 8, st2.layout)
      // an empty part before a non-empty one: the byte the empty part copies is overwritten by the next part
      val leading = Seq(Seq[Any]("", "abc"), Seq[Any]("", "abc"), Seq[Any]("", "abcdefghij"), Seq[Any]("x", ""),
        Seq[Any]("", "x"), Seq[Any]("abcdefgh", "abcdefgh"), Seq[Any]("", ""))
      checkRows(s"empty then non-empty codegen=$codegen", strings, leading, conf)
      // a fixed-width key field first, then an empty variable-length part
      val intThenEmpty = Seq(Seq[Any](1, ""), Seq[Any](1, ""), Seq[Any](2, ""), Seq[Any](2, "ab"), Seq[Any](-1, ""))
      val st3 = checkRows(s"int then empty codegen=$codegen", Seq(IntegerType, StringType), intThenEmpty, conf)
      assert(st3.v2 != null, st3.layout)
    }
    assert(V2Decoders.stats.value("failed") == failed)
  }

  test("8-word chunks: rows wider than half a chunk, and v2 records of no words") {
    for (seed <- Seq(3L, 17L); (path, keyTypes, domain, conf) <- paths(3).take(2); duplicates <- Seq(1, 2)) {
      // a long key and three fixed-width columns: rows of 5 words in chunks of 8
      val side = new BuildSide(Shape(keyTypes, Seq(IntegerType, LongType, DoubleType), 600, duplicates,
        keyDomain = domain), seed)
      val clue = s"$path ${side.describe}"
      for (compact <- Seq(side.compact(conf), side.compactTyped(conf))) {
        assert(state(compact).index.arena().shift() == 3, clue)
        check(clue, side, compact)
      }
    }
    // every stored column constant: v2 records of no words
    val types = Seq[DataType](LongType, LongType, IntegerType)
    val proj = UnsafeProjection.create(types.toArray)
    val rows = (0 until 500).map(i =>
      proj(new GenericInternalRow(Array[Any]((i % 37).toLong, 42L, 7)))).map(_.copy()).toArray
    val key: Seq[Expression] = Seq(BoundReference(0, LongType, nullable = true))
    for (conf <- Seq(CompactBuildConf(chunkShift = 3), CompactBuildConf(chunkShift = 3, v2Codegen = false))) {
      val compact = CompactRelationBuilder.build(rows.iterator, key, Some(rows.length.toLong), isNullAware = false,
        conf, Some(types))
      val st = state(compact)
      assert(st.v2 != null && st.v2.recordWords == 0, st.layout)
      val stock = SparkShims.instance.stockRelation(rows.iterator, key, Some(rows.length.toLong), false)
      for (relation <- Seq(compact, compact.asReadOnlyCopy()); k <- -1L to 40L) {
        assert(group(relation.get(k)) == group(stock.get(k)), s"key=$k")
      }
      stock.close()
    }
  }

  test("null-aware relations (one row per key) across chunk ends") {
    for ((path, keyTypes, domain, conf) <- paths(6); seed <- Seq(3L, 17L)) {
      val side = new BuildSide(Shape(keyTypes, Seq(StringType, LongType), 1500, duplicates = 2,
        keyDomain = domain), seed)
      check(s"null-aware $path ${side.describe}", side, side.compact(conf, isNullAware = true), nullAware = true)
    }
  }

  test("unique keys across chunk ends") {
    for (format <- formats; (path, keyTypes, domain, conf) <- paths(6)) {
      val side = new BuildSide(Shape(keyTypes, format.extras, 1500, keyDomain = if (domain > 0) 3000 else 0), 3L)
      check(s"unique ${format.name} $path ${side.describe}", side, build(format, side, conf))
    }
  }

  test("the reader's chunk end is the builder's") {
    // a chunk of 2^shift words holds 2^shift words below 1 MiB and two words less from there on
    for (shift <- Seq(3, 8, 16, 17, 22)) {
      val side = new BuildSide(Shape(Seq(LongType), Seq(LongType), 10), 1L)
      val index = state(side.compact(CompactBuildConf(chunkShift = shift))).index
      val chunkWords = 1L << shift
      assert(index.arena().usableWords() == (if (shift >= 17) chunkWords - 2 else chunkWords), shift)
      assert(new RowReader(index, 2).usableWords == index.arena().usableWords(), shift)
    }
  }
}
