/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.nio.ByteBuffer

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, UnsafeRow}
import org.apache.spark.sql.types.DataType

/**
 * `spark.enzyme.broadcast.verify` (tests only): builds the stock relation next to the compact one and compares
 * every key and every row of every key, in the order `get` returns them, also when
 * the builder fell back to the stock relation. A difference fails the broadcast, and with it the query.
 */
private[joins] object CompactRelationVerifier {

  def buildVerified(
      input: Iterator[InternalRow],
      key: Seq[Expression],
      isNullAware: Boolean,
      conf: CompactBuildConf,
      valueTypes: Option[Seq[DataType]] = None,
      onReport: CompactBuildReport.Sink = CompactBuildReport.Ignore): HashedRelation = {
    val rows = input.map(_.copy()).toArray
    val shims = SparkShims.instance
    val compact =
      CompactRelationBuilder.build(rows.iterator, key, Some(rows.length.toLong), isNullAware, conf, valueTypes,
        onReport)
    val stock = shims.stockRelation(rows.iterator, key, Some(rows.length.toLong), isNullAware)
    compare(stock, compact, isNullAware)
    CompactBuildStats.count("verified")
    compact
  }

  private def fail(message: String): Nothing =
    throw new IllegalStateException(s"spark.enzyme.broadcast.verify: compact and built-in relations differ: $message")

  private def isSingleton(r: HashedRelation): Boolean = {
    val shims = SparkShims.instance
    (r eq shims.emptyRelation) || (r eq shims.allNullKeysRelation)
  }

  private def rowsOf(it: Iterator[InternalRow]): Seq[ByteBuffer] = {
    if (it == null) {
      Nil
    } else {
      val out = new ArrayBuffer[ByteBuffer]()
      it.foreach(r => out += ByteBuffer.wrap(r.asInstanceOf[UnsafeRow].getBytes))
      out.toSeq
    }
  }

  private[joins] def compare(stock: HashedRelation, compact: HashedRelation, isNullAware: Boolean): Unit = {
    if (isSingleton(stock) || isSingleton(compact)) {
      if (stock ne compact) fail(s"stock is ${stock.getClass.getName}, compact is ${compact.getClass.getName}")
      return
    }
    val isCompact =
      compact.isInstanceOf[CompactLongHashedRelation] || compact.isInstanceOf[CompactBytesHashedRelation]
    // A fallback is what stock Spark builds: the same class, and below the same keys and the same rows in
    // the same order (a null-aware fallback holds the keys only: the same keys).
    if (!isCompact && compact.getClass != stock.getClass) {
      fail(s"fallback built ${compact.getClass.getName}, stock is ${stock.getClass.getName}")
    }
    val longKeys = stock.isInstanceOf[LongHashedRelation]
    if (longKeys != compact.isInstanceOf[LongHashedRelation]) {
      fail(s"stock is ${stock.getClass.getName}, compact is ${compact.getClass.getName}")
    }
    if (!isNullAware && stock.keyIsUnique != compact.keyIsUnique) {
      fail(s"keyIsUnique: stock ${stock.keyIsUnique}, compact ${compact.keyIsUnique}")
    }
    // Lookups go to read-only copies: keys() and get() of one instance share state.
    val stockProbe = stock.asReadOnlyCopy()
    val compactProbe = compact.asReadOnlyCopy()
    // the stock bytes relation returns a key once per row
    def distinctKeys(relation: HashedRelation): Array[InternalRow] = {
      // first occurrence of each key, in order (`distinctBy`, which Scala 2.12 lacks)
      val seen = new java.util.HashSet[Any]()
      relation.keys().map(_.copy()).filter { k =>
        seen.add(if (longKeys) k.getLong(0) else ByteBuffer.wrap(k.asInstanceOf[UnsafeRow].getBytes))
      }.toArray
    }
    val stockKeys = distinctKeys(stock)
    val compactKeyCount = if (isCompact) compact.keys().size else distinctKeys(compact).length
    if (stockKeys.length != compactKeyCount) {
      fail(s"distinct keys: stock ${stockKeys.length}, compact $compactKeyCount")
    }
    stockKeys.foreach { k =>
      if (isNullAware) {
        val hit = if (longKeys) compactProbe.getValue(k.getLong(0)) else compactProbe.getValue(k)
        if (hit == null) fail(s"key $k is missing from the null-aware compact relation")
      } else {
        val expected = rowsOf(if (longKeys) stockProbe.get(k.getLong(0)) else stockProbe.get(k))
        val actual = rowsOf(if (longKeys) compactProbe.get(k.getLong(0)) else compactProbe.get(k))
        if (expected != actual) {
          fail(s"key $k: stock has ${expected.size} rows, compact ${actual.size}, or their bytes or their " +
            "order differ")
        }
      }
    }
    // every compact key must be a stock key: equal counts + every stock key found => the sets are equal
  }
}
