/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.{ObjectInput, ObjectOutput}

import com.esotericsoftware.kryo.{Kryo, KryoSerializable}
import com.esotericsoftware.kryo.io.{Input, KryoDataInput, KryoDataOutput, Output}

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.unsafe.Platform
import org.apache.spark.util.Utils

import io.github.revhaus.enzyme.core.CompactIndex

/**
 * Compact replacement of the stock `LongHashedRelation` (single long key, possibly packed integral keys).
 *
 * Extends the stock class because `HashedRelation` is sealed and `SubqueryBroadcastExec` type-tests
 * `LongHashedRelation` to decode DPP keys. The parent is constructed without a map and
 * EVERY public method is overridden here (a test enforces it): nothing may reach the parent's null map.
 *
 * The instance that travels in the broadcast is never probed by tasks directly; every task takes
 * `asReadOnlyCopy()`, which shares the immutable index and owns its result row and iterator.
 *
 * This class answers lookups for every layout, testing the layout on each call. It is what is built,
 * serialized and named by generated code. `asReadOnlyCopy()` returns one of its final subclasses in
 * `CompactLongCopies.scala`, picked once from the layout, whose `getValue` / `get` contain only the code of
 * that layout: generated code calls them through a field typed with this class, and
 * the JIT, seeing one receiver class per join, inlines the layout's lookup.
 */
class CompactLongHashedRelation private[joins] (private var state: CompactRelationState)
  extends LongHashedRelation(0, null) with KryoSerializable {

  /** Needed for serialization. */
  def this() = this(null)

  private var index: CompactIndex = _
  private var reader: RowReader = _
  /**
   * Driver side only, not serialized and not copied: the size reported to planning instead of the real one
   * (`spark.enzyme.broadcast.planning.builtinSize`); negative = report the real size.
   */
  @transient private var reportedSize = -1L
  /** Heap bytes of the v2 format, 0 without one. */
  private var formatBytes = 0L
  private var headWords = 0
  private var unique = false
  private var keyOnly: KeyOnlyRows.FromLong = _
  private var constantRow: UnsafeRow = _
  /** 0 = stored rows, 1 = row rebuilt from the key, 2 = shared dummy row, 3 = v2 records. */
  private var mode = 0

  if (state != null) init()

  private def init(): Unit = {
    // also for an instance a serializer made without running a constructor, and for one that is read again
    reportedSize = -1L
    index = state.index
    formatBytes = if (state.v2 == null) 0L else state.v2.sizeInBytes
    reader = state.newReader()
    headWords = index.layout().longHeadWords
    unique = index.layout().unique
    state.layout match {
      case ValueLayout.Rows => mode = 0
      case k: ValueLayout.KeyOnlyLong =>
        mode = 1
        keyOnly = new KeyOnlyRows.FromLong(k)
      case ValueLayout.NoValues =>
        mode = 2
        constantRow = KeyOnlyRows.dummyRow(state.numFields)
      case _: ValueLayout.EncodedRows => mode = 3
      case other => throw new IllegalStateException(s"value layout $other in a long-keyed relation")
    }
  }

  /**
   * Replaces everything this instance holds; the one way in for `readExternal` and Kryo's `read`. The
   * specialised copies override it: they cache more than this class does.
   */
  protected def adopt(newState: CompactRelationState): Unit = {
    state = newState
    init()
  }

  private[joins] def relationState: CompactRelationState = state

  private[joins] def rowReader: RowReader = reader

  override def asReadOnlyCopy(): CompactLongHashedRelation = CompactLongCopies.of(state)

  /** A copy that answers through the generic code of this class (tests compare it with the specialised ones). */
  private[joins] def genericCopy(): CompactLongHashedRelation = new CompactLongHashedRelation(state)

  /**
   * Heap bytes of what the copies share and what is serialized: the index (all arena chunks, the dense table
   * or the entries and pilots) and the v2 format with its per-column arrays.
   *
   * Not counted: what an instance owns for itself, i.e. its reader with the result row, the iterators and,
   * for v2, the buffer a row is decoded into (one row: 8 bytes per column plus the variable-length key
   * parts). The stock relations do not count their per-copy objects either, and the size is read for the
   * relation, not for a reader: by `BroadcastExchangeExec` on the driver's instance, which is never probed,
   * and per task for the peak execution memory, where the shared part is already counted once per task.
   */
  private[joins] def actualSize: Long = index.sizeInBytes() + formatBytes

  private[joins] def reportSize(bytes: Long): Unit = reportedSize = bytes

  /**
   * The real size, except on the instance the driver built when planning was asked to see a stock-like size:
   * `BroadcastExchangeExec` reads this once, for its `dataSize` metric (the AQE stage statistics) and for the
   * `spark.sql.maxBroadcastTableSize` check. Read-only copies and deserialized instances report the real size.
   */
  override def estimatedSize: Long = if (reportedSize >= 0) reportedSize else actualSize

  override def keyIsUnique: Boolean = unique

  override def get(key: InternalRow): Iterator[InternalRow] = {
    if (key.isNullAt(0)) null else get(key.getLong(0))
  }

  override def getValue(key: InternalRow): InternalRow = {
    if (key.isNullAt(0)) null else getValue(key.getLong(0))
  }

  override def getValue(key: Long): InternalRow = {
    val position = index.lookupLong(key)
    if (position == 0) {
      null
    } else if (mode == 0) {
      reader.pointTo(position + headWords)
    } else if (mode == 1) {
      keyOnly(key)
    } else if (mode == 3) {
      // The chunk is the one of the group, not of `position + headWords`: the head and the first record are
      // one unit, but a record of no words has no place of its own, and behind a group that ends a full last
      // chunk that position is in a chunk that does not exist. (A group without a head and without record
      // words is at word 1, behind the arena header: its chunk always exists.)
      reader.decode(reader.chunks((position >>> reader.shift).toInt),
        Platform.LONG_ARRAY_OFFSET + (((position & reader.mask) + headWords) << 3), key, null, 0L)
    } else {
      constantRow
    }
  }

  override def get(key: Long): Iterator[InternalRow] = {
    val position = index.lookupLong(key)
    if (position == 0) {
      null
    } else {
      val count = if (unique) 1L else index.layout().count(index.arena(), position)
      if (mode == 0) {
        reader.iterator.reset(position + headWords, count)
      } else if (mode == 1) {
        reader.constantIterator.reset(keyOnly(key), count)
      } else if (mode == 3) {
        // the chunk of the group, see getValue
        reader.v2Iterator.reset((position >>> reader.shift).toInt, (position & reader.mask).toInt + headWords,
          count, key, null, 0L)
      } else {
        reader.constantIterator.reset(constantRow, count)
      }
    }
  }

  /** Distinct keys as one-column rows, the form `SubqueryBroadcastExec` expects from a long relation. */
  override def keys(): Iterator[InternalRow] = {
    val cursor = index.keyCursor()
    new Iterator[InternalRow] {
      private val buffer = new Array[Byte](16)
      private val row = new UnsafeRow(1)
      row.pointTo(buffer, Platform.BYTE_ARRAY_OFFSET, 16)
      private var ready = cursor.next()
      override def hasNext: Boolean = ready
      override def next(): InternalRow = {
        if (!ready) throw new NoSuchElementException("end of keys")
        Platform.putLong(buffer, Platform.BYTE_ARRAY_OFFSET + 8L, cursor.longKey())
        ready = cursor.next()
        row
      }
    }
  }

  /** On-heap arena: nothing to release. */
  override def close(): Unit = {}

  // The key index exists for full outer shuffled hash joins, which build their own relation in the task and
  // never use a broadcast one.
  private def noKeyIndex(): Nothing = throw new UnsupportedOperationException(
    "CompactLongHashedRelation has no key index (getWithKeyIndex / getValueWithKeyIndex / " +
      "valuesWithKeyIndex / maxNumKeysIndex): broadcast hash joins do not use it")

  override def getWithKeyIndex(key: InternalRow): Iterator[ValueRowWithKeyIndex] = noKeyIndex()

  override def getValueWithKeyIndex(key: InternalRow): ValueRowWithKeyIndex = noKeyIndex()

  override def valuesWithKeyIndex(): Iterator[ValueRowWithKeyIndex] = noKeyIndex()

  override def maxNumKeysIndex: Int = noKeyIndex()

  override def writeExternal(out: ObjectOutput): Unit = Utils.tryOrIOException {
    CompactRelationSerde.write(out, CompactRelationSerde.KIND_LONG, state)
  }

  override def readExternal(in: ObjectInput): Unit = Utils.tryOrIOException {
    adopt(CompactRelationSerde.read(in, CompactRelationSerde.KIND_LONG))
  }

  override def write(kryo: Kryo, out: Output): Unit = Utils.tryOrIOException {
    CompactRelationSerde.write(new KryoDataOutput(out), CompactRelationSerde.KIND_LONG, state)
  }

  override def read(kryo: Kryo, in: Input): Unit = Utils.tryOrIOException {
    adopt(CompactRelationSerde.read(new KryoDataInput(in), CompactRelationSerde.KIND_LONG))
  }

  override def toString: String =
    s"CompactLongHashedRelation(keys=${index.numKeys()}, rows=${index.numRows()}, " +
      s"dense=${index.longIndex().isDense}, key=${if (index.longIndex().isDense) {
        if (index.longIndex().isDirect) {
          if (index.longIndex().hasPresence) "slot, direct, presence bitmap" else "slot, direct"
        } else if (index.longIndex().stride() > 1) s"slot/${index.longIndex().stride()}" else "slot"
      } else
        if (index.layout().rowKey == null) "stored" else index.layout().rowKey.toString}, " +
      s"layout=${state.layout}, bytes=$actualSize)"
}
