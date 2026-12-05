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

import io.github.revhaus.enzyme.core.{BytesIndex, CompactIndex, Mem}

/**
 * Compact replacement of the stock `UnsafeHashedRelation` (any key that is not a single long).
 *
 * Extends the stock class because `HashedRelation` is sealed; the parent is
 * constructed without a map and EVERY public method is overridden here (a test enforces it).
 *
 * Keys are stored without the null-bit word of the key `UnsafeRow` (broadcast keys are never null), so a
 * probe key is first checked for nulls (a null key never matches) and then compared from its first field
 * on. The exception is the key-only layout, where the stored key row is returned as the value row and is
 * therefore kept whole; there the null-bit word takes part in the comparison.
 *
 * A key row with a single date, timestamp or decimal(p <= 18) field is indexed as a long (dense table
 * included), which stock Spark does not do for these types. The probe key still arrives as an `UnsafeRow`:
 * its null bit is checked first, then the field is read. Timestamps and decimals use the raw 8-byte field,
 * so equality is exactly the byte equality of stock; dates use the 4-byte value.
 */
class CompactBytesHashedRelation private[joins] (private var state: CompactRelationState)
  extends UnsafeHashedRelation(0, 0, null) with KryoSerializable {

  /** Needed for serialization. */
  def this() = this(null)

  private var index: CompactIndex = _
  private var reader: RowReader = _
  private var bytesIndex: BytesIndex = _
  private var chunks: Array[Array[Long]] = _
  private var shift = 0
  private var mask = 0L
  private var unique = false
  /** Heap bytes of the v2 format, 0 without one. */
  private var formatBytes = 0L
  /** The group starts with the key-length / row-count word. */
  private var hasMeta = false
  private var fixedKeyBytes = 0
  /** Words before the first row of a group of the long index. */
  private var longHeadWords = 0
  /** Bytes of the probe key row that are not stored: its null-bit word, or 0 in the key-only layout. */
  private var keySkip = 0
  private var constantRow: UnsafeRow = _
  private var keyOnly: KeyOnlyRows.FromLong = _
  /**
   * 0 = stored rows, 1 = the stored key row is the value row, 2 = shared dummy row, 3 = row from the long key,
   * 4 = v2 records.
   */
  private var mode = 0
  /** CompactRelationState.NativeKey / LongField / IntField. */
  private var keyEncoding = 0
  /** Driver side only, see `CompactLongHashedRelation.estimatedSize`; negative = report the real size. */
  @transient private var reportedSize = -1L

  if (state != null) init()

  private def init(): Unit = {
    // an instance that is read again reports the real size, like any deserialized one
    reportedSize = -1L
    index = state.index
    formatBytes = if (state.v2 == null) 0L else state.v2.sizeInBytes
    reader = state.newReader()
    bytesIndex = index.bytesIndex()
    chunks = reader.chunks
    shift = reader.shift
    mask = reader.mask
    val layout = index.layout()
    unique = layout.unique
    hasMeta = layout.hasMeta
    fixedKeyBytes = layout.fixedKeyBytes
    longHeadWords = layout.longHeadWords
    keySkip = UnsafeRow.calculateBitSetWidthInBytes(state.numKeyFields)
    state.layout match {
      case ValueLayout.Rows => mode = 0
      case ValueLayout.KeyOnlyBytes =>
        mode = 1
        keySkip = 0
      case ValueLayout.NoValues =>
        mode = 2
        constantRow = KeyOnlyRows.dummyRow(state.numFields)
      case k: ValueLayout.KeyOnlyLong if state.keyEncoding != CompactRelationState.NativeKey =>
        mode = 3
        keyOnly = new KeyOnlyRows.FromLong(k)
      case _: ValueLayout.EncodedRows => mode = 4
      case other => throw new IllegalStateException(s"value layout $other in a bytes-keyed relation")
    }
    keyEncoding = state.keyEncoding
    // never used by this class; kept consistent for anything that reads the inherited public field
    resultRow = reader.row
  }

  private[joins] def relationState: CompactRelationState = state

  override def asReadOnlyCopy(): CompactBytesHashedRelation = new CompactBytesHashedRelation(state)

  /**
   * Heap bytes of what the copies share and what is serialized: the index (all arena chunks, the entries and
   * the pilots) and the v2 format. The reader of an instance, with its decode buffer, is not counted (see
   * `CompactLongHashedRelation.actualSize`).
   */
  private[joins] def actualSize: Long = index.sizeInBytes() + formatBytes

  private[joins] def reportSize(bytes: Long): Unit = reportedSize = bytes

  /** The real size, or the stock-like one on the driver's instance (see `CompactLongHashedRelation`). */
  override def estimatedSize: Long = if (reportedSize >= 0) reportedSize else actualSize

  override def keyIsUnique: Boolean = unique

  /** The single key field as the long the index was built with. */
  private def longKey(unsafeKey: UnsafeRow): Long =
    if (keyEncoding == CompactRelationState.IntField) unsafeKey.getInt(0).toLong else unsafeKey.getLong(0)

  // Both lookups resolve the arena chunk of the candidate group once and use it for the key comparison, the
  // row count and the row. A key that matched has the length of the stored key, so the first row starts
  // `words(length)` after the key without reading the stored length again.

  override def getValue(key: InternalRow): InternalRow = {
    val unsafeKey = key.asInstanceOf[UnsafeRow]
    if (keyEncoding != 0) {
      if (unsafeKey.isNullAt(0)) {
        null
      } else {
        val k = longKey(unsafeKey)
        val position = index.lookupLong(k)
        if (position == 0) {
          null
        } else if (mode == 0) {
          reader.pointTo(position + longHeadWords)
        } else if (mode == 3) {
          keyOnly(k)
        } else if (mode == 4) {
          // The chunk is the one of the group, not of `position + longHeadWords`: a record of no words has no
          // place of its own, and behind a group that ends a full last chunk that position is in a chunk that
          // does not exist (see `CompactLongHashedRelation.getValue`).
          reader.decode(chunks((position >>> shift).toInt),
            Platform.LONG_ARRAY_OFFSET + (((position & mask) + longHeadWords) << 3), k, null, 0L)
        } else {
          constantRow
        }
      }
    } else if (keySkip != 0 && unsafeKey.anyNull()) {
      null
    } else {
      val base = unsafeKey.getBaseObject
      val offset = unsafeKey.getBaseOffset + keySkip
      val length = unsafeKey.getSizeInBytes - keySkip
      val position = bytesIndex.candidate(bytesIndex.hash(base, offset, length))
      if (position == 0) {
        null
      } else {
        val chunk = chunks((position >>> shift).toInt)
        var i = (position & mask).toInt
        val sameLength =
          if (hasMeta) {
            i += 1
            (chunk(i - 1) >>> 32).toInt == length
          } else {
            length == fixedKeyBytes
          }
        val keyOffset = Platform.LONG_ARRAY_OFFSET + 8L * i
        if (!sameLength || !Mem.equalBytes(chunk, keyOffset, base, offset, length)) {
          null
        } else if (mode == 0) {
          val rowOffset = keyOffset + ((length + 7) & ~7)
          val row = reader.row
          if (reader.variable) {
            row.pointTo(chunk, rowOffset + 8, Platform.getLong(chunk, rowOffset).toInt)
          } else {
            row.pointTo(chunk, rowOffset, reader.fixedBytes)
          }
          row
        } else if (mode == 1) {
          val row = reader.row
          row.pointTo(chunk, keyOffset, length)
          row
        } else if (mode == 4) {
          reader.decode(chunk, keyOffset + ((length + 7) & ~7), 0L, chunk, keyOffset)
        } else {
          constantRow
        }
      }
    }
  }

  override def get(key: InternalRow): Iterator[InternalRow] = {
    val unsafeKey = key.asInstanceOf[UnsafeRow]
    if (keyEncoding != 0) {
      if (unsafeKey.isNullAt(0)) {
        null
      } else {
        val k = longKey(unsafeKey)
        val position = index.lookupLong(k)
        if (position == 0) {
          null
        } else {
          val count = if (unique) 1L else index.layout().count(index.arena(), position)
          if (mode == 0) {
            reader.iterator.reset(position + longHeadWords, count)
          } else if (mode == 3) {
            reader.constantIterator.reset(keyOnly(k), count)
          } else if (mode == 4) {
            // the chunk of the group, see getValue
            reader.v2Iterator.reset((position >>> shift).toInt, (position & mask).toInt + longHeadWords, count,
              k, null, 0L)
          } else {
            reader.constantIterator.reset(constantRow, count)
          }
        }
      }
    } else if (keySkip != 0 && unsafeKey.anyNull()) {
      null
    } else {
      val base = unsafeKey.getBaseObject
      val offset = unsafeKey.getBaseOffset + keySkip
      val length = unsafeKey.getSizeInBytes - keySkip
      val position = bytesIndex.candidate(bytesIndex.hash(base, offset, length))
      if (position == 0) {
        null
      } else {
        val chunkNo = (position >>> shift).toInt
        val chunk = chunks(chunkNo)
        var i = (position & mask).toInt
        var count = 1L
        val sameLength =
          if (hasMeta) {
            val meta = chunk(i)
            count = meta & 0xFFFFFFFFL
            i += 1
            (meta >>> 32).toInt == length
          } else {
            length == fixedKeyBytes
          }
        val keyOffset = Platform.LONG_ARRAY_OFFSET + 8L * i
        if (!sameLength || !Mem.equalBytes(chunk, keyOffset, base, offset, length)) {
          null
        } else if (mode == 0) {
          reader.iterator.reset(chunkNo, i + ((length + 7) >>> 3), count)
        } else if (mode == 1) {
          val row = reader.row
          row.pointTo(chunk, keyOffset, length)
          reader.constantIterator.reset(row, count)
        } else if (mode == 4) {
          reader.v2Iterator.reset(chunkNo, i + ((length + 7) >>> 3), count, 0L, chunk, keyOffset)
        } else {
          reader.constantIterator.reset(constantRow, count)
        }
      }
    }
  }

  private def noLongKey(): Nothing = throw new UnsupportedOperationException(
    "CompactBytesHashedRelation is keyed by an UnsafeRow, not by a single long")

  override def get(key: Long): Iterator[InternalRow] = noLongKey()

  override def getValue(key: Long): InternalRow = noLongKey()

  /** Distinct keys as key rows (with the null-bit word restored). */
  override def keys(): Iterator[InternalRow] = {
    val cursor = index.keyCursor()
    val layout = index.layout()
    val arena = index.arena()
    val skip = keySkip
    val numKeyFields = state.numKeyFields
    if (keyEncoding != 0) {
      // a key indexed as a long: one fixed-width field; the row is rebuilt the way UnsafeRowWriter writes it
      val intField = keyEncoding == CompactRelationState.IntField
      new Iterator[InternalRow] {
        private val buffer = new Array[Byte](16)
        private val row = new UnsafeRow(1)
        row.pointTo(buffer, Platform.BYTE_ARRAY_OFFSET, 16)
        private var ready = cursor.next()
        override def hasNext: Boolean = ready
        override def next(): InternalRow = {
          if (!ready) throw new NoSuchElementException("end of keys")
          val k = cursor.longKey()
          Platform.putLong(buffer, Platform.BYTE_ARRAY_OFFSET + 8L, if (intField) k & 0xFFFFFFFFL else k)
          ready = cursor.next()
          row
        }
      }
    } else new Iterator[InternalRow] {
      private var buffer = new Array[Byte](64)
      private val row = new UnsafeRow(numKeyFields)
      private var ready = cursor.next()
      override def hasNext: Boolean = ready
      override def next(): InternalRow = {
        if (!ready) throw new NoSuchElementException("end of keys")
        val position = cursor.position()
        val length = layout.keyLength(arena, position)
        val keyPosition = layout.keyPosition(position)
        val chunk = arena.chunks()((keyPosition >>> arena.shift()).toInt)
        val offset = Mem.LONG_ARRAY_OFFSET + 8L * (keyPosition & ((1L << arena.shift()) - 1))
        if (skip == 0) {
          row.pointTo(chunk, offset, length)
        } else {
          if (buffer.length < skip + length) {
            buffer = new Array[Byte](math.max(skip + length, buffer.length * 2))
          }
          // the first `skip` bytes are the null bits and stay zero
          Platform.copyMemory(chunk, offset, buffer, Platform.BYTE_ARRAY_OFFSET + skip, length)
          row.pointTo(buffer, Platform.BYTE_ARRAY_OFFSET, skip + length)
        }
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
    "CompactBytesHashedRelation has no key index (getWithKeyIndex / getValueWithKeyIndex / " +
      "valuesWithKeyIndex / maxNumKeysIndex): broadcast hash joins do not use it")

  override def getWithKeyIndex(key: InternalRow): Iterator[ValueRowWithKeyIndex] = noKeyIndex()

  override def getValueWithKeyIndex(key: InternalRow): ValueRowWithKeyIndex = noKeyIndex()

  override def valuesWithKeyIndex(): Iterator[ValueRowWithKeyIndex] = noKeyIndex()

  override def maxNumKeysIndex: Int = noKeyIndex()

  override def writeExternal(out: ObjectOutput): Unit = Utils.tryOrIOException {
    CompactRelationSerde.write(out, CompactRelationSerde.KIND_BYTES, state)
  }

  override def readExternal(in: ObjectInput): Unit = Utils.tryOrIOException {
    state = CompactRelationSerde.read(in, CompactRelationSerde.KIND_BYTES)
    init()
  }

  override def write(kryo: Kryo, out: Output): Unit = Utils.tryOrIOException {
    CompactRelationSerde.write(new KryoDataOutput(out), CompactRelationSerde.KIND_BYTES, state)
  }

  override def read(kryo: Kryo, in: Input): Unit = Utils.tryOrIOException {
    state = CompactRelationSerde.read(new KryoDataInput(in), CompactRelationSerde.KIND_BYTES)
    init()
  }

  override def toString: String =
    s"CompactBytesHashedRelation(keys=${index.numKeys()}, rows=${index.numRows()}, " +
      s"layout=${state.layout}, keyEncoding=$keyEncoding, bytes=$actualSize)"
}
