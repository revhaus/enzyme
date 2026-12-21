/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.unsafe.Platform

import java.io.InvalidObjectException

import io.github.revhaus.enzyme.core.{FormatHeader, LongIndex, RowKey}

/**
 * The read-only copies of [[CompactLongHashedRelation]] that tasks probe: one final class per layout.
 * The layout is a property of the relation, so it is tested once, in [[of]], and not on every probe:
 *
 *  - index: dense table (a strided dense table gets the generic class) | dense direct (no table: records at their
 *    slot, presence bitmap) | perfect hash with the key stored in front of the group | perfect hash with the key
 *    read back from the row (one 64-bit column, or packed / narrower columns);
 *  - value: fixed-size rows | rows with a length word | row rebuilt from the key | shared dummy row.
 *
 * A probe resolves the arena chunk of its group once and uses it for the key comparison, the row count and
 * the row. `get` still tests unique / grouped for the row count; the joins call it only for grouped keys.
 *
 * The copies are never serialized by Spark (the broadcast holds the generic class). If somebody does it anyway:
 * Java serialization writes the generic class (`writeReplace`); Kryo writes the copy's class and, on the way
 * back, makes an instance without running a constructor and calls `read`. Nothing a copy caches is therefore
 * set by its constructor only: `Copy.load` sets all of it, after construction and after every
 * `readExternal` / `read` (`adopt`). The class of a copy is the code of one layout, so data of another layout
 * cannot be read into an existing copy; that is refused before anything changes.
 */
private[joins] object CompactLongCopies {

  /** Every copy class, for the Kryo registrator. */
  val classes: Seq[Class[_]] = Seq(
    classOf[DenseFixedRows],
    classOf[DenseVarRows],
    classOf[DenseKeyOnly],
    classOf[DenseNoValues],
    classOf[DenseEncodedRows],
    classOf[DirectFixedRows],
    classOf[DirectEncodedRows],
    classOf[DirectKeyOnly],
    classOf[DirectNoValues],
    classOf[StoredKeyEncodedRows],
    classOf[StoredKeyFixedRows],
    classOf[StoredKeyVarRows],
    classOf[StoredKeyKeyOnly],
    classOf[StoredKeyNoValues],
    classOf[PlainRowKeyFixedRows],
    classOf[PlainRowKeyVarRows],
    classOf[PackedRowKeyFixedRows],
    classOf[PackedRowKeyVarRows])

  def of(state: CompactRelationState): CompactLongHashedRelation = {
    val index = state.index
    val dense = index.longIndex().isDense
    val variable = index.layout().valueMode == FormatHeader.VALUE_VAR
    val rowKey = index.layout().rowKey
    if (dense && index.longIndex().isDirect) {
      // dense direct: unique keys, records of one size (no rows with a length word) or no stored values
      return state.layout match {
        case ValueLayout.Rows if !variable => new DirectFixedRows(state)
        case _: ValueLayout.EncodedRows => new DirectEncodedRows(state)
        case _: ValueLayout.KeyOnlyLong => new DirectKeyOnly(state)
        case ValueLayout.NoValues => new DirectNoValues(state)
        case other => throw new IllegalStateException(s"value layout $other in a dense direct relation")
      }
    }
    if (dense && index.longIndex().isStrided) {
      // a strided dense table: the generic code, which picks the strided
      // lookup; the specialised dense copies keep the plain lookup without a test of the stride
      return new CompactLongHashedRelation(state)
    }
    state.layout match {
      case ValueLayout.Rows =>
        if (dense) {
          if (variable) new DenseVarRows(state) else new DenseFixedRows(state)
        } else if (rowKey == null) {
          if (variable) new StoredKeyVarRows(state) else new StoredKeyFixedRows(state)
        } else if (rowKey.plainWord() >= 0) {
          if (variable) new PlainRowKeyVarRows(state) else new PlainRowKeyFixedRows(state)
        } else {
          if (variable) new PackedRowKeyVarRows(state) else new PackedRowKeyFixedRows(state)
        }
      case _: ValueLayout.KeyOnlyLong =>
        if (dense) new DenseKeyOnly(state) else new StoredKeyKeyOnly(state)
      case ValueLayout.NoValues =>
        if (dense) new DenseNoValues(state) else new StoredKeyNoValues(state)
      case _: ValueLayout.EncodedRows =>
        if (dense) new DenseEncodedRows(state) else new StoredKeyEncodedRows(state)
      case other => throw new IllegalStateException(s"value layout $other in a long-keyed relation")
    }
  }

  private val Base = Platform.LONG_ARRAY_OFFSET.toLong

  /**
   * What the specialised copies need, read from the shared state by `load`: after construction and whenever
   * the state is replaced. Nothing here is a `val` or is set by a subclass constructor, see the note on
   * serialization above. (The JIT does not treat final instance fields differently from these.)
   */
  abstract class Copy(state: CompactRelationState) extends CompactLongHashedRelation(state) {
    protected final var longIndex: LongIndex = _
    protected final var chunks: Array[Array[Long]] = _
    protected final var shift: Int = 0
    protected final var mask: Long = 0L
    protected final var row: UnsafeRow = _
    protected final var rows: GroupIterator = _
    protected final var fixedBytes: Int = 0
    /** Words before the first row: the stored key, the row count. */
    protected final var head: Int = 0
    protected final var headBytes: Long = 0L
    /** Word of the row count inside the group (grouped relations). */
    protected final var countWord: Int = 0
    protected final var single: Boolean = false
    /** v2 layouts: decodes the records. */
    protected final var records: RowReader = _
    /** Key-only and no-values layouts: one row repeated. */
    protected final var constants: ConstantIterator = _
    /** Key-only layouts: the row rebuilt from the key. */
    protected final var fromKey: KeyOnlyRows.FromLong = _
    /** No-values layouts: the shared dummy row. */
    protected final var dummy: UnsafeRow = _
    /** Layouts that read the key back from the first row. */
    protected final var rowKey: RowKey = _
    /** A key that is one 64-bit column of the row: bytes from the start of the group to that word. */
    protected final var keyBytes: Long = 0L

    load()

    private def load(): Unit = {
      val state = relationState
      val layout = state.index.layout()
      val reader = rowReader
      longIndex = state.index.longIndex()
      chunks = reader.chunks
      shift = reader.shift
      mask = reader.mask
      row = reader.row
      rows = reader.iterator
      fixedBytes = reader.fixedBytes
      head = layout.longHeadWords
      headBytes = 8L * head
      countWord = layout.longKeyWords
      single = layout.unique
      records = reader
      constants = reader.constantIterator
      fromKey = state.layout match {
        case k: ValueLayout.KeyOnlyLong => new KeyOnlyRows.FromLong(k)
        case _ => null
      }
      dummy = if (state.layout == ValueLayout.NoValues) KeyOnlyRows.dummyRow(state.numFields) else null
      rowKey = layout.rowKey
      keyBytes =
        if (rowKey != null && rowKey.plainWord() >= 0) {
          // a variable-size row starts after its length word
          headBytes + (if (reader.variable) 8L else 0L) + 8L * rowKey.plainWord()
        } else {
          0L
        }
    }

    /**
     * `readExternal` / Kryo `read` on a copy: a copy somebody deserializes with Kryo (made without a
     * constructor call), or an existing copy that is read again. The new state must have the layout this
     * class is the code of.
     */
    override protected def adopt(newState: CompactRelationState): Unit = {
      val needed = CompactLongCopies.of(newState).getClass
      if (needed ne getClass) {
        throw new InvalidObjectException(
          s"a read-only copy of class ${getClass.getSimpleName} cannot hold a relation that needs " +
            s"${needed.getSimpleName}: read it into a CompactLongHashedRelation and take asReadOnlyCopy()")
      }
      super.adopt(newState)
      load()
    }

    override def asReadOnlyCopy(): CompactLongHashedRelation = CompactLongCopies.of(relationState)

    protected def writeReplace(): AnyRef = genericCopy()

    protected final def count(chunk: Array[Long], i: Int): Long = if (single) 1L else chunk(i + countWord)

    /** Fixed-size rows: the `count` rows of the group at word `i` of chunk `c`. */
    protected final def group(c: Int, chunk: Array[Long], i: Int): Iterator[InternalRow] =
      rows.reset(c, i + head, count(chunk, i))
  }

  // ---------------------------------------------------------------- dense table

  final class DenseFixedRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.denseCandidate(key)
      if (p == 0L) {
        null
      } else {
        row.pointTo(chunks((p >>> shift).toInt), Base + ((p & mask) << 3) + headBytes, fixedBytes)
        row
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.denseCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        group(c, chunks(c), (p & mask).toInt)
      }
    }
  }

  final class DenseVarRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.denseCandidate(key)
      if (p == 0L) {
        null
      } else {
        val chunk = chunks((p >>> shift).toInt)
        val offset = Base + ((p & mask) << 3) + headBytes
        row.pointTo(chunk, offset + 8, Platform.getLong(chunk, offset).toInt)
        row
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.denseCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        group(c, chunks(c), (p & mask).toInt)
      }
    }
  }

  final class DenseKeyOnly(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow =
      if (longIndex.denseCandidate(key) == 0L) null else fromKey(key)

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.denseCandidate(key)
      if (p == 0L) {
        null
      } else {
        constants.reset(fromKey(key), if (single) 1L else chunks((p >>> shift).toInt)((p & mask).toInt))
      }
    }
  }

  final class DenseNoValues(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow =
      if (longIndex.denseCandidate(key) == 0L) null else dummy

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.denseCandidate(key)
      if (p == 0L) {
        null
      } else {
        constants.reset(dummy, if (single) 1L else chunks((p >>> shift).toInt)((p & mask).toInt))
      }
    }
  }

  /** v2 records behind a dense table: the key is the probe key. */
  final class DenseEncodedRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.denseCandidate(key)
      if (p == 0L) {
        null
      } else {
        records.decode(chunks((p >>> shift).toInt), Base + ((p & mask) << 3) + headBytes, key, null, 0L)
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.denseCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        val i = (p & mask).toInt
        records.v2Iterator.reset(c, i + head, count(chunks(c), i), key, null, 0L)
      }
    }
  }

  // ---------------------------------------------------------------- dense direct: no table

  /**
   * Dense direct records: the position comes from the slot (and the presence bitmap when the range has holes),
   * one record per key; no table is read.
   */
  final class DirectFixedRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.directCandidate(key)
      if (p == 0L) {
        null
      } else {
        row.pointTo(chunks((p >>> shift).toInt), Base + ((p & mask) << 3), fixedBytes)
        row
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.directCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        rows.reset(c, (p & mask).toInt, 1L)
      }
    }
  }

  /** Dense direct v2 records: the key is the probe key. */
  final class DirectEncodedRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.directCandidate(key)
      if (p == 0L) {
        null
      } else {
        records.decode(chunks((p >>> shift).toInt), Base + ((p & mask) << 3), key, null, 0L)
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.directCandidate(key)
      if (p == 0L) {
        null
      } else {
        records.v2Iterator.reset((p >>> shift).toInt, (p & mask).toInt, 1L, key, null, 0L)
      }
    }
  }

  /** No stored values: the presence bitmap (or the range alone) answers; the row is rebuilt from the key. */
  final class DirectKeyOnly(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow =
      if (longIndex.directContains(key)) fromKey(key) else null

    override def get(key: Long): Iterator[InternalRow] =
      if (longIndex.directContains(key)) constants.reset(fromKey(key), 1L) else null
  }

  /** Null-aware (NOT IN): the presence bitmap (or the range alone) answers. */
  final class DirectNoValues(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow =
      if (longIndex.directContains(key)) dummy else null

    override def get(key: Long): Iterator[InternalRow] =
      if (longIndex.directContains(key)) constants.reset(dummy, 1L) else null
  }

  // ---------------------------------------------------------------- perfect hash, key stored before the group

  /** v2 records: the key columns are not in the record, so the key is always stored in front of the group. */
  final class StoredKeyEncodedRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val chunk = chunks((p >>> shift).toInt)
        val offset = Base + ((p & mask) << 3)
        if (Platform.getLong(chunk, offset) != key) {
          null
        } else {
          records.decode(chunk, offset + headBytes, key, null, 0L)
        }
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        val chunk = chunks(c)
        val i = (p & mask).toInt
        if (chunk(i) != key) null else records.v2Iterator.reset(c, i + head, count(chunk, i), key, null, 0L)
      }
    }
  }

  final class StoredKeyFixedRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val chunk = chunks((p >>> shift).toInt)
        val offset = Base + ((p & mask) << 3)
        if (Platform.getLong(chunk, offset) != key) {
          null
        } else {
          row.pointTo(chunk, offset + headBytes, fixedBytes)
          row
        }
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        val chunk = chunks(c)
        val i = (p & mask).toInt
        if (chunk(i) != key) null else group(c, chunk, i)
      }
    }
  }

  final class StoredKeyVarRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val chunk = chunks((p >>> shift).toInt)
        val offset = Base + ((p & mask) << 3)
        if (Platform.getLong(chunk, offset) != key) {
          null
        } else {
          val rowOffset = offset + headBytes
          row.pointTo(chunk, rowOffset + 8, Platform.getLong(chunk, rowOffset).toInt)
          row
        }
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        val chunk = chunks(c)
        val i = (p & mask).toInt
        if (chunk(i) != key) null else group(c, chunk, i)
      }
    }
  }

  final class StoredKeyKeyOnly(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L || chunks((p >>> shift).toInt)((p & mask).toInt) != key) null else fromKey(key)
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val chunk = chunks((p >>> shift).toInt)
        val i = (p & mask).toInt
        if (chunk(i) != key) null else constants.reset(fromKey(key), count(chunk, i))
      }
    }
  }

  final class StoredKeyNoValues(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L || chunks((p >>> shift).toInt)((p & mask).toInt) != key) null else dummy
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val chunk = chunks((p >>> shift).toInt)
        val i = (p & mask).toInt
        if (chunk(i) != key) null else constants.reset(dummy, count(chunk, i))
      }
    }
  }

  // ---------------------------------------------------------------- perfect hash, key read from the row

  /** The key is one 64-bit column: a single word of the first row. */
  final class PlainRowKeyFixedRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val chunk = chunks((p >>> shift).toInt)
        val offset = Base + ((p & mask) << 3)
        if (Platform.getLong(chunk, offset + keyBytes) != key) {
          null
        } else {
          row.pointTo(chunk, offset + headBytes, fixedBytes)
          row
        }
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        val chunk = chunks(c)
        val i = (p & mask).toInt
        if (Platform.getLong(chunk, Base + (i.toLong << 3) + keyBytes) != key) null else group(c, chunk, i)
      }
    }
  }

  final class PlainRowKeyVarRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val chunk = chunks((p >>> shift).toInt)
        val offset = Base + ((p & mask) << 3)
        if (Platform.getLong(chunk, offset + keyBytes) != key) {
          null
        } else {
          val rowOffset = offset + headBytes
          row.pointTo(chunk, rowOffset + 8, Platform.getLong(chunk, rowOffset).toInt)
          row
        }
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        val chunk = chunks(c)
        val i = (p & mask).toInt
        if (Platform.getLong(chunk, Base + (i.toLong << 3) + keyBytes) != key) null else group(c, chunk, i)
      }
    }
  }

  /** The key is recomputed from one or more narrower or packed columns of the first row. */
  final class PackedRowKeyFixedRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val chunk = chunks((p >>> shift).toInt)
        val i = (p & mask).toInt + head
        if (rowKey.read(chunk, i) != key) {
          null
        } else {
          row.pointTo(chunk, Base + (i.toLong << 3), fixedBytes)
          row
        }
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        val chunk = chunks(c)
        val i = (p & mask).toInt
        if (rowKey.read(chunk, i + head) != key) null else group(c, chunk, i)
      }
    }
  }

  final class PackedRowKeyVarRows(state: CompactRelationState) extends Copy(state) {
    override def getValue(key: Long): InternalRow = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val chunk = chunks((p >>> shift).toInt)
        val i = (p & mask).toInt + head
        if (rowKey.read(chunk, i + 1) != key) {
          null
        } else {
          row.pointTo(chunk, Base + ((i + 1).toLong << 3), chunk(i).toInt)
          row
        }
      }
    }

    override def get(key: Long): Iterator[InternalRow] = {
      val p = longIndex.mphfCandidate(key)
      if (p == 0L) {
        null
      } else {
        val c = (p >>> shift).toInt
        val chunk = chunks(c)
        val i = (p & mask).toInt
        if (rowKey.read(chunk, i + head + 1) != key) null else group(c, chunk, i)
      }
    }
  }
}
