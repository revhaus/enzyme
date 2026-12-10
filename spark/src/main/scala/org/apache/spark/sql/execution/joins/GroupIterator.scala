/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.unsafe.Platform

import io.github.revhaus.enzyme.core.{CompactIndex, FormatHeader}

/**
 * Per read-only copy access to the stored rows: the reusable result row and the reusable iterators over the
 * rows of one group. Like the stock relations, a copy must be used by one thread, and the rows of a lookup
 * must be consumed before the next lookup on the same copy.
 */
private[joins] final class RowReader(index: CompactIndex, numFields: Int, v2: V2Format = null,
    v2Decoder: () => V2Decoder = null) {
  val chunks: Array[Array[Long]] = index.arena().chunks()
  val shift: Int = index.arena().shift()
  val mask: Long = (1L << shift) - 1
  val variable: Boolean = index.layout().valueMode == FormatHeader.VALUE_VAR
  val fixedWords: Int = index.layout().fixedRowWords
  val fixedBytes: Int = fixedWords * 8
  /** Words of a chunk that units may occupy (`Arena.usableWords`). */
  val usableWords: Int = index.arena().usableWords().toInt

  val row = new UnsafeRow(numFields)
  /** The stored rows of a group; the class is chosen once by the row format. */
  val iterator: GroupIterator = if (variable) new VarGroupIterator(this) else new FixedGroupIterator(this)
  /** One row repeated (key-only and null-aware relations). */
  val constantIterator = new ConstantIterator

  // ---- v2 values: records are decoded into a buffer this copy owns
  /** Words of one record. */
  val recordWords: Int = if (v2 == null) 0 else v2.recordWords
  /**
   * Resolved here, not by the first row that is decoded: a test for "not resolved yet" in `decode` would be
   * taken once per read-only copy, i.e. once per task, and the JIT compiles such a branch as a trap that the
   * next task takes in the middle of a query. The decoder is shared by the copies of a relation (and its class
   * by all relations of one record format), so this compiles it at most once, also on the driver.
   */
  private[this] val decoder: V2Decoder = if (v2 == null) null else v2Decoder()
  private[this] val decoded: Array[Long] = if (v2 == null) null else new Array[Long](((v2.maxRowBytes + 7) >>> 3) + 1)
  private[this] val decodedRow: UnsafeRow = if (v2 == null) null else new UnsafeRow(numFields)
  private[this] val variableSize: Boolean = v2 != null && v2.hasVar
  if (v2 != null) decodedRow.pointTo(decoded, Platform.LONG_ARRAY_OFFSET, v2.fixedBytes)
  /** The records of a group, decoded one by one. */
  val v2Iterator: V2GroupIterator = if (v2 == null) null else new V2GroupIterator(this)

  /**
   * Decodes the record at `rec` of `chunk` (an `Unsafe` offset) into this copy's row.
   *
   * @param key the long key (relations indexed by a long)
   * @param keyBase,keyOff the stored key bytes (bytes relations)
   */
  def decode(chunk: Array[Long], rec: Long, key: Long, keyBase: AnyRef, keyOff: Long): UnsafeRow = {
    val size = decoder.decode(chunk, rec, key, keyBase, keyOff, decoded)
    // a property of the relation, not of the data: the same way for every row of a query
    if (variableSize) decodedRow.pointTo(decoded, Platform.LONG_ARRAY_OFFSET, size)
    decodedRow
  }

  /** Points `row` at the row unit at `position` (any row format). */
  def pointTo(position: Long): UnsafeRow = {
    val chunk = chunks((position >>> shift).toInt)
    val i = (position & mask).toInt
    if (variable) {
      row.pointTo(chunk, Platform.LONG_ARRAY_OFFSET + 8L * (i + 1), chunk(i).toInt)
    } else {
      row.pointTo(chunk, Platform.LONG_ARRAY_OFFSET + 8L * i, fixedBytes)
    }
    row
  }
}

/**
 * The stored rows of one group, in the order they were written (stock's order). One
 * instance per read-only copy, re-pointed by every `get`; `get` returns null on a miss, exactly like the
 * stock relations, so an instance always has at least one row.
 *
 * One class per row format, so that the call sites of a relation see one class. No step to the next row has a
 * branch that only rare data takes: the JIT compiles such a branch as an uncommon trap, and the first probe
 * that takes it in the middle of a query discards the compiled probe loop this code is inlined into. Rows of
 * one size may continue in the next chunk (a row that does not fit into the rest of a chunk starts the next
 * one at word 0, `Arena.nextUnit`): [[FixedGroupIterator]] computes the move instead of testing for it. The
 * rows of a group with length words lie in one chunk (the build guarantees it, see `Arena`):
 * [[VarGroupIterator]] does not look at chunk ends at all.
 */
private[joins] abstract class GroupIterator(reader: RowReader) extends Iterator[InternalRow] {
  private[this] val shift = reader.shift
  private[this] val mask = reader.mask
  protected final val chunks: Array[Array[Long]] = reader.chunks
  protected final val row: UnsafeRow = reader.row
  protected final var chunkNo = 0
  protected final var chunk: Array[Long] = _
  protected final var index = 0
  protected final var remaining = 0L

  /** `count` rows, the first one at the arena position `firstRow`. */
  final def reset(firstRow: Long, count: Long): GroupIterator =
    reset((firstRow >>> shift).toInt, (firstRow & mask).toInt, count)

  /** `count` rows, the first one at word `firstIndex` of chunk `firstChunk`. */
  final def reset(firstChunk: Int, firstIndex: Int, count: Long): GroupIterator = {
    chunkNo = firstChunk
    chunk = chunks(firstChunk)
    index = firstIndex
    remaining = count
    this
  }

  override final def hasNext: Boolean = remaining > 0
}

/**
 * Rows of one size. The next row starts at word 0 of the next chunk exactly when it would end behind
 * `Arena.usableWords` of this one. (Rows of zero bytes have no place of their own: they stay where they are
 * and nothing is read.)
 */
private[joins] final class FixedGroupIterator(reader: RowReader) extends GroupIterator(reader) {
  private[this] val words = reader.fixedWords
  private[this] val bytes = reader.fixedBytes
  /** `usableWords - 2 * words`: the next row does not fit when the current one starts behind it. */
  private[this] val lastStart = reader.usableWords - 2 * words

  override def next(): InternalRow = {
    if (remaining <= 0) {
      throw new NoSuchElementException("end of group")
    }
    remaining -= 1
    row.pointTo(chunks(chunkNo), Platform.LONG_ARRAY_OFFSET + 8L * index, bytes)
    // 1 when the next row starts the next chunk, else 0 (always 0 for rows of no words: lastStart is then the
    // usable size, which no index exceeds)
    val wrap = (lastStart - index) >>> 31
    chunkNo += wrap
    index = (index + words) & (wrap - 1)
    row
  }
}

/** Rows with a length word: the group lies in the chunk of its first row. */
private[joins] final class VarGroupIterator(reader: RowReader) extends GroupIterator(reader) {
  override def next(): InternalRow = {
    if (remaining <= 0) {
      throw new NoSuchElementException("end of group")
    }
    remaining -= 1
    val length = chunk(index)
    row.pointTo(chunk, Platform.LONG_ARRAY_OFFSET + 8L * (index + 1), length.toInt)
    index += 1 + ((length + 7) >>> 3).toInt
    row
  }
}

/** The same row `count` times: what a key-only or null-aware relation returns for a key with `count` rows. */
private[joins] final class ConstantIterator extends Iterator[InternalRow] {
  private[this] var row: UnsafeRow = _
  private[this] var remaining = 0L

  def reset(row: UnsafeRow, count: Long): ConstantIterator = {
    this.row = row
    remaining = count
    this
  }

  override def hasNext: Boolean = remaining > 0

  override def next(): InternalRow = {
    if (remaining <= 0) {
      throw new NoSuchElementException("end of group")
    }
    remaining -= 1
    row
  }
}

/**
 * The rows of one group of a v2 relation: every `next()` decodes the next record into the copy's row. Records
 * have one size; one that does not fit into the rest of a chunk starts the next chunk at word 0, and the step
 * to it has no branch, as in [[FixedGroupIterator]].
 */
private[joins] final class V2GroupIterator(reader: RowReader) extends Iterator[InternalRow] {
  private[this] val chunks = reader.chunks
  private[this] val words = reader.recordWords
  private[this] val lastStart = reader.usableWords - 2 * words
  private[this] var chunkNo = 0
  private[this] var index = 0
  private[this] var remaining = 0L
  private[this] var key = 0L
  private[this] var keyBase: AnyRef = _
  private[this] var keyOff = 0L

  /**
   * `count` records, the first at word `firstIndex` of chunk `firstChunk`; the key as for `RowReader.decode`.
   * `firstChunk` is the chunk of the group head, which always exists; with records of no words `firstIndex`
   * may be the length of that chunk (nothing is read there).
   */
  def reset(firstChunk: Int, firstIndex: Int, count: Long, key: Long, keyBase: AnyRef, keyOff: Long)
      : V2GroupIterator = {
    chunkNo = firstChunk
    index = firstIndex
    remaining = count
    this.key = key
    this.keyBase = keyBase
    this.keyOff = keyOff
    this
  }

  override def hasNext: Boolean = remaining > 0

  override def next(): InternalRow = {
    if (remaining <= 0) {
      throw new NoSuchElementException("end of group")
    }
    remaining -= 1
    val row = reader.decode(chunks(chunkNo), Platform.LONG_ARRAY_OFFSET + 8L * index, key, keyBase, keyOff)
    // 1 when the next record starts the next chunk, else 0 (always 0 for records without bytes, every stored
    // column constant: they have no place of their own)
    val wrap = (lastStart - index) >>> 31
    chunkNo += wrap
    index = (index + words) & (wrap - 1)
    row
  }
}
