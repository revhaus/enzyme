/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.unsafe.Platform

/**
 * Value rows that are not stored: a row rebuilt from a packed long key (the same shift, mask and narrowing as
 * `HashJoin.extractKeyExprAt`, written the way `UnsafeRowWriter` writes integral fields: the 8-byte slot holds
 * the value zero-extended), and the shared dummy row of null-aware relations. One instance per read-only copy.
 */
private[joins] object KeyOnlyRows {

  private def fixedRow(numFields: Int): (UnsafeRow, Array[Byte]) = {
    val size = UnsafeRow.calculateBitSetWidthInBytes(numFields) + 8 * numFields
    val buffer = new Array[Byte](size)
    val row = new UnsafeRow(numFields)
    row.pointTo(buffer, Platform.BYTE_ARRAY_OFFSET, size)
    (row, buffer)
  }

  /** A row of `numFields` zeroed fixed-width slots; what a null-aware relation returns on a hit. */
  def dummyRow(numFields: Int): UnsafeRow = fixedRow(numFields)._1

  final class FromLong(layout: ValueLayout.KeyOnlyLong) {
    private val numFields = layout.shifts.length
    private val (row, buffer) = fixedRow(numFields)
    private val shifts = layout.shifts
    private val masks = layout.bits.map(b => if (b == 64) -1L else (1L << b) - 1)
    private val bitsetWords = UnsafeRow.calculateBitSetWidthInBytes(numFields) / 8
    private val firstField = Platform.BYTE_ARRAY_OFFSET + 8L * bitsetWords

    /** Fills the reusable row from the key and returns it. */
    def apply(key: Long): UnsafeRow = {
      var i = 0
      while (i < numFields) {
        Platform.putLong(buffer, firstField + 8L * i, (key >>> shifts(i)) & masks(i))
        i += 1
      }
      row
    }

    /**
     * Whether `apply(key)` gives exactly the bytes of `row`: the row has the fixed width of its fields, no
     * null bit (used or not) is set and every field word is its part of the key, zero-extended. Rows written
     * by `UnsafeRowWriter` are; a row with other bits in the unused part of a word is not, and the build
     * then keeps the rows (the rebuilt row equals the stock row byte for byte).
     */
    def matches(key: Long, row: UnsafeRow): Boolean = {
      if (row.getSizeInBytes != buffer.length) {
        return false
      }
      val base = row.getBaseObject
      val offset = row.getBaseOffset
      var bad = 0L
      var word = 0
      while (word < bitsetWords) {
        bad |= Platform.getLong(base, offset + 8L * word)
        word += 1
      }
      val fields = offset + 8L * bitsetWords
      var i = 0
      while (i < numFields) {
        bad |= Platform.getLong(base, fields + 8L * i) ^ ((key >>> shifts(i)) & masks(i))
        i += 1
      }
      bad == 0L
    }
  }
}
