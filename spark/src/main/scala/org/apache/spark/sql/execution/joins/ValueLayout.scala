/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.{DataInput, DataOutput, IOException}

import org.apache.spark.sql.catalyst.expressions.{BitwiseAnd, BitwiseOr, BoundReference, Cast, Expression, Literal, ShiftLeft, UnsafeRow}
import org.apache.spark.sql.types.{BinaryType, DataType, DoubleType, FloatType, IntegerType, IntegralType, LongType, StringType, UserDefinedType}

import io.github.revhaus.enzyme.core.RowKey

/**
 * What a compact relation returns on a hit. Decided once on the driver from the bound key expressions of the
 * broadcast mode and the number of columns of the build rows, and stored with the relation.
 */
private[joins] sealed trait ValueLayout

private[joins] object ValueLayout {

  /** The stored build rows, unchanged (with or without a length word; the core picks that). */
  case object Rows extends ValueLayout

  /** Null-aware relations: only key presence is stored; a hit returns one shared dummy row. */
  case object NoValues extends ValueLayout

  /**
   * Key-only build on the bytes path: the key expressions are exactly the build columns in order, so the
   * stored key row is the value row. The key is stored with its null-bit word in this layout.
   */
  case object KeyOnlyBytes extends ValueLayout

  /**
   * Key-only build on the long path: every build column is an integral column that the long key encodes
   * losslessly. Column `i` is `key >>> shifts(i)` narrowed to `bits(i)` bits.
   */
  final case class KeyOnlyLong(shifts: Array[Int], bits: Array[Int]) extends ValueLayout {
    override def equals(other: Any): Boolean = other match {
      case k: KeyOnlyLong => shifts.sameElements(k.shifts) && bits.sameElements(k.bits)
      case _ => false
    }
    override def hashCode(): Int = shifts.toSeq.hashCode() * 31 + bits.toSeq.hashCode()
    override def toString: String =
      shifts.zip(bits).map { case (s, b) => s"$b@$s" }.mkString("KeyOnlyLong(", ",", ")")
  }

  /**
   * v2 values: the stored build rows as fixed-size records in the relation's [[V2Format]]; a hit decodes the
   * record (and the key) back into the row. Decided when the build ends.
   */
  final case class EncodedRows(format: V2Format) extends ValueLayout

  /** v2: how a build column is rebuilt from the key instead of being stored. */
  sealed trait KeyColumn
  /** `(key >>> shift) & mask(bits)` of the long key. */
  final case class FromLong(shift: Int, bits: Int) extends KeyColumn
  /** Field `field` of the key row: its 8-byte word, or its bytes when `variable`. */
  final case class FromKeyField(field: Int, variable: Boolean) extends KeyColumn

  /** A build column inside the long key. */
  private case class Part(ordinal: Int, bits: Int)

  /** A bare integral column, possibly under widening integral casts. */
  private def column(e: Expression): Option[Part] = e match {
    case BoundReference(ordinal, dt: IntegralType, _) => Some(Part(ordinal, dt.defaultSize * 8))
    case c: Cast =>
      (c.child.dataType, c.dataType) match {
        case (from: IntegralType, to: IntegralType) if from.defaultSize <= to.defaultSize => column(c.child)
        case _ => None
      }
    case _ => None
  }

  /**
   * Recognizes what `HashJoin.rewriteKeyExpr` produces (and nothing that is not exactly invertible):
   * `((head << s1 | f1 & m1) << s2 | f2 & m2) ...` with every `mi == (1 << si) - 1`. Returns the columns
   * from the most significant one, each with the width of its field (64 for the head).
   */
  private def unpack(e: Expression): Option[List[(Part, Int)]] = e match {
    case BitwiseOr(ShiftLeft(high, Literal(s: Int, IntegerType)), BitwiseAnd(low, Literal(m: Long, LongType))) =>
      for {
        rest <- unpack(high)
        part <- column(low)
        if low.dataType == LongType && s > 0 && s < 64 && m == (1L << s) - 1 && part.bits <= s
      } yield rest :+ ((part, s))
    case other if other.dataType == LongType => column(other).map(p => List((p, 64)))
    case _ => None
  }

  private def longKeyOnly(key: Expression, numFields: Int): Option[KeyOnlyLong] = {
    unpack(key).flatMap { parts =>
      val shifts = Array.fill(numFields)(-1)
      val bits = new Array[Int](numFields)
      // shift of a part = total width of the fields after it
      var shift = 0
      var ok = true
      parts.reverse.foreach { case (part, width) =>
        // the head keeps all its bits only if they fit above the packed fields
        if (width == 64 && part.bits + shift > 64) ok = false
        if (part.ordinal < numFields && shifts(part.ordinal) < 0) {
          shifts(part.ordinal) = shift
          bits(part.ordinal) = part.bits
        } else if (part.ordinal >= numFields) {
          ok = false
        }
        shift += width
      }
      if (ok && !shifts.contains(-1)) Some(KeyOnlyLong(shifts, bits)) else None
    }
  }

  /**
   * v2 (with the key-only rules): per build column, how it can be rebuilt from the key, or null when the column
   * has to be stored. The same recognition as the key-only layouts, column by column:
   *
   *  - a long key (`HashJoin.rewriteKeyExpr`): bare integral columns, possibly under widening casts, alone
   *    or packed; a column whose bits are all in the key is `(key >>> shift) & mask`;
   *  - a long-indexed key row (`keyEncoding` LongField / IntField): the bare date, timestamp or
   *    decimal(p <= 18) key column;
   *  - a key row (bytes relations): a key expression that is a bare column of an exactly comparable type
   *    (no float / double, binary collation) gives that column: the 8-byte field for fixed-width types, the
   *    bytes for strings and binaries.
   *
   * The builder still checks every row against this ([[V2Stats]]).
   *
   * @param types types of the build columns
   */
  def keyColumns(key: Seq[Expression], types: Seq[DataType], keyEncoding: Byte): Array[KeyColumn] = {
    val n = types.length
    val result = new Array[KeyColumn](n)
    if (keyEncoding != CompactRelationState.NativeKey) {
      key.head match {
        case BoundReference(ordinal, dt, _) if ordinal < n && types(ordinal) == dt =>
          result(ordinal) = FromLong(0, if (keyEncoding == CompactRelationState.IntField) 32 else 64)
        case _ =>
      }
    } else if (key.length == 1 && key.head.dataType == LongType) {
      unpack(key.head).foreach { parts =>
        // shift of a part = total width of the fields after it
        var shift = 0
        parts.reverse.foreach { case (part, width) =>
          // the head keeps all its bits only if they fit above the packed fields
          val whole = width < 64 || part.bits + shift <= 64
          val sameType = part.ordinal < n && (types(part.ordinal) match {
            case t: IntegralType => t.defaultSize * 8 == part.bits
            case _ => false
          })
          if (whole && sameType && result(part.ordinal) == null && shift < 64) {
            result(part.ordinal) = FromLong(shift, part.bits)
          }
          shift += width
        }
      }
    } else {
      key.zipWithIndex.foreach {
        case (BoundReference(ordinal, dt, _), i)
            if ordinal < n && types(ordinal) == dt && exactKeyType(dt) && result(ordinal) == null =>
          if (UnsafeRow.isFixedLength(dt) && !dt.isInstanceOf[UserDefinedType[_]]) {
            result(ordinal) = FromKeyField(i, variable = false)
          } else if (dt.isInstanceOf[StringType] || dt == BinaryType) {
            result(ordinal) = FromKeyField(i, variable = true)
          }
        case _ =>
      }
    }
    result
  }

  /**
   * How the long key the index is built with can be read back from a stored build row, or None when the
   * key has to be stored. Recognized, and nothing else:
   *
   *  - what `HashJoin.rewriteKeyExpr` produces from bare integral columns (possibly under widening integral
   *    casts): one column cast to long, or several packed with shifts and masks. The key is recomputed from
   *    the columns exactly as those expressions compute it (sign extension of each column, mask of each
   *    packed field), so, unlike the key-only layout, it does not matter whether the packing is invertible;
   *  - a long-indexed key row (`keyEncoding` LongField / IntField): the key row is one bare date, timestamp or
   *    decimal(p <= 18) column, whose 8-byte field in the build row is the long (or holds the int) the index uses.
   *
   * Any other key expression (arithmetic, narrowing casts, functions) returns None. The fields of an
   * `UnsafeRow` are 8-byte words at fixed positions after the null bits, also in rows with variable-length
   * columns. Build rows with a null key column are never stored, so the fields read are never null.
   *
   * @param key bound key expressions of the broadcast mode
   * @param numFields number of columns of the build rows
   */
  def rowKey(key: Seq[Expression], numFields: Int, keyEncoding: Byte): Option[RowKey] = {
    val firstField = UnsafeRow.calculateBitSetWidthInBytes(numFields) / 8
    if (key.length != 1) {
      None
    } else if (keyEncoding != CompactRelationState.NativeKey) {
      key.head match {
        case BoundReference(ordinal, _, _) if ordinal < numFields =>
          val bits = if (keyEncoding == CompactRelationState.IntField) 32 else 64
          Some(new RowKey(Array(firstField + ordinal), Array(bits), Array(64)))
        case _ => None
      }
    } else if (key.head.dataType == LongType) {
      unpack(key.head).filter { parts =>
        parts.length <= RowKey.MAX_PARTS && parts.forall(_._1.ordinal < numFields)
      }.map { parts =>
        new RowKey(
          parts.map(p => firstField + p._1.ordinal).toArray,
          parts.map(_._1.bits).toArray,
          parts.map(_._2).toArray)
      }
    } else {
      None
    }
  }

  /**
   * Types whose key row can stand in for the value row: byte-stable (no non-binary collation) and no
   * float/double anywhere (join keys normalize -0.0 and NaN, the column value is not normalized).
   */
  private def exactKeyType(dt: DataType): Boolean = {
    SparkShims.instance.isBinaryStable(dt) && !dt.existsRecursively {
      case FloatType | DoubleType => true
      case _: UserDefinedType[_] => true
      case _ => false
    }
  }

  /**
   * @param key bound key expressions of the broadcast mode (the output of `HashJoin.rewriteKeyExpr`)
   * @param numFields number of columns of the build rows
   */
  def analyze(key: Seq[Expression], numFields: Int, keyOnlyEnabled: Boolean): ValueLayout = {
    if (!keyOnlyEnabled || numFields == 0) {
      Rows
    } else if (key.length == 1 && key.head.dataType == LongType) {
      longKeyOnly(key.head, numFields).getOrElse(Rows)
    } else if (key.length == numFields && key.zipWithIndex.forall {
        case (BoundReference(ordinal, dt, _), i) => ordinal == i && exactKeyType(dt)
        case _ => false
      }) {
      KeyOnlyBytes
    } else {
      Rows
    }
  }

  def write(layout: ValueLayout, out: DataOutput): Unit = layout match {
    case Rows => out.writeByte(0)
    case NoValues => out.writeByte(1)
    case KeyOnlyBytes => out.writeByte(2)
    case KeyOnlyLong(shifts, bits) =>
      out.writeByte(3)
      out.writeInt(shifts.length)
      shifts.foreach(s => out.writeByte(s))
      bits.foreach(b => out.writeByte(b))
    case EncodedRows(format) =>
      out.writeByte(4)
      format.write(out)
  }

  def read(in: DataInput): ValueLayout = in.readByte() match {
    case 0 => Rows
    case 1 => NoValues
    case 2 => KeyOnlyBytes
    case 3 =>
      val n = in.readInt()
      if (n < 0 || n > 64) throw new IOException(s"corrupt key-only layout: $n columns")
      val shifts = Array.fill(n)(in.readByte().toInt)
      val bits = Array.fill(n)(in.readByte().toInt)
      KeyOnlyLong(shifts, bits)
    case 4 => EncodedRows(V2Format.read(in))
    case other => throw new IOException(s"unknown value layout $other")
  }
}
