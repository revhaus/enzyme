/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.{DataInput, DataOutput, IOException}

import org.apache.spark.sql.catalyst.expressions.{Expression, UnsafeRow}
import org.apache.spark.sql.catalyst.types._
import org.apache.spark.sql.types.{DataType, UserDefinedType}
import org.apache.spark.unsafe.Platform

import io.github.revhaus.enzyme.core.RowTransform

/**
 * How one build column is produced by a v2 relation. `a` and `b` are the two
 * parameters of a kind.
 */
private[joins] object V2Kind {
  /** Rebuilt from the long key: `(key >>> a) & mask(b bits)`. Not stored. */
  final val KeyLong = 0
  /** The 8-byte field `a` of the stored key row (bytes relations). Not stored. */
  final val KeyFixed = 1
  /** The variable-length field `a` (string, binary) of the stored key row. Not stored. */
  final val KeyVar = 2
  /**
   * Frame of reference: `a` bytes (0..8) hold `value - base`; `b` is the size of the column value in bits (8,
   * 16, 32, 64). 0 bytes: every value is the base (a constant column, or a column that is always null).
   */
  final val For = 3
  /** The 4 raw bytes of a float. */
  final val Raw4 = 4
  /** The 8 raw bytes of a double. */
  final val Raw8 = 5
}

/**
 * The v2 value format of one relation: every stored value column is fixed-width. Chosen on the driver, per
 * relation: the columns from the build schema and the key, the encodings from statistics of the rows, and
 * shipped in the header of the serialized relation.
 *
 * A record is `recordBytes` bytes, padded to whole 8-byte words (so arena positions stay 32-bit word
 * positions):
 *
 * {{{
 *   [null bitmap: one bit per stored column that has a null in this relation, in column order]
 *   [stored columns in column order, byte-packed:
 *      For  : `a` bytes of (value - base), little-endian; 0 bytes for a constant column
 *      Raw4 : 4 bytes, Raw8 : 8 bytes (the bits of the float / double as they are in the row)]
 * }}}
 *
 * Columns that are rebuilt from the key take no bytes. A null value has its bit set and zero bytes.
 * Decoding rebuilds the stock `UnsafeRow` byte for byte: null bits, the 8-byte slot of every column (narrow
 * values zero-extended, as `UnsafeRowWriter` writes them), and the bytes of variable-length key columns
 * behind the slots, in column order.
 *
 * @param kinds per build column, a [[V2Kind]]
 * @param nullBit per column: its bit in the null bitmap of the record, or -1 when it is never null
 * @param offset per stored column: byte offset inside the record
 * @param base per `For` column: the frame of reference
 * @param keyBitsetBytes bytes relations: size of the null-bit words of the key row, which are not stored
 *                       with the key (offsets of variable-length key fields count from the key row start)
 * @param maxVarBytes largest total of the padded variable-length parts of one row
 */
private[joins] final class V2Format(
    val kinds: Array[Byte],
    val a: Array[Int],
    val b: Array[Int],
    val nullBit: Array[Int],
    val offset: Array[Int],
    val base: Array[Long],
    val recordBytes: Int,
    val keyBitsetBytes: Int,
    val maxVarBytes: Int) {

  val numFields: Int = kinds.length
  val bitsetBytes: Int = UnsafeRow.calculateBitSetWidthInBytes(numFields)
  /** Size of the null bits and the slots of a decoded row. */
  val fixedBytes: Int = bitsetBytes + 8 * numFields
  val recordWords: Int = (recordBytes + 7) >>> 3
  val hasVar: Boolean = kinds.contains(V2Kind.KeyVar.toByte)
  val maxRowBytes: Int = fixedBytes + maxVarBytes

  def stored(f: Int): Boolean = kinds(f) >= V2Kind.For

  /**
   * Heap bytes of the format: this object and its six arrays (16-byte array headers, as the core counts its
   * arrays). A part of what a relation keeps and ships, shared by its copies; next to a small relation with
   * many columns it is most of the relation. The decoder signature, built when the first decoder is asked
   * for, is not counted.
   */
  def sizeInBytes: Long = {
    def array(elementBytes: Int): Long = (16L + elementBytes.toLong * numFields + 7) & ~7L
    V2Format.ObjectBytes + array(1) + 4 * array(4) + array(8)
  }

  /**
   * Everything the decode code depends on, without the frames of reference and the buffer size: relations
   * with the same signature share one generated decoder class.
   */
  lazy val signature: String = signatureText

  /**
   * The signature without keeping it: the driver's build asks for it (the generated encoder) and the relation
   * it ships must not hold one more string (its size is checked against JOL).
   */
  def signatureText: String = {
    val s = new StringBuilder(s"v2;$numFields;$keyBitsetBytes;$recordBytes")
    var f = 0
    while (f < numFields) {
      s.append(';').append(kinds(f)).append(',').append(a(f)).append(',').append(b(f)).append(',')
        .append(nullBit(f)).append(',').append(offset(f))
      f += 1
    }
    s.toString
  }

  def write(out: DataOutput): Unit = {
    out.writeInt(numFields)
    out.writeInt(recordBytes)
    out.writeInt(keyBitsetBytes)
    out.writeInt(maxVarBytes)
    var f = 0
    while (f < numFields) {
      out.writeByte(kinds(f))
      out.writeInt(a(f))
      out.writeInt(b(f))
      out.writeInt(nullBit(f))
      out.writeInt(offset(f))
      out.writeLong(base(f))
      f += 1
    }
  }

  override def equals(other: Any): Boolean = other match {
    case o: V2Format =>
      signature == o.signature && base.sameElements(o.base) && maxVarBytes == o.maxVarBytes
    case _ => false
  }

  override def hashCode(): Int = signature.hashCode * 31 + java.util.Arrays.hashCode(base)

  override def toString: String = {
    val columns = (0 until numFields).map { f =>
      val nulls = if (nullBit(f) >= 0) "?" else ""
      kinds(f).toInt match {
        case V2Kind.KeyLong => s"key>>${a(f)}:${b(f)}"
        case V2Kind.KeyFixed => s"key[${a(f)}]"
        case V2Kind.KeyVar => s"keyvar[${a(f)}]"
        case V2Kind.For => s"for${a(f)}/${b(f)}$nulls"
        case V2Kind.Raw4 => s"raw4$nulls"
        case _ => s"raw8$nulls"
      }
    }
    s"v2(record=$recordBytes B: ${columns.mkString(" ")})"
  }
}

private[joins] object V2Format {
  /** The object itself: header, six array references, the signature reference, eight ints, two flags. */
  private val ObjectBytes = 80L

  def read(in: DataInput): V2Format = {
    val n = in.readInt()
    if (n < 0 || n > (1 << 20)) throw new IOException(s"corrupt v2 format: $n columns")
    val recordBytes = in.readInt()
    val keyBitsetBytes = in.readInt()
    val maxVarBytes = in.readInt()
    val kinds = new Array[Byte](n)
    val a = new Array[Int](n)
    val b = new Array[Int](n)
    val nullBit = new Array[Int](n)
    val offset = new Array[Int](n)
    val base = new Array[Long](n)
    var f = 0
    while (f < n) {
      kinds(f) = in.readByte()
      a(f) = in.readInt()
      b(f) = in.readInt()
      nullBit(f) = in.readInt()
      offset(f) = in.readInt()
      base(f) = in.readLong()
      val k = kinds(f).toInt
      val storedEnd = k match {
        case V2Kind.For => offset(f) + a(f)
        case V2Kind.Raw4 => offset(f) + 4
        case V2Kind.Raw8 => offset(f) + 8
        case _ => 0
      }
      val ok = k >= V2Kind.KeyLong && k <= V2Kind.Raw8 && offset(f) >= 0 && storedEnd <= recordBytes &&
        nullBit(f) < 8 * recordBytes && (k != V2Kind.For || (a(f) >= 0 && a(f) <= 8))
      if (!ok) throw new IOException(s"corrupt v2 format: column $f")
      f += 1
    }
    if (recordBytes < 0 || keyBitsetBytes < 0 || maxVarBytes < 0) throw new IOException("corrupt v2 format")
    new V2Format(kinds, a, b, nullBit, offset, base, recordBytes, keyBitsetBytes, maxVarBytes)
  }
}

/**
 * The part of a v2 format that follows from the schema and the key alone: which columns are rebuilt from the
 * key and how the others would be stored. [[V2Stats]] turns it into a [[V2Format]] from the rows.
 */
private[joins] final class V2Plan(
    val kinds: Array[Byte],
    val a: Array[Int],
    val b: Array[Int],
    val keyBitsetBytes: Int)

private[joins] object V2Plan {

  /** How a stored column of this type is encoded, or None when the type is not fixed-width. */
  private def storedKind(dt: DataType): Option[(Int, Int)] = dt match {
    case _: UserDefinedType[_] => None
    case _ if !UnsafeRow.isFixedLength(dt) => None
    case _ =>
      PhysicalDataType(dt) match {
        case _: PhysicalBooleanType | _: PhysicalByteType => Some((V2Kind.For, 8))
        case _: PhysicalShortType => Some((V2Kind.For, 16))
        case _: PhysicalIntegerType => Some((V2Kind.For, 32))
        case _: PhysicalLongType => Some((V2Kind.For, 64))
        case _: PhysicalDecimalType => Some((V2Kind.For, 64))
        case _: PhysicalFloatType => Some((V2Kind.Raw4, 0))
        case _: PhysicalDoubleType => Some((V2Kind.Raw8, 0))
        // always null: a frame of reference without values takes no bytes
        case _: PhysicalNullType => Some((V2Kind.For, 64))
        case _ => None
      }
  }

  /**
   * The eligibility rule: look only at the value columns that are stored, i.e. not rebuilt
   * from the key (the key-only rules, [[ValueLayout.keyColumns]]); all of them must be fixed-width
   * (`UnsafeRow.isFixedLength`). The key type does not matter. Returns null when the rule does not hold.
   *
   * @param types the types of the build columns
   * @param fromKey false: no column is rebuilt from the key (`spark.enzyme.broadcast.keyOnly.enabled` = false)
   */
  def analyze(
      key: Seq[Expression],
      types: Seq[DataType],
      keyEncoding: Byte,
      indexByLong: Boolean,
      fromKey: Boolean): V2Plan = {
    val n = types.length
    val sources =
      if (fromKey) ValueLayout.keyColumns(key, types, keyEncoding) else new Array[ValueLayout.KeyColumn](n)
    val kinds = new Array[Byte](n)
    val a = new Array[Int](n)
    val b = new Array[Int](n)
    var f = 0
    while (f < n) {
      sources(f) match {
        case ValueLayout.FromLong(shift, bits) =>
          kinds(f) = V2Kind.KeyLong.toByte
          a(f) = shift
          b(f) = bits
        case ValueLayout.FromKeyField(field, variable) =>
          kinds(f) = (if (variable) V2Kind.KeyVar else V2Kind.KeyFixed).toByte
          a(f) = field
        case _ =>
          storedKind(types(f)) match {
            case Some((kind, bits)) =>
              kinds(f) = kind.toByte
              b(f) = bits
            case None => return null
          }
      }
      f += 1
    }
    val keyBitsetBytes = if (indexByLong) 0 else UnsafeRow.calculateBitSetWidthInBytes(key.length)
    new V2Plan(kinds, a, b, keyBitsetBytes)
  }
}

/**
 * Statistics of the build rows for a [[V2Plan]], gathered while the rows are appended: minimum and maximum of
 * every frame-of-reference column, which columns have nulls, the largest variable-length part.
 *
 * It also checks, for every row, that decoding will give back exactly its bytes: the row is laid out the way
 * `UnsafeRowWriter` lays rows out (unused null bits zero, narrow values zero-extended in their slots, null
 * slots zero, variable-length data in column order without gaps, zero padding) and every key column holds
 * what the key gives. Rows built by Spark's projections are; one row that is not makes `canonical` false and
 * the relation keeps the v1 layout.
 */
private[joins] final class V2Stats(plan: V2Plan, codegen: V2BuildCodegenSettings = V2BuildCodegenSettings.Off) {
  private[this] val kinds = plan.kinds
  private[this] val a = plan.a
  private[this] val b = plan.b
  private[this] val n = kinds.length
  private[this] val bitsetBytes = UnsafeRow.calculateBitSetWidthInBytes(n)
  private[this] val fixedBytes = bitsetBytes + 8 * n
  private[this] val keyBitsetBytes = plan.keyBitsetBytes
  private[this] val min = Array.fill(n)(Long.MaxValue)
  private[this] val max = Array.fill(n)(Long.MinValue)
  private[this] val hasNull = new Array[Boolean](n)
  private[this] var maxVar = 0
  private[this] var rows = 0L
  /** Mask of the bits of the last null-bit word that belong to no column. */
  private[this] val unusedNullBits: Long = if ((n & 63) == 0) 0L else -1L << (n & 63)

  /** False once a row was seen that would not decode to its own bytes: observing further rows is useless. */
  var canonical = true

  // the common row in generated code, once it is compiled
  private[this] var fast: V2StatsObserver = _
  private[this] var pending: java.util.concurrent.CompletableFuture[
    org.apache.spark.sql.catalyst.expressions.codegen.GeneratedClass] = _
  /** Rows at which the generated observer is looked up (or its compile started) next. */
  private[this] var nextCheck: Long =
    if (codegen.off) Long.MaxValue else 0L

  private def checkCodegen(): Unit = {
    try {
      if (pending == null) {
        // a cached class is used from the first row; a compile is started from minRows rows on
        pending = V2BuildCodegen.statsClass(plan, start = rows >= codegen.minRows)
      }
      val clazz = if (pending == null) null else V2BuildCodegen.ready(pending)
      if (clazz != null) {
        val observer = V2BuildCodegen.newObserver(clazz)
        observer.load(min, max)
        fast = observer
        V2BuildCodegen.stats.count("observer")
        nextCheck = Long.MaxValue
      } else if (pending != null && pending.isCompletedExceptionally) {
        nextCheck = Long.MaxValue
      } else {
        nextCheck = if (pending == null) math.max(rows + 1024, codegen.minRows) else rows + 1024
      }
    } catch {
      case scala.util.control.NonFatal(_) => nextCheck = Long.MaxValue
    }
  }

  /** Tests only: the generated observer took over. */
  private[joins] def generated: Boolean = fast != null

  // The common row: no null in it, no variable-length key column. Its columns by kind, for loops without
  // a branch per column (a wide build side spends most of its build time here otherwise).
  private[this] val forFields: Array[Int] = (0 until n).filter(kinds(_) == V2Kind.For).toArray
  private[this] val forShifts: Array[Int] = forFields.map(f => 64 - b(f))
  private[this] val forMasks: Array[Long] = forFields.map(f => if (b(f) >= 64) -1L else (1L << b(f)) - 1)
  private[this] val raw4Fields: Array[Int] = (0 until n).filter(kinds(_) == V2Kind.Raw4).toArray
  private[this] val keyLongFields: Array[Int] = (0 until n).filter(kinds(_) == V2Kind.KeyLong).toArray
  private[this] val keyFixedFields: Array[Int] = (0 until n).filter(kinds(_) == V2Kind.KeyFixed).toArray
  private[this] val hasKeyVar: Boolean = kinds.contains(V2Kind.KeyVar.toByte)
  private[this] val bitsetWords = bitsetBytes >>> 3

  /**
   * @param key the long key of the row (relations indexed by a long)
   * @param keyRow the key row (bytes relations), else null
   */
  def observe(row: UnsafeRow, key: Long, keyRow: UnsafeRow): Unit = {
    val base = row.getBaseObject
    val off = row.getBaseOffset
    val size = row.getSizeInBytes
    if (fast ne null) {
      val handled =
        if (keyRow eq null) fast.observe(base, off, size, key, null, 0L)
        else fast.observe(base, off, size, key, keyRow.getBaseObject, keyRow.getBaseOffset + keyBitsetBytes)
      if (handled) {
        rows += 1
        return
      }
    } else if (rows >= nextCheck) {
      checkCodegen()
    }
    if (!hasKeyVar && size == fixedBytes) {
      var nullBits = 0L
      var w = 0
      while (w < bitsetWords) {
        nullBits |= Platform.getLong(base, off + 8L * w)
        w += 1
      }
      if (nullBits == 0L) {
        // `bad` collects every bit in which a slot differs from its canonical form
        val slots = off + bitsetBytes
        var bad = 0L
        var j = 0
        while (j < forFields.length) {
          val f = forFields(j)
          val slot = Platform.getLong(base, slots + 8L * f)
          val shift = forShifts(j)
          val v = (slot << shift) >> shift
          bad |= (v & forMasks(j)) ^ slot
          min(f) = math.min(min(f), v)
          max(f) = math.max(max(f), v)
          j += 1
        }
        j = 0
        while (j < raw4Fields.length) {
          bad |= Platform.getLong(base, slots + 8L * raw4Fields(j)) >>> 32
          j += 1
        }
        j = 0
        while (j < keyLongFields.length) {
          val f = keyLongFields(j)
          val bits = b(f)
          val mask = if (bits == 64) -1L else (1L << bits) - 1
          bad |= Platform.getLong(base, slots + 8L * f) ^ ((key >>> a(f)) & mask)
          j += 1
        }
        if (keyFixedFields.length > 0) {
          val keyBase = keyRow.getBaseObject
          val keySlots = keyRow.getBaseOffset + keyBitsetBytes
          j = 0
          while (j < keyFixedFields.length) {
            val f = keyFixedFields(j)
            bad |= Platform.getLong(base, slots + 8L * f) ^ Platform.getLong(keyBase, keySlots + 8L * a(f))
            j += 1
          }
        }
        rows += 1
        if (bad != 0L) canonical = false
        return
      }
    }
    var ok = size >= fixedBytes
    if (ok && n > 0 && (Platform.getLong(base, off + bitsetBytes - 8) & unusedNullBits) != 0) ok = false
    var cursor = fixedBytes
    var f = 0
    while (ok && f < n) {
      val slot = Platform.getLong(base, off + bitsetBytes + 8L * f)
      val isNull = (Platform.getLong(base, off + ((f >> 6) << 3)) & (1L << (f & 63))) != 0
      (kinds(f).toInt: @scala.annotation.switch) match {
        case V2Kind.For =>
          if (isNull) {
            hasNull(f) = true
            if (slot != 0) ok = false
          } else {
            val bits = b(f)
            val shift = 64 - bits
            val v = (slot << shift) >> shift
            if (bits < 64 && (slot >>> bits) != 0) ok = false
            if (v < min(f)) min(f) = v
            if (v > max(f)) max(f) = v
          }
        case V2Kind.Raw4 =>
          if (isNull) {
            hasNull(f) = true
            if (slot != 0) ok = false
          } else if ((slot >>> 32) != 0) {
            ok = false
          }
        case V2Kind.Raw8 =>
          if (isNull) {
            hasNull(f) = true
            if (slot != 0) ok = false
          }
        case V2Kind.KeyLong =>
          val bits = b(f)
          val mask = if (bits == 64) -1L else (1L << bits) - 1
          if (isNull || slot != ((key >>> a(f)) & mask)) ok = false
        case V2Kind.KeyFixed =>
          val keyWord = Platform.getLong(keyRow.getBaseObject, keyRow.getBaseOffset + keyBitsetBytes + 8L * a(f))
          if (isNull || slot != keyWord) ok = false
        case _ => // KeyVar
          val keyBase = keyRow.getBaseObject
          val keyOff = keyRow.getBaseOffset
          val keyWord = Platform.getLong(keyBase, keyOff + keyBitsetBytes + 8L * a(f))
          val length = keyWord.toInt
          val padded = (length + 7) & ~7
          if (isNull || slot != ((cursor.toLong << 32) | length) || cursor + padded > size) {
            ok = false
          } else {
            var i = 0
            val from = keyOff + (keyWord >>> 32)
            val to = off + cursor
            while (i < length && Platform.getByte(keyBase, from + i) == Platform.getByte(base, to + i)) i += 1
            if (i < length) ok = false
            i = length
            while (i < padded && Platform.getByte(base, to + i) == 0) i += 1
            if (i < padded) ok = false
            cursor += padded
          }
      }
      f += 1
    }
    if (cursor != size) ok = false
    if (cursor - fixedBytes > maxVar) maxVar = cursor - fixedBytes
    rows += 1
    if (!ok) canonical = false
  }

  /** The format for the rows seen, or None: no rows, or a row that would not decode to its own bytes. */
  def format(): Option[V2Format] = {
    if (fast ne null) {
      fast.store(min, max)
      if (fast.bad) canonical = false
      if (fast.maxVar > maxVar) maxVar = fast.maxVar
      fast = null
    }
    if (!canonical || rows == 0) return None
    val nullBit = Array.fill(n)(-1)
    val offset = new Array[Int](n)
    val base = new Array[Long](n)
    val width = new Array[Int](n)
    var nulls = 0
    var f = 0
    while (f < n) {
      if (kinds(f) >= V2Kind.For && hasNull(f)) {
        nullBit(f) = nulls
        nulls += 1
      }
      f += 1
    }
    var cursor = (nulls + 7) >>> 3
    f = 0
    while (f < n) {
      kinds(f).toInt match {
        case V2Kind.For =>
          if (min(f) <= max(f)) {
            // as an unsigned number: a range that overflows a long needs all 8 bytes
            val range = max(f) - min(f)
            width(f) = (64 - java.lang.Long.numberOfLeadingZeros(range) + 7) >>> 3
            base(f) = min(f)
          }
          offset(f) = cursor
          cursor += width(f)
        case V2Kind.Raw4 =>
          offset(f) = cursor
          cursor += 4
        case V2Kind.Raw8 =>
          offset(f) = cursor
          cursor += 8
        case _ =>
      }
      f += 1
    }
    val aa = a.clone()
    f = 0
    while (f < n) {
      if (kinds(f) == V2Kind.For) aa(f) = width(f)
      f += 1
    }
    Some(new V2Format(kinds.clone(), aa, b.clone(), nullBit, offset, base, cursor, keyBitsetBytes, maxVar))
  }
}

/** Writes the record of a row; the driver-side half of [[V2Decoder]]. Applied by the core's rewrite pass. */
private[joins] final class V2Encoder(format: V2Format) extends RowTransform {
  private[this] val n = format.numFields
  private[this] val bitsetWords = format.bitsetBytes >>> 3
  private[this] val storedFields: Array[Int] = (0 until n).filter(format.stored).toArray
  private[this] val kinds = format.kinds
  private[this] val widths: Array[Int] = Array.tabulate(n) { f =>
    kinds(f).toInt match {
      case V2Kind.For => format.a(f)
      case V2Kind.Raw4 => 4
      case V2Kind.Raw8 => 8
      case _ => 0
    }
  }
  private[this] val shifts: Array[Int] =
    Array.tabulate(n)(f => if (kinds(f) == V2Kind.For) 64 - format.b(f) else 0)
  private[this] val offsets = format.offset
  private[this] val nullBits = format.nullBit
  private[this] val bases = format.base

  /** Rows with variable-length key columns differ in size; all others are the fixed part exactly. */
  override def rowBytes(): Int = if (format.hasVar) -1 else format.fixedBytes

  override def words(): Int = format.recordWords

  // rows without a null: the columns that take bytes, with where their bytes go
  private[this] val packFields: Array[Int] = storedFields.filter(widths(_) > 0)
  private[this] val packShift: Array[Int] = packFields.map(shifts(_))
  private[this] val packBase: Array[Long] = packFields.map(bases(_))
  private[this] val packMask: Array[Long] = packFields.map(f => if (widths(f) >= 8) -1L else (1L << (8 * widths(f))) - 1)
  private[this] val packWord: Array[Int] = packFields.map(f => offsets(f) >> 3)
  private[this] val packAt: Array[Int] = packFields.map(f => (offsets(f) & 7) << 3)
  private[this] val packSpill: Array[Boolean] = packFields.map(f => ((offsets(f) & 7) << 3) + 8 * widths(f) > 64)

  override def apply(src: Array[Long], srcIndex: Int, dst: Array[Long], dstIndex: Int): Unit = {
    var anyNull = 0L
    var w = 0
    while (w < bitsetWords) {
      anyNull |= src(srcIndex + w)
      w += 1
    }
    if (anyNull == 0L) {
      val slots = srcIndex + bitsetWords
      var i = 0
      while (i < packFields.length) {
        val shift = packShift(i)
        val d = (((src(slots + packFields(i)) << shift) >> shift) - packBase(i)) & packMask(i)
        val word = dstIndex + packWord(i)
        val at = packAt(i)
        dst(word) |= d << at
        if (packSpill(i)) dst(word + 1) |= d >>> (64 - at)
        i += 1
      }
      return
    }
    var j = 0
    while (j < storedFields.length) {
      val f = storedFields(j)
      if (((src(srcIndex + (f >> 6)) >>> (f & 63)) & 1L) != 0) {
        val bit = nullBits(f)
        dst(dstIndex + (bit >> 6)) |= 1L << (bit & 63)
      } else {
        val w = widths(f)
        if (w > 0) {
          val slot = src(srcIndex + bitsetWords + f)
          val shift = shifts(f)
          var d = ((slot << shift) >> shift) - bases(f)
          if (w < 8) d &= (1L << (8 * w)) - 1
          val o = offsets(f)
          val word = dstIndex + (o >> 3)
          val at = (o & 7) << 3
          dst(word) |= d << at
          if (at + 8 * w > 64) dst(word + 1) |= d >>> (64 - at)
        }
      }
      j += 1
    }
  }
}
