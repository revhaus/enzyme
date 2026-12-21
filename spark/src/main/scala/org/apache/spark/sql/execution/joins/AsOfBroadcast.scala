/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.{DataInput, DataOutput, IOException, ObjectInput, ObjectOutput}

import com.esotericsoftware.kryo.{Kryo, KryoSerializable}
import com.esotericsoftware.kryo.io.{Input, KryoDataInput, KryoDataOutput, Output}

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression, GenericInternalRow, JoinedRow,
  RowOrdering, SortOrder, UnsafeProjection, UnsafeRow, XXH64}
import org.apache.spark.sql.catalyst.plans.logical.AsOfJoin
import org.apache.spark.sql.catalyst.plans.physical.BroadcastMode
import org.apache.spark.sql.types.{ByteType, DataType, DateType, DecimalType, Decimal, IntegerType, LongType,
  ShortType, TimestampNTZType, TimestampType}
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.util.{KnownSizeEstimation, Utils}

import io.github.revhaus.enzyme.core.RunOrder

/** What the `asof` feature needs from the version shims ([[SparkShims]] is private to this package). */
private[sql] object AsOfShims {
  def isDataFrameAsOfJoin(join: AsOfJoin): Boolean = SparkShims.instance.isDataFrameAsOfJoin(join)
}

/**
 * The as-of value of a row as a long whose order is the order of the type: integral types, dates and
 * timestamps as they are, decimals of precision <= 18 as their unscaled value (one scale on both sides).
 */
private[sql] object AsOfLong {
  def supported(dt: DataType): Boolean = dt match {
    case ByteType | ShortType | IntegerType | LongType | DateType | TimestampType | TimestampNTZType => true
    case d: DecimalType => d.precision <= Decimal.MAX_LONG_DIGITS
    case _ => false
  }

  /** Reads column `ordinal` (not NULL) of a row. */
  def reader(dt: DataType, ordinal: Int): InternalRow => Long = dt match {
    case ByteType => _.getByte(ordinal).toLong
    case ShortType => _.getShort(ordinal).toLong
    case IntegerType | DateType => _.getInt(ordinal).toLong
    case LongType | TimestampType | TimestampNTZType => _.getLong(ordinal)
    case d: DecimalType if d.precision <= Decimal.MAX_LONG_DIGITS =>
      row => row.getDecimal(ordinal, d.precision, d.scale).toUnscaledLong
    case other => throw new IllegalArgumentException(s"no long form of ${other.simpleString}")
  }
}

/**
 * The broadcast mode of the broadcast as-of join: `transform` turns the rows of
 * the right side into an [[AsOfRelation]] on the driver. The exchange is Spark's own `BroadcastExchangeExec`
 * with this mode, so adaptive execution and exchange reuse treat it like any broadcast; two exchanges are
 * the same exchange when child and mode are equal, and the mode is a case class over what decides the
 * relation (keys, as-of column, tie rule). It is deliberately NOT equal to a hash-join mode over the same
 * keys: the broadcast value is a different object.
 *
 * @param keys the equality keys bound to the right side's output; empty: one run for the whole side
 * @param asOf the as-of expression bound to the right side's output
 * @param tieOrder secondary order among rows with equal (keys, as-of), bound to the right side's output
 * @param tiesLast which row of such a run is kept (the join can only ever return that one)
 * @param outputTypes the types of the right side's columns
 * @param buildConf snapshot of the 0.1 build settings (`spark.enzyme.broadcast.*`) for the key index; taken
 *                  on the driver at planning time, not part of the equality
 */
private[sql] case class AsOfBroadcastMode(
    keys: Seq[Expression],
    asOf: Expression,
    tieOrder: Seq[SortOrder],
    tiesLast: Boolean,
    outputTypes: Seq[DataType])(
    @transient private[joins] val buildConf: CompactBuildConf = null) extends BroadcastMode with Logging {

  @transient @volatile private var report: AsOfBuildReport = _

  /** The report of the last build of this mode (driver), None before the broadcast has run. */
  private[sql] def lastReport: Option[AsOfBuildReport] = Option(report)

  override def transform(rows: Array[InternalRow]): AsOfHashedRelation =
    transform(rows.iterator, Some(rows.length.toLong))

  override def transform(rows: Iterator[InternalRow], sizeHint: Option[Long]): AsOfHashedRelation =
    CompactMemory.guard {
      val start = System.nanoTime()
      var directory: CompactBuildReport = null
      val relation = AsOfRelationBuilder.build(rows, this, if (buildConf == null) CompactBuildConf() else buildConf,
        r => directory = r)
      val r = AsOfBuildReport(relation, Option(directory), System.nanoTime() - start)
      report = r
      logInfo(s"enzyme asof: build of a broadcast as-of join: ${r.lines.mkString("; ")}")
      new AsOfHashedRelation(relation)
    }

  override lazy val canonicalized: AsOfBroadcastMode =
    AsOfBroadcastMode(keys.map(_.canonicalized), asOf.canonicalized,
      tieOrder.map(_.canonicalized.asInstanceOf[SortOrder]), tiesLast, outputTypes)(buildConf)
}

/**
 * What one build of an as-of relation produced, for EXPLAIN and the driver log.
 *
 * @param directory the report of the key directory's build (a relation of the broadcast feature)
 */
private[sql] final case class AsOfBuildReport(
    inputRows: Long,
    entries: Int,
    keys: Long,
    keyed: Boolean,
    values: String,
    asOfRead: String,
    directory: Option[CompactBuildReport],
    sizeBytes: Long,
    entryBytes: Long,
    buildNanos: Long) {

  def lines: Seq[String] = {
    val dir = directory match {
      case Some(d) if d.isCompact => s"directory: ${d.index} index, key ${d.key}, ${size(d.sizeBytes)}"
      case Some(d) if d.isFallback => s"directory: Spark's built-in relation (${d.reason}), ${size(d.sizeBytes)}"
      case Some(d) => s"directory: ${d.outcome}"
      case None if keyed => "directory: none"
      case None => "no equality key: one run"
    }
    Seq(s"as-of relation: $entries entries of $inputRows right rows" +
      (if (keyed) s" on $keys keys" else "") + s", values $values, as-of value read from $asOfRead",
      s"size ${size(sizeBytes)} (entries ${size(entryBytes)}); $dir; built in ${buildNanos / 1000000} ms")
  }

  private def size(bytes: Long): String = if (bytes < 0) "unknown" else Utils.bytesToString(bytes)
}

private[sql] object AsOfBuildReport {
  def apply(r: AsOfRelation, directory: Option[CompactBuildReport], buildNanos: Long): AsOfBuildReport =
    AsOfBuildReport(r.numInputRows, r.numEntries, r.numKeys, r.keyMode != AsOfRelation.NoKey,
      if (r.encoded) "v2 records" else "rows",
      r.asOfSource match {
        case AsOfRelation.FromRecord => "the record"
        case AsOfRelation.FromRow => "the row"
        case _ => "an array (the as-of expression is not a column)"
      },
      directory, r.estimatedSize, r.entryBytes, buildNanos)
}

private[sql] object AsOfBroadcastMode {
  /** The mode with a snapshot of the session's 0.1 build settings (driver, planning time). */
  def create(keys: Seq[Expression], asOf: Expression, tieOrder: Seq[SortOrder], tiesLast: Boolean,
      outputTypes: Seq[DataType], conf: org.apache.spark.sql.internal.SQLConf): AsOfBroadcastMode =
    AsOfBroadcastMode(keys, asOf, tieOrder, tiesLast, outputTypes)(CompactConf.snapshot(conf))
}


/** Append-only store of 8-byte-aligned rows in `long[]` chunks; a position is (chunk << 32 | word). */
private[joins] final class WordChunks(chunkWords: Int = 1 << 19) {
  private var chunks = new Array[Array[Long]](4)
  private var count = 0
  private var used = 0

  /** Copies `bytes` (a multiple of 8) from `base` / `offset`; returns the position of the first word. */
  def append(base: AnyRef, offset: Long, bytes: Int): Long = {
    val words = bytes >>> 3
    if (count == 0 || used + words > chunks(count - 1).length) {
      if (count == chunks.length) chunks = java.util.Arrays.copyOf(chunks, count * 2)
      chunks(count) = new Array[Long](math.max(chunkWords, words))
      count += 1
      used = 0
    }
    Platform.copyMemory(base, offset, chunks(count - 1), Platform.LONG_ARRAY_OFFSET + 8L * used, bytes)
    val position = ((count - 1).toLong << 32) | used
    used += words
    position
  }

  def chunk(position: Long): Array[Long] = chunks((position >>> 32).toInt)
  def word(position: Long): Int = (position & 0xFFFFFFFFL).toInt
  def offset(position: Long): Long = Platform.LONG_ARRAY_OFFSET + 8L * word(position)
  def point(row: UnsafeRow, position: Long, bytes: Int): Unit = row.pointTo(chunk(position), offset(position), bytes)
}

/**
 * The broadcast value of the broadcast as-of join. It holds the right rows that can ever be returned: one per
 * distinct (keys, as-of value), the tie rule's winner; no NULL key, no NULL as-of value. They are *entries*
 * `0 .. numEntries - 1` in (key, as-of value) order: one contiguous run per key, ascending by as-of value.
 *
 * Storage of the entries (`chunks`), in the value formats of the compact hash relations:
 *  - **v2 records** (`format` set; every stored column fixed-width): entry i is the record at word
 *    `(i & entryMask) * recordWords` of chunk `i >>> entryShift`. Columns that the key gives back are not
 *    stored (the probe passes the key it looked up), the others are packed by frame of reference
 *    ([[V2Format]]); a hit decodes the record into the row.
 *  - **rows** (`format` null): the `UnsafeRow` bytes, back to back. When every row has the same size
 *    (`rowWords`), entry i is at word `(i & entryMask) * rowWords` of chunk `i >>> entryShift`, as a record;
 *    otherwise entry i starts at the 32-bit word position
 *    `positions(i)` (chunk `<< wordShift` | word, unsigned) and ends where the next entry of its chunk starts, or at the
 *    end of the chunk.
 * The as-of value of entry i, searched by a binary search, is read where it is stored: from the record field
 * or the row slot of the as-of column when the as-of expression is a column of the right side
 * (`asOfSource`), else from `asOfValues`.
 *
 * `directory` maps a key to the run (first entry, number of entries): a hashed relation with unique keys
 * built by the compact relation builder ([[CompactRelationBuilder]]: dense table or perfect hash, long or bytes
 * keys, with every fallback it has) over rows (key columns, start, length). Null when the join has no
 * equality key: then all entries are one run.
 *
 * The broadcast instance is immutable; a task probes its own [[asReadOnlyCopy]].
 */
private[sql] final class AsOfRelation private[joins] (
    private[joins] val directory: HashedRelation,
    private[joins] val keyMode: Byte,
    private[joins] val keySkip: Int,
    val numFields: Int,
    val numEntries: Int,
    private[joins] val chunks: Array[Array[Long]],
    private[joins] val format: V2Format,
    private[joins] val v2Codegen: Boolean,
    private[joins] val entryShift: Int,
    private[joins] val rowWords: Int,
    private[joins] val wordShift: Int,
    private[joins] val positions: Array[Int],
    private[joins] val asOfSource: Byte,
    private[joins] val asOfField: Int,
    private[joins] val asOfSlotBytes: Int,
    private[joins] val asOfValues: Array[Long],
    val numInputRows: Long,
    val numKeys: Long) extends KnownSizeEstimation {

  import AsOfRelation._

  /** The decoder of the records (one per deserialized relation, shared by its copies), or null. */
  @transient private[joins] lazy val decoder: V2Decoder =
    if (format == null) null else V2Decoders.create(format, v2Codegen)

  override def estimatedSize: Long = {
    def array(elementBytes: Int, n: Long): Long = (16L + elementBytes * n + 7) & ~7L
    var s = (if (directory == null) 0L else directory.estimatedSize) + array(8, chunks.length)
    chunks.foreach(c => s += array(8, c.length))
    if (positions != null) s += array(4, positions.length)
    if (asOfValues != null) s += array(8, asOfValues.length)
    if (format != null) s += format.sizeInBytes
    s
  }

  /** Bytes of the stored entries alone (records or rows), without the directory. */
  def entryBytes: Long = chunks.map(8L * _.length).sum

  /** Whether the entries are v2 records. */
  def encoded: Boolean = format != null

  def asReadOnlyCopy(): AsOfRelation#Probe = new Probe(if (directory == null) null else directory.asReadOnlyCopy())

  /** A task's view: owns its result row, its decode buffer and the run found last. Not thread safe. */
  final class Probe(dir: HashedRelation) {
    private[this] val row = new UnsafeRow(numFields)
    private[this] val dec: V2Decoder = decoder
    private[this] val decoded: Array[Long] =
      if (format == null) null else new Array[Long](((format.maxRowBytes + 7) >>> 3) + 1)
    // words of an entry when all have one size (v2 records, or rows of one size), else 0
    private[this] val recordWords = if (format == null) rowWords else format.recordWords
    private[this] val entryMask = (1 << entryShift) - 1
    private[this] val wordMask = (1L << wordShift) - 1
    // the as-of field of a record: word, bit position, width, frame of reference
    private[this] val fieldWord = if (asOfSource == FromRecord) format.offset(asOfField) >> 3 else 0
    private[this] val fieldAt = if (asOfSource == FromRecord) (format.offset(asOfField) & 7) << 3 else 0
    private[this] val fieldBytes = if (asOfSource == FromRecord) format.a(asOfField) else 0
    private[this] val fieldMask = if (fieldBytes >= 8) -1L else (1L << (8 * fieldBytes)) - 1
    private[this] val fieldBase = if (asOfSource == FromRecord) format.base(asOfField) else 0L
    // the as-of slot of a row: its byte offset from the row start
    private[this] val slotOffset = 8L * ((numFields + 63) / 64) + 8L * asOfField
    private[this] var start = 0
    private[this] var end = 0
    private[this] var key = 0L
    private[this] var keyBase: AnyRef = _
    private[this] var keyOff = 0L

    /**
     * Positions the probe on the run of `key` (the rewritten key row of the left side, no NULL; ignored when
     * the join has no key). False when the key has no row.
     */
    def seek(keyRow: InternalRow): Boolean = {
      if (dir == null) {
        start = 0
        end = numEntries
      } else {
        val entry = dir.getValue(keyRow)
        if (entry == null) {
          start = 0
          end = 0
        } else {
          val n = entry.numFields
          start = entry.getInt(n - 2)
          end = start + entry.getInt(n - 1)
          if (keyMode == LongKey) {
            key = keyRow.getLong(0)
          } else {
            val u = keyRow.asInstanceOf[UnsafeRow]
            keyBase = u.getBaseObject
            keyOff = u.getBaseOffset + keySkip
          }
        }
      }
      start < end
    }

    /** The last entry of the run with a value <= t (< t when `strict`), or -1. */
    def floor(t: Long, strict: Boolean): Int = {
      var lo = start
      var hi = end
      while (lo < hi) {
        val mid = (lo + hi) >>> 1
        val v = value(mid)
        if (v < t || (!strict && v == t)) lo = mid + 1 else hi = mid
      }
      if (lo > start) lo - 1 else -1
    }

    /** The first entry of the run with a value >= t (> t when `strict`), or -1. */
    def ceiling(t: Long, strict: Boolean): Int = {
      var lo = start
      var hi = end
      while (lo < hi) {
        val mid = (lo + hi) >>> 1
        val v = value(mid)
        if (v < t || (strict && v == t)) lo = mid + 1 else hi = mid
      }
      if (lo < end) lo else -1
    }

    /** The as-of value of an entry. */
    def value(entry: Int): Long = asOfSource match {
      case FromRecord =>
        val chunk = chunks(entry >>> entryShift)
        val w = (entry & entryMask) * recordWords + fieldWord
        var v = chunk(w) >>> fieldAt
        if (fieldAt + 8 * fieldBytes > 64) v |= chunk(w + 1) << (64 - fieldAt)
        fieldBase + (v & fieldMask)
      case FromRow =>
        val (chunk, at) =
          if (recordWords > 0) {
            (chunks(entry >>> entryShift), Platform.LONG_ARRAY_OFFSET + 8L * ((entry & entryMask) * recordWords) + slotOffset)
          } else {
            val p = positions(entry) & 0xFFFFFFFFL
            (chunks((p >>> wordShift).toInt), Platform.LONG_ARRAY_OFFSET + 8L * (p & wordMask) + slotOffset)
          }
        asOfSlotBytes match {
          case 1 => Platform.getByte(chunk, at).toLong
          case 2 => Platform.getShort(chunk, at).toLong
          case 4 => Platform.getInt(chunk, at).toLong
          case _ => Platform.getLong(chunk, at)
        }
      case _ => asOfValues(entry)
    }

    /** The row of an entry; the same object on every call. */
    def rowAt(entry: Int): UnsafeRow = {
      if (format != null) {
        val chunk = chunks(entry >>> entryShift)
        val rec = Platform.LONG_ARRAY_OFFSET + 8L * ((entry & entryMask) * recordWords)
        val size = dec.decode(chunk, rec, key, keyBase, keyOff, decoded)
        row.pointTo(decoded, Platform.LONG_ARRAY_OFFSET, size)
      } else if (recordWords > 0) {
        row.pointTo(chunks(entry >>> entryShift),
          Platform.LONG_ARRAY_OFFSET + 8L * ((entry & entryMask) * recordWords), 8 * recordWords)
      } else {
        val p = positions(entry) & 0xFFFFFFFFL
        val c = (p >>> wordShift).toInt
        val w = p & wordMask
        val chunk = chunks(c)
        val next =
          if (entry + 1 < numEntries && ((positions(entry + 1) & 0xFFFFFFFFL) >>> wordShift) == c) {
            (positions(entry + 1) & 0xFFFFFFFFL) & wordMask
          } else {
            chunk.length.toLong
          }
        row.pointTo(chunk, Platform.LONG_ARRAY_OFFSET + 8L * w, (8L * (next - w)).toInt)
      }
      row
    }
  }
}

private[joins] object AsOfRelation {
  /** `keyMode`: no equality key, a long key (integral keys packed by `HashJoin.rewriteKeyExpr`), a key row. */
  val NoKey: Byte = 0
  val LongKey: Byte = 1
  val BytesKey: Byte = 2
  /**
   * `asOfSource`: the record field `asOfField`, the row slot `asOfField` (`asOfSlotBytes` wide), the array
   * `asOfValues`.
   */
  val FromRecord: Byte = 0
  val FromRow: Byte = 1
  val FromArray: Byte = 2
}

/**
 * Write / read of an [[AsOfRelation]] behind both `Externalizable` and `KryoSerializable` of
 * [[AsOfHashedRelation]]. Streams the chunks piece by piece (no 2 GiB limit, no copy of the whole relation);
 * the directory, a hashed relation, is written by the caller's object serializer (`writeDirectory`).
 */
private[joins] object AsOfRelationSerde {
  val Version: Int = 1
  private val IoBuffer = 1 << 16

  def write(out: DataOutput, r: AsOfRelation, writeDirectory: HashedRelation => Unit): Unit = {
    out.writeInt(Version)
    out.writeByte(r.keyMode)
    out.writeInt(r.keySkip)
    out.writeInt(r.numFields)
    out.writeInt(r.numEntries)
    out.writeLong(r.numInputRows)
    out.writeLong(r.numKeys)
    out.writeBoolean(r.format != null)
    if (r.format != null) {
      r.format.write(out)
      out.writeBoolean(r.v2Codegen)
    }
    out.writeInt(r.entryShift)
    out.writeInt(r.rowWords)
    out.writeInt(r.wordShift)
    out.writeByte(r.asOfSource)
    out.writeInt(r.asOfField)
    out.writeInt(r.asOfSlotBytes)
    writeInts(out, r.positions)
    writeLongs(out, r.asOfValues)
    out.writeInt(r.chunks.length)
    r.chunks.foreach(c => writeLongs(out, c))
    if (r.keyMode != AsOfRelation.NoKey) writeDirectory(r.directory)
  }

  /** Heap exhaustion fails the task, not the executor (`CompactMemory`). */
  def read(in: DataInput, readDirectory: () => HashedRelation): AsOfRelation = CompactMemory.guard {
    def corrupt(what: String): Nothing = throw new IOException(s"corrupt as-of relation: $what")
    val version = in.readInt()
    if (version != Version) corrupt(s"version $version, expected $Version (driver and executors must run the same Enzyme build)")
    val keyMode = in.readByte()
    if (keyMode < AsOfRelation.NoKey || keyMode > AsOfRelation.BytesKey) corrupt(s"key mode $keyMode")
    val keySkip = in.readInt()
    val numFields = in.readInt()
    val numEntries = in.readInt()
    val numInputRows = in.readLong()
    val numKeys = in.readLong()
    if (keySkip < 0 || (keyMode != AsOfRelation.BytesKey && keySkip != 0) || numFields < 0 || numEntries < 0 || numInputRows < numEntries || numKeys < 0) {
      corrupt(s"counts $keySkip / $numFields / $numEntries / $numInputRows / $numKeys")
    }
    val (format, v2Codegen) = if (in.readBoolean()) {
      val f = V2Format.read(in)
      if (f.numFields != numFields) corrupt(s"record format of ${f.numFields} columns for $numFields")
      (f, in.readBoolean())
    } else (null, false)
    val entryShift = in.readInt()
    val rowWords = in.readInt()
    // the null bits and the slots of a row
    val fixedRowWords = (numFields + 63) / 64 + numFields
    if (rowWords < 0 || (rowWords > 0 && (format != null || rowWords < fixedRowWords))) corrupt(s"row words $rowWords")
    val wordShift = in.readInt()
    if (entryShift < 0 || entryShift > 30 || wordShift < 0 || wordShift > 31) corrupt(s"shifts $entryShift / $wordShift")
    val asOfSource = in.readByte()
    val asOfField = in.readInt()
    val asOfSlotBytes = in.readInt()
    if (asOfSource < AsOfRelation.FromRecord || asOfSource > AsOfRelation.FromArray ||
        (asOfSource != AsOfRelation.FromArray && (asOfField < 0 || asOfField >= numFields)) ||
        (asOfSource == AsOfRelation.FromRecord && (format == null || format.kinds(asOfField) != V2Kind.For ||
          format.a(asOfField) <= 0)) ||
        (asOfSource == AsOfRelation.FromRow && (format != null || !Set(1, 2, 4, 8).contains(asOfSlotBytes)))) {
      corrupt(s"as-of source $asOfSource field $asOfField")
    }
    val positions = readInts(in)
    val asOfValues = readLongs(in)
    val fixed = format != null || rowWords > 0
    if (fixed == (positions != null) || (positions != null && positions.length != numEntries) ||
        ((asOfSource == AsOfRelation.FromArray) != (asOfValues != null)) ||
        (asOfValues != null && asOfValues.length != numEntries)) {
      corrupt("entry arrays do not match the layout")
    }
    val numChunks = in.readInt()
    if (numChunks < 0) corrupt(s"$numChunks chunks")
    val chunks = Array.fill(numChunks)(readLongs(in))
    if (chunks.contains(null)) corrupt("missing chunk")
    if (fixed) {
      val words = if (format != null) format.recordWords.toLong else rowWords.toLong
      val perChunk = 1L << entryShift
      val expected = Array.tabulate(numChunks)(c => words * math.min(perChunk, numEntries - c * perChunk))
      if (numChunks != (numEntries + perChunk - 1) / perChunk || !chunks.map(_.length.toLong).sameElements(expected)) {
        corrupt("record chunks do not match the number of entries")
      }
    } else {
      var i = 0
      var last = -1L
      while (i < numEntries) {
        val p = positions(i) & 0xFFFFFFFFL
        val c = p >>> wordShift
        if (p <= last || c >= numChunks || (p & ((1L << wordShift) - 1)) >= chunks(c.toInt).length) {
          corrupt(s"row position of entry $i")
        }
        // the row ends at the next entry of its chunk or at the chunk's end: at least its null bits and slots
        val end =
          if (i + 1 < numEntries && ((positions(i + 1) & 0xFFFFFFFFL) >>> wordShift) == c) {
            (positions(i + 1) & 0xFFFFFFFFL) & ((1L << wordShift) - 1)
          } else chunks(c.toInt).length.toLong
        if (end - (p & ((1L << wordShift) - 1)) < fixedRowWords) corrupt(s"row length of entry $i")
        last = p
        i += 1
      }
    }
    val directory = if (keyMode == AsOfRelation.NoKey) null else readDirectory()
    new AsOfRelation(directory, keyMode, keySkip, numFields, numEntries, chunks, format, v2Codegen, entryShift,
      rowWords, wordShift, positions, asOfSource, asOfField, asOfSlotBytes, asOfValues, numInputRows, numKeys)
  }

  private def writeInts(out: DataOutput, a: Array[Int]): Unit =
    if (a == null) out.writeInt(-1)
    else {
      out.writeInt(a.length)
      copyOut(out, a, Platform.INT_ARRAY_OFFSET, 4L * a.length)
    }

  private def writeLongs(out: DataOutput, a: Array[Long]): Unit =
    if (a == null) out.writeInt(-1)
    else {
      out.writeInt(a.length)
      copyOut(out, a, Platform.LONG_ARRAY_OFFSET, 8L * a.length)
    }

  private def readInts(in: DataInput): Array[Int] = {
    val n = in.readInt()
    if (n < -1) throw new IOException(s"corrupt as-of relation: array length $n")
    if (n < 0) null else { val a = new Array[Int](n); copyIn(in, a, Platform.INT_ARRAY_OFFSET, 4L * n); a }
  }

  private def readLongs(in: DataInput): Array[Long] = {
    val n = in.readInt()
    if (n < -1) throw new IOException(s"corrupt as-of relation: array length $n")
    if (n < 0) null else { val a = new Array[Long](n); copyIn(in, a, Platform.LONG_ARRAY_OFFSET, 8L * n); a }
  }

  private def copyOut(out: DataOutput, a: AnyRef, base: Long, bytes: Long): Unit = {
    val buffer = new Array[Byte](math.min(IoBuffer.toLong, bytes).toInt)
    var done = 0L
    while (done < bytes) {
      val step = math.min(buffer.length.toLong, bytes - done).toInt
      Platform.copyMemory(a, base + done, buffer, Platform.BYTE_ARRAY_OFFSET, step)
      out.write(buffer, 0, step)
      done += step
    }
  }

  private def copyIn(in: DataInput, a: AnyRef, base: Long, bytes: Long): Unit = {
    val buffer = new Array[Byte](math.min(IoBuffer.toLong, bytes).toInt)
    var done = 0L
    while (done < bytes) {
      val step = math.min(buffer.length.toLong, bytes - done).toInt
      in.readFully(buffer, 0, step)
      Platform.copyMemory(buffer, Platform.BYTE_ARRAY_OFFSET, a, base + done, step)
      done += step
    }
  }
}

/**
 * The [[AsOfRelation]] in the only shape Spark's `BroadcastExchangeExec` accepts from a mode besides an array
 * of rows: a `HashedRelation` (the exchange type-tests the result of `transform` to size it, and the trait is
 * sealed). As `CompactLongHashedRelation` does, the stock class is extended
 * without a map and every public method is overridden; none of the lookups of a hash join is supported, the
 * as-of operator takes [[relation]].
 */
private[sql] final class AsOfHashedRelation(private var state: AsOfRelation)
  extends LongHashedRelation(0, null) with KryoSerializable {

  /** Needed for serialization. */
  def this() = this(null)

  def relation: AsOfRelation = state

  private def unsupported(): Nothing = throw new UnsupportedOperationException(
    "AsOfHashedRelation carries the sorted runs of a broadcast as-of join; it is not a hash-join relation")

  override def asReadOnlyCopy(): AsOfHashedRelation = this // immutable; a task probes relation.asReadOnlyCopy()
  override def estimatedSize: Long = state.estimatedSize
  override def keyIsUnique: Boolean = false
  override def get(key: InternalRow): Iterator[InternalRow] = unsupported()
  override def get(key: Long): Iterator[InternalRow] = unsupported()
  override def getValue(key: InternalRow): InternalRow = unsupported()
  override def getValue(key: Long): InternalRow = unsupported()
  override def keys(): Iterator[InternalRow] = unsupported()
  override def getWithKeyIndex(key: InternalRow): Iterator[ValueRowWithKeyIndex] = unsupported()
  override def getValueWithKeyIndex(key: InternalRow): ValueRowWithKeyIndex = unsupported()
  override def valuesWithKeyIndex(): Iterator[ValueRowWithKeyIndex] = unsupported()
  override def maxNumKeysIndex: Int = unsupported()
  override def close(): Unit = {}

  override def writeExternal(out: ObjectOutput): Unit = Utils.tryOrIOException {
    AsOfRelationSerde.write(out, state, d => out.writeObject(d))
  }

  override def readExternal(in: ObjectInput): Unit = Utils.tryOrIOException {
    state = AsOfRelationSerde.read(in, () => in.readObject().asInstanceOf[HashedRelation])
  }

  // the same stream as the Java form; the directory as a Kryo object (its classes: EnzymeKryoRegistrator)
  override def write(kryo: Kryo, out: Output): Unit = Utils.tryOrIOException {
    AsOfRelationSerde.write(new KryoDataOutput(out), state, d => kryo.writeClassAndObject(out, d))
  }

  override def read(kryo: Kryo, in: Input): Unit = Utils.tryOrIOException {
    state = AsOfRelationSerde.read(new KryoDataInput(in), () => kryo.readClassAndObject(in).asInstanceOf[HashedRelation])
  }

  override def toString: String =
    s"AsOfHashedRelation(keys=${state.numKeys}, entries=${state.numEntries}, bytes=${state.estimatedSize})"
}

/**
 * Rows of the right side -> [[AsOfRelation]] (driver).
 *
 * 1. Staging, one pass over the input: every row that can match (no NULL key, no NULL as-of value) is copied
 *    into word chunks with its key (a long, or the key row and a hash of it) and its as-of value; the v2
 *    statistics see it.
 * 2. Order: (key, as-of value, arrival) by two stable radix sorts on the build threads ([[RunOrder]]).
 * 3. One pass over the order: per run of equal (key, as-of value) the tie rule's winner becomes an entry; per
 *    key, a directory row (key, first entry, number of entries).
 * 4. The entries are written as v2 records or rows, chunk by chunk on the build threads; the directory is
 *    built by [[CompactRelationBuilder]].
 */
private[joins] object AsOfRelationBuilder {

  /** Tests only: every key row gets the same hash, so the ordering of colliding keys is exercised. */
  @volatile private[joins] var collidingHashesForTests = false

  def build(input: Iterator[InternalRow], mode: AsOfBroadcastMode, conf: CompactBuildConf,
      onDirectory: CompactBuildReport.Sink = CompactBuildReport.Ignore): AsOfRelation = {
    val numFields = mode.outputTypes.size
    val keyed = mode.keys.nonEmpty
    // the key in the form the hashed relations use: integral keys packed into one long where they fit
    val keyExprs = if (keyed) HashJoin.rewriteKeyExpr(mode.keys) else Nil
    val longKey = keyExprs.length == 1 && keyExprs.head.dataType == LongType
    val keyMode = if (!keyed) AsOfRelation.NoKey else if (longKey) AsOfRelation.LongKey else AsOfRelation.BytesKey
    val keySkip = if (keyMode == AsOfRelation.BytesKey) UnsafeRow.calculateBitSetWidthInBytes(keyExprs.length) else 0
    val keyProjection = if (keyed) UnsafeProjection.create(keyExprs) else null
    val asOfProjection = UnsafeProjection.create(mode.asOf :: Nil)
    val asOfValue = AsOfLong.reader(mode.asOf.dataType, 0)
    val threads = math.max(1, conf.buildThreads)

    // v2 records: the schema decides whether the entries qualify (every stored column fixed-width), the
    // statistics of the rows decide the encodings
    val v2Plan =
      if (conf.valuesV2 == "off") null
      else V2Plan.analyze(keyExprs, mode.outputTypes, CompactRelationState.NativeKey, indexByLong = !keyed || longKey,
        fromKey = keyed && conf.keyOnlyEnabled)
    val v2Codegen = V2BuildCodegenSettings(conf.v2Codegen, conf.v2BuildCodegenMinRows)
    val v2Stats = if (v2Plan ne null) new V2Stats(v2Plan, v2Codegen) else null

    // ---- 1. stage every row that can match
    val staged = new WordChunks()
    val keyRows = if (keyMode == AsOfRelation.BytesKey) new WordChunks() else null
    var n = 0
    var capacity = 1024
    var position = new Array[Long](capacity)
    var length = new Array[Int](capacity)
    var keyPosition = if (keyRows != null) new Array[Long](capacity) else null
    var keyLength = if (keyRows != null) new Array[Int](capacity) else null
    var primary = new Array[Long](capacity) // the long key, or a hash of the key row; 0 without a key
    var value = new Array[Long](capacity)
    var inputRows = 0L
    while (input.hasNext) {
      val row = input.next().asInstanceOf[UnsafeRow]
      inputRows += 1
      val a = asOfProjection(row)
      val k = if (keyed) keyProjection(row) else null
      if (!a.isNullAt(0) && (k == null || !k.anyNull())) {
        if (n == capacity) {
          if (capacity == Int.MaxValue - 8) throw new IllegalStateException("too many rows for one as-of relation")
          capacity = math.min(Int.MaxValue - 8L, capacity * 2L).toInt
          position = java.util.Arrays.copyOf(position, capacity)
          length = java.util.Arrays.copyOf(length, capacity)
          if (keyRows != null) {
            keyPosition = java.util.Arrays.copyOf(keyPosition, capacity)
            keyLength = java.util.Arrays.copyOf(keyLength, capacity)
          }
          primary = java.util.Arrays.copyOf(primary, capacity)
          value = java.util.Arrays.copyOf(value, capacity)
        }
        position(n) = staged.append(row.getBaseObject, row.getBaseOffset, row.getSizeInBytes)
        length(n) = row.getSizeInBytes
        value(n) = asOfValue(a)
        keyMode match {
          case AsOfRelation.LongKey =>
            val key = k.getLong(0)
            primary(n) = key
            if ((v2Stats ne null) && v2Stats.canonical) v2Stats.observe(row, key, null)
          case AsOfRelation.BytesKey =>
            keyPosition(n) = keyRows.append(k.getBaseObject, k.getBaseOffset, k.getSizeInBytes)
            keyLength(n) = k.getSizeInBytes
            primary(n) =
              if (collidingHashesForTests) 0L
              else XXH64.hashUnsafeBytes(k.getBaseObject, k.getBaseOffset, k.getSizeInBytes, 42L)
            if ((v2Stats ne null) && v2Stats.canonical) v2Stats.observe(row, 0L, k)
          case _ =>
            if ((v2Stats ne null) && v2Stats.canonical) v2Stats.observe(row, 0L, null)
        }
        n += 1
      }
    }

    // ---- 2. order: key (any consistent order), as-of value, arrival
    val order = RunOrder.order(primary, value, n, threads)

    // bytes keys: equal hashes of different keys (rare) are put in a consistent order of the key rows
    def sameKeyRow(i: Int, j: Int): Boolean = keyLength(i) == keyLength(j) && ByteArrayMethods.arrayEquals(
      keyRows.chunk(keyPosition(i)), keyRows.offset(keyPosition(i)), keyRows.chunk(keyPosition(j)),
      keyRows.offset(keyPosition(j)), keyLength(i).toLong)
    def compareKeyRows(i: Int, j: Int): Int = {
      val (li, lj) = (keyLength(i), keyLength(j))
      if (li != lj) return Integer.compare(li, lj)
      val (bi, oi, bj, oj) = (keyRows.chunk(keyPosition(i)), keyRows.offset(keyPosition(i)),
        keyRows.chunk(keyPosition(j)), keyRows.offset(keyPosition(j)))
      var b = 0
      while (b < li) {
        val c = java.lang.Byte.compare(Platform.getByte(bi, oi + b), Platform.getByte(bj, oj + b))
        if (c != 0) return c
        b += 1
      }
      0
    }
    if (keyMode == AsOfRelation.BytesKey) {
      var p = 0
      while (p < n) {
        var q = p + 1
        var mixed = false
        while (q < n && primary(order(q)) == primary(order(p))) {
          if (!mixed && !sameKeyRow(order(q), order(p))) mixed = true
          q += 1
        }
        if (mixed) {
          val slice = order.slice(p, q).map(Int.box)
          java.util.Arrays.sort(slice, new java.util.Comparator[Integer] {
            override def compare(x: Integer, y: Integer): Int = {
              val (i, j) = (x.intValue, y.intValue)
              val c = compareKeyRows(i, j)
              if (c != 0) c
              else {
                val v = java.lang.Long.compare(value(i), value(j))
                if (v != 0) v else Integer.compare(i, j)
              }
            }
          })
          var s = 0
          while (s < slice.length) { order(p + s) = slice(s); s += 1 }
        }
        p = q
      }
    }
    def sameKey(i: Int, j: Int): Boolean = keyMode match {
      case AsOfRelation.NoKey => true
      case AsOfRelation.LongKey => primary(i) == primary(j)
      case _ => primary(i) == primary(j) && sameKeyRow(i, j)
    }

    // ---- 3. one entry per distinct (key, as-of value): the tie rule's winner; one directory row per key
    val tieOrdering = if (mode.tieOrder.isEmpty) null else RowOrdering.create(mode.tieOrder, Seq.empty)
    val rowA = new UnsafeRow(numFields)
    val rowB = new UnsafeRow(numFields)
    /** -1, 0, 1: staged row i against staged row j in the tie order. */
    def compareTie(i: Int, j: Int): Int = {
      staged.point(rowA, position(i), length(i))
      staged.point(rowB, position(j), length(j))
      tieOrdering.compare(rowA, rowB)
    }
    val winners = new Array[Int](n)
    var entries = 0
    // directory rows: (rewritten key columns, start, length)
    val keyFields = keyExprs.length
    val directoryRows = new WordChunks()
    var directoryPosition = new Array[Long](1024)
    var directoryLength = new Array[Int](1024)
    var keys = 0
    val keyRow = new UnsafeRow(keyFields)
    val longKeyRow = new GenericInternalRow(1)
    val run = new GenericInternalRow(2)
    val joined = new JoinedRow()
    val directoryProjection =
      if (!keyed) null
      else UnsafeProjection.create(
        keyExprs.zipWithIndex.map { case (e, i) => BoundReference(i, e.dataType, nullable = false) } ++
          Seq(BoundReference(keyFields, IntegerType, nullable = false),
            BoundReference(keyFields + 1, IntegerType, nullable = false)))
    def closeRun(firstOfKey: Int, start: Int): Unit = if (keyed) {
      val key: InternalRow =
        if (keyMode == AsOfRelation.LongKey) {
          longKeyRow.setLong(0, primary(firstOfKey))
          longKeyRow
        } else {
          keyRows.point(keyRow, keyPosition(firstOfKey), keyLength(firstOfKey))
          keyRow
        }
      run.setInt(0, start)
      run.setInt(1, entries - start)
      val d = directoryProjection(joined(key, run))
      if (keys == directoryPosition.length) {
        directoryPosition = java.util.Arrays.copyOf(directoryPosition, keys * 2)
        directoryLength = java.util.Arrays.copyOf(directoryLength, keys * 2)
      }
      directoryPosition(keys) = directoryRows.append(d.getBaseObject, d.getBaseOffset, d.getSizeInBytes)
      directoryLength(keys) = d.getSizeInBytes
      keys += 1
    }
    var p = 0
    var runStart = 0
    var runFirst = -1
    while (p < n) {
      // the rows order(p) .. order(q - 1) share key and as-of value
      val head = order(p)
      var q = p + 1
      while (q < n && value(order(q)) == value(head) && sameKey(order(q), head)) q += 1
      if (runFirst >= 0 && !sameKey(head, runFirst)) {
        closeRun(runFirst, runStart)
        runFirst = -1
      }
      if (runFirst < 0) {
        runFirst = head
        runStart = entries
      }
      // arrival order inside the run: 'any' keeps the last arrived row; 'last' / 'first' the last largest /
      // first smallest in the tie order (what a stable sort by it would put last / first)
      var winner = if (mode.tiesLast) order(q - 1) else head
      if (tieOrdering != null && q - p > 1) {
        winner = head
        var r = p + 1
        while (r < q) {
          val c = compareTie(order(r), winner)
          if (if (mode.tiesLast) c >= 0 else c < 0) winner = order(r)
          r += 1
        }
      }
      winners(entries) = winner
      entries += 1
      p = q
    }
    if (runFirst >= 0) closeRun(runFirst, runStart)

    // ---- 4. the entries, as v2 records or rows
    // (a record of no bytes, every stored column constant: rows; the search needs a stored as-of value)
    val format: V2Format = if (v2Stats eq null) null else v2Stats.format().filter(_.recordWords > 0).orNull
    // where the binary search reads the as-of value: the as-of column itself when it is one
    val asOfColumn: Int = mode.asOf match {
      case BoundReference(o, dt, _) if o < numFields && mode.outputTypes(o) == dt => o
      case _ => -1
    }
    val chunkWords = 1L << conf.chunkShift
    // rows of one size are stored like records: no positions
    val uniformRowWords =
      if (format != null || entries == 0) 0
      else {
        val w = length(winners(0)) >>> 3
        var i = 1
        while (i < entries && (length(winners(i)) >>> 3) == w) i += 1
        if (i == entries) w else 0
      }
    val (chunks, entryShift, wordShift, positions) =
      if (format != null || uniformRowWords > 0) {
        val words = if (format != null) format.recordWords else uniformRowWords
        // entries per chunk: a power of two whose records fit into the arena chunk size
        val shift = math.max(0, math.min(30, 63 - java.lang.Long.numberOfLeadingZeros(math.max(1L, chunkWords / words))))
        val perChunk = 1 << shift
        val numChunks = ((entries.toLong + perChunk - 1) / perChunk).toInt
        val out = Array.tabulate(numChunks)(c => new Array[Long](words * math.min(perChunk, entries - c * perChunk)))
        val encoder = if (format == null) null else V2BuildCodegen.encoder(format, v2Codegen, entries.toLong).resolve()
        RunOrder.forEach(threads, numChunks, c => {
          val dst = out(c)
          var i = c * perChunk
          val last = math.min(entries, i + perChunk)
          var w = 0
          while (i < last) {
            val s = position(winners(i))
            if (encoder != null) encoder.apply(staged.chunk(s), staged.word(s), dst, w)
            else System.arraycopy(staged.chunk(s), staged.word(s), dst, w, words)
            w += words
            i += 1
          }
        })
        (out, shift, 0, null)
      } else {
        // rows back to back; a chunk holds at least the largest row
        var largest = 8L
        var i = 0
        while (i < entries) { largest = math.max(largest, length(winners(i))); i += 1 }
        val shift = math.max(conf.chunkShift, 64 - java.lang.Long.numberOfLeadingZeros((largest >>> 3) - 1))
        val limit = 1L << shift
        val pos = new Array[Int](entries)
        val chunkStart = scala.collection.mutable.ArrayBuffer[Int]() // first entry of each chunk
        val chunkUsed = scala.collection.mutable.ArrayBuffer[Long]()
        var used = limit
        i = 0
        while (i < entries) {
          val words = length(winners(i)) >>> 3
          if (used + words > limit) {
            chunkStart += i
            chunkUsed += 0L
            used = 0L
          }
          val global = ((chunkStart.size - 1).toLong << shift) | used
          if (global >= (1L << 32)) {
            throw new IllegalStateException(s"as-of relation rows above ${8L << 32} bytes")
          }
          pos(i) = global.toInt
          used += words
          chunkUsed(chunkStart.size - 1) = used
          i += 1
        }
        val numChunks = chunkStart.size
        val out = Array.tabulate(numChunks)(c => new Array[Long](chunkUsed(c).toInt))
        RunOrder.forEach(threads, numChunks, c => {
          var e = chunkStart(c)
          val last = if (c + 1 < numChunks) chunkStart(c + 1) else entries
          while (e < last) {
            val s = position(winners(e))
            Platform.copyMemory(staged.chunk(s), staged.offset(s), out(c),
              Platform.LONG_ARRAY_OFFSET + 8L * ((pos(e) & 0xFFFFFFFFL) & (limit - 1)), length(winners(e)))
            e += 1
          }
        })
        (out, 0, shift, pos)
      }
    val (asOfSource, asOfSlotBytes) =
      if (asOfColumn < 0) (AsOfRelation.FromArray, 0)
      else if (format != null) {
        // a constant as-of column takes no bytes in the record
        if (format.kinds(asOfColumn) == V2Kind.For && format.a(asOfColumn) > 0) (AsOfRelation.FromRecord, 0)
        else (AsOfRelation.FromArray, 0)
      } else {
        val bytes = mode.outputTypes(asOfColumn) match {
          case ByteType => 1
          case ShortType => 2
          case IntegerType | DateType => 4
          case _ => 8
        }
        (AsOfRelation.FromRow, bytes)
      }
    val asOfValues =
      if (asOfSource != AsOfRelation.FromArray) null
      else Array.tabulate(entries)(e => value(winners(e)))

    val directory =
      if (!keyed) null
      else {
        val row = new UnsafeRow(keyFields + 2)
        val it = Iterator.range(0, keys).map[InternalRow] { i =>
          directoryRows.point(row, directoryPosition(i), directoryLength(i))
          row
        }
        val key = keyExprs.zipWithIndex.map { case (e, i) => BoundReference(i, e.dataType, nullable = false) }
        CompactRelationBuilder.build(it, key, Some(keys.toLong), isNullAware = false, conf,
          Some(keyExprs.map(_.dataType) ++ Seq(IntegerType, IntegerType)), onDirectory)
      }
    new AsOfRelation(directory, keyMode, keySkip, numFields, entries, chunks, format, conf.v2Codegen, entryShift,
      uniformRowWords, wordShift, positions, asOfSource, if (asOfColumn < 0) 0 else asOfColumn, asOfSlotBytes, asOfValues,
      inputRows, if (keyed) keys.toLong else 1L)
  }
}
