/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.enzyme.OutcomeCounters
import org.apache.spark.sql.types.{DataType, DateType, Decimal, DecimalType, LongType, TimestampNTZType, TimestampType}
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.array.ByteArrayMethods

import io.github.revhaus.enzyme.core.{Arena, BuildFallbackException, BuildPool, CompactIndex, CompactIndexBuilder, FormatHeader, LongIndex, StagingBuffer}

/**
 * Build settings, filled from the session conf (`CompactConf`).
 *
 * @param minRowsLong below this many rows a long-keyed build side stays on the stock relation
 * @param minRowsBytes the same for the bytes path (0: stock pins a whole memory page per relation in 4.1)
 * @param keyOnlyEnabled key-only builds
 * @param nullAwareEnabled false sends null-aware modes to the stock relation (escape hatch)
 * @param longIndexForFixedKeys a single date / timestamp / decimal(p <= 18) key is indexed as a long
 * @param chunkShift arena chunk size as a power of two of 8-byte words: 22 = 32 MiB, 23 = 64 MiB
 * @param denseMinDensity long keys use the dense table when more than this share of [min, max] is used
 * @param denseMaxGrowth below denseMinDensity, still dense when the relation grows by at most this share over the
 *                       perfect hash; 0 = off
 * @param denseStrided long keys with a common stride may use a strided dense table
 * @param denseDirect dense unique builds keep records at their slot (or a presence bitmap) instead of the dense
 *                    table, when that is not larger
 * @param keyFromRowEnabled perfect-hash long keys are verified from the stored row where possible
 * @param stockLikeSize the relation the driver builds reports the size the stock relation would report
 * @param builtinSizeEstimate estimate the built-in relation's size for the report and metrics
 * @param buildThreads threads that sort the key hashes and search the perfect hash of one build
 * @param valuesV2 v2 value format: `off`, or `fixed` = relations whose stored value columns are all
 *                 fixed-width (`auto` and `all` are `fixed` for now)
 * @param v2Codegen v2 rows are decoded by generated code; false = the interpreted decoder (and no generated
 *                  build code)
 * @param v2BuildCodegenMinRows the v2 build compiles generated statistics and encoder code from this many rows
 *                              on (cached classes are used at any size); -1 = never
 * @param v2LongKeyMaxColumns long-keyed build sides with more stored value columns keep v1 rows;
 *                            0 = no limit
 * @param tuneIndex tests only: adjusts the core builder options (limits, forced hash collisions)
 */
private[joins] final case class CompactBuildConf(
    enabled: Boolean = true,
    minRowsLong: Long = CompactBuildConf.DefaultMinRowsLong,
    minRowsBytes: Long = 0,
    keyOnlyEnabled: Boolean = true,
    nullAwareEnabled: Boolean = true,
    longIndexForFixedKeys: Boolean = true,
    chunkShift: Int = Arena.DEFAULT_CHUNK_SHIFT,
    denseMinDensity: Double = LongIndex.DEFAULT_MIN_DENSITY,
    denseMaxGrowth: Double = CompactBuildConf.DefaultDenseMaxGrowth,
    denseStrided: Boolean = true,
    denseDirect: Boolean = true,
    keyFromRowEnabled: Boolean = true,
    stockLikeSize: Boolean = false,
    builtinSizeEstimate: Boolean = true,
    buildThreads: Int = BuildPool.defaultThreads(),
    valuesV2: String = CompactBuildConf.DefaultValuesV2,
    v2Codegen: Boolean = true,
    v2BuildCodegenMinRows: Long = CompactBuildConf.DefaultV2BuildCodegenMinRows,
    v2LongKeyMaxColumns: Int = 0,
    tuneIndex: CompactIndexBuilder.Options => Unit = CompactBuildConf.NoTuning)

private[joins] object CompactBuildConf {
  /** Small long-keyed build sides are compact too. */
  val DefaultMinRowsLong: Long = 0
  /** v2 values for build sides whose stored value columns are all fixed-width. */
  val DefaultValuesV2: String = "fixed"
  /** Off: only the density rule decides between the dense table and the perfect hash. */
  val DefaultDenseMaxGrowth: Double = 0.0
  /** Below this many rows a compile of the build code costs more than it saves. */
  val DefaultV2BuildCodegenMinRows: Long = 100000L
  val NoTuning: CompactIndexBuilder.Options => Unit = _ => ()
}

/**
 * Counts how every build ended, by outcome: `compact`, the stock singletons (`empty`, `allNullKeys`) and
 * every fallback to the stock relation (`disabled`, `nullAwareDisabled`, `keyNotBinaryStable`, `minRows`, and
 * the core reasons
 * `perfectHash`, `arenaTooLarge`, `unitTooLarge`, `rowKeyMismatch`, `bigEndian`). Process-wide; the driver-side
 * gauges of the `enzyme` metrics source read it. A `compact` build (or a fallback) is also counted as
 * `keyOnlyNotCanonical` when the key expressions allowed a key-only build but a row would not be rebuilt from
 * its key to its own bytes, so the rows were kept. A `compact` build is also counted as `v2` when its rows got
 * the v2 value format, as `v2NotCanonical` when the schema allowed v2 but a row would not decode to its own
 * bytes, and as `v2NoSaving` when a v2 record would not be smaller than the row. A build that skipped v2
 * because its long key has more stored columns than `values.v2.longKey.maxColumns` allows is counted as
 * `v2TooWide`.
 */
private[joins] object CompactBuildStats extends OutcomeCounters {
  /** Every outcome the builder can report, for the metrics source. */
  val Outcomes: Seq[String] = Seq("compact", "empty", "allNullKeys", "disabled", "nullAwareDisabled",
    "keyNotBinaryStable", "minRows", "perfectHash", "arenaTooLarge", "unitTooLarge", "groupTooLarge", "rowKeyMismatch", "bigEndian", "verified",
    "keyOnlyNotCanonical", "v2", "v2NotCanonical", "v2NoSaving", "v2TooWide")
}

/**
 * Rows of a build side + the bound key expressions of the broadcast mode -> a compact relation, or what stock
 * Spark would build when the compact one does not apply. Never fails where the stock build would not.
 *
 * `valueTypes` are the types of the build columns (the rule takes them from the child of the exchange). They
 * are needed for the v2 value format only; without them the rows are stored as they are.
 */
private[joins] object CompactRelationBuilder extends Logging {

  /**
   * The index of a build as the report and EXPLAIN name it: `perfect hash`; `dense`, `dense (stride N)`;
   * `dense direct` (no table: records at their slot, or no stored values; every value of the range is a key),
   * `dense direct + presence bitmap` (the same with holes in the range). A dense build that could have had direct
   * records but kept the table says why (`note`).
   */
  def indexName(index: CompactIndex, indexByLong: Boolean, note: String): String = {
    val long = index.longIndex()
    if (!indexByLong || !long.isDense) {
      "perfect hash"
    } else if (long.isDirect) {
      if (long.hasPresence) "dense direct + presence bitmap" else "dense direct"
    } else if (long.stride() > 1) {
      s"dense (stride ${long.stride()})"
    } else if (note != null) {
      s"dense ($note)"
    } else {
      "dense"
    }
  }

  def build(
      input: Iterator[InternalRow],
      key: Seq[Expression],
      sizeHint: Option[Long],
      isNullAware: Boolean,
      conf: CompactBuildConf,
      valueTypes: Option[Seq[DataType]] = None,
      onReport: CompactBuildReport.Sink = CompactBuildReport.Ignore): HashedRelation = {
    val shims = SparkShims.instance
    if (!conf.enabled) {
      return stock("disabled", shims.stockRelation(input, key, sizeHint, isNullAware), onReport)
    }
    if (isNullAware && !conf.nullAwareEnabled) {
      return stock("nullAwareDisabled", shims.stockRelation(input, key, sizeHint, isNullAware), onReport)
    }
    if (!key.forall(e => SparkShims.instance.isBinaryStable(e.dataType))) {
      // Cannot come from BroadcastHashJoinExec: HashJoin wraps collated keys into CollationKey, whose type
      // is binary. Keys are compared as bytes here, so anything else is left to stock Spark.
      return stock("keyNotBinaryStable", shims.stockRelation(input, key, sizeHint, isNullAware), onReport)
    }
    if (!input.hasNext) {
      CompactBuildStats.count("empty")
      onReport(CompactBuildReport(CompactBuildReport.Empty, sizeBytes = shims.emptyRelation.estimatedSize))
      return shims.emptyRelation
    }

    // Same choice as HashedRelation.apply: a single long key (possibly packed integers) or a key row.
    val longKey = key.length == 1 && key.head.dataType == LongType
    val keyGenerator = UnsafeProjection.create(key)
    var row = input.next().asInstanceOf[UnsafeRow]
    val numFields = row.numFields()
    // Stock Spark packs only integral keys into a long (HashJoin.canRewriteAsLongType); a single date,
    // timestamp or small decimal key is one fixed-width field of the key row and is indexed the same way.
    val keyEncoding: Byte =
      if (longKey || !conf.longIndexForFixedKeys || key.length != 1) {
        CompactRelationState.NativeKey
      } else {
        key.head.dataType match {
          case DateType => CompactRelationState.IntField
          case TimestampType | TimestampNTZType => CompactRelationState.LongField
          case d: DecimalType if d.precision <= Decimal.MAX_LONG_DIGITS => CompactRelationState.LongField
          case _ => CompactRelationState.NativeKey
        }
      }
    val indexByLong = longKey || keyEncoding != CompactRelationState.NativeKey
    val intField = keyEncoding == CompactRelationState.IntField
    val layout =
      if (isNullAware) {
        ValueLayout.NoValues
      } else {
        ValueLayout.analyze(key, numFields, conf.keyOnlyEnabled) match {
          // the key row is not stored when the key is indexed as a long: rebuild the one-column row from it
          case ValueLayout.KeyOnlyBytes if keyEncoding != CompactRelationState.NativeKey =>
            ValueLayout.KeyOnlyLong(Array(0), Array(if (intField) 32 else 64))
          case other => other
        }
      }

    val options = new CompactIndexBuilder.Options
    options.chunkShift = conf.chunkShift
    options.storeValues = layout == ValueLayout.Rows
    options.dedupe = layout == ValueLayout.NoValues
    options.denseMinDensity = conf.denseMinDensity
    options.denseMaxGrowth = conf.denseMaxGrowth
    options.allowStrided = conf.denseStrided
    options.denseDirect = conf.denseDirect
    options.threads = conf.buildThreads
    if (indexByLong && options.storeValues && conf.keyFromRowEnabled) {
      options.rowKey = ValueLayout.rowKey(key, numFields, keyEncoding).orNull
    }
    conf.tuneIndex(options)
    val builder = new CompactIndexBuilder(indexByLong, options)
    val storeValues = options.storeValues
    // Stored keys drop the null-bit word of the key row, except when the key row doubles as the value row.
    val keySkip =
      if (indexByLong || layout == ValueLayout.KeyOnlyBytes) 0
      else UnsafeRow.calculateBitSetWidthInBytes(key.length)

    // What the built-in relation of the same rows would report: for planning when it is to see that size,
    // and for the observability report and metrics. A few arithmetic operations per build row, nothing per
    // probe; skipped when neither wants it (observability.builtinSize).
    val stockSize =
      if (conf.stockLikeSize || conf.builtinSizeEstimate) StockSizeEstimate(longKey, sizeHint) else null
    // A null-aware build stages keys only, and a stock relation computes its size from what it holds.
    // For a fallback to report stock's size it has to be the relation stock builds, so the rows are kept
    // until the build ends (once, as stock holds them; nothing is kept with honest sizes, the default).
    val nullAwareRows = if (isNullAware && conf.stockLikeSize) new StagingBuffer else null

    // v2 values: the schema decides whether the relation qualifies; the statistics gathered with the
    // rows decide the encoding of every column, and whether every row decodes to exactly its own bytes.
    val v2Plan = {
      val plan =
        if (conf.valuesV2 != "off" && layout == ValueLayout.Rows && valueTypes.exists(_.length == numFields)) {
          V2Plan.analyze(key, valueTypes.get, keyEncoding, indexByLong, conf.keyOnlyEnabled)
        } else {
          null
        }
      // Wide records with a long key decode slower than the rows they replace are read
      if ((plan ne null) && indexByLong && conf.v2LongKeyMaxColumns > 0 &&
          plan.kinds.count(_ >= V2Kind.For) > conf.v2LongKeyMaxColumns) {
        CompactBuildStats.count("v2TooWide")
        null
      } else {
        plan
      }
    }
    val v2Codegen = V2BuildCodegenSettings(conf.v2Codegen, conf.v2BuildCodegenMinRows)
    val v2Stats = if (v2Plan ne null) new V2Stats(v2Plan, v2Codegen) else null

    // A key-only relation returns the row rebuilt from the key, which is the stock row byte for byte
    // only when the row is what UnsafeRowWriter writes for its values. Checked for every row.
    val keyOnlyLong = layout match {
      case k: ValueLayout.KeyOnlyLong => new KeyOnlyRows.FromLong(k)
      case _ => null
    }
    val keyOnlyBytes = layout == ValueLayout.KeyOnlyBytes

    var more = true
    while (more) {
      val rowKey = keyGenerator(row)
      val isNull = if (longKey) rowKey.isNullAt(0) else rowKey.anyNull()
      if (!isNull) {
        val rowBytes = if (storeValues) row.getSizeInBytes else 0
        if (stockSize ne null) {
          stockSize.add(if (longKey) rowKey.getLong(0) else 0L, rowKey.getSizeInBytes, row.getSizeInBytes)
          if (nullAwareRows ne null) {
            nullAwareRows.append(null, 0L, 0, row.getBaseObject, row.getBaseOffset, row.getSizeInBytes)
          }
        }
        if (indexByLong) {
          val k = if (intField) rowKey.getInt(0).toLong else rowKey.getLong(0)
          if ((keyOnlyLong ne null) && !keyOnlyLong.matches(k, row)) {
            return withFullRows(builder, layout, numFields, row, input, key, sizeHint, conf, valueTypes, onReport)
          }
          if ((v2Stats ne null) && v2Stats.canonical) v2Stats.observe(row, k, null)
          builder.appendLong(k, row.getBaseObject, row.getBaseOffset, rowBytes)
        } else {
          // the stored key row stands in for the row
          if (keyOnlyBytes && !(row.getSizeInBytes == rowKey.getSizeInBytes && ByteArrayMethods.arrayEquals(
              row.getBaseObject, row.getBaseOffset, rowKey.getBaseObject, rowKey.getBaseOffset,
              row.getSizeInBytes.toLong))) {
            return withFullRows(builder, layout, numFields, row, input, key, sizeHint, conf, valueTypes, onReport)
          }
          if ((v2Stats ne null) && v2Stats.canonical) v2Stats.observe(row, 0L, rowKey)
          builder.appendBytes(rowKey.getBaseObject, rowKey.getBaseOffset + keySkip,
            rowKey.getSizeInBytes - keySkip, row.getBaseObject, row.getBaseOffset, rowBytes)
        }
      } else if (isNullAware) {
        CompactBuildStats.count("allNullKeys")
        onReport(CompactBuildReport(CompactBuildReport.AllNullKeys,
          sizeBytes = shims.allNullKeysRelation.estimatedSize))
        return shims.allNullKeysRelation
      }
      more = input.hasNext
      if (more) {
        row = input.next().asInstanceOf[UnsafeRow]
      }
    }

    val rows = builder.numRecords()
    val minRows = if (longKey) conf.minRowsLong else conf.minRowsBytes
    // A build side whose keys are all null stays compact: replaying zero rows would give the empty-relation
    // singleton, which stock Spark does not return for a non-empty input.
    if (rows > 0 && rows < minRows) {
      return stock("minRows", replay(builder, indexByLong, intField, layout, numFields, key, sizeHint,
        nullAwareRows), onReport)
    }
    var v2Format: V2Format = null
    if (v2Stats ne null) {
      v2Stats.format() match {
        case Some(format) =>
          // the core applies it when the records make the arena smaller
          v2Format = format
          builder.transform(V2BuildCodegen.encoder(format, v2Codegen, rows))
        case None =>
          if (!v2Stats.canonical) {
            CompactBuildStats.count("v2NotCanonical")
            logInfo("compact hashed relation: a build row is not laid out as UnsafeRowWriter lays rows " +
              "out, or does not hold its key; its rows are stored unchanged (v1 values)")
          }
      }
    }
    try {
      val index = builder.build()
      val encoded = index.header().valueMode == FormatHeader.VALUE_ENCODED
      val state = CompactRelationState(numFields, key.length,
        if (encoded) ValueLayout.EncodedRows(v2Format) else layout, index, keyEncoding, conf.v2Codegen)
      CompactBuildStats.count("compact")
      if (encoded) CompactBuildStats.count("v2") else if (v2Format ne null) CompactBuildStats.count("v2NoSaving")
      val builtinSize = if (stockSize ne null) stockSize.result(state.index.numKeys()) else -1L
      val (relation, actualSize) =
        if (longKey) {
          val r = new CompactLongHashedRelation(state)
          if (conf.stockLikeSize) r.reportSize(builtinSize)
          (r, r.actualSize)
        } else {
          val r = new CompactBytesHashedRelation(state)
          if (conf.stockLikeSize) r.reportSize(builtinSize)
          (r, r.actualSize)
        }
      logDebug(s"built $relation")
      onReport(CompactBuildReport(CompactBuildReport.Compact,
        relation = relation.getClass.getSimpleName,
        index = CompactRelationBuilder.indexName(index, indexByLong, builder.denseDirectNote()),
        key = keyEncoding match {
          case CompactRelationState.IntField => "date as long"
          case CompactRelationState.LongField => "timestamp / decimal as long"
          case _ => if (longKey) "long" else "key bytes"
        },
        values = state.layout match {
          case ValueLayout.Rows => "rows"
          case _: ValueLayout.EncodedRows => "v2 records"
          case _: ValueLayout.KeyOnlyLong | ValueLayout.KeyOnlyBytes => "rebuilt from the key"
          case ValueLayout.NoValues => "none (NOT IN)"
        },
        keys = index.numKeys(),
        rows = index.numRows(),
        sizeBytes = actualSize,
        builtinSizeEstimate = builtinSize))
      relation
    } catch {
      case e: BuildFallbackException =>
        logWarning(s"compact hashed relation not built (${e.getMessage}); using Spark's built-in relation")
        stock(e.reason(), replay(builder, indexByLong, intField, layout, numFields, key, sizeHint,
        nullAwareRows), onReport, e.getMessage)
    }
  }

  private def stock(
      reason: String,
      relation: HashedRelation,
      onReport: CompactBuildReport.Sink,
      detail: String = null): HashedRelation = {
    CompactBuildStats.count(reason)
    onReport(CompactBuildReport(CompactBuildReport.Fallback, reason = reason, detail = detail,
      relation = relation.getClass.getSimpleName, sizeBytes = relation.estimatedSize))
    logInfo(s"broadcast hash relation: Spark's built-in relation was built, reason: $reason")
    relation
  }

  /**
   * A key-only build met `row`, which its key does not rebuild byte for byte. The rows staged so far
   * passed that check, so they are rebuilt exactly from their keys, in arrival order; the build starts again
   * over them, `row` and the rest of the input, this time keeping every row as it is (v1 rows; no column
   * comes from the key in v2 either). Rows with a null key were dropped already, as the new build would.
   * Until the new build has staged the old rows, both sets of staged keys are on the heap.
   */
  private def withFullRows(
      builder: CompactIndexBuilder,
      layout: ValueLayout,
      numFields: Int,
      row: UnsafeRow,
      input: Iterator[InternalRow],
      key: Seq[Expression],
      sizeHint: Option[Long],
      conf: CompactBuildConf,
      valueTypes: Option[Seq[DataType]],
      onReport: CompactBuildReport.Sink): HashedRelation = {
    CompactBuildStats.count("keyOnlyNotCanonical")
    logInfo("compact hashed relation: a build row is not laid out as UnsafeRowWriter lays rows out; " +
      "the rows are stored instead of being rebuilt from the key (no key-only layout)")
    val rows = keyOnlyRows(builder, layout, numFields) ++ Iterator.single(row) ++ input
    build(rows, key, sizeHint, isNullAware = false, conf.copy(keyOnlyEnabled = false), valueTypes, onReport)
  }

  /** The staged records in arrival order, each pointed to by one reused row. */
  private def stagedRecords(
      builder: CompactIndexBuilder,
      fields: Int)(point: (UnsafeRow, CompactIndexBuilder#Replay) => Unit): Iterator[InternalRow] =
    new Iterator[InternalRow] {
      private val row = new UnsafeRow(fields)
      private val records = builder.replay()
      private var ready = records.next()
      override def hasNext: Boolean = ready
      override def next(): InternalRow = {
        point(row, records)
        // the stock build copies a row before it asks for the next one
        ready = records.next()
        row
      }
    }

  private def stagedLongKeys(builder: CompactIndexBuilder)(toRow: Long => UnsafeRow): Iterator[InternalRow] =
    Iterator.range(0, builder.numRecords()).map(i => toRow(builder.stagedLongKey(i)))

  /**
   * The rows of a key-only build, rebuilt from the staged keys. They are the rows that arrived, byte for
   * byte: the build checks every row before it stages its key.
   */
  private def keyOnlyRows(builder: CompactIndexBuilder, layout: ValueLayout, numFields: Int): Iterator[InternalRow] =
    layout match {
      case k: ValueLayout.KeyOnlyLong =>
        val fromKey = new KeyOnlyRows.FromLong(k)
        stagedLongKeys(builder)(fromKey.apply)
      case ValueLayout.KeyOnlyBytes =>
        stagedRecords(builder, numFields)((row, a) => row.pointTo(a.base(), a.keyOffset(), a.keyLength()))
      case other =>
        throw new IllegalStateException(s"$other is not a key-only layout")
    }

  /**
   * Builds the stock relation from what was staged (the input iterator is consumed by then). Rows with null
   * keys are already dropped and the null-aware outcome is already decided, exactly as the stock build does.
   * The rows stock gets are the rows that arrived, byte for byte, also in the key-only layouts (`keyOnlyRows`).
   *
   * The stock build gets the size hint of the original input, not the number of staged rows: stock sizes its
   * map by the hint (which counts rows with null keys too, and is 64 when there is none) and skips the same
   * rows, so the relation is the one stock would have built from the input, with the same `estimatedSize`
   * (which is what `spark.enzyme.broadcast.planning.builtinSize` promises, and what planning sees either way).
   * A null-aware build keeps only its keys: the stock relation over them is smaller than stock's over the
   * rows and reports its own, honest size. With `stockLikeSize` the rows were kept aside (`nullAwareRows`)
   * and the relation is stock's over the rows, with stock's size.
   */
  private def replay(
      builder: CompactIndexBuilder,
      indexByLong: Boolean,
      intField: Boolean,
      layout: ValueLayout,
      numFields: Int,
      key: Seq[Expression],
      sizeHint: Option[Long],
      nullAwareRows: StagingBuffer): HashedRelation = {
    val shims = SparkShims.instance

    layout match {
      case ValueLayout.Rows =>
        val rows = stagedRecords(builder, numFields)(
          (row, a) => row.pointTo(a.base(), a.rowOffset(), a.rowLength()))
        shims.stockRelation(rows, key, sizeHint, isNullAware = false)

      case _: ValueLayout.KeyOnlyLong | ValueLayout.KeyOnlyBytes =>
        shims.stockRelation(keyOnlyRows(builder, layout, numFields), key, sizeHint, isNullAware = false)

      case ValueLayout.NoValues if nullAwareRows ne null =>
        // Null-aware with stock-like sizes: the rows that arrived (none has a null key), in arrival order
        val rows = new Iterator[InternalRow] {
          private val row = new UnsafeRow(numFields)
          private var address = nullAwareRows.first()
          override def hasNext: Boolean = address >= 0
          override def next(): InternalRow = {
            row.pointTo(nullAwareRows.base(address), nullAwareRows.rowOffset(address),
              nullAwareRows.rowLength(address))
            address = nullAwareRows.next(address)
            row
          }
        }
        shims.stockRelation(rows, key, sizeHint, isNullAware = true)

      case ValueLayout.NoValues =>
        // Null-aware: the join only asks whether a key is present, and the original rows were not kept.
        // The stock relation is built over the key rows themselves, keyed by all their columns.
        val keyColumns = key.zipWithIndex.map { case (e, i) => BoundReference(i, e.dataType, nullable = false) }
        val rows = if (indexByLong) {
          val buffer = new Array[Byte](16)
          val row = new UnsafeRow(1)
          row.pointTo(buffer, Platform.BYTE_ARRAY_OFFSET, 16)
          stagedLongKeys(builder) { k =>
            // a 4-byte field is stored zero-extended in its 8-byte slot
            Platform.putLong(buffer, Platform.BYTE_ARRAY_OFFSET + 8L, if (intField) k & 0xFFFFFFFFL else k)
            row
          }
        } else {
          val skip = UnsafeRow.calculateBitSetWidthInBytes(key.length)
          var buffer = new Array[Byte](64)
          stagedRecords(builder, key.length) { (row, a) =>
            val length = a.keyLength()
            if (buffer.length < skip + length) {
              buffer = new Array[Byte](math.max(skip + length, buffer.length * 2))
            }
            Platform.copyMemory(a.base(), a.keyOffset(), buffer, Platform.BYTE_ARRAY_OFFSET + skip, length)
            row.pointTo(buffer, Platform.BYTE_ARRAY_OFFSET, skip + length)
          }
        }
        shims.stockRelation(rows, keyColumns, sizeHint, isNullAware = false)

      case other =>
        // decided only when a build succeeds
        throw new IllegalStateException(s"no replay for the value layout $other")
    }
  }
}
