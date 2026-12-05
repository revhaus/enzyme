/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.{SparkConf, SparkEnv}
import org.apache.spark.internal.config.BUFFER_PAGESIZE
import org.apache.spark.unsafe.UnsafeAlignedOffset
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.map.BytesToBytesMap

/**
 * The `estimatedSize` the stock relation of the same build rows reports on the driver, computed without
 * building it (`spark.enzyme.broadcast.planning.builtinSize`). It replays the allocation
 * arithmetic of the stock build, which depends only on the sizes of the rows in arrival order, the number
 * of distinct keys, the size hint and, for long keys, the key range:
 *
 *  - `LongToUnsafeRowMap` (4.1.4 `HashedRelation.scala`): `array.length * 8 + page.length * 8`, the page
 *    doubling from 1 MiB, the array doubling while `numKeys * 4 > length` and replaced by a dense array in
 *    `optimize()`; on Spark 4.2+ every page request is rounded up to the memory manager's page size
 *    (`SparkShims.stockLongMapPageBytes`);
 *  - `BytesToBytesMap`: the data pages (`max(pageSize, record)` each, a record never split) plus the pointer
 *    array (16 bytes per slot, capacity doubling at load factor 0.5 from `sizeHint * 1.5 + 1`).
 *
 * `add` is called for every build row with a non-null key, in arrival order.
 */
private[joins] sealed abstract class StockSizeEstimate {
  /**
   * @param key the long key (long relations only)
   * @param keyBytes size of the key row
   * @param rowBytes size of the build row
   */
  def add(key: Long, keyBytes: Int, rowBytes: Int): Unit

  def result(distinctKeys: Long): Long
}

private[joins] object StockSizeEstimate {

  /** @param longKey the stock choice: `LongHashedRelation` for a single long key, else `UnsafeHashedRelation` */
  def apply(longKey: Boolean, sizeHint: Option[Long]): StockSizeEstimate = {
    // HashedRelationBroadcastMode.transform: HashedRelation(input, key, numRows.toInt, ...), or the default 64
    val sizeEstimate = sizeHint.map(_.toInt).getOrElse(64)
    if (longKey) {
      new LongMap(sizeEstimate, SparkShims.instance.stockLongMapPageBytes)
    } else {
      val pageSize = Option(SparkEnv.get).map(_.memoryManager.pageSizeBytes)
        .getOrElse(new SparkConf().get(BUFFER_PAGESIZE).getOrElse(16L * 1024 * 1024))
      new BytesMap(sizeEstimate, pageSize, UnsafeAlignedOffset.getUaoSize)
    }
  }

  /**
   * @param minPageBytes the page size a page request is rounded up to (`MemoryConsumer.allocatePage`, Spark
   *                     4.2+); 0 when pages have the requested size
   */
  final class LongMap(capacity: Int, minPageBytes: Long = 0L) extends StockSizeEstimate {
    // the bytes of the current page: init() asks for 1 MiB
    private[this] var pageBytes = math.max(minPageBytes, 1L << 20)
    private[this] var usedBytes = 0L
    private[this] var minKey = Long.MaxValue
    private[this] var maxKey = Long.MinValue

    override def add(key: Long, keyBytes: Int, rowBytes: Int): Unit = {
      if (key < minKey) minKey = key
      if (key > maxKey) maxKey = key
      // LongToUnsafeRowMap.grow: room for the row and its 8-byte pointer
      val needed = (usedBytes + 8 + rowBytes + 7) / 8
      val pageWords = pageBytes / 8
      if (needed > pageWords) {
        pageBytes = math.max(minPageBytes, math.max(needed, math.min(pageWords * 2, 1L << 30)) * 8)
      }
      usedBytes += rowBytes + 8
    }

    override def result(distinctKeys: Long): Long = {
      // init()
      var n = 1L
      while (n < capacity) n *= 2
      var arrayLength = n * 2
      // updateIndex: after every new key, grow while numKeys * 4 > array.length (up to 2^30)
      while (distinctKeys * 4 > arrayLength && arrayLength < (1L << 30)) arrayLength *= 2
      // optimize(): the same (overflowing) arithmetic
      val range = maxKey - minKey
      if (range >= 0 && (range < arrayLength || range < 1024)) {
        arrayLength = range + 1
      }
      arrayLength * 8 + pageBytes
    }
  }

  final class BytesMap(sizeEstimate: Int, pageSize: Long, uaoSize: Int) extends StockSizeEstimate {
    private[this] var pagesBytes = 0L
    private[this] var currentPage = 0L
    private[this] var cursor = 0L

    override def add(key: Long, keyBytes: Int, rowBytes: Int): Unit = {
      // BytesToBytesMap.Location.append: (total length) (key length) (key) (value) (pointer)
      val record = 2L * uaoSize + keyBytes + rowBytes + 8
      if (currentPage == 0 || currentPage - cursor < record) {
        currentPage = math.max(pageSize, record + uaoSize)
        pagesBytes += currentPage
        cursor = uaoSize
      }
      cursor += record
    }

    override def result(distinctKeys: Long): Long = {
      // UnsafeHashedRelation.apply: new BytesToBytesMap(mm, (sizeEstimate * 1.5 + 1).toInt, pageSize); allocate()
      val initial = (sizeEstimate * 1.5 + 1).toInt
      var capacity = math.max(
        math.min(BytesToBytesMap.MAX_CAPACITY.toLong, ByteArrayMethods.nextPowerOf2(initial.toLong)), 64L)
      // append: after every new key, grow when numKeys >= capacity * 0.5
      while (distinctKeys >= (capacity * 0.5).toInt && capacity < BytesToBytesMap.MAX_CAPACITY) capacity *= 2
      pagesBytes + capacity * 16
    }
  }
}
