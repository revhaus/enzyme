/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.shims

import org.apache.spark.SparkConf
import org.apache.spark.internal.config.MEMORY_OFFHEAP_ENABLED
import org.apache.spark.memory.UnifiedMemoryManager

/**
 * What Spark 4.2 and later share beyond [[Spark4Shims]]: the built-in
 * `LongToUnsafeRowMap` takes its pages from `MemoryConsumer.allocatePage`, which rounds a request up to the
 * memory manager's page size.
 */
private[joins] abstract class Spark42PlusShims extends Spark4Shims {
  // The memory manager HashedRelation.apply creates when it builds without a task (the driver build of a
  // broadcast; 4.2.1 HashedRelation.scala:144-152, same in 4.3.0), and its page size (MemoryManager.scala:251-271:
  // spark.buffer.pageSize from the system properties, else derived from Runtime.maxMemory). Built per call, as
  // Spark builds it per relation: the result follows the system properties of the moment.
  override def stockLongMapPageBytes: Long = {
    val maxMemory = Runtime.getRuntime.maxMemory
    new UnifiedMemoryManager(
      new SparkConf().set(MEMORY_OFFHEAP_ENABLED.key, "false"), maxMemory, maxMemory / 2, 1).pageSizeBytes
  }
}
