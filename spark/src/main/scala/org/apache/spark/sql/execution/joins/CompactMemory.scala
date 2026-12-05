/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.memory.SparkOutOfMemoryError

import io.github.revhaus.enzyme.core.AllocationFailedError

/**
 * Heap exhaustion while a compact relation is built (driver) or deserialized (executors) fails the task, as
 * stock does, instead of the JVM.
 *
 * Stock 4.1.4 allocates `UnsafeHashedRelation`'s `BytesToBytesMap` through a `TaskMemoryManager`: a heap
 * `OutOfMemoryError` of a page is caught there (`TaskMemoryManager.allocatePage`) and ends as
 * `SparkOutOfMemoryError` or a `SparkException`, which `Executor.isFatalError` does not treat as fatal. Any
 * other `OutOfMemoryError` makes the executor call its uncaught-exception handler, which exits with code 52.
 * The compact relations allocate plain arrays (`io.github.revhaus.enzyme.core.Alloc`), so the error is translated here,
 * at the two entry points: `CompactBroadcastMode.transform` and `CompactRelationSerde.read`.
 *
 * Nothing has to be freed: the arrays of a failed build or read are referenced only from the frames the error
 * unwinds (the relation's state is assigned after a successful read), so they are garbage once it leaves
 * `guard`. No memory was acquired from a memory manager.
 */
private[joins] object CompactMemory {

  def guard[T](body: => T): T =
    try {
      body
    } catch {
      case e: SparkOutOfMemoryError => throw e
      case e: OutOfMemoryError =>
        val requested = e match {
          case a: AllocationFailedError => a.requestedBytes()
          case _ => -1L
        }
        throw SparkShims.instance.outOfMemoryError(requested, e)
    }
}
