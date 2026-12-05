/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.util.concurrent.atomic.AtomicInteger

import scala.reflect.ClassTag

import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.SparkConf
import org.apache.spark.executor.Executor
import org.apache.spark.memory.SparkOutOfMemoryError
import org.apache.spark.serializer.{JavaSerializer, KryoSerializer, Serializer}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.types._

import io.github.revhaus.enzyme.core.{Alloc, AllocationFailedError}

/**
 * Heap exhaustion while a compact relation is built (driver) or deserialized (executors) surfaces as stock's
 * `SparkOutOfMemoryError`, which `Executor.isFatalError` does not treat as fatal: the task fails and is
 * retried, the executor stays (rather than exiting with code 52).
 * The heap error is injected through `Alloc.setHookForTests`, as a plain `OutOfMemoryError`.
 */
class CompactMemorySuite extends AnyFunSuite with BeforeAndAfterEach {
  import CompactRelationTestSupport._

  private val conf = CompactBuildConf(chunkShift = 12, buildThreads = 2)

  override def afterEach(): Unit = Alloc.setHookForTests(null)

  private def failOn(target: String): AtomicInteger = {
    val hits = new AtomicInteger()
    Alloc.setHookForTests { (_: Long, what: String) =>
      if (what == target) {
        hits.incrementAndGet()
        throw new OutOfMemoryError("Java heap space (injected)")
      }
    }
    hits
  }

  /** The error is stock's, non-fatal for an executor, and carries the heap error and the purpose. */
  private def assertTaskFailure(e: Throwable, target: String, hits: AtomicInteger, clue: String): Unit = {
    assert(e.isInstanceOf[SparkOutOfMemoryError], s"$clue: ${e.getClass}")
    assert(VersionTestSupport.errorCondition(e.asInstanceOf[SparkOutOfMemoryError]) == "UNABLE_TO_ACQUIRE_MEMORY", clue)
    assert(e.getMessage.startsWith("[UNABLE_TO_ACQUIRE_MEMORY] Unable to acquire"), clue)
    val cause = e.getCause.asInstanceOf[AllocationFailedError]
    assert(cause.what() == target, clue)
    assert(e.getMessage.contains(s" ${cause.requestedBytes()} bytes"), clue)
    assert(!Executor.isFatalError(e, 5), clue)
    assert(hits.get() > 0, clue)
  }

  private val shapes: Seq[(String, Shape, Boolean)] = Seq(
    ("long mphf, rows", Shape(Seq(LongType), Seq(StringType, IntegerType), 4000, 1), false),
    ("long dense, rows", Shape(Seq(LongType), Seq(StringType), 4000, 1, keyDomain = 3000), false),
    ("long mphf, v2 rows", Shape(Seq(LongType), Seq(IntegerType, LongType, DateType), 4000, 0), true),
    ("bytes, rows", Shape(Seq(StringType, IntegerType), Seq(LongType, StringType), 3000, 1), false),
    ("bytes, key-only", Shape(Seq(StringType, DateType), Nil, 3000, 1), false))

  private def build(side: BuildSide, typed: Boolean): HashedRelation =
    if (typed) side.compactTyped(conf) else side.compact(conf)

  /** The purposes a relation's deserialization allocates for. */
  private def readTargets(relation: HashedRelation): Seq[String] = {
    val index = relation match {
      case r: CompactLongHashedRelation => r.relationState.index
      case r: CompactBytesHashedRelation => r.relationState.index
      case other => fail(s"not compact: $other")
    }
    val dense = index.longIndex() != null && index.longIndex().isDense
    Seq(Alloc.ARENA_CHUNK) ++ (if (dense) Seq(Alloc.DENSE_TABLE) else Seq(Alloc.PILOTS, Alloc.ENTRY_TABLE))
  }

  private def serializers: Seq[(String, Serializer)] = Seq(
    "java" -> new JavaSerializer(new SparkConf(false)),
    "kryo" -> new KryoSerializer(new SparkConf(false)))

  for ((name, shape, typed) <- shapes) {
    test(s"executor: deserialization out of heap fails the task: $name") {
      val side = new BuildSide(shape, 5L)
      val relation = build(side, typed)
      if (typed) assert(relation.asInstanceOf[CompactLongHashedRelation].relationState.v2 != null)
      for ((how, serializer) <- serializers; target <- readTargets(relation)) {
        val instance = serializer.newInstance()
        val bytes = instance.serialize(relation)(ClassTag(relation.getClass))
        val hits = failOn(target)
        val e = intercept[Throwable](instance.deserialize[HashedRelation](bytes.duplicate()))
        assertTaskFailure(e, target, hits, s"$name, $how, $target")
        Alloc.setHookForTests(null)
        // the next attempt (the retried task) reads the same bytes
        assertSameAnswers(s"$name, $how, retry", side.stock(),
          instance.deserialize[HashedRelation](bytes.duplicate()), side)
      }
    }
  }

  private val buildTargets = Seq(Alloc.STAGED_KEYS, Alloc.ARENA_CHUNK, Alloc.BUILD_BUFFER, Alloc.ENTRY_TABLE,
    Alloc.PILOTS)

  for ((name, shape, typed) <- shapes) {
    test(s"driver: build out of heap fails with SparkOutOfMemoryError: $name") {
      val side = new BuildSide(shape, 9L)
      val dense = shape.keyDomain > 0
      val targets =
        if (dense) Seq(Alloc.STAGED_KEYS, Alloc.ARENA_CHUNK, Alloc.BUILD_BUFFER, Alloc.DENSE_TABLE)
        else buildTargets
      for (target <- targets) {
        val mode = new CompactBroadcastMode(side.modeKey, false, conf, verify = false,
          if (typed) Some(side.schema.map(_.dataType)) else None)
        val hits = failOn(target)
        val e = intercept[Throwable](mode.transform(side.rows.iterator.asInstanceOf[Iterator[InternalRow]],
          Some(side.rows.length.toLong)))
        assertTaskFailure(e, target, hits, s"$name, $target")
      }
    }
  }

  test("driver: staging of a null-aware build with stock-like sizes") {
    val side = new BuildSide(Shape(Seq(LongType), Seq(StringType), 2000, 1), 3L)
    val mode = new CompactBroadcastMode(side.modeKey, true, conf.copy(stockLikeSize = true), verify = false)
    val hits = failOn(Alloc.STAGING_CHUNK)
    val e = intercept[Throwable](mode.transform(side.rows.iterator.asInstanceOf[Iterator[InternalRow]],
      Some(side.rows.length.toLong)))
    assertTaskFailure(e, Alloc.STAGING_CHUNK, hits, "null-aware")
  }

  test("driver: the verified build (spark.enzyme.broadcast.verify) fails the same way") {
    val side = new BuildSide(Shape(Seq(StringType), Seq(LongType), 2000, 1), 4L)
    val mode = new CompactBroadcastMode(side.modeKey, false, conf, verify = true)
    val hits = failOn(Alloc.ARENA_CHUNK)
    val e = intercept[Throwable](mode.transform(side.rows.iterator.asInstanceOf[Iterator[InternalRow]],
      Some(side.rows.length.toLong)))
    assertTaskFailure(e, Alloc.ARENA_CHUNK, hits, "verify")
  }

  test("a heap error of unknown size gets stock's hash-map error; Spark's own passes unchanged") {
    val e = intercept[SparkOutOfMemoryError](CompactMemory.guard(throw new OutOfMemoryError("elsewhere")))
    assert(VersionTestSupport.errorCondition(e) == "_LEGACY_ERROR_TEMP_2107")
    assert(e.getCause.getMessage == "elsewhere")
    assert(!Executor.isFatalError(e, 5))
    val spark = SparkShims.instance.outOfMemoryError(10, null)
    assert(intercept[SparkOutOfMemoryError](CompactMemory.guard(throw spark)) eq spark)
    // the premise: a plain heap error is fatal for an executor (exit code 52)
    assert(Executor.isFatalError(new OutOfMemoryError("plain"), 5))
  }
}
