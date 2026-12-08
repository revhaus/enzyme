/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.bench

import java.util.concurrent.TimeUnit

import org.openjdk.jmh.annotations._

import org.apache.spark.sql.execution.joins._

/**
 * Build time of one relation from rows generated up front ([[BenchData.PackedRows]]), as the driver builds a
 * broadcast. One operation = one build; every iteration starts after a full GC. `threads`:
 * `spark.enzyme.broadcast.build.threads` (ignored by the built-in relation). `value`: narrow (24-byte rows)
 * or fixed17 (17 fixed-width value columns, v2 records).
 */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.SingleShotTime))
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Threads(1)
class BuildBenchmark {
  @Param(Array("builtin", "enzyme")) var impl: String = _
  @Param(Array("long", "dense", "string")) var key: String = _
  @Param(Array("narrow", "fixed17")) var value: String = _
  @Param(Array("1000000", "10000000")) var rows: Int = _
  @Param(Array("4")) var threads: Int = _

  private var shape: BenchData.Shape = _
  private var input: BenchData.PackedRows = _
  private var conf: CompactBuildConf = _

  @Setup(Level.Trial)
  def setup(): Unit = {
    shape = BenchData.Shape(key, value, rows)
    input = new BenchData.PackedRows(shape)
    conf = CompactBuildConf(buildThreads = threads)
    val r = BenchData.build(impl, shape, input.iterator, conf)
    println(s"\n[build-setup] impl=$impl threads=$threads shape=${shape.name} class=${r.getClass.getSimpleName} " +
      s"estimatedSize=${r.estimatedSize}" + (if (impl == "enzyme") s" $r" else ""))
  }

  @Setup(Level.Iteration)
  def gc(): Unit = System.gc()

  @Benchmark
  def build(): HashedRelation = BenchData.build(impl, shape, input.iterator, conf)
}
