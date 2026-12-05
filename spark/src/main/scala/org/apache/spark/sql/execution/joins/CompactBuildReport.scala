/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.SparkContext
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}

/**
 * How one build of a broadcast relation ended. The builder reports it once
 * per build, [[CompactBroadcastMode]] keeps the last one for EXPLAIN ([[CompactExplain]]) and copies its numbers
 * into the SQL metrics of the exchange ([[CompactExchangeMetrics]]). Nothing here is touched per probe.
 *
 * @param outcome `compact`, `fallback` (Spark's built-in relation was built), `empty` or `allNullKeys` (Spark's
 *                singletons, as Spark builds them)
 * @param reason the fallback reason (a `broadcast.build.<reason>` counter), for `fallback` only
 * @param detail the fallback message of the core builder, when it gave one
 * @param relation the class of the relation built (simple name)
 * @param index `dense` or `perfect hash` (compact only)
 * @param key how the key is indexed: `long`, `date as long`, `timestamp / decimal as long`, `key bytes`
 * @param values how the rows are kept: `rows`, `v2 records`, `rebuilt from the key`, `none (NOT IN)`
 * @param keys distinct keys (compact only; -1 when not known)
 * @param rows stored rows with a non-null key (compact only; -1 when not known)
 * @param sizeBytes the relation's real size in memory: the compact one's, or the built-in one's
 * @param builtinSizeEstimate compact only: the size Spark's built-in relation of the same rows would have
 *                            (`StockSizeEstimate`), -1 when not known
 * @param reportedSize what the driver reported to planning (`estimatedSize`, the exchange's data size)
 * @param buildNanos time of the build, fallbacks included
 */
private[joins] final case class CompactBuildReport(
    outcome: String,
    reason: String = null,
    detail: String = null,
    relation: String = null,
    index: String = null,
    key: String = null,
    values: String = null,
    keys: Long = -1,
    rows: Long = -1,
    sizeBytes: Long = -1,
    builtinSizeEstimate: Long = -1,
    reportedSize: Long = -1,
    buildNanos: Long = -1) {

  def isCompact: Boolean = outcome == CompactBuildReport.Compact
  def isFallback: Boolean = outcome == CompactBuildReport.Fallback
}

private[joins] object CompactBuildReport {
  val Compact = "compact"
  val Fallback = "fallback"
  val Empty = "empty"
  val AllNullKeys = "allNullKeys"

  /** Receives the report of a build; the builder calls it once per build that returns a relation. */
  type Sink = CompactBuildReport => Unit

  val Ignore: Sink = _ => ()
}

/**
 * The SQL metrics the compact mode adds to its broadcast exchange ([[CompactBroadcastExchangeExec]]), shown in
 * the Spark UI next to the exchange's own `data size`, `time to build` and the others. Set once per build on the
 * driver, in `CompactBroadcastMode.transform`; the exchange posts them with its own metrics right after the
 * build (`BroadcastExchangeExec.relationFuture`, `SQLMetrics.postDriverMetricUpdates`).
 */
private[joins] object CompactExchangeMetrics {
  val CompactSize = "compactSize"
  val BuiltinSize = "builtinSize"
  val CompactBuilds = "compactBuilds"
  val Fallbacks = "fallbacks"

  val Names: Seq[String] = Seq(CompactSize, BuiltinSize, CompactBuilds, Fallbacks)

  def create(sc: SparkContext): Map[String, SQLMetric] = Map(
    CompactSize -> SQLMetrics.createSizeMetric(sc, "compact relation size"),
    BuiltinSize -> SQLMetrics.createSizeMetric(sc, "built-in relation size (estimate if compact)"),
    CompactBuilds -> SQLMetrics.createMetric(sc, "compact relations built"),
    Fallbacks -> SQLMetrics.createMetric(sc, "fallbacks to the built-in relation"))

  /**
   * The metrics of one build. The size metrics show this build only: a value that does not apply to its
   * outcome (the compact size after a fallback, both sizes after an empty build) is reset to "not set", not
   * left from an earlier build of the same mode. The counters count builds.
   */
  def record(metrics: Map[String, SQLMetric], report: CompactBuildReport): Unit = {
    def setSize(name: String, value: Long): Unit =
      if (value >= 0) metrics(name).set(value) else metrics(name).reset()
    if (report.isCompact) {
      metrics(CompactBuilds) += 1
      setSize(CompactSize, report.sizeBytes)
      setSize(BuiltinSize, report.builtinSizeEstimate)
    } else if (report.isFallback) {
      metrics(Fallbacks) += 1
      setSize(CompactSize, -1)
      setSize(BuiltinSize, report.sizeBytes)
    } else {
      setSize(CompactSize, -1)
      setSize(BuiltinSize, -1)
    }
  }
}
