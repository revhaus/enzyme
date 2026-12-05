/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.SparkContext
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.DataType

/**
 * The stock broadcast mode with a different `transform`: it builds a compact relation, or the stock one when
 * the compact one does not apply.
 *
 * It must stay equal to the mode it replaces: `equals` and `canonicalized` are the
 * inherited case-class members over `(key, isNullAware)`, and `hashCode` is the stock mode's, so
 * `BroadcastPartitioning.satisfies`, exchange reuse and dynamic partition pruning treat both alike, and the
 * canonical form is a plain `HashedRelationBroadcastMode`. The settings are a snapshot taken by the rule on
 * the driver; they are not part of the equality (two exchanges that differ only in them are the same
 * exchange for Spark, and whichever is built first serves both). The same holds for `valueTypes`, the types
 * of the build columns (the output of the exchange's child), which the v2 value format needs.
 *
 * `transform` runs on the driver (`BroadcastExchangeExec.relationFuture`), so the snapshot is transient.
 *
 * Observability: the mode owns the extra SQL metrics of its exchange
 * ([[CompactBroadcastExchangeExec]], created on first use) and keeps the report of its last build for EXPLAIN.
 * Each exchange instance has its own mode instance ([[forNewExchange]]), so both describe that exchange's
 * materialization. Report and metrics are set together, under the mode's lock, once per build, after it; a
 * build clears the size metrics that do not apply to its outcome.
 */
class CompactBroadcastMode(
    modeKey: Seq[Expression],
    nullAware: Boolean,
    @transient private[joins] val buildConf: CompactBuildConf,
    private[joins] val verify: Boolean,
    @transient private[joins] val valueTypes: Option[Seq[DataType]] = None)
  extends HashedRelationBroadcastMode(modeKey, nullAware) {

  private def effectiveConf: CompactBuildConf = if (buildConf == null) CompactBuildConf() else buildConf

  @transient @volatile private var report: CompactBuildReport = _
  @transient private var metrics: Map[String, SQLMetric] = _

  /** The report of the last build of this mode (driver), None before the broadcast has run. */
  private[joins] def lastReport: Option[CompactBuildReport] = Option(report)

  /** The snapshot of `spark.enzyme.broadcast.dateAsLong.enabled` (how a single date-like key is indexed). */
  private[joins] def longIndexForFixedKeys: Boolean = effectiveConf.longIndexForFixedKeys

  /**
   * The same mode (settings included) without observability state, for a new exchange instance
   * ([[CompactBroadcastExchangeExec]]): equal to this one, so plans and reuse see no difference.
   */
  private[joins] def forNewExchange(): CompactBroadcastMode =
    new CompactBroadcastMode(key, isNullAware, buildConf, verify, valueTypes)

  /** The exchange's extra SQL metrics ([[CompactExchangeMetrics]]), created on first use. */
  private[joins] def sqlMetrics(sc: SparkContext): Map[String, SQLMetric] = synchronized {
    if (metrics == null) metrics = CompactExchangeMetrics.create(sc)
    metrics
  }

  /**
   * Publishes a build: the report and the metrics change together under the lock (concurrent builds of one
   * mode, possible when code other than its exchange calls `transform`, cannot interleave them).
   */
  private def record(r: CompactBuildReport): Unit = synchronized {
    report = r
    if (metrics != null) CompactExchangeMetrics.record(metrics, r)
  }

  override def transform(rows: Array[InternalRow]): HashedRelation =
    transform(rows.iterator, Some(rows.length.toLong))

  override def transform(rows: Iterator[InternalRow], sizeHint: Option[Long]): HashedRelation = {
    // transient: null on an instance that went through serialization
    val types = if (valueTypes == null) None else valueTypes
    val start = System.nanoTime()
    var built: CompactBuildReport = null
    val sink: CompactBuildReport.Sink = r => built = r
    // heap exhaustion surfaces as stock's SparkOutOfMemoryError (CompactMemory)
    val relation = CompactMemory.guard {
      if (verify) {
        CompactRelationVerifier.buildVerified(rows, key, isNullAware, effectiveConf, types, sink)
      } else {
        CompactRelationBuilder.build(rows, key, sizeHint, isNullAware, effectiveConf, types, sink)
      }
    }
    if (built != null) {
      val report = built.copy(reportedSize = relation.estimatedSize, buildNanos = System.nanoTime() - start)
      record(report)
      CompactExplain.logBuild(this, report)
    }
    relation
  }

  /** Shown by EXPLAIN and the UI, so that the swap is visible; `equals` does not use it. */
  override def productPrefix: String = "CompactBroadcastMode"

  // Explicit, not the inherited case-class hashCode: Spark builds compiled with Scala 2.13 before 2.13.17
  // (4.0.x, 3.5_2.13) mix `productPrefix` into the generated hash, so the overridden prefix above would give
  // an equal mode a different hash there. 4.1.4 is not affected.
  override def hashCode: Int = HashedRelationBroadcastMode(key, isNullAware).hashCode
}
