/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.catalyst.plans.physical.BroadcastMode
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec
import org.apache.spark.sql.execution.metric.SQLMetric

/**
 * The broadcast exchange of a hash join after the swap: Spark's `BroadcastExchangeExec` with the compact mode
 * and the SQL metrics of [[CompactExchangeMetrics]]. `BroadcastExchangeExec`
 * keeps its metrics in a fixed `lazy val` map, so new metrics need a subclass; everything else is inherited:
 * the build (`relationFuture` calls `mode.transform`), equality and canonical form (equal to the built-in
 * exchange of the same mode and child, so exchange reuse and DPP are unchanged), and the node name
 * `BroadcastExchange`.
 *
 * Code that matches `case b: BroadcastExchangeExec` sees it as the built-in exchange; code that compares the
 * exact class does not (the rule relies on that to leave swapped exchanges alone). Spark 4.1's real-time
 * streaming allowlist compares class names, but only for operators above a real-time source; a broadcast
 * build side is not such an operator in practice.
 *
 * Copies keep the class: `withNewChildInternal` and `copy` are overridden here (`copy` keeps it when the new
 * mode is compact), and `makeCopy` calls this constructor.
 *
 * Observability state belongs to one materialization: every
 * instance takes its own copy of the mode ([[CompactBroadcastMode.forNewExchange]]), and the mode holds the
 * report of its build and the extra SQL metrics. An instance builds its relation once (`relationFuture`),
 * and Spark shares a materialization only through reuse (`ReusedExchangeExec`, the AQE stage cache), which
 * points at the same instance; so a copy that has not built shows no report, and builds of other copies do
 * not overwrite this one's. The built-in exchange has the same rule for its own metrics (a `lazy val` per
 * instance).
 */
class CompactBroadcastExchangeExec(mode0: CompactBroadcastMode, buildPlan: SparkPlan)
  extends BroadcastExchangeExec(mode0.forNewExchange(), buildPlan) {

  /** This instance's own mode (a fresh copy of the one it was created with). */
  def compactMode: CompactBroadcastMode = mode.asInstanceOf[CompactBroadcastMode]

  override lazy val metrics: Map[String, SQLMetric] =
    SparkShims.instance.broadcastExchangeMetrics(sparkContext) ++ compactMode.sqlMetrics(sparkContext)

  override def nodeName: String = "BroadcastExchange"

  /**
   * A no-op, as in Spark 4.1's `BroadcastExchangeExec`: an
   * exchange builds once, so a reset before a second action on the same plan (`Dataset.withAction`) would
   * clear the metrics for good. Spark 3.5 and 4.0 inherit `SparkPlan.resetMetrics`, which does clear them.
   */
  override def resetMetrics(): Unit = {}

  override protected def withNewChildInternal(newChild: SparkPlan): BroadcastExchangeExec =
    new CompactBroadcastExchangeExec(compactMode, newChild)

  /**
   * The inherited case-class `copy` would return a plain `BroadcastExchangeExec`, which keeps the compact mode
   * but loses the extra metrics. With a compact mode the copy is
   * of this class; with any other mode it is the built-in exchange, as before.
   */
  override def copy(mode: BroadcastMode = this.mode, child: SparkPlan = this.child): BroadcastExchangeExec =
    mode match {
      case compact: CompactBroadcastMode => new CompactBroadcastExchangeExec(compact, child)
      case other => BroadcastExchangeExec(other, child)
    }
}
