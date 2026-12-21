/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import java.util.IdentityHashMap

import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.{Backward, Forward}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ReusedExchangeExec}
import org.apache.spark.sql.execution.joins.AsOfBroadcastMode

/**
 * The `asof` part of the extended explain information (`EnzymeExplainGenerator` on Spark 4,
 * `EnzymeExplain.explain` on every version): one entry per Enzyme as-of join of the plan, with the operator,
 * the join it runs, and for the broadcast operator what its relation holds once the broadcast has run. Reads
 * the plan only.
 */
private[asof] object AsOfExplain {

  /** The report, or None when the plan has no Enzyme as-of join (the block is left out). */
  def describe(plan: SparkPlan): Option[String] = {
    val joins = nodes(plan).collect { case e: EnzymeAsOfExec => e }
    if (joins.isEmpty) None
    else Some(joins.zipWithIndex.map { case (j, i) => describe(i + 1, j) }.mkString)
  }

  private def describe(n: Int, j: EnzymeAsOfExec): String = {
    val (kind, body) = j match {
      case b: EnzymeBroadcastAsOfJoinExec =>
        val report = nodes(b.right).collectFirst {
          case e: BroadcastExchangeExec if e.mode.isInstanceOf[AsOfBroadcastMode] =>
            e.mode.asInstanceOf[AsOfBroadcastMode].lastReport
        }.flatten
        ("broadcast", report.map(_.lines).getOrElse(Seq("relation: not built yet (its size and layout are known " +
          "once the broadcast has run)")))
      case _ =>
        ("shuffled sort-merge", Seq("both sides hash partitioned by the keys and sorted by (keys, as-of value); " +
          "one pass per partition"))
    }
    val keys =
      if (j.leftKeys.isEmpty) "no equality key"
      else s"keys ${names(j.leftKeys)} = ${names(j.rightKeys)}"
    val direction = j.direction match {
      case Backward => "backward"
      case Forward => "forward"
      case _ => "nearest"
    }
    val header = s"as-of join $n: $kind, $keys, as-of ${j.leftAsOf.sql} / ${j.rightAsOf.sql}, $direction" +
      (if (j.allowExactMatches) "" else ", no exact matches") + (if (j.hasTolerance) ", tolerance" else "") +
      s", ${j.joinType.sql.toLowerCase(java.util.Locale.ROOT)}, ties ${j.ties}\n"
    header + body.map(line => s"  $line\n").mkString
  }

  private def names(exprs: Seq[Expression]): String =
    exprs.map(e => try e.sql catch { case NonFatal(_) => e.toString }).mkString("[", ", ", "]")

  /** Every node of a plan: through adaptive plans, query stages and reused exchanges. */
  private def nodes(plan: SparkPlan): Seq[SparkPlan] = {
    val seen = new IdentityHashMap[SparkPlan, AnyRef]()
    val out = new ArrayBuffer[SparkPlan]()
    def walk(p: SparkPlan): Unit = if (seen.put(p, p) == null) {
      out += p
      p match {
        case a: AdaptiveSparkPlanExec => walk(a.executedPlan)
        case s: QueryStageExec => walk(s.plan)
        case r: ReusedExchangeExec => walk(r.child)
        case _ =>
          p.children.foreach(walk)
          p.subqueries.foreach(walk)
      }
    }
    walk(plan)
    out.toSeq
  }
}
