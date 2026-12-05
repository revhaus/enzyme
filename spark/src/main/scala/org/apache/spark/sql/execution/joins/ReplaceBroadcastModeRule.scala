/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import scala.util.control.NonFatal

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.enzyme.{EnzymeRuntime, OutcomeCounters}
import org.apache.spark.sql.execution.{ColumnarRule, SparkPlan}
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec

/**
 * Replaces the mode of stock broadcast exchanges that feed hash joins by [[CompactBroadcastMode]].
 * Registered once, as a columnar rule (`SparkSessionExtensions.injectColumnar`):
 *
 *  - AQE: `AdaptiveSparkPlanExec.newQueryStage` applies the columnar rules to every new exchange as the root
 *    of its own tree and builds the stage from the result, so the swap happens exactly once per stage, for
 *    joins planned up front, joins converted at runtime and subquery plans alike. The other applications
 *    under AQE (the final stage, the plan around `AdaptiveSparkPlanExec`) see no bare exchange.
 *  - No AQE: the rule sees the whole prepared plan once and rebuilds the ancestors of every exchange
 *    ([[SparkShims.rebuildWithSwappedExchanges]]).
 *
 * Both cases are the same call: the rebuild handles a root exchange and never enters AQE nodes.
 *
 * Only an exchange whose class is exactly `BroadcastExchangeExec` and whose mode class is exactly
 * `HashedRelationBroadcastMode` is replaced; nodes of other plugins and already swapped exchanges are left
 * alone, so the rule is idempotent. It never fails a query: any error keeps the plan as it was.
 */
case class ReplaceBroadcastModeRule(session: SparkSession) extends Rule[SparkPlan] {
  import ReplaceBroadcastModeRule._

  override def apply(plan: SparkPlan): SparkPlan = {
    try {
      val sqlConf = conf
      if (!CompactConf.enabled(sqlConf)) {
        plan
      } else {
        EnzymeRuntime.onFirstUse(session)
        val buildConf = CompactConf.snapshot(sqlConf)
        val verify = sqlConf.getConf(CompactConf.VERIFY)
        val shims = SparkShims.instance
        val result = shims.rebuildWithSwappedExchanges(plan, exchange =>
          if (isStock(exchange)) {
            val stock = exchange.mode.asInstanceOf[HashedRelationBroadcastMode]
            CompactRuleStats.count("swapped")
            Some(shims.withCompactMode(exchange,
              new CompactBroadcastMode(stock.key, stock.isNullAware, buildConf, verify,
                Some(exchange.child.output.map(_.dataType)))))
          } else {
            None
          })
        if (containsStock(result, shims)) {
          // an exchange in a place the rebuild does not enter; the join still works, on the stock relation
          CompactRuleStats.count("missed")
          if (CompactRuleStats.value("missed") <= MaxWarnings) {
            logWarning("enzyme broadcast: a broadcast exchange of a hash join was not switched to the compact " +
              "relation and keeps Spark's built-in relation (counter broadcast.rule.missed; EXPLAIN with " +
              "spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator shows " +
              s"which one); plan:\n${result.treeString}")
          }
        }
        result
      }
    } catch {
      case NonFatal(e) =>
        CompactRuleStats.count("error")
        if (CompactRuleStats.value("error") <= MaxWarnings) {
          logWarning("compact hashed relations: the rule failed, the plan keeps Spark's built-in relations", e)
        }
        plan
    }
  }
}

object ReplaceBroadcastModeRule {
  private val MaxWarnings = 20

  /** Exact classes only: a subclass of either belongs to somebody else (or is already ours). */
  def isStock(exchange: BroadcastExchangeExec): Boolean =
    exchange.getClass == classOf[BroadcastExchangeExec] &&
      exchange.mode.getClass == classOf[HashedRelationBroadcastMode]

  private def containsStock(plan: SparkPlan, shims: SparkShims): Boolean = {
    def walk(p: SparkPlan): Boolean = !shims.isAdaptiveNode(p) && (
      (p match {
        case b: BroadcastExchangeExec => isStock(b)
        case _ => false
      }) || p.children.exists(walk) || p.subqueries.exists(walk))
    walk(plan)
  }
}

/** Swaps, exchanges the rule could not reach, and rule failures. */
private[joins] object CompactRuleStats extends OutcomeCounters {
  val Outcomes: Seq[String] = Seq("swapped", "missed", "error")
}

/** The columnar rule that carries [[ReplaceBroadcastModeRule]]; nothing columnar happens here. */
class CompactColumnarRule(session: SparkSession) extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = ReplaceBroadcastModeRule(session)
}
