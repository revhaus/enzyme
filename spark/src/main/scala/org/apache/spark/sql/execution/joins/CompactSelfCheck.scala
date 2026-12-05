/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec
import org.apache.spark.sql.functions.broadcast
import org.apache.spark.sql.internal.SQLConf

/**
 * Checks on a trivial broadcast hash join that the mode really gets swapped in this deployment
 * (the swap relies on how AQE applies columnar rules to a new stage and on the `makeCopy` rebuild; another
 * plugin or a Spark patch release could change either). Planning only, no job. Runs in a new session (the
 * caller's settings and temp views are not touched), logs a warning per failed path, never throws.
 */
private[joins] object CompactSelfCheck extends Logging {

  final case class Result(path: String, ok: Boolean, detail: String)

  def run(session: SparkSession): Seq[Result] = {
    val results =
      try {
        val s = session.newSession()
        s.conf.set(CompactConf.ENABLED.key, "true")
        s.conf.set(CompactConf.MIN_ROWS_LONG.key, "0")
        s.conf.set(CompactConf.VERIFY.key, "false")
        Seq(guarded("noAqe")(noAqe(s)), guarded("aqeStageRule")(aqeStageRule(s)))
      } catch {
        case NonFatal(e) => Seq(Result("setup", ok = false, e.toString))
      }
    results.filterNot(_.ok).foreach { r =>
      logWarning(s"compact hashed relations: self-check '${r.path}' FAILED, broadcast hash joins on this " +
        s"path keep Spark's built-in relation (${r.detail})")
    }
    if (results.forall(_.ok)) {
      logInfo(s"compact hashed relations: self-check passed (${results.map(_.path).mkString(", ")})")
    }
    results
  }

  private def guarded(path: String)(body: => Result): Result =
    try body catch { case NonFatal(e) => Result(path, ok = false, e.toString) }

  private def join(s: SparkSession): DataFrame = {
    val probe = s.range(0, 8).toDF("k")
    val build = s.range(0, 4).selectExpr("id AS k", "id * 10 AS v")
    probe.join(broadcast(build), "k")
  }

  private def describe(exchanges: Seq[BroadcastExchangeExec]): String =
    exchanges.map(_.mode.getClass.getSimpleName).mkString("modes: [", ", ", "]")

  private def allSwapped(exchanges: Seq[BroadcastExchangeExec]): Boolean =
    exchanges.nonEmpty && exchanges.forall(_.mode.isInstanceOf[CompactBroadcastMode])

  /** AQE off: the prepared plan must carry the compact mode. Planning only. */
  private def noAqe(s: SparkSession): Result = {
    s.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
    val exchanges = SparkShims.instance.broadcastExchanges(join(s).queryExecution.executedPlan)
    Result("noAqe", allSwapped(exchanges), describe(exchanges))
  }

  /** What AQE does with a new broadcast stage: the columnar rules on a stock exchange as the root. */
  private def aqeStageRule(s: SparkSession): Result = {
    s.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
    val shims = SparkShims.instance
    val planned = shims.ensureRequirements(join(s).queryExecution.sparkPlan)
    val stock = planned.collectFirst { case b: BroadcastExchangeExec => b }
    stock match {
      case Some(b) if ReplaceBroadcastModeRule.isStock(b) =>
        val after = s.withActive(shims.applyColumnarRules(s, b))
        val ok = after match {
          case e: BroadcastExchangeExec => e.mode.isInstanceOf[CompactBroadcastMode]
          case _ => false
        }
        Result("aqeStageRule", ok, s"root after the columnar rules: ${after.nodeName}, " +
          describe(shims.broadcastExchanges(after)))
      case other =>
        Result("aqeStageRule", ok = false, s"no built-in broadcast exchange in the trivial plan: $other")
    }
  }
}
