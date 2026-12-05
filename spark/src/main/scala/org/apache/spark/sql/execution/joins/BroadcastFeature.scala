/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.enzyme.EnzymeFeature
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf

/**
 * The `broadcast` feature: compact hashed relations for broadcast hash joins. Settings
 * `spark.enzyme.broadcast.*` ([[CompactConf]]), metrics `broadcast.build.<outcome>` and
 * `broadcast.rule.<outcome>` in the `enzyme` source, startup check `spark.enzyme.broadcast.startupCheck`.
 */
private[sql] object BroadcastFeature extends EnzymeFeature {
  override val name: String = CompactConf.Feature

  override def registerConf(): Unit = CompactConf.register()

  override def inject(extensions: SparkSessionExtensions): Unit =
    extensions.injectColumnar(session => new CompactColumnarRule(session))

  override def gauges: Seq[(String, () => Long)] =
    CompactBuildStats.gauges("build", CompactBuildStats.Outcomes) ++
      CompactRuleStats.gauges("rule", CompactRuleStats.Outcomes)

  override def startupCheck(session: SparkSession): Option[() => Unit] =
    session.sessionState.conf.getConf(CompactConf.STARTUP_CHECK) match {
      case "off" => None
      case _ => Some(() => CompactRuntime.runSelfCheck(session))
    }

  override def kryoClasses: Seq[Class[_]] = CompactRelations.kryoClasses

  override def explain(plan: SparkPlan): Option[String] = Some(CompactExplain.describe(plan, SQLConf.get))
}
