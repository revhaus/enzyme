/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.enzyme.EnzymeFeature
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.joins.AsOfHashedRelation

/**
 * The `asof` feature: Spark's `AsOfJoin` logical node (`Dataset.joinAsOf`) is captured before the optimizer
 * rewrites it into a correlated subquery ([[CaptureAsOfJoin]]) and planned as a broadcast as-of join
 * ([[EnzymeBroadcastAsOfJoinExec]]) or a shuffled sort-merge join with a cursor ([[EnzymeAsOfJoinExec]]).
 * Settings `spark.enzyme.asof.*` ([[AsOfConf]]); off by default.
 */
private[sql] object AsOfFeature extends EnzymeFeature {
  override val name: String = AsOfConf.Feature

  override def registerConf(): Unit = AsOfConf.register()

  override def inject(extensions: SparkSessionExtensions): Unit = {
    // Post-hoc resolution: after DeduplicateRelations (self joins), before CheckAnalysis and before the
    // optimizer's Finish Analysis batch, where RewriteAsOfJoin runs.
    extensions.injectPostHocResolutionRule(session => CaptureAsOfJoin(session))
    extensions.injectOptimizerRule(_ => PushLeftFilterThroughAsOfJoin)
    extensions.injectPlannerStrategy(session => AsOfJoinStrategy(session))
  }

  // the broadcast value of the broadcast as-of join (its key directory is a relation of the broadcast feature)
  override def kryoClasses: Seq[Class[_]] = Seq(classOf[AsOfHashedRelation])

  override def explain(plan: SparkPlan): Option[String] = AsOfExplain.describe(plan)
}
