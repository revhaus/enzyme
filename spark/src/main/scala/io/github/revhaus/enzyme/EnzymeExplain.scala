/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme

import org.apache.spark.sql.enzyme.EnzymeFeatures
import org.apache.spark.sql.execution.SparkPlan

/**
 * Enzyme's explain report for a physical plan, on every Spark version:
 * the same text the Spark 4 provider `EnzymeExplainGenerator` adds to `EXPLAIN`. On Spark 3.5, which has no
 * explain provider hook, this is the way to get it for one query:
 *
 * {{{
 *   df.collect()
 *   println(io.github.revhaus.enzyme.EnzymeExplain.explain(df.queryExecution.executedPlan))
 * }}}
 *
 * Every build is also logged at INFO by the driver (`enzyme broadcast: build of a broadcast hash join ...`).
 */
object EnzymeExplain {
  def explain(plan: SparkPlan): String = EnzymeFeatures.explain(plan)
}
