/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme

import org.apache.spark.sql.ExtendedExplainGenerator
import org.apache.spark.sql.enzyme.EnzymeFeatures
import org.apache.spark.sql.execution.SparkPlan

/**
 * Enzyme's section of `EXPLAIN` and of the plan description in the SQL UI (Spark 4.0 and later):
 *
 * `spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator`
 *
 * Adds a block "== Extended Information (Enzyme) ==" with each feature's report; for `broadcast`, one entry
 * per broadcast hash join: compact or Spark's built-in relation, the fallback reason, and once the broadcast
 * has run the index, value format, keys, rows, sizes and build time. It reads the plan only, so it costs
 * nothing unless a plan is explained or rendered.
 *
 * Version-specific source: `ExtendedExplainGenerator` exists from Spark 4.0 on; Spark 3.5 has no such hook
 * (the report itself is shared code, `EnzymeFeatures.explain`).
 */
class EnzymeExplainGenerator extends ExtendedExplainGenerator {
  override def title: String = "Enzyme"

  override def generateExtendedInfo(plan: SparkPlan): String = EnzymeFeatures.explain(plan)
}
