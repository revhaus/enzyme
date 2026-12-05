/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.functions.broadcast

/** The Spark 4 explain provider: registered by conf, its block appears in EXPLAIN output. */
class EnzymeExplainGeneratorSuite extends CompactSessionTestBase {
  override protected def sessionConf: Map[String, String] = Map(
    "spark.sql.extendedExplainProviders" -> "io.github.revhaus.enzyme.EnzymeExplainGenerator",
    "spark.sql.autoBroadcastJoinThreshold" -> "-1")

  private def join() =
    spark.range(0, 1000).toDF("k").join(broadcast(spark.range(0, 100).selectExpr("id AS k", "id AS v")), "k")

  for (aqe <- Seq(true, false)) {
    test(s"AQE $aqe: EXPLAIN shows the Enzyme block before and after execution") {
      withSQLConf(AQE -> aqe.toString) {
        val df = join()
        val before = df.queryExecution.explainString(org.apache.spark.sql.execution.FormattedMode)
        assert(before.contains("== Extended Information (Enzyme) =="), before)
        assert(before.contains("broadcast:\nbroadcast hash join 1: build keys [k]"), before)
        assert(before.contains(if (aqe) "pending: adaptive execution" else "compact mode; not built yet"), before)
        df.collect()
        val after = df.queryExecution.explainString(org.apache.spark.sql.execution.ExtendedMode)
        assert(after.contains("compact relation: CompactLongHashedRelation"), after)
        info(after.substring(after.indexOf("== Extended Information (Enzyme) ==")))
      }
    }
  }

  test("SQL EXPLAIN includes the block; without the provider it does not") {
    val text = spark.sql("EXPLAIN SELECT /*+ BROADCAST(b) */ * FROM range(10) a JOIN range(5) b ON a.id = b.id")
      .collect().map(_.getString(0)).mkString
    assert(text.contains("== Extended Information (Enzyme) ==") && text.contains("broadcast hash join 1"), text)
    val key = "spark.sql.extendedExplainProviders"
    val saved = spark.conf.get(key)
    spark.conf.unset(key)
    try {
      val plain = join().queryExecution.explainString(org.apache.spark.sql.execution.SimpleMode)
      assert(!plain.contains("Enzyme"), plain)
    } finally {
      spark.conf.set(key, saved)
    }
  }
}
