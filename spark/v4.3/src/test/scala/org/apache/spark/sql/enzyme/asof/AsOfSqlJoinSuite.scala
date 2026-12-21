/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.plans.logical.AsOfJoin

/**
 * Spark 4.3: SQL `ASOF JOIN` (behind Spark's internal `spark.sql.join.asofJoin.enabled`) has its own sort-merge
 * operator and stays with Spark when the feature is on; `Dataset.joinAsOf` of the same version is captured.
 */
class AsOfSqlJoinSuite extends AsOfTestSupport {

  private def tables(): Unit = {
    spark.range(100).selectExpr("id as lid", "id % 5 as k", "id * 3 as t").createOrReplaceTempView("asof_l")
    spark.range(100).selectExpr("id as rid", "id % 5 as rk", "id * 3 - 1 as rt").createOrReplaceTempView("asof_r")
  }

  test("SQL ASOF JOIN keeps Spark's node and operator, with the same answer") {
    tables()
    def q: DataFrame = spark.sql("SELECT lid, rid FROM asof_l ASOF JOIN asof_r MATCH_CONDITION (t >= rt) " +
      "ON k = rk")
    withSQLConf("spark.sql.join.asofJoin.enabled" -> "true") {
      val off = runVanilla(q)
      withSQLConf(ASOF -> "true") {
        val d = q
        assert(d.queryExecution.analyzed.collectFirst { case j: AsOfJoin => j }.isDefined)
        assert(d.queryExecution.analyzed.collectFirst { case j: EnzymeAsOfJoin => j }.isEmpty)
        assert(sortedRows(d) == off)
        assert(enzymeExecs(d).isEmpty)
      }
    }
  }

  test("Dataset.joinAsOf of Spark 4.3 is captured") {
    val l = spark.range(100).selectExpr("id as lid", "id % 5 as k", "id * 3 as t")
    val r = spark.range(100).selectExpr("id as rid", "id % 5 as rk", "id * 3 - 1 as rt")
    def q: DataFrame = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner")
    val v = runVanilla(q)
    assert(runBoth(aqe = true)(q) == v)
  }
}
