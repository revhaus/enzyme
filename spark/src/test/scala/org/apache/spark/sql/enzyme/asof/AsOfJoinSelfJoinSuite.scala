/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, lit, max, row_number}

/**
 * Self joins whose two sides share a subtree that produces attributes (a window or an aggregate) and differ
 * only by a projection that re-aliases the columns under the same names (`toDF(columns)`,
 * `select(col(c).as(c))`): the Enzyme node must not let the two sides end up with the same attributes, so
 * every answer equals Spark's own rewrite, with both operators. Spark 4.0+ renews the hidden attributes of the
 * right side in the analyzer and the join is captured; Spark 3.5 does not, and the join stays with Spark
 * (`CaptureAsOfJoin.sharedAttributes`). Aliased sides (`l.as("a")`, `l.as("b")`) are captured on every version.
 */
class AsOfJoinSelfJoinSuite extends AsOfTestSupport {

  /** Whether a re-aliased right side is captured: Spark 4.0+ only. */
  private val realiasCaptured = !org.apache.spark.SPARK_VERSION.startsWith("3.")

  /** Keys 0..3, times 0, 5, 10, ... per key (distinct within a key, so the row numbers are deterministic). */
  private def base(): DataFrame =
    spark.range(80).selectExpr("id % 4 as k", "(id div 4) * 5 + (id % 4) as ts", "id as lid")

  private def withRn(): DataFrame =
    base().withColumn("rn", row_number().over(Window.partitionBy("k").orderBy("ts")))

  /**
   * Per (k, g) the latest time, kept when above 7 (a HAVING filter between the projection and the aggregate).
   * The times are cubes plus the key (a^3 + c^3 = 2 b^3 only for a = b = c): no value is at the same distance
   * from two others of its key, so `nearest` has no ties.
   */
  private def derived(): DataFrame =
    spark.range(80).selectExpr("id % 4 as k", "id % 10 as g", "pow(id div 4, 3) + id % 4 as ts")
      .withColumn("ts", col("ts").cast("bigint"))
      .groupBy("k", "g").agg(max("ts").as("x")).where(col("x") > 7)

  private def realias(df: DataFrame): DataFrame = df.select(df.columns.map(c => col(c).as(c)): _*)

  /**
   * The vanilla answer (feature off) equals the answer of both Enzyme operators, and those run when
   * `captured`; when not `captured`, Spark's plan runs with the feature on.
   */
  private def check(captured: Boolean)(q: => DataFrame): Seq[String] = {
    val vanilla = runVanilla(q)
    assert(vanilla.nonEmpty)
    for (aqe <- Seq(false, true)) {
      if (captured) {
        assert(runEnzyme(aqe)(q) == vanilla, s"shuffled operator, AQE $aqe")
        assert(runBroadcast(aqe)(q) == vanilla, s"broadcast operator, AQE $aqe")
      } else {
        for (b <- Seq(false, true)) withSQLConf(ASOF -> "true", BROADCAST -> b.toString, AQE -> aqe.toString) {
          val d = q
          assert(sortedRows(d) == vanilla, s"broadcast $b, AQE $aqe")
          assert(enzymeExecs(d).isEmpty, d.queryExecution.executedPlan.treeString)
        }
      }
    }
    vanilla
  }

  private def rnQuery(l: DataFrame, r: DataFrame, how: String): DataFrame =
    joinAsOfUsing(l, r, l("ts"), r("ts"), Seq("k"), how, exact = false)
      .select(l("lid"), l("ts"), l("rn"), r("ts").as("rts"), r("rn").as("rrn"))

  for (how <- Seq("inner", "left")) {
    test(s"self join over a window, right side toDF(columns) ($how)") {
      val l = withRn()
      val r = l.toDF(l.columns: _*)
      val v = check(realiasCaptured)(rnQuery(l, r, how))
      // the previous row of the key: its row number is one less
      assert(v.exists(_.endsWith(",2,1]")), v.take(5))
    }

    test(s"self join over a window, right side select(col(c).as(c)) ($how)") {
      val l = withRn()
      val r = realias(l)
      check(realiasCaptured)(rnQuery(l, r, how))
    }

    test(s"self join over a window, aliased sides ($how)") {
      val l = withRn()
      val (a, b) = (l.as("a"), l.as("b"))
      check(captured = true) {
        joinAsOf(a, b, col("a.ts"), col("b.ts"), col("a.k") === col("b.k"), how, exact = false)
          .select(col("a.lid"), col("a.rn"), col("b.ts"), col("b.rn"))
      }
    }
  }

  private def derivedQuery(l: DataFrame, r: DataFrame, tol: Column, direction: String): DataFrame =
    joinAsOfUsing(l, r, l("x"), r("x"), Seq("k"), "left", tolerance = tol, exact = false, direction = direction)
      .select(l("k"), l("g"), l("x"), r("g").as("rg"), r("x").as("rx"))

  for ((direction, tol) <- Seq("backward" -> lit(1000L), "nearest" -> lit(1000L), "nearest" -> null)) {
    val tolName = Option(tol).map(_ => "tolerance 1000").getOrElse("no tolerance")
    test(s"self join on a derived as-of column, right side toDF(columns) ($direction, $tolName)") {
      val l = derived()
      val r = l.toDF(l.columns: _*)
      val v = check(realiasCaptured)(derivedQuery(l, r, tol, direction))
      assert(v.exists(!_.endsWith(",null,null]")), v.take(5))
    }

    test(s"self join on a derived as-of column, right side select(col(c).as(c)) ($direction, $tolName)") {
      val l = derived()
      check(realiasCaptured)(derivedQuery(l, realias(l), tol, direction))
    }
  }
}
