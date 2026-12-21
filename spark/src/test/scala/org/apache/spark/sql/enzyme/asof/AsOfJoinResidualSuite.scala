/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions.{abs, col, lit}

/**
 * Join conditions with predicates over one side, and joins without an equality key, on both Enzyme operators,
 * against (1) vanilla `joinAsOf` with the same condition, (2) the union + last rewrite with the
 * predicates applied by hand ([[AsOfTestSupport.unionLast]]) and (3) the brute-force reference. Every
 * direction, exact flag, tolerance and join type; NULL keys and as-of values; tie-free data (full rows) and
 * data with ties ((left row, distance) against vanilla and union + last, full rows against the reference).
 */
class AsOfJoinResidualSuite extends AsOfTestSupport {

  private val Tol = 6L

  /** A residual: the condition added to `k = rk`, and the same predicates over the test rows. */
  private case class Residual(name: String, condition: (DataFrame, DataFrame) => Column,
      rightSql: Option[String], leftSql: Option[String], rightOk: R => Boolean, leftOk: L => Boolean)

  private val residuals = Seq(
    Residual("right only (nullable column)", (_, r) => r("v") > 100, Some("v > 100"), None,
      r => r.v.exists(_ > 100), _ => true),
    Residual("right only, two conjuncts with an equality", (_, r) => r("rid") % 2 === 0 && r("rid") =!= 4,
      Some("rid % 2 = 0 and rid <> 4"), None, r => r.rid % 2 == 0 && r.rid != 4, _ => true),
    Residual("left only", (l, _) => l("lid") % 3 =!= 0, None, Some("lid % 3 <> 0"), _ => true, l => l.lid % 3 != 0),
    Residual("left only and right only", (l, r) => l("lid") % 4 < 3 && r("rid") % 3 > 0,
      Some("rid % 3 > 0"), Some("lid % 4 < 3"), r => r.rid % 3 > 0, l => l.lid % 4 < 3),
    Residual("constant false", (_, _) => lit(false), Some("false"), None, _ => false, _ => true))

  private def essence(df: DataFrame): DataFrame = df.select(col("lid"), abs(col("t") - col("rt")).as("d"))

  private def check(left: Seq[L], right: Seq[R], res: Residual, tieFreeData: Boolean, keyed: Boolean = true): Unit = {
    val l = leftDf(left)
    val r = rightDf(right)
    // a join without a key is captured only for the broadcast operator (the shuffled one would be one task)
    def enzyme(aqe: Boolean)(df: => DataFrame): Seq[String] = if (keyed) runBoth(aqe)(df) else runBroadcast(aqe)(df)
    for (c <- Combo.all(Tol)) {
      def q: DataFrame = {
        val on = if (keyed) l("k") === r("rk") && res.condition(l, r) else res.condition(l, r)
        joinAsOf(l, r, l("t"), r("rt"), on, c.how, c.tol.map(lit(_)).orNull, c.exact, c.direction)
      }
      val expected = reference(left, right, c, rightOk = res.rightOk, leftOk = res.leftOk, keyed = keyed)
      assert(enzyme(aqe = true)(q) == expected, s"${res.name}, $c: Enzyme differs from the reference")
      if (tieFreeData) {
        assert(runVanilla(q) == expected, s"${res.name}, $c: vanilla differs from the reference")
      } else {
        assert(enzyme(aqe = false)(essence(q)) == runVanilla(essence(q)),
          s"${res.name}, $c: Enzyme differs from vanilla on (lid, distance)")
      }
      if (keyed) {
        def d: DataFrame = unionLast(l, r, c, res.rightSql.map(org.apache.spark.sql.functions.expr),
          res.leftSql.map(org.apache.spark.sql.functions.expr))
        if (tieFreeData) {
          assert(sortedRows(d) == expected, s"${res.name}, $c: union + last differs from the reference")
        } else {
          assert(sortedRows(essence(d)) == enzyme(aqe = true)(essence(q)),
            s"${res.name}, $c: Enzyme differs from union + last on (lid, distance)")
        }
      }
    }
  }

  for (res <- residuals) {
    test(s"${res.name}: tie-free data with NULLs") {
      val (left, right) = tieFree(seed = 41, nLeft = 200, nRight = 200, keys = 4, nulls = 0.1)
      check(left, right, res, tieFreeData = true)
    }

    test(s"${res.name}: data with ties and NULLs") {
      val (left, right) = tied(seed = 42, nLeft = 180, nRight = 180, keys = 3, nulls = 0.1)
      check(left, right, res, tieFreeData = false)
    }
  }

  test("no equality key: tie-free data with NULLs, with and without residuals") {
    // one group: tie-freeness must hold over the whole right side, so one generated key
    val (left, right) = tieFree(seed = 43, nLeft = 150, nRight = 150, keys = 1, nulls = 0.1, range = 1500)
    check(left, right, Residual("none", (_, _) => lit(true), None, None, _ => true, _ => true),
      tieFreeData = true, keyed = false)
    check(left, right, residuals(3), tieFreeData = true, keyed = false)
  }

  test("no equality key: data with ties") {
    val (left, right) = tied(seed = 44, nLeft = 150, nRight = 150, keys = 2, nulls = 0.1)
    check(left, right, residuals.head, tieFreeData = false, keyed = false)
  }

  test("no equality key, broadcast off: Spark's plan, same answers") {
    val (left, right) = tieFree(seed = 45, nLeft = 100, nRight = 100, keys = 1, nulls = 0.1, range = 1000)
    val l = leftDf(left)
    val r = rightDf(right)
    for (c <- Combo.all(Tol)) {
      def q: DataFrame = joinAsOf(l, r, l("t"), r("rt"), residuals(3).condition(l, r), c.how,
        c.tol.map(lit(_)).orNull, c.exact, c.direction)
      withSQLConf(ASOF -> "true", BROADCAST -> "false") {
        val d = q
        assert(enzymeExecs(d).isEmpty, d.queryExecution.executedPlan.treeString)
        assert(sortedRows(d) == reference(left, right, c, rightOk = residuals(3).rightOk,
          leftOk = residuals(3).leftOk, keyed = false), s"$c")
      }
    }
  }
}
