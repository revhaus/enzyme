/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{abs, col, expr, lit}

/**
 * The Enzyme as-of join, both physical operators (shuffled sort-merge and broadcast), against (1) vanilla
 * `joinAsOf` of the running Spark version (the feature switched off: Spark's `RewriteAsOfJoin` subquery) and (2) a brute-force reference with Enzyme's tie rules. Every direction,
 * tolerance, exact flag and join type; AQE on and off.
 *
 * Vanilla picks an arbitrary row on ties, so full rows are compared with it on tie-free data only; on data
 * with ties the comparison is on (left row, distance to the matched right row).
 * The brute-force reference is compared row for row everywhere.
 */
class AsOfJoinDifferentialSuite extends AsOfTestSupport {

  private val Tol = 6L

  /** (left row id, |t - rt|): what every correct as-of join agrees on, ties or not. */
  private def essence(df: DataFrame): DataFrame = df.select(col("lid"), abs(col("t") - col("rt")).as("d"))

  /** Enzyme (AQE off and on) = reference, row for row; Enzyme = vanilla (full rows when `tieFreeData`). */
  private def checkAll(left: Seq[L], right: Seq[R], tieFreeData: Boolean, vanilla: Boolean = true,
      aqe: Seq[Boolean] = Seq(false, true)): Unit = {
    val l = leftDf(left)
    val r = rightDf(right)
    for (c <- Combo.all(Tol)) {
      val expected = reference(left, right, c)
      for (a <- aqe) {
        val got = runBoth(a)(query(l, r, c))
        assert(got == expected, s"$c AQE=$a: Enzyme differs from the reference")
      }
      if (vanilla) {
        if (tieFreeData) {
          assert(runVanilla(query(l, r, c)) == expected, s"$c: vanilla differs from the reference (full rows)")
        } else {
          val v = runVanilla(essence(query(l, r, c)))
          val e = runBoth(aqe = true)(essence(query(l, r, c)))
          assert(e == v, s"$c: Enzyme differs from vanilla on (lid, distance)")
        }
      }
    }
  }

  test("tie-free random data, 5 keys: all 24 combos, AQE off and on, full rows vs vanilla and reference") {
    val (left, right) = tieFree(seed = 1, nLeft = 300, nRight = 300, keys = 5)
    checkAll(left, right, tieFreeData = true)
  }

  test("tie-free random data, many keys (most with one or no right row)") {
    val (left, right) = tieFree(seed = 2, nLeft = 300, nRight = 150, keys = 200)
    checkAll(left, right, tieFreeData = true, aqe = Seq(true))
  }

  test("data with ties (equal right as-of values, equal distances, duplicate left rows)") {
    val (left, right) = tied(seed = 3, nLeft = 250, nRight = 250, keys = 4)
    checkAll(left, right, tieFreeData = false)
  }

  test("NULL keys and NULL as-of values on both sides (tie-free)") {
    val (left, right) = tieFree(seed = 4, nLeft = 300, nRight = 300, keys = 5, nulls = 0.15)
    assert(left.exists(_.k.isEmpty) && left.exists(_.t.isEmpty) && right.exists(_.rk.isEmpty) &&
      right.exists(_.rt.isEmpty))
    checkAll(left, right, tieFreeData = true)
  }

  test("NULLs with ties") {
    val (left, right) = tied(seed = 5, nLeft = 200, nRight = 200, keys = 3, nulls = 0.2)
    checkAll(left, right, tieFreeData = false, aqe = Seq(true))
  }

  test("a single hot key (80% of both sides)") {
    val (left, right) = tieFree(seed = 6, nLeft = 300, nRight = 300, keys = 20, hot = 0.8, range = 2000)
    checkAll(left, right, tieFreeData = true, aqe = Seq(true))
  }

  test("K = 1 (one key for everything)") {
    val (left, right) = tieFree(seed = 7, nLeft = 250, nRight = 250, keys = 1, range = 2000)
    checkAll(left, right, tieFreeData = true)
  }

  test("empty right side") {
    val (left, _) = tieFree(seed = 8, nLeft = 100, nRight = 10, keys = 3)
    checkAll(left, Nil, tieFreeData = true)
  }

  test("empty left side") {
    val (_, right) = tieFree(seed = 9, nLeft = 10, nRight = 100, keys = 3)
    checkAll(Nil, right, tieFreeData = true)
  }

  test("both sides empty; one row each") {
    checkAll(Nil, Nil, tieFreeData = true, aqe = Seq(true))
    checkAll(Seq(L(1, Some(1), Some(10), "a")), Seq(R(1, Some(1), Some(10), None)), tieFreeData = true,
      aqe = Seq(true))
  }

  test("right side only before / only after the left side; keys only on one side") {
    val left = Seq.tabulate(40)(i => L(i, Some(i % 4), Some(100L + i), "x"))
    val before = Seq.tabulate(30)(i => R(i, Some(i % 3), Some(3L * i), Some(1.0)))
    val after = Seq.tabulate(30)(i => R(i, Some(i % 3 + 2), Some(300L + 3 * i), Some(1.0)))
    checkAll(left, before, tieFreeData = true, aqe = Seq(true))
    checkAll(left, after, tieFreeData = true, aqe = Seq(true))
  }

  // ---- larger inputs against the reference only (vanilla is quadratic)

  for (seed <- 11 to 14) {
    test(s"larger random data vs the reference only (seed $seed: tie-free / tied, with NULLs)") {
      val (l1, r1) = tieFree(seed, nLeft = 4000, nRight = 4000, keys = 37, nulls = 0.05, range = 5000)
      withSQLConf("spark.sql.shuffle.partitions" -> "7") {
        checkAll(l1, r1, tieFreeData = true, vanilla = false, aqe = Seq(seed % 2 == 0))
      }
      val (l2, r2) = tied(seed, nLeft = 3000, nRight = 3000, keys = 11, range = 60, nulls = 0.05)
      checkAll(l2, r2, tieFreeData = false, vanilla = false, aqe = Seq(seed % 2 == 1))
    }
  }

  test("tie rule 'first' and 'any'") {
    val (left, right) = tied(seed = 21, nLeft = 300, nRight = 300, keys = 3)
    val l = leftDf(left)
    val r = rightDf(right)
    for (c <- Combo.all(Tol)) {
      val first = runBoth(aqe = true, TIES -> "first")(query(l, r, c))
      assert(first == reference(left, right, c, tiesLast = false), s"$c ties=first")
      // 'any': some row of the tie group, so only (lid, rt) is defined
      val any = runBoth(aqe = true, TIES -> "any")(query(l, r, c).select("lid", "rt"))
      val last = runBoth(aqe = true, TIES -> "last")(query(l, r, c).select("lid", "rt"))
      assert(any == last, s"$c ties=any")
    }
  }

  test("deterministic ties: the answer does not depend on the number of partitions or the input order") {
    val (left, right) = tied(seed = 22, nLeft = 300, nRight = 300, keys = 3)
    val c = Combo("backward", exact = true, None, "inner")
    val expected = reference(left, right, c)
    for (parts <- Seq("1", "3", "16"); rev <- Seq(false, true)) {
      val r = rightDf(if (rev) right.reverse else right).repartition(5)
      val got = runBoth(aqe = false, "spark.sql.shuffle.partitions" -> parts)(query(leftDf(left), r, c))
      assert(got == expected, s"partitions=$parts reversed=$rev")
    }
  }

  test("tolerance boundary with exact matches off: as the running Spark version") {
    // right rows exactly `tolerance` (6) before and after the left row, none closer; with exact matches allowed
    // the bound is inclusive everywhere; without, Spark 3.5 to 4.3 make it strict (SPARK-62245 changed it in
    // 4.4: the operators evaluate Spark's own condition, so they follow whatever the running version does)
    val left = Seq(L(1, Some(1), Some(100), "a"), L(2, Some(2), Some(100), "b"), L(3, Some(3), Some(100), "c"))
    val right = Seq(R(1, Some(1), Some(94), Some(1.0)), R(2, Some(2), Some(106), Some(2.0)),
      R(3, Some(3), Some(94), Some(3.0)), R(4, Some(3), Some(106), Some(4.0)), R(5, Some(3), Some(100), None))
    val (l, r) = (leftDf(left), rightDf(right))
    val strict = {
      val Array(major, minor) = org.apache.spark.SPARK_VERSION.split("\\.").take(2).map(_.toInt)
      major < 4 || (major == 4 && minor <= 3)
    }
    for (d <- Seq("backward", "forward", "nearest"); e <- Seq(true, false); h <- Seq("inner", "left");
         aqe <- Seq(false, true)) {
      val c = Combo(d, e, Some(Tol), h)
      val v = runVanilla(query(l, r, c))
      assert(runBoth(aqe)(query(l, r, c)) == v, s"$c AQE=$aqe")
      val matched = runBoth(aqe)(query(l, r, c).where("rid is not null").select("lid", "rid"))
      val expected = (d, e) match {
        case ("backward", true) => Seq("[1,1]", "[3,5]")
        case ("forward", true) => Seq("[2,2]", "[3,5]")
        case ("nearest", true) => Seq("[1,1]", "[2,2]", "[3,5]")
        // exact matches off: row 5 (distance 0) is out; rows 6 away only with an inclusive bound
        case ("backward", false) => if (strict) Nil else Seq("[1,1]", "[3,3]")
        case ("forward", false) => if (strict) Nil else Seq("[2,2]", "[3,4]")
        case _ => if (strict) Nil else Seq("[1,1]", "[2,2]", "[3,3]")
      }
      assert(matched == expected, s"$c AQE=$aqe")
    }
  }

  // ---- other key and as-of types (vanilla is the reference)

  private def checkTyped(l: DataFrame, r: DataFrame, la: String, ra: String, on: => org.apache.spark.sql.Column,
      tolerance: org.apache.spark.sql.Column, show: DataFrame => DataFrame = identity): Unit = {
    for (d <- Seq("backward", "forward", "nearest"); e <- Seq(true, false); t <- Seq(null, tolerance);
         h <- Seq("inner", "left")) {
      def q: DataFrame = show(joinAsOf(l, r, l(la), r(ra), on, h, t, e, d))
      val v = runVanilla(q)
      assert(v.nonEmpty)
      assert(runBoth(aqe = true)(q) == v, s"$d exact=$e tol=${t != null} $h")
      assert(runBoth(aqe = false)(q) == v, s"$d exact=$e tol=${t != null} $h (AQE off)")
    }
  }

  /** Tie-free (L, R) tables to derive typed columns from. */
  private def typedBase(seed: Long): (DataFrame, DataFrame) = {
    val (left, right) = tieFree(seed, nLeft = 120, nRight = 120, keys = 4, nulls = 0.05)
    (leftDf(left), rightDf(right))
  }

  test("timestamp as-of values, interval tolerance, string key") {
    val (l0, r0) = typedBase(31)
    val l = l0.selectExpr("lid", "concat('sym', k) as sym", "timestamp_seconds(t * 10) as ts")
    val r = r0.selectExpr("rid", "concat('sym', rk) as rsym", "timestamp_seconds(rt * 10) as rts", "v")
    checkTyped(l, r, "ts", "rts", l("sym") === r("rsym"), expr("interval 60 seconds"))
  }

  test("timestamp_ntz as-of values, two keys (int, boolean)") {
    val (l0, r0) = typedBase(32)
    val l = l0.selectExpr("lid", "k", "lid % 2 = 0 as even", "cast(timestamp_seconds(t * 10) as timestamp_ntz) as ts")
    val r = r0.selectExpr("rid", "rk", "rid % 2 = 0 as reven", "cast(timestamp_seconds(rt * 10) as timestamp_ntz) as rts")
    checkTyped(l, r, "ts", "rts", l("k") === r("rk") && l("even") === r("reven"), expr("interval 2 minutes"))
  }

  test("date as-of values, day interval tolerance, date key") {
    val (l0, r0) = typedBase(33)
    val l = l0.selectExpr("lid", "date_add(date'2026-01-01', k) as dk", "date_add(date'2020-01-01', cast(t as int)) as d")
    val r = r0.selectExpr("rid", "date_add(date'2026-01-01', rk) as rdk",
      "date_add(date'2020-01-01', cast(rt as int)) as rd", "v")
    checkTyped(l, r, "d", "rd", l("dk") === r("rdk"), expr("interval 6 days"))
  }

  test("decimal as-of values and decimal key") {
    val (l0, r0) = typedBase(34)
    val l = l0.selectExpr("lid", "cast(k as decimal(20, 2)) as dk", "cast(t as decimal(12, 2)) / 4 as d")
    val r = r0.selectExpr("rid", "cast(rk as decimal(20, 2)) as rdk", "cast(rt as decimal(12, 2)) / 4 as rd", "v")
    checkTyped(l, r, "d", "rd", l("dk") === r("rdk"), lit(BigDecimal("1.5")))
  }

  test("int as-of against long, int key against long key (casts on one side), binary key") {
    val (l0, r0) = typedBase(35)
    val l = l0.selectExpr("lid", "k", "cast(t as int) as t", "cast(concat('b', k) as binary) as bk")
    val r = r0.selectExpr("rid", "cast(rk as long) as rk", "rt", "cast(concat('b', rk) as binary) as rbk")
    // (binary values have no readable Row.toString)
    checkTyped(l, r, "t", "rt", l("k") === r("rk") && l("bk") === r("rbk"), lit(6),
      _.selectExpr("lid", "k", "t", "hex(bk)", "rid", "rk", "rt", "hex(rbk)"))
  }

  test("as-of and key expressions (not bare columns), usingColumns") {
    val (l0, r0) = typedBase(36)
    val l = l0.selectExpr("lid", "k", "t")
    val r = r0.selectExpr("rid", "rk as k", "rt")
    for (d <- Seq("backward", "forward", "nearest"); h <- Seq("inner", "left")) {
      def q: DataFrame = joinAsOfUsing(l, r, l("t") * 2, r("rt") * 2, Seq("k"), h, lit(9L), exact = true, d)
      assert(runBoth(aqe = true)(q) == runVanilla(q), s"$d $h")
    }
  }
}
