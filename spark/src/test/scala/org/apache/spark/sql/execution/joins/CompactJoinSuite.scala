/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.execution.WholeStageCodegenExec

/**
 * End-to-end joins, extension on vs off: every join type of a broadcast hash join,
 * with and without an extra condition, over every key shape, with AQE on/off and whole-stage codegen on/off.
 * The stock result is computed once per query (extension disabled, default settings) and each of the four
 * runs with the extension must return the same rows. `spark.sql.codegen.fallback=false` and
 * `spark.enzyme.broadcast.verify=true` come from the base trait.
 *
 * Data: 2000 build rows over 1000 key values (300 of them with 2-4 rows, 700 unique), 5000 probe rows over
 * 1400 key values (400 without a match); rows with null keys on both sides, for composite keys also rows
 * with one null key column; null values on the build side.
 */
class CompactJoinSuite extends CompactSessionTestBase {

  private case class KeyShape(name: String, columns: Seq[String], relation: Class[_])

  private val keyShapes = Seq(
    KeyShape("long", Seq("k_long"), classOf[CompactLongHashedRelation]),
    // multiples of one number: a strided dense table
    KeyShape("long multiples", Seq("k_lmul"), classOf[CompactLongHashedRelation]),
    KeyShape("hourly timestamp", Seq("k_ts"), classOf[CompactBytesHashedRelation]),
    KeyShape("int", Seq("k_int"), classOf[CompactLongHashedRelation]),
    KeyShape("packed ints", Seq("k_i1", "k_i2"), classOf[CompactLongHashedRelation]),
    KeyShape("string", Seq("k_str"), classOf[CompactBytesHashedRelation]),
    KeyShape("composite (string, long)", Seq("k_str", "k_long"), classOf[CompactBytesHashedRelation]),
    KeyShape("decimal", Seq("k_dec"), classOf[CompactBytesHashedRelation]),
    KeyShape("date", Seq("k_date"), classOf[CompactBytesHashedRelation]),
    KeyShape("double", Seq("k_dbl"), classOf[CompactBytesHashedRelation]))

  private def keyColumns(double: String): Seq[String] = Seq(
    // not multiples of one number (`+ g % 3`): the perfect hash
    "g * 1000003 - 500000000 + g % 3 AS k_long",
    "g * 1000003 - 500000000 AS k_lmul",
    "timestamp_seconds(1577836800 + g * 3600) AS k_ts",
    "cast(g - 500 AS int) AS k_int",
    "cast(g % 37 AS int) AS k_i1",
    "CASE WHEN id % 29 = 0 THEN NULL ELSE cast(g div 37 - 5 AS int) END AS k_i2",
    "CASE WHEN id % 31 = 0 THEN NULL WHEN g % 10 = 0 THEN repeat(concat('long', g), 20) ELSE concat('s', g) END " +
      "AS k_str",
    "cast(g * 0.25 AS decimal(12, 2)) AS k_dec",
    "date_add(DATE'2020-01-01', cast(g AS int)) AS k_date",
    s"CASE WHEN g = 0 THEN $double WHEN g = 1 THEN cast('NaN' AS double) ELSE g * 0.5D END AS k_dbl")

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    CompactBuildStats.reset()
    CompactRuleStats.reset()
    spark.range(0, 2000).selectExpr("id",
      "CASE WHEN id % 13 = 0 THEN NULL WHEN id < 1000 THEN id ELSE id % 300 END AS g")
      .selectExpr(Seq("id") ++ keyColumns("0.0D") ++ Seq(
        "CASE WHEN id % 7 = 0 THEN NULL ELSE id END AS v_long",
        "CASE WHEN id % 5 = 0 THEN NULL ELSE repeat('x', cast(id % 9 AS int)) END AS v_str"): _*)
      .cache().createOrReplaceTempView("b")
    spark.range(0, 5000).selectExpr("id", "CASE WHEN id % 17 = 0 THEN NULL ELSE id % 1400 END AS g")
      .selectExpr(Seq("id") ++ keyColumns("-0.0D") ++ Seq("id % 50 AS p_val"): _*)
      .cache().createOrReplaceTempView("p")
    assert(spark.table("b").count() == 2000 && spark.table("p").count() == 5000)
  }

  private val combos = for (aqe <- Seq(true, false); wscg <- Seq(true, false)) yield (aqe, wscg)

  /**
   * @param joinType the join type a non-AQE plan must contain (prefix of its name), or null to skip
   * @param relation expected class of every compact broadcast value in the non-AQE plan, or null
   */
  private def check(sql: String, joinType: String, relation: Class[_], nullAware: Boolean = false): Seq[String] = {
    val expected = withSQLConf(ENABLED -> "false") {
      val df = spark.sql(sql)
      val rows = sortedRows(df)
      assert(!hashModes(df).contains("CompactBroadcastMode"))
      rows
    }
    for ((aqe, wscg) <- combos) {
      val tag = s"AQE=$aqe wholeStage=$wscg"
      withSQLConf(ENABLED -> "true", AQE -> aqe.toString, WSCG -> wscg.toString) {
        val ((df, rows), builds, rule) = counting {
          val d = spark.sql(sql)
          (d, sortedRows(d))
        }
        assert(rows == expected, s"$tag: ${rows.size} rows, stock ${expected.size}\n$sql")
        assert(hashModes(df).forall(_ == "CompactBroadcastMode"), s"$tag: ${hashModes(df)}")
        assert(rule.getOrElse("swapped", 0L) >= 1 && !rule.contains("missed") && !rule.contains("error"),
          s"$tag: rule counters $rule")
        assert(builds.keySet.intersect(FallbackOutcomes).isEmpty, s"$tag: fallback builds $builds")
        // (AQE may replace the whole query by an empty local relation: then there is no codegen stage)
        val hasCodegen = nodes(df).exists(_.isInstanceOf[WholeStageCodegenExec])
        assert(if (wscg) hasCodegen || aqe else !hasCodegen, tag)
        if (!aqe) {
          val joins = nodes(df).collect { case j: BroadcastHashJoinExec => j }
          if (joinType != null) {
            assert(joins.exists(j => j.joinType.toString.startsWith(joinType) &&
              j.isNullAwareAntiJoin == nullAware), s"$tag: ${joins.map(_.joinType)}\n$sql")
          }
          if (relation != null) {
            val values = relations(df)
            assert(values.nonEmpty && values.forall(_.getClass == relation),
              s"$tag: ${values.map(_.getClass.getSimpleName)}")
          }
        }
      }
    }
    expected
  }

  private val extra = "p.p_val < b.v_long % 60"
  private val values = "p.id, p.p_val, b.id AS bid, b.v_long, b.v_str"

  for (shape <- keyShapes) {
    val eq = shape.columns.map(c => s"p.$c = b.$c").mkString(" AND ")
    val bKeys = shape.columns.map(c => s"b.$c").mkString(", ")

    for (withCondition <- Seq(false, true)) {
      val on = if (withCondition) s"$eq AND $extra" else eq
      val suffix = s"${shape.name} key${if (withCondition) ", extra condition" else ""}"

      test(s"inner join: $suffix") {
        val rows = check(s"SELECT /*+ BROADCAST(b) */ $values FROM p JOIN b ON $on", "Inner", shape.relation)
        assert(rows.nonEmpty)
      }

      test(s"left outer join: $suffix") {
        val rows = check(s"SELECT /*+ BROADCAST(b) */ $values FROM p LEFT JOIN b ON $on", "LeftOuter",
          shape.relation)
        assert(rows.size >= 5000)
      }

      test(s"right outer join (build left): $suffix") {
        val rows = check(s"SELECT /*+ BROADCAST(b) */ $values FROM b RIGHT JOIN p ON $on", "RightOuter",
          shape.relation)
        assert(rows.size >= 5000)
      }

      test(s"left semi join: $suffix") {
        val rows = check(s"SELECT /*+ BROADCAST(b) */ p.id, p.p_val FROM p LEFT SEMI JOIN b ON $on", "LeftSemi",
          shape.relation)
        assert(rows.nonEmpty && rows.size < 5000)
      }

      test(s"left anti join: $suffix") {
        val rows = check(s"SELECT /*+ BROADCAST(b) */ p.id, p.p_val FROM p LEFT ANTI JOIN b ON $on", "LeftAnti",
          shape.relation)
        assert(rows.nonEmpty && rows.size < 5000)
      }

      test(s"existence join: $suffix") {
        val rows = check(
          s"SELECT p.id, (EXISTS (SELECT 1 FROM b WHERE $on)) OR p.p_val < 5 AS e FROM p", "ExistenceJoin",
          shape.relation)
        assert(rows.size == 5000 && rows.exists(_.endsWith("true]")) && rows.exists(_.endsWith("false]")))
      }
    }

    test(s"inner join that reads a key-only build side with duplicates: ${shape.name} key") {
      val keysOnly = shape.columns.mkString(", ")
      val rows = check(
        s"SELECT /*+ BROADCAST(b) */ p.id, $bKeys FROM p JOIN (SELECT $keysOnly FROM b) b ON $eq", "Inner",
        shape.relation)
      assert(rows.nonEmpty)
    }

    // NOT IN is a null-aware broadcast hash join only for a single key column
    if (shape.columns.size == 1) {
      val c = shape.columns.head
      test(s"null-aware anti join (NOT IN), nulls on the probe side only: ${shape.name} key") {
        val rows = check(s"SELECT p.id FROM p WHERE p.$c NOT IN (SELECT b.$c FROM b WHERE b.$c IS NOT NULL)",
          "LeftAnti", shape.relation, nullAware = true)
        assert(rows.nonEmpty && rows.size < 5000)
      }

      test(s"null-aware anti join (NOT IN), nulls on the build side: ${shape.name} key") {
        val (rows, builds, _) = counting(
          check(s"SELECT p.id FROM p WHERE p.$c NOT IN (SELECT b.$c FROM b)", "LeftAnti", null, nullAware = true))
        assert(rows.isEmpty)
        assert(builds.getOrElse("allNullKeys", 0L) == 4, s"builds: $builds")
      }

      test(s"null-aware anti join (NOT IN), empty build side: ${shape.name} key") {
        val (rows, builds, _) = counting(
          check(s"SELECT p.id FROM p WHERE p.$c NOT IN (SELECT b.$c FROM b WHERE b.id < 0)", "LeftAnti", null,
            nullAware = true))
        assert(rows.size == 5000)
        assert(builds.getOrElse("empty", 0L) == 4, s"builds: $builds")
      }

      test(s"null-aware anti join (NOT IN), all-null build side: ${shape.name} key") {
        val (rows, builds, _) = counting(
          check(s"SELECT p.id FROM p WHERE p.$c NOT IN (SELECT b.$c FROM b WHERE b.id % 13 = 0 AND b.id % 31 = 0)",
            "LeftAnti", null, nullAware = true))
        assert(rows.isEmpty)
        assert(builds.getOrElse("allNullKeys", 0L) == 4, s"builds: $builds")
      }

      test(s"null-aware anti join with spark.enzyme.broadcast.nullAware.enabled=false: ${shape.name} key") {
        withSQLConf("spark.enzyme.broadcast.nullAware.enabled" -> "false", AQE -> "false") {
          val sql = s"SELECT p.id FROM p WHERE p.$c NOT IN (SELECT b.$c FROM b WHERE b.$c IS NOT NULL)"
          val ((df, rows), builds, _) = counting {
            val d = spark.sql(sql)
            (d, sortedRows(d))
          }
          assert(builds == Map("nullAwareDisabled" -> 1L), s"builds: $builds")
          assert(hashModes(df) == Seq("CompactBroadcastMode") && relations(df).forall(r => !isCompact(r)))
          assert(rows == withSQLConf(ENABLED -> "false")(sortedRows(spark.sql(sql))))
        }
      }
    }
  }

  test("broadcast joins started from several driver threads at once") {
    // several queries of one session broadcast at the same time, as concurrent jobs of one driver do. The build
    // sides are large enough for the parallel parts of a build (radix sort, a perfect hash in several parts),
    // so the builds share the helper threads; every query must return the rows of vanilla Spark.
    spark.range(0, 600000).selectExpr("id * 1000003 + id % 3 AS k", "concat('s', id) AS ks", "id % 1000 AS v")
      .createOrReplaceTempView("big_b")
    spark.range(0, 200000).selectExpr("(id * 7 % 600000) * 1000003 + (id * 7 % 600000) % 3 AS k",
      "concat('s', id * 7 % 650000) AS ks").createOrReplaceTempView("big_p")
    val queries = Seq(
      "SELECT /*+ BROADCAST(big_b) */ count(*), sum(v) FROM big_p JOIN big_b USING (k)",
      "SELECT /*+ BROADCAST(big_b) */ count(*), sum(v) FROM big_p LEFT JOIN big_b USING (ks)")
    val threads = 8
    val expected = withSQLConf(ENABLED -> "false") { queries.map(q => sortedRows(spark.sql(q))) }
    val (_, builds, _) = counting {
      withSQLConf(ENABLED -> "true", "spark.enzyme.broadcast.build.threads" -> "4") {
        val pool = java.util.concurrent.Executors.newFixedThreadPool(threads)
        try {
          val start = new java.util.concurrent.CountDownLatch(1)
          val futures = (0 until threads).map { t =>
            pool.submit(new java.util.concurrent.Callable[Seq[(Int, Seq[String])]] {
              override def call(): Seq[(Int, Seq[String])] = {
                start.await()
                (0 until 2 * queries.size).map { i =>
                  val q = (t + i) % queries.size
                  q -> sortedRows(spark.sql(queries(q)))
                }
              }
            })
          }
          start.countDown()
          // wait for every caller before checking, so that none outlives the configuration above
          val deadline = System.nanoTime() + java.util.concurrent.TimeUnit.MINUTES.toNanos(10)
          val results = futures.map { f =>
            scala.util.Try(f.get(math.max(0L, deadline - System.nanoTime()),
              java.util.concurrent.TimeUnit.NANOSECONDS))
          }
          for (r <- results; (q, rows) <- r.get) {
            assert(rows == expected(q), s"query $q: $rows, stock ${expected(q)}")
          }
        } finally {
          pool.shutdownNow()
          pool.awaitTermination(1, java.util.concurrent.TimeUnit.MINUTES)
        }
      }
    }
    assert(builds.getOrElse("compact", 0L) >= threads * 2 * queries.size, builds.toString)
    assert(builds.keySet.intersect(FallbackOutcomes).isEmpty, builds.toString)
  }

  test("no build fell back to the stock relation in this suite, except the two requested ones") {
    val builds = CompactBuildStats.snapshot()
    assert(builds.keySet.intersect(FallbackOutcomes) == Set("nullAwareDisabled"), builds.toString)
    assert(builds("compact") > 400 && builds("verified") >= builds("compact"), builds.toString)
    assert(CompactRuleStats.value("missed") == 0 && CompactRuleStats.value("error") == 0)
    info(s"builds in this suite: ${builds.toSeq.sorted.mkString(", ")}")
  }
}
