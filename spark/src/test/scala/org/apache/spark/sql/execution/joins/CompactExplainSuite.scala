/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.broadcast

/**
 * The `broadcast` explain report (shared code, `CompactExplain`), with AQE on
 * and off, before and after execution. The Spark 4 provider that puts it into EXPLAIN is tested in
 * `spark/v4.x` (`EnzymeExplainGeneratorSuite`).
 */
class CompactExplainSuite extends CompactSessionTestBase {
  override protected def sessionConf: Map[String, String] = Map(
    "spark.sql.autoBroadcastJoinThreshold" -> "-1",
    "spark.enzyme.broadcast.verify" -> "false")

  /**
   * Keys about 7 apart and not multiples of one number: the density 1/7 is below dense.minDensity, so a
   * perfect hash.
   */
  private def longJoin(): DataFrame = {
    val probe = spark.range(0, 40000).selectExpr("id AS k", "id % 7 AS p")
    val build = spark.range(0, 5000).selectExpr("id * 7 + id % 3 AS k", "id AS v")
    probe.join(broadcast(build), "k")
  }

  /** Keys exactly 7 apart: a strided dense table. */
  private def stridedJoin(): DataFrame = {
    val probe = spark.range(0, 40000).selectExpr("id AS k", "id % 7 AS p")
    val build = spark.range(0, 5000).selectExpr("id * 7 AS k", "id AS v")
    probe.join(broadcast(build), "k")
  }

  test("a strided dense table is reported with its stride") {
    val df = stridedJoin()
    assert(df.collect().length == 5000)
    val text = explainOf(df)
    assert(text.contains("  compact relation: CompactLongHashedRelation, dense (stride 7) index, key long, " +
      "values v2 records, 5000 keys, 5000 rows\n"), text)
  }

  private def stringJoin(): DataFrame = {
    val probe = spark.range(0, 2000).selectExpr("cast(id AS string) AS s")
    val build = spark.range(0, 500).selectExpr("cast(id * 2 AS string) AS s", "id AS v")
    probe.join(broadcast(build), "s")
  }

  private def explainOf(df: DataFrame): String =
    CompactExplain.describe(df.queryExecution.executedPlan, spark.sessionState.conf)

  for (aqe <- Seq(true, false)) {
    test(s"AQE $aqe: after execution: the compact relation, its index, key, values, keys, rows and sizes") {
      withSQLConf(AQE -> aqe.toString) {
        val df = longJoin()
        df.collect()
        val text = explainOf(df)
        assert(text.startsWith("broadcast hash join 1: build keys [k]\n"), text)
        assert(text.contains("  compact relation: CompactLongHashedRelation, perfect hash index, key long, " +
          "values v2 records, 5000 keys, 5000 rows\n"), text)
        assert(text.contains(", built-in relation (estimate) ") && text.contains("(compact = ") &&
          text.contains(" ms\n"), text)
        assert(!text.contains("reported to planning"), text)

        val s = stringJoin()
        s.collect()
        val st = explainOf(s)
        assert(st.contains("build keys [s]") &&
          st.contains("compact relation: CompactBytesHashedRelation, perfect hash index, key key bytes"), st)
      }
    }

    test(s"AQE $aqe: a fallback is explained with its reason") {
      withSQLConf(AQE -> aqe.toString, "spark.enzyme.broadcast.minRows.bytes" -> "1000000") {
        val df = stringJoin()
        df.collect()
        val text = explainOf(df)
        assert(text.contains("  Spark's built-in relation (fallback): UnsafeHashedRelation, size "), text)
        assert(text.contains("  reason: minRows: fewer build rows than spark.enzyme.broadcast.minRows.long / " +
          "spark.enzyme.broadcast.minRows.bytes\n"), text)
      }
    }
  }

  test("before execution: AQE reports the broadcast as pending, without AQE the compact mode not built yet") {
    withSQLConf(AQE -> "true") {
      val text = explainOf(longJoin())
      assert(text.contains("  pending: adaptive execution applies the compact mode when it creates the " +
        "broadcast stage\n"), text)
      assert(text.contains("  key: long (dense table or perfect hash"), text)
    }
    withSQLConf(AQE -> "false") {
      val text = explainOf(longJoin())
      assert(text.contains("  compact mode; not built yet"), text)
      assert(text.contains("  key: long (dense table or perfect hash"), text)
    }
  }

  test("the dense index, the key-only layout, a date key, planning.builtinSize") {
    withSQLConf(AQE -> "false") {
      val dense = spark.range(0, 10000).toDF("k").join(broadcast(spark.range(0, 3000).toDF("k")), "k")
      dense.collect()
      val text = explainOf(dense)
      // key-only, every value of the range a key: no table, no bitmap
      assert(text.contains("dense direct index") && text.contains("values rebuilt from the key"), text)

      val probe = spark.range(0, 100).selectExpr("date_add(DATE'2020-01-01', cast(id AS int)) AS d")
      val build = spark.range(0, 50).selectExpr("date_add(DATE'2020-01-01', cast(id AS int)) AS d", "id AS v")
      val dates = probe.join(broadcast(build), "d")
      assert(explainOf(dates).contains("key: date indexed as a long"), explainOf(dates))
      dates.collect()
      assert(explainOf(dates).contains("CompactBytesHashedRelation, dense direct index, key date as long"),
        explainOf(dates))
      // half of a range with 8-byte records: the dense table, and why not direct records
      val half = spark.range(0, 10000).toDF("k").join(broadcast(
        spark.range(0, 3000).selectExpr("id * 2 + CAST(id % 3 = 0 AS INT) AS k", "id AS v")), "k")
      half.collect()
      assert(explainOf(half).contains("dense (direct records not used: "), explainOf(half))
      // 90% of a range: direct records and a presence bitmap
      val most = spark.range(0, 10000).toDF("k").join(broadcast(
        spark.range(0, 3000).where("id % 10 != 3").selectExpr("id AS k", "id AS v")), "k")
      most.collect()
      assert(explainOf(most).contains("dense direct + presence bitmap index, key long, values v2 records"),
        explainOf(most))
      withSQLConf("spark.enzyme.broadcast.dense.direct.enabled" -> "false") {
        val off = spark.range(0, 10000).toDF("k").join(broadcast(spark.range(0, 3000).toDF("k")), "k")
        off.collect()
        assert(explainOf(off).contains("dense index"), explainOf(off))
      }
    }
    withSQLConf(AQE -> "false", "spark.enzyme.broadcast.planning.builtinSize" -> "true") {
      val df = longJoin()
      df.collect()
      val text = explainOf(df)
      assert(text.contains("; size reported to planning ") &&
        text.contains("(spark.enzyme.broadcast.planning.builtinSize)"), text)
    }
  }

  test("the feature disabled, an empty build side, a reused exchange, no broadcast at all") {
    withSQLConf(ENABLED -> "false") {
      val df = longJoin()
      df.collect()
      val text = explainOf(df)
      assert(text.contains("  Spark's built-in relation: spark.enzyme.broadcast.enabled=false\n"), text)
    }
    withSQLConf(AQE -> "false") {
      val df = spark.range(0, 10).toDF("k").join(broadcast(spark.range(0, 10).toDF("k").where("k < 0")), "k")
      df.collect()
      assert(explainOf(df).contains("  empty build side: Spark's empty relation"), explainOf(df))

      val build = spark.range(0, 100).selectExpr("id AS k", "id AS v")
      val twice = spark.range(0, 1000).toDF("k").join(broadcast(build), "k")
        .union(spark.range(0, 1000).toDF("k").join(broadcast(build), "k"))
      twice.collect()
      val text = explainOf(twice)
      assert(text.contains("broadcast hash join 1") && !text.contains("broadcast hash join 2"), text)
    }
    assert(explainOf(spark.range(3).toDF()) == "no broadcast hash join\n")
  }

  test("a NOT IN join is marked null-aware") {
    // a null-aware anti join is a broadcast hash join only when the build side is small enough by size
    withSQLConf(AQE -> "false", "spark.sql.autoBroadcastJoinThreshold" -> "10485760") {
      spark.range(0, 100).createOrReplaceTempView("probe_t")
      // a nullable build key: Spark 4.2+ (NullPropagation) folds `isnull(a = b)` away when both keys are
      // non-nullable and plans a plain anti join
      spark.range(0, 10).selectExpr("if(id < 100, id, null) AS id").createOrReplaceTempView("build_t")
      val df = spark.sql("SELECT * FROM probe_t WHERE id NOT IN (SELECT id FROM build_t)")
      df.collect()
      val text = explainOf(df)
      assert(text.contains("(null-aware anti join, NOT IN)") && text.contains("values none (NOT IN)"), text)
    }
  }

  // ---- plans kept outside `children` ----

  test("a broadcast inside a cached plan is reported (InMemoryTableScanExec.relation.cachedPlan)") {
    withSQLConf(AQE -> "false") {
      val cached = longJoin().cache()
      try {
        val q = cached.groupBy().count()
        assert(q.collect().head.getLong(0) == 5000)
        val text = explainOf(q)
        assert(text.contains("compact relation: CompactLongHashedRelation"), text)
        assert(text.split("broadcast hash join ").length == 2, text) // exactly one
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

  test("a broadcast inside a reused subquery is reported once (ReusedSubqueryExec.child)") {
    withSQLConf(AQE -> "false") {
      val df = longJoin()
      df.collect()
      val sub = org.apache.spark.sql.execution.SubqueryExec("s", df.queryExecution.executedPlan)
      val reused = org.apache.spark.sql.execution.ReusedSubqueryExec(sub)
      val text = CompactExplain.describe(reused, spark.sessionState.conf)
      assert(text.contains("compact relation: CompactLongHashedRelation"), text)
      val both = org.apache.spark.sql.execution.UnionExec(Seq(reused, reused))
      assert(SparkShims.instance.broadcastSites(both).size == 1)
    }
  }
}

/** Without the extension installed the report says so. */
class CompactExplainNoExtensionSuite extends CompactSessionTestBase {
  override protected def withExtension: Boolean = false

  test("no extension: every broadcast is reported as not swapped, with the reason") {
    val df = spark.range(0, 100).toDF("k").join(broadcast(spark.range(0, 10).toDF("k")), "k")
    df.collect()
    val text = CompactExplain.describe(df.queryExecution.executedPlan, spark.sessionState.conf)
    assert(text.contains("the Enzyme extension is not installed in this session (spark.sql.extensions)"), text)
  }
}
