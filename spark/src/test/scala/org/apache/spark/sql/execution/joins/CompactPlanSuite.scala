/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{And, BoundReference, CaseWhen, Expression, Literal, NamedExpression}
import org.apache.spark.sql.catalyst.plans.physical.{BroadcastDistribution, BroadcastPartitioning, IdentityBroadcastMode}
import org.apache.spark.sql.execution.{FileSourceScanExec, FilterExec, InSubqueryExec, LocalTableScanExec, SparkPlan, SubqueryBroadcastExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, BroadcastQueryStageExec}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ReusedExchangeExec}
import org.apache.spark.sql.execution.joins.CompactRelationTestSupport.sparkAtLeast
import org.apache.spark.sql.types.LongType

/** A node another plugin could put into a plan: not exactly `BroadcastExchangeExec`. */
class ForeignBroadcastExchangeExec(
    m: org.apache.spark.sql.catalyst.plans.physical.BroadcastMode, c: SparkPlan)
  extends BroadcastExchangeExec(m, c)

/** A mode another plugin could use: not exactly `HashedRelationBroadcastMode`. */
class ForeignHashedMode(k: Seq[Expression]) extends HashedRelationBroadcastMode(k, false)

/**
 * Plan tests: the swap in every path (AQE stage creation, makeCopy rebuild without AQE), reuse, DPP,
 * AQE re-optimization, idempotency, the disabled conf, foreign nodes, the size check.
 */
class CompactPlanSuite extends CompactSessionTestBase {

  private val NoStaticBroadcast = "spark.sql.autoBroadcastJoinThreshold" -> "-1"

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    spark.range(0, 20000).selectExpr("id", "id % 500 AS k", "cast(id % 300 AS string) AS ks",
      "cast(id % 97 AS int) AS a", "cast(id % 89 AS int) AS b").createOrReplaceTempView("fact")
    spark.range(0, 500).selectExpr("id AS k", "concat('n', id) AS name", "id % 10 AS grp")
      .createOrReplaceTempView("dim")
    spark.range(0, 300).selectExpr("cast(id AS string) AS ks", "id * 2 AS v").createOrReplaceTempView("sdim")

    // DPP tables: a fact table partitioned by an int, a string and a date column
    spark.range(0, 20000).selectExpr("id", "cast(id % 50 AS int) AS p", "cast(id % 7 AS int) AS x")
      .write.partitionBy("p").format("parquet").saveAsTable("pfact_int")
    spark.range(0, 20000).selectExpr("id", "concat('p', id % 50) AS p")
      .write.partitionBy("p").format("parquet").saveAsTable("pfact_str")
    spark.range(0, 20000).selectExpr("id", "date_add(DATE'2024-01-01', cast(id % 50 AS int)) AS p")
      .write.partitionBy("p").format("parquet").saveAsTable("pfact_date")
    spark.range(0, 50).selectExpr("cast(id AS int) AS p", "concat('p', id) AS ps",
      "date_add(DATE'2024-01-01', cast(id AS int)) AS pd", "cast(id % 7 AS int) AS x", "id % 10 AS grp")
      .write.format("parquet").saveAsTable("pdim")
    // tables with file statistics for the runtime-conversion tests
    spark.range(0, 20000).selectExpr("id", "id % 1000 AS k").write.format("parquet").saveAsTable("t_big")
    spark.range(0, 1000).selectExpr("id AS k", "id % 100 AS grp", "concat('v', id) AS v")
      .write.format("parquet").saveAsTable("t_mid")
  }

  private def bhjs(df: DataFrame): Seq[BroadcastHashJoinExec] =
    nodes(df).collect { case j: BroadcastHashJoinExec => j }

  // ---- the mode itself ----

  test("CompactBroadcastMode equals the stock mode; the conf snapshot is not part of equality") {
    val key = Seq[Expression](BoundReference(0, LongType, nullable = true))
    val plain = HashedRelationBroadcastMode(key)
    val compact = new CompactBroadcastMode(key, false, CompactBuildConf(), false)
    val other = new CompactBroadcastMode(key, false, CompactBuildConf(minRowsLong = 7, keyOnlyEnabled = false), true)
    assert(plain == compact && compact == plain && plain.hashCode == compact.hashCode)
    assert(compact == other && compact.hashCode == other.hashCode)
    assert(compact != new CompactBroadcastMode(key, true, CompactBuildConf(), false))
    assert(compact.canonicalized.getClass == classOf[HashedRelationBroadcastMode])
    assert(compact.canonicalized == plain.canonicalized)
    assert(BroadcastPartitioning(compact).satisfies(BroadcastDistribution(plain)))
    assert(BroadcastPartitioning(plain).satisfies(BroadcastDistribution(compact)))
    assert(compact.toString.startsWith("CompactBroadcastMode("))
    // survives Java serialization (plans are Serializable); the snapshot is transient and defaults apply
    val bytes = new java.io.ByteArrayOutputStream()
    val out = new java.io.ObjectOutputStream(bytes)
    out.writeObject(other)
    out.close()
    val back = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray)).readObject()
    assert(back.isInstanceOf[CompactBroadcastMode] && back == plain)
  }

  test("conf keys map onto the build conf") {
    withSQLConf("spark.enzyme.broadcast.minRows.long" -> "123", "spark.enzyme.broadcast.minRows.bytes" -> "45",
      "spark.enzyme.broadcast.keyOnly.enabled" -> "false", "spark.enzyme.broadcast.nullAware.enabled" -> "false",
      "spark.enzyme.broadcast.dateAsLong.enabled" -> "false", "spark.enzyme.broadcast.arena.chunkSize" -> "64m",
      "spark.enzyme.broadcast.dense.minDensity" -> "0.125", "spark.enzyme.broadcast.keyFromRow.enabled" -> "false",
      "spark.enzyme.broadcast.planning.builtinSize" -> "true") {
      val c = CompactConf.snapshot(spark.sessionState.conf)
      assert(c.enabled && c.minRowsLong == 123 && c.minRowsBytes == 45 && !c.keyOnlyEnabled &&
        !c.nullAwareEnabled && !c.longIndexForFixedKeys && c.chunkShift == 23)
      assert(c.denseMinDensity == 0.125 && !c.keyFromRowEnabled && c.stockLikeSize)
    }
    val d = CompactConf.snapshot(new org.apache.spark.sql.internal.SQLConf)
    assert(d == CompactBuildConf())
    // the defaults
    assert(d.minRowsLong == 0 && d.minRowsBytes == 0 && d.denseMinDensity == 0.3 && d.keyFromRowEnabled &&
      !d.stockLikeSize)
    assert(CompactConf.MIN_ROWS_LONG.defaultValueString == "0")
    assert(CompactConf.STARTUP_CHECK.defaultValueString == "plan")
    assert(CompactConf.PLANNING_BUILTIN_SIZE.defaultValueString == "false")
    for (bad <- Seq("0", "-0.1", "1.01")) {
      intercept[IllegalArgumentException] {
        withSQLConf("spark.enzyme.broadcast.dense.minDensity" -> bad)(CompactConf.snapshot(spark.sessionState.conf))
      }
    }
    withSQLConf("spark.enzyme.broadcast.dense.minDensity" -> "1.0") {
      assert(CompactConf.snapshot(spark.sessionState.conf).denseMinDensity == 1.0)
    }
    // adaptive dense rule, wide long-keyed v2 rows, generated build code
    withSQLConf("spark.enzyme.broadcast.dense.maxGrowth" -> "0.5",
      "spark.enzyme.broadcast.values.v2.longKey.maxColumns" -> "12",
      "spark.enzyme.broadcast.values.v2.buildCodegen.minRows" -> "-1") {
      val c = CompactConf.snapshot(spark.sessionState.conf)
      assert(c.denseMaxGrowth == 0.5 && c.v2LongKeyMaxColumns == 12 && c.v2BuildCodegenMinRows == -1)
    }
    assert(d.denseMaxGrowth == CompactBuildConf.DefaultDenseMaxGrowth && d.v2LongKeyMaxColumns == 0 &&
      d.v2BuildCodegenMinRows == CompactBuildConf.DefaultV2BuildCodegenMinRows)
    for ((key, bad) <- Seq("dense.maxGrowth" -> "-0.1", "values.v2.longKey.maxColumns" -> "-1",
        "values.v2.buildCodegen.minRows" -> "-2")) {
      intercept[IllegalArgumentException] {
        withSQLConf(s"spark.enzyme.broadcast.$key" -> bad)(CompactConf.snapshot(spark.sessionState.conf))
      }
    }
    intercept[IllegalArgumentException] {
      withSQLConf("spark.enzyme.broadcast.arena.chunkSize" -> "3m")(CompactConf.snapshot(spark.sessionState.conf))
    }
  }

  // ---- the swap happened ----

  for (aqe <- Seq(true, false)) {
    test(s"swap: mode class in the final plan and relation class of the broadcast value, AQE=$aqe") {
      withSQLConf(AQE -> aqe.toString) {
        val (longJoin, _) = checkOnOff(spark.sql(
          "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k"))
        assert(hashModes(longJoin) == Seq("CompactBroadcastMode"))
        assert(relations(longJoin).map(_.getClass) == Seq(classOf[CompactLongHashedRelation]))
        assert(bhjs(longJoin).size == 1)
        val planText = longJoin.queryExecution.executedPlan.toString
        assert(planText.contains("CompactBroadcastMode("), planText)

        val (bytesJoin, _) = checkOnOff(spark.sql(
          "SELECT /*+ BROADCAST(d) */ f.id, d.v FROM fact f JOIN sdim d ON f.ks = d.ks"))
        assert(hashModes(bytesJoin) == Seq("CompactBroadcastMode"))
        assert(relations(bytesJoin).map(_.getClass) == Seq(classOf[CompactBytesHashedRelation]))

        longJoin.queryExecution.executedPlan match {
          case a: AdaptiveSparkPlanExec =>
            assert(aqe)
            // the swap is made when the stage is created, not in the initial plan
            val initial = a.initialPlan.collect { case b: BroadcastExchangeExec => b.mode.getClass.getSimpleName }
            assert(initial == Seq("HashedRelationBroadcastMode"))
            val stage = nodes(longJoin).collectFirst { case s: BroadcastQueryStageExec => s }.get
            assert(stage.plan.asInstanceOf[BroadcastExchangeExec].mode.isInstanceOf[CompactBroadcastMode])
          case _ => assert(!aqe)
        }
      }
    }
  }

  test("no AQE: rebuilt ancestors keep their tags; the join's required distribution is satisfied") {
    withSQLConf(AQE -> "false") {
      val df = spark.sql("SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k")
      val plan = df.queryExecution.executedPlan
      val join = plan.collectFirst { case j: BroadcastHashJoinExec => j }.get
      assert(join.logicalLink.isDefined, "the rebuilt join lost its logical link tag")
      val exchange = plan.collectFirst { case b: BroadcastExchangeExec => b }.get
      assert(exchange.mode.isInstanceOf[CompactBroadcastMode])
      assert(exchange.outputPartitioning.satisfies(join.requiredChildDistribution(1)))
      // the same tags as without the extension
      val stock = withSQLConf(ENABLED -> "false") {
        spark.sql("SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k")
          .queryExecution.executedPlan
      }
      assert(plan.collect { case p => (p.nodeName, p.logicalLink.map(_.nodeName)) } ==
        stock.collect { case p => (p.nodeName, p.logicalLink.map(_.nodeName)) })
      // EnsureRequirements adds nothing on top of the swapped exchange
      val unwrapped = SparkShims.instance.ensureRequirements(
        join.withNewChildren(Seq(join.left, exchange)))
      assert(unwrapped.collect { case b: BroadcastExchangeExec => b }.size == 1)
    }
  }

  // ---- reuse ----

  for (aqe <- Seq(true, false)) {
    test(s"self-join: one build, the exchange is reused, AQE=$aqe") {
      withSQLConf(AQE -> aqe.toString) {
        val sql =
          """SELECT /*+ BROADCAST(d1), BROADCAST(d2) */ f.id, d1.name, d2.name FROM fact f
            |JOIN dim d1 ON f.k = d1.k JOIN dim d2 ON f.id % 500 = d2.k""".stripMargin
        val ((df, rows), builds, rule) = counting(withSQLConf(ENABLED -> "true") {
          val d = spark.sql(sql)
          (d, sortedRows(d))
        })
        assert(builds.getOrElse("compact", 0L) == 1, s"builds: $builds")
        assert(nodes(df).exists(_.isInstanceOf[ReusedExchangeExec]), df.queryExecution.executedPlan.toString)
        assert(exchanges(df).size == 1 && hashModes(df) == Seq("CompactBroadcastMode"))
        assert(rule.getOrElse("missed", 0L) == 0)
        assert(rows.size == 20000)
        assert(rows == withSQLConf(ENABLED -> "false")(sortedRows(spark.sql(sql))))
      }
    }

    test(s"one key-only broadcast feeds a semi join and an inner join, AQE=$aqe") {
      withSQLConf(AQE -> aqe.toString) {
        val sql =
          """SELECT /*+ BROADCAST(d) */ f.id, d.k FROM fact f JOIN (SELECT k FROM dim WHERE grp < 5) d ON f.k = d.k
            |UNION ALL
            |SELECT f.id, -1 FROM fact f LEFT SEMI JOIN (SELECT k FROM dim WHERE grp < 5) d ON f.k = d.k
            |""".stripMargin
        val ((df, rows), builds, _) = counting(withSQLConf(ENABLED -> "true") {
          val d = spark.sql(sql)
          (d, sortedRows(d))
        })
        val joinTypes = bhjs(df).map(_.joinType.toString).sorted
        assert(joinTypes == Seq("Inner", "LeftSemi"), joinTypes)
        assert(builds.getOrElse("compact", 0L) == 1, s"builds: $builds")
        assert(nodes(df).exists(_.isInstanceOf[ReusedExchangeExec]), df.queryExecution.executedPlan.toString)
        val relation = relations(df).head.asInstanceOf[CompactLongHashedRelation]
        assert(relation.relationState.layout.isInstanceOf[ValueLayout.KeyOnlyLong], relation.toString)
        assert(rows.size == 20000)
        assert(rows == withSQLConf(ENABLED -> "false")(sortedRows(spark.sql(sql))))
      }
    }
  }

  // ---- dynamic partition pruning ----

  private case class DppCase(name: String, sql: String, relation: Class[_], partitions: Int, rows: Int)

  private val dppCases = Seq(
    DppCase("int partition key (long relation)",
      "SELECT f.id, d.grp FROM pfact_int f JOIN pdim d ON f.p = d.p WHERE d.grp = 3",
      classOf[CompactLongHashedRelation], 5, 2000),
    DppCase("two int keys packed into one long, pruning on the first",
      "SELECT f.id, d.grp FROM pfact_int f JOIN pdim d ON f.p = d.p AND f.x = d.x WHERE d.grp = 3",
      classOf[CompactLongHashedRelation], 5, 290),
    DppCase("string partition key (bytes relation)",
      "SELECT f.id, d.grp FROM pfact_str f JOIN pdim d ON f.p = d.ps WHERE d.grp = 3",
      classOf[CompactBytesHashedRelation], 5, 2000),
    DppCase("date partition key (bytes relation with a long index)",
      "SELECT f.id, d.grp FROM pfact_date f JOIN pdim d ON f.p = d.pd WHERE d.grp = 3",
      classOf[CompactBytesHashedRelation], 5, 2000))

  for (aqe <- Seq(true, false); c <- dppCases) {
    test(s"DPP kept and decoded from the compact relation: ${c.name}, AQE=$aqe") {
      withSQLConf(AQE -> aqe.toString,
        "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "true") {
        val (df, rows) = checkOnOff(spark.sql(c.sql))
        val all = nodes(df)
        val subqueries = all.collect { case s: SubqueryBroadcastExec => s }
        assert(subqueries.nonEmpty, s"no DPP subquery in the plan:\n${df.queryExecution.executedPlan}")
        assert(hashModes(df).nonEmpty && hashModes(df).forall(_ == "CompactBroadcastMode"))
        val values = relations(df)
        assert(values.forall(_.getClass == c.relation), values.map(_.getClass.getSimpleName))
        // SubqueryBroadcastExec decodes the keys by this type test (4.1.4 SubqueryBroadcastExec.scala:89)
        assert(values.forall(_.isInstanceOf[LongHashedRelation]) ==
          (c.relation == classOf[CompactLongHashedRelation]))
        // the pruning really used the keys of the compact relation
        val scan = all.collectFirst { case s: FileSourceScanExec if s.relation.partitionSchema.nonEmpty => s }.get
        assert(scan.metrics("numPartitions").value == c.partitions,
          s"partitions read: ${scan.metrics("numPartitions").value}")
        assert(rows.size == c.rows)
        // one build serves the join and the pruning subquery
        assert(exchanges(df).size == 1)
      }
    }
  }

  // ---- AQE ----

  test("AQE: a sort-merge join converted to a broadcast join at runtime gets the compact relation") {
    withSQLConf(AQE -> "true", NoStaticBroadcast, "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "10m") {
      val (df, rows) = checkOnOff(spark.sql(
        "SELECT a.id, b.v FROM t_big a JOIN t_mid b ON a.k = b.k WHERE b.grp = 3"))
      val adaptive = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      assert(adaptive.initialPlan.exists(_.isInstanceOf[SortMergeJoinExec]))
      assert(!adaptive.initialPlan.exists(_.isInstanceOf[BroadcastExchangeExec]))
      assert(bhjs(df).size == 1 && !nodes(df).exists(_.isInstanceOf[SortMergeJoinExec]))
      assert(hashModes(df) == Seq("CompactBroadcastMode"))
      assert(relations(df).map(_.getClass) == Seq(classOf[CompactLongHashedRelation]))
      assert(rows.size == 200)
    }
  }

  test("AQE: re-optimization on top of a materialized compact broadcast stage") {
    withSQLConf(AQE -> "true", NoStaticBroadcast, "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "10m") {
      // the hinted broadcast materializes first; the plan is then re-optimized around that stage (the
      // shuffle above it does not exist yet), and later the upper sort-merge join becomes a broadcast join
      val sql =
        """SELECT /*+ BROADCAST(d) */ a.id, d.name, b.v FROM t_big a
          |JOIN dim d ON a.k = d.k
          |JOIN t_mid b ON a.id = b.k WHERE b.grp = 3""".stripMargin
      val ((df, rows), builds, rule) = counting(withSQLConf(ENABLED -> "true") {
        val d = spark.sql(sql)
        (d, sortedRows(d))
      })
      val adaptive = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      assert(adaptive.initialPlan.exists(_.isInstanceOf[SortMergeJoinExec]))
      assert(adaptive.initialPlan.collect { case b: BroadcastExchangeExec => b }.size == 1)
      assert(bhjs(df).size == 2 && !nodes(df).exists(_.isInstanceOf[SortMergeJoinExec]),
        df.queryExecution.executedPlan.toString)
      assert(hashModes(df) == Seq("CompactBroadcastMode", "CompactBroadcastMode"))
      assert(relations(df).forall(isCompact))
      // each broadcast was built once: the first stage was kept through the re-optimizations
      assert(builds.getOrElse("compact", 0L) == 2 && rule.getOrElse("swapped", 0L) == 2, s"$builds $rule")
      assert(rows == withSQLConf(ENABLED -> "false")(sortedRows(spark.sql(sql))))
      assert(rows.size == 5)
    }
  }

  test("AQE: an empty compact build side is propagated like the stock one") {
    withSQLConf(AQE -> "true") {
      def shape(enabled: Boolean): (Seq[String], Seq[String]) = withSQLConf(ENABLED -> enabled.toString) {
        val df = spark.sql(
          "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN (SELECT * FROM dim WHERE grp = 77) d ON f.k = d.k")
        val rows = sortedRows(df)
        val adaptive = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
        (rows, adaptive.executedPlan.collect { case p => p.nodeName })
      }
      val ((onRows, onShape), builds, _) = counting(shape(enabled = true))
      val (offRows, offShape) = shape(enabled = false)
      assert(builds == Map("empty" -> 1L), s"builds: $builds")
      assert(onRows.isEmpty && offRows.isEmpty)
      assert(onShape == offShape, s"final plans differ: $onShape vs $offShape")
      assert(!onShape.exists(_.contains("Join")), s"the join was not removed: $onShape")
    }
  }

  test("AQE: a skewed sort-merge join is optimized as without the extension") {
    withSQLConf(AQE -> "true", NoStaticBroadcast,
      "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "-1",
      "spark.sql.adaptive.coalescePartitions.minPartitionNum" -> "1",
      "spark.sql.shuffle.partitions" -> "100",
      "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes" -> "800",
      "spark.sql.adaptive.advisoryPartitionSizeInBytes" -> "800") {
      spark.range(0, 1000, 1, 10).selectExpr(
        "CASE WHEN id < 250 THEN 249 WHEN id >= 750 THEN 1000 ELSE id END AS key1", "id AS value1")
        .createOrReplaceTempView("skew1")
      spark.range(0, 1000, 1, 10).selectExpr("CASE WHEN id < 250 THEN 249 ELSE id END AS key2", "id AS value2")
        .createOrReplaceTempView("skew2")
      val sql =
        """SELECT /*+ BROADCAST(d) */ key1, value1, value2, d.name FROM skew1
          |JOIN skew2 ON key1 = key2 JOIN dim d ON value1 % 500 = d.k""".stripMargin
      def skewJoins(df: DataFrame): Seq[Boolean] =
        nodes(df).collect { case j: SortMergeJoinExec => j.isSkewJoin }
      val (on, rows) = checkOnOff(spark.sql(sql))
      val off = withSQLConf(ENABLED -> "false") {
        val d = spark.sql(sql)
        d.collect()
        d
      }
      assert(skewJoins(on) == Seq(true), on.queryExecution.executedPlan.toString)
      assert(skewJoins(on) == skewJoins(off))
      assert(hashModes(on) == Seq("CompactBroadcastMode"))
      assert(rows.nonEmpty)
    }
  }

  // ---- the rule ----

  test("the rule is idempotent and returns the same plan when there is nothing to swap") {
    withSQLConf(AQE -> "false") {
      val shims = SparkShims.instance
      val rule = ReplaceBroadcastModeRule(spark)
      val planned = shims.ensureRequirements(spark.sql(
        "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k").queryExecution.sparkPlan)
      assert(planned.collect { case b: BroadcastExchangeExec => b }.forall(ReplaceBroadcastModeRule.isStock))
      val (once, _, r1) = counting(rule(planned))
      assert(once ne planned)
      assert(once == planned, "the swapped plan must stay equal to the original")
      assert(once.collect { case b: BroadcastExchangeExec => b.mode.getClass.getSimpleName } ==
        Seq("CompactBroadcastMode"))
      assert(r1 == Map("swapped" -> 1L))
      val (twice, _, r2) = counting(rule(once))
      assert(twice eq once)
      assert(r2.isEmpty)
      // the original tree was not modified
      assert(planned.collect { case b: BroadcastExchangeExec => b }.forall(ReplaceBroadcastModeRule.isStock))

      val noJoin = spark.sql("SELECT id + 1 FROM fact WHERE k > 3").queryExecution.sparkPlan
      assert(rule(noJoin) eq noJoin)
    }
  }

  test("no AQE: a subquery inside an expression tuple (a CaseWhen branch) is rebuilt like one used directly") {
    withSQLConf(AQE -> "false") {
      val shims = SparkShims.instance
      val rule = ReplaceBroadcastModeRule(spark)
      val planned = shims.ensureRequirements(spark.sql(
        "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k").queryExecution.sparkPlan)
      val stock = planned.collectFirst { case b: BroadcastExchangeExec => b }.get
      assert(ReplaceBroadcastModeRule.isStock(stock))
      val child = stock.child
      val column = child.output.head
      // what PlanDynamicPruningFilters builds without AQE: the exchange is not a child of any plan node
      def inSubquery: Expression =
        InSubqueryExec(column, VersionTestSupport.subqueryBroadcast("dpp", 0, Seq(column), stock),
          NamedExpression.newExprId)
      val yes = Literal(true)
      val conditions: Seq[(String, Expression)] = Seq(
        "directly" -> inSubquery,
        "in the else value (an Option)" -> CaseWhen(Seq((yes, yes)), Some(inSubquery)),
        "in a branch condition (a tuple)" -> CaseWhen(Seq((inSubquery, yes)), Some(Literal(false))),
        "in a branch value (a tuple)" -> CaseWhen(Seq((yes, yes), (yes, inSubquery)), None),
        "in a branch of a nested CaseWhen" ->
          And(yes, CaseWhen(Seq((yes, CaseWhen(Seq((inSubquery, yes)), None))), Some(yes))))
      for ((where, condition) <- conditions) {
        val filter = FilterExec(condition, child)
        val (result, _, counters) = counting(rule(filter))
        assert(counters == Map("swapped" -> 1L), where)
        assert(shims.broadcastExchanges(result).map(_.mode.getClass.getSimpleName) == Seq("CompactBroadcastMode"),
          where)
        assert((result ne filter) && result == filter, where)
        assert(result.getClass == filter.getClass && result.expressions.head.getClass == condition.getClass, where)
        // the original tree was not modified, and a second pass changes nothing
        assert(shims.broadcastExchanges(filter).forall(ReplaceBroadcastModeRule.isStock), where)
        assert(rule(result) eq result, where)
      }
    }
  }

  for (aqe <- Seq(true, false)) {
    test(s"a broadcast join in a scalar subquery inside a CASE WHEN branch is swapped, AQE=$aqe") {
      // Not a regression test for the CASE WHEN rebuild above: Spark prepares the plan of an ordinary subquery
      // on its own, so the rule sees it as a root whatever expression holds it. It guards that path from SQL.
      withSQLConf(AQE -> aqe.toString) {
        val (df, rows) = checkOnOff(spark.sql(
          """SELECT f.id, CASE WHEN f.k > (SELECT /*+ BROADCAST(d) */ count(*) FROM sdim s JOIN dim d ON s.v = d.k)
            |  THEN 'above' ELSE 'below' END AS side FROM fact f WHERE f.id < 1000""".stripMargin))
        assert(hashModes(df) == Seq("CompactBroadcastMode"))
        assert(relations(df).forall(isCompact))
        assert(rows.size == 1000 && rows.count(_.contains("above")) == 498)
      }
    }
  }

  test("the rule never copies or enters AQE nodes") {
    withSQLConf(AQE -> "true") {
      val df = spark.sql("SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k")
      val adaptive = df.queryExecution.executedPlan
      assert(adaptive.isInstanceOf[AdaptiveSparkPlanExec])
      val rule = ReplaceBroadcastModeRule(spark)
      val (result, _, counters) = counting(rule(adaptive))
      assert(result eq adaptive)
      assert(counters.isEmpty)
      df.collect()
      val stage = nodes(df).collectFirst { case s: BroadcastQueryStageExec => s }.get
      assert(rule(stage) eq stage)
    }
  }

  test("nodes and modes of other plugins, and non-hash broadcast modes, are left alone") {
    withSQLConf(AQE -> "false") {
      val rule = ReplaceBroadcastModeRule(spark)
      val planned = SparkShims.instance.ensureRequirements(spark.sql(
        "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k").queryExecution.sparkPlan)
      val stock = planned.collectFirst { case b: BroadcastExchangeExec => b }.get
      val mode = stock.mode.asInstanceOf[HashedRelationBroadcastMode]

      val foreignNode = new ForeignBroadcastExchangeExec(mode, stock.child)
      val (r1, _, c1) = counting(rule(foreignNode))
      assert((r1 eq foreignNode) && c1.isEmpty)

      val foreignMode = BroadcastExchangeExec(new ForeignHashedMode(mode.key), stock.child)
      val (r2, _, c2) = counting(rule(foreignMode))
      assert((r2 eq foreignMode) && c2.isEmpty)

      val identity = BroadcastExchangeExec(IdentityBroadcastMode, stock.child)
      assert(rule(identity) eq identity)

      // a real nested-loop join keeps its IdentityBroadcastMode exchange
      val (df, _) = checkOnOff(
        spark.sql("SELECT /*+ BROADCAST(d) */ count(*) FROM fact f JOIN dim d ON f.k < d.k AND d.k < 3"),
        expectSwap = false)
      assert(exchanges(df).map(_.mode) == Seq(IdentityBroadcastMode))
    }
  }

  for (aqe <- Seq(true, false)) {
    test(s"spark.enzyme.broadcast.enabled=false: stock everywhere, AQE=$aqe") {
      withSQLConf(AQE -> aqe.toString, ENABLED -> "false",
        "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "true") {
        val queries = Seq(
          "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k",
          "SELECT /*+ BROADCAST(d) */ f.id, d.v FROM fact f JOIN sdim d ON f.ks = d.ks",
          "SELECT f.id, d.grp FROM pfact_int f JOIN pdim d ON f.p = d.p WHERE d.grp = 3",
          "SELECT id FROM fact WHERE k NOT IN (SELECT k FROM dim WHERE grp = 1)")
        val (_, builds, rule) = counting {
          queries.foreach { q =>
            val df = spark.sql(q)
            df.collect()
            assert(hashModes(df).nonEmpty && hashModes(df).forall(_ == "HashedRelationBroadcastMode"), q)
            assert(relations(df).forall(r => !isCompact(r)), q)
          }
        }
        assert(builds.isEmpty && rule.isEmpty)
      }
    }
  }

  test("a mode swapped while enabled keeps building compact relations (snapshot); fallbacks are counted") {
    withSQLConf(AQE -> "false", "spark.enzyme.broadcast.minRows.long" -> "100000") {
      val df = spark.sql("SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k")
      val (rows, builds, _) = counting(sortedRows(df))
      assert(hashModes(df) == Seq("CompactBroadcastMode"))
      assert(builds == Map("minRows" -> 1L), s"builds: $builds")
      assert(relations(df).map(_.getClass.getSimpleName) == Seq("LongHashedRelation"))
      assert(rows.size == 20000)
      val stats = CompactRelations.stats()
      assert(stats.get("build.minRows") >= 1 && stats.get("rule.swapped") >= 1, stats.toString)
    }
  }

  // ---- plans that are prepared outside the main query ----

  for (aqe <- Seq(true, false)) {
    test(s"a join inside a cached plan and inside a CTAS command is swapped, AQE=$aqe") {
      withSQLConf(AQE -> aqe.toString) {
        val sql = "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id < 5000"
        def cached(enabled: Boolean): Seq[String] = withSQLConf(ENABLED -> enabled.toString) {
          val df = spark.sql(sql).cache()
          try sortedRows(df.groupBy("name").count()) finally df.unpersist(blocking = true)
        }
        val (onRows, builds, rule) = counting(cached(enabled = true))
        assert(builds.getOrElse("compact", 0L) == 1 && rule == Map("swapped" -> 1L), s"$builds $rule")
        assert(onRows == cached(enabled = false) && onRows.size == 500)

        def ctas(enabled: Boolean): Seq[String] = withSQLConf(ENABLED -> enabled.toString) {
          val table = s"ctas_${aqe}_$enabled"
          spark.sql(s"CREATE TABLE $table USING parquet AS $sql")
          sortedRows(spark.table(table))
        }
        val (ctasRows, ctasBuilds, ctasRule) = counting(ctas(enabled = true))
        assert(ctasBuilds.getOrElse("compact", 0L) == 1 && ctasRule == Map("swapped" -> 1L), s"$ctasBuilds $ctasRule")
        assert(ctasRows == ctas(enabled = false) && ctasRows.size == 5000)
      }
    }
  }

  // ---- size accounting ----

  test("dataSize metric is the compact estimatedSize; spark.sql.maxBroadcastTableSize sees the smaller size") {
    // the limit is a conf from Spark 4.1 on (8 GiB constant before, out of reach of a unit test)
    withSQLConf(AQE -> "false") {
      val sql = "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k"
      def run(enabled: Boolean): (Long, Long) = withSQLConf(ENABLED -> enabled.toString) {
        val df = spark.sql(sql)
        df.collect()
        val exchange = exchanges(df).head
        (exchange.metrics("dataSize").value,
          exchange.executeBroadcast[HashedRelation]().value.estimatedSize)
      }
      val (compactMetric, compactSize) = run(enabled = true)
      val (stockMetric, stockSize) = run(enabled = false)
      assert(compactMetric == compactSize && stockMetric == stockSize)
      assert(compactMetric < stockMetric, s"compact $compactMetric, stock $stockMetric")
      info(s"dataSize of a 500-row (bigint, string, bigint) build side: stock $stockMetric B, compact $compactMetric B")

      // a limit between the two sizes: the stock build fails, the compact one passes
      val limit = (compactMetric + stockMetric) / 2
      if (sparkAtLeast(4, 1)) withSQLConf("spark.sql.maxBroadcastTableSize" -> limit.toString) {
        val failure = intercept[Exception](withSQLConf(ENABLED -> "false")(spark.sql(sql).collect()))
        assert(Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null)
          .exists(_.getMessage.contains("Cannot broadcast the table that is larger than")), failure.toString)
        assert(withSQLConf(ENABLED -> "true")(spark.sql(sql).collect()).length == 20000)
      }
    }
  }

  test("AQE runtime statistics of a compact broadcast stage: smaller size, same row count") {
    withSQLConf(AQE -> "true") {
      def stats(enabled: Boolean): (BigInt, Option[BigInt]) = withSQLConf(ENABLED -> enabled.toString) {
        val df = spark.sql("SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k")
        df.collect()
        val stage = nodes(df).collectFirst { case s: BroadcastQueryStageExec => s }.get
        val s = stage.getRuntimeStatistics
        (s.sizeInBytes, s.rowCount)
      }
      val (onSize, onRows) = stats(enabled = true)
      val (offSize, offRows) = stats(enabled = false)
      assert(onRows == offRows && onRows.contains(BigInt(500)))
      assert(onSize < offSize)
    }
  }

  test("empty LocalTableScan and unrelated plans pass through the session unchanged") {
    val df = spark.sql("SELECT 1 AS x")
    assert(df.collect().length == 1)
    assert(!nodes(df).exists(_.isInstanceOf[BroadcastExchangeExec]))
    assert(nodes(df).exists(n => n.isInstanceOf[LocalTableScanExec] || n.nodeName.contains("Scan") ||
      n.nodeName.contains("Project")))
  }

  // ---- spark.enzyme.broadcast.planning.builtinSize ----

  private val StockLike = "spark.enzyme.broadcast.planning.builtinSize"

  for (aqe <- Seq(true, false)) {
    test(s"stockLikeSize: dataSize and the stage statistics are stock's, the relation stays compact, AQE=$aqe") {
      val queries = Seq(
        "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k",
        "SELECT /*+ BROADCAST(d) */ f.id, d.v FROM fact f JOIN sdim d ON f.ks = d.ks",
        "SELECT /*+ BROADCAST(d) */ f.id FROM fact f LEFT SEMI JOIN dim d ON f.k = d.k",
        "SELECT id FROM fact WHERE k NOT IN (SELECT k FROM dim WHERE grp = 1)")
      for (sql <- queries) withSQLConf(AQE -> aqe.toString) {
        // (dataSize metric, AQE stage size, relation, rows)
        def run(enabled: Boolean, stockLike: Boolean): (Long, Option[BigInt], HashedRelation, Seq[String]) =
          withSQLConf(ENABLED -> enabled.toString, StockLike -> stockLike.toString) {
            val df = spark.sql(sql)
            val rows = sortedRows(df)
            val exchange = exchanges(df).head
            val stage = nodes(df).collectFirst { case s: BroadcastQueryStageExec => s }
            (exchange.metrics("dataSize").value, stage.map(_.getRuntimeStatistics.sizeInBytes),
              exchange.executeBroadcast[HashedRelation]().value, rows)
          }
        val (stockMetric, stockStage, stockRelation, stockRows) = run(enabled = false, stockLike = true)
        val (likeMetric, likeStage, likeRelation, likeRows) = run(enabled = true, stockLike = true)
        val (honestMetric, honestStage, honestRelation, honestRows) = run(enabled = true, stockLike = false)
        assert(!isCompact(stockRelation) && isCompact(likeRelation) && isCompact(honestRelation), sql)
        assert(likeRows == stockRows && honestRows == stockRows, sql)
        assert(likeMetric == stockMetric && likeStage == stockStage, s"$sql: $likeMetric vs stock $stockMetric")
        assert(stockStage.isDefined == aqe && stockStage.forall(_ == stockMetric), sql)
        assert(honestMetric < stockMetric && honestStage.forall(_ == honestMetric), sql)
        // the memory used is the compact one either way: what tasks see is the real size
        assert(likeRelation.asReadOnlyCopy().estimatedSize == honestMetric, sql)
        assert(likeRelation.estimatedSize == stockMetric && honestRelation.estimatedSize == honestMetric, sql)
      }
    }
  }

  // spark.sql.maxBroadcastTableSize is a conf from Spark 4.1 on (an 8 GiB constant before)
  if (sparkAtLeast(4, 1)) test("stockLikeSize: spark.sql.maxBroadcastTableSize refuses what stock refuses") {
    withSQLConf(AQE -> "false") {
      val sql = "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k"
      def metric(enabled: Boolean): Long = withSQLConf(ENABLED -> enabled.toString) {
        val df = spark.sql(sql)
        df.collect()
        exchanges(df).head.metrics("dataSize").value
      }
      val limit = (metric(enabled = true) + metric(enabled = false)) / 2
      def tooLarge(e: Throwable): Boolean = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
        .exists(_.getMessage.contains("Cannot broadcast the table that is larger than"))
      withSQLConf("spark.sql.maxBroadcastTableSize" -> limit.toString) {
        assert(tooLarge(intercept[Exception](withSQLConf(ENABLED -> "false")(spark.sql(sql).collect()))))
        // default: the check sees the real size and passes
        assert(withSQLConf(ENABLED -> "true", StockLike -> "false")(spark.sql(sql).collect()).length == 20000)
        // stock-like: refused exactly like stock
        val failure = intercept[Exception](
          withSQLConf(ENABLED -> "true", StockLike -> "true")(spark.sql(sql).collect()))
        assert(tooLarge(failure), failure.toString)
      }
    }
  }

  test("stockLikeSize: the constructed AQE query plans like stock; by default it broadcasts the small join result") {
    // (a JOIN broadcast(b)) JOIN c. After the broadcast of b is materialized, AQE estimates a JOIN b as
    // size(a) * dataSize(b stage): 24 B * about 1 MiB for the stock relation (a whole page) = above the
    // threshold, 24 B * about 20 KB for the compact one = below it, so only then is the result of a JOIN b
    // broadcast without being shuffled first.
    spark.range(0, 100000).selectExpr("id AS k", "id % 1000 AS x", "id * 7 AS v")
      .write.format("parquet").saveAsTable("pd_b")
    spark.range(0, 300000).selectExpr("id % 1000 AS k", "id AS w", "concat('some-padding-', id) AS s")
      .write.format("parquet").saveAsTable("pd_c")
    val sql =
      """SELECT /*+ BROADCAST(b) */ count(*), sum(c.w), sum(b.v)
        |FROM (SELECT * FROM VALUES (1L), (2L), (3L) AS t(k)) a
        |JOIN (SELECT * FROM pd_b WHERE k < 500) b ON a.k = b.k
        |JOIN pd_c c ON b.x = c.k""".stripMargin
    withSQLConf(AQE -> "true", "spark.sql.autoBroadcastJoinThreshold" -> "1m") {
      // (node classes of the final plan, shuffles, dataSize of every broadcast, rows)
      def run(enabled: Boolean, stockLike: Boolean): (Seq[String], Int, Seq[Long], Seq[String]) =
        withSQLConf(ENABLED -> enabled.toString, StockLike -> stockLike.toString) {
          val df = spark.sql(sql)
          val rows = sortedRows(df)
          val all = nodes(df)
          val shape = all.map {
            case j: BroadcastHashJoinExec => s"BroadcastHashJoin ${j.joinType} ${j.buildSide}"
            // the swapped exchange is a subclass (CompactBroadcastExchangeExec); same plan shape
            case _: org.apache.spark.sql.execution.exchange.BroadcastExchangeExec => "BroadcastExchangeExec"
            case p => p.getClass.getSimpleName
          }
          (shape, all.count(_.isInstanceOf[org.apache.spark.sql.execution.exchange.ShuffleExchangeExec]),
            exchanges(df).map(_.metrics("dataSize").value).sorted, rows)
        }
      for (_ <- 1 to 2) {
        val (stockShape, stockShuffles, stockSizes, stockRows) = run(enabled = false, stockLike = false)
        val (likeShape, likeShuffles, likeSizes, likeRows) = run(enabled = true, stockLike = true)
        val (honestShape, honestShuffles, honestSizes, honestRows) = run(enabled = true, stockLike = false)
        assert(likeRows == stockRows && honestRows == stockRows)
        // flag on: the same plan and the same sizes as stock
        assert(likeShape == stockShape, s"stock-like plan differs from stock:\n$likeShape\n$stockShape")
        assert(likeShuffles == stockShuffles && likeSizes == stockSizes, s"$likeSizes vs stock $stockSizes")
        // flag off (the default): the plan of today, one shuffle fewer than stock
        assert(honestShuffles == stockShuffles - 1, s"shuffles: default $honestShuffles, stock $stockShuffles")
        assert(honestShape != stockShape)
        assert(honestSizes.sum < stockSizes.sum, s"$honestSizes vs stock $stockSizes")
      }
    }
  }
}
