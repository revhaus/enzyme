/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{Attribute, PredicateHelper}
import org.apache.spark.sql.catalyst.plans.{Backward, Forward, Inner, JoinType, LeftOuter, Nearest}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, AsOfJoin, BROADCAST => BroadcastHint, Filter,
  HintInfo, JoinHint, JoinStrategyHint, LeafNode, LogicalPlan, NO_BROADCAST_AND_REPLICATION, NO_BROADCAST_HASH,
  SHUFFLE_HASH, SHUFFLE_MERGE, SHUFFLE_REPLICATE_NL, Statistics}
import org.apache.spark.sql.execution.SortExec
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.{AsOfBroadcastMode, BroadcastHashJoinExec, CartesianProductExec,
  ShuffledHashJoinExec, SortMergeJoinExec, VersionTestSupport}
import org.apache.spark.sql.functions.{expr, lit}
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}

/** A leaf with given statistics: an estimate, or (`runtime`) the statistics of a finished adaptive stage. */
private case class SizedLeaf(size: BigInt, runtime: Boolean) extends LeafNode {
  override def output: Seq[Attribute] = Nil
  override def computeStats(): Statistics = Statistics(sizeInBytes = size, isRuntime = runtime)
}

/**
 * The capture rule, its fallbacks, the plan shape, the optimizer rule and the statistics of the Enzyme as-of
 * join; and the cases of Spark's `DataFrameAsOfJoinSuite` (3.5 to 4.3) with the feature on.
 */
class AsOfJoinPlanSuite extends AsOfTestSupport with PredicateHelper {

  private def tables(): (DataFrame, DataFrame) = {
    val l = spark.range(100).selectExpr("id as lid", "id % 5 as k", "id * 3 as t")
    val r = spark.range(100).selectExpr("id as rid", "id % 5 as rk", "id * 3 - 1 as rt", "cast(id as double) as v")
    (l, r)
  }

  private def enzymeNode(p: LogicalPlan): Option[EnzymeAsOfJoin] = p.collectFirst { case j: EnzymeAsOfJoin => j }
  private def sparkNode(p: LogicalPlan): Option[AsOfJoin] = p.collectFirst { case j: AsOfJoin => j }

  /** The feature is on, but this query keeps Spark's node and plan, and its answer. */
  private def assertFallback(df: => DataFrame, extra: (String, String)*): Unit = {
    withSQLConf((ASOF -> "true") +: extra: _*) {
      val d = df
      assert(enzymeNode(d.queryExecution.analyzed).isEmpty, d.queryExecution.analyzed.treeString)
      assert(sparkNode(d.queryExecution.analyzed).isDefined)
      assert(enzymeExecs(d).isEmpty)
    }
  }

  test("default: the feature is on and the join is captured") {
    assert(spark.conf.get(ASOF) == "true")
    val (l, r) = tables()
    val df = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner")
    assert(sparkNode(df.queryExecution.analyzed).isEmpty)
    assert(enzymeExecs(df).nonEmpty)
  }

  test("off: Spark's rewrite runs") {
    withSQLConf(ASOF -> "false") {
      val (l, r) = tables()
      val df = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner")
      assert(sparkNode(df.queryExecution.analyzed).isDefined)
      assert(df.queryExecution.optimizedPlan.collectFirst { case a: Aggregate => a }.isDefined)
      assert(enzymeExecs(df).isEmpty)
    }
  }

  for (aqe <- Seq(false, true)) {
    test(s"on: captured before the optimizer, planned with one shuffle and one sort per side (AQE $aqe)") {
      withSQLConf(ASOF -> "true", BROADCAST -> "false", AQE -> aqe.toString) {
        val (l, r) = tables()
        val df = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "left").select("lid", "v")
        assert(sparkNode(df.queryExecution.analyzed).isEmpty)
        val node = enzymeNode(df.queryExecution.optimizedPlan).get
        assert(df.queryExecution.optimizedPlan.collectFirst { case a: Aggregate => a }.isEmpty)
        // column pruning below the node: rid is not read
        assert(node.right.output.map(_.name).toSet == Set("rk", "rt", "v"))
        assert(df.collect().length == 100)
        val exec = enzymeExecs(df).head
        Seq(exec.left, exec.right).foreach { child =>
          val below = allNodes(child)
          assert(below.count(_.isInstanceOf[SortExec]) == 1, exec.treeString)
          assert(below.count(_.isInstanceOf[ShuffleExchangeExec]) == 1, exec.treeString)
        }
        assert(exec.metrics("numOutputRows").value == 100)
        assert(exec.toString.contains("EnzymeAsOfJoin"))
      }
    }
  }

  for (aqe <- Seq(false, true)) {
    test(s"broadcast: small right side, a plain BroadcastExchange with the as-of mode, left side untouched (AQE $aqe)") {
      withSQLConf(ASOF -> "true", AQE -> aqe.toString) {
        val (l, r) = tables()
        val df = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "left").select("lid", "v")
        assert(df.collect().length == 100)
        val exec = enzymeExecs(df).head.asInstanceOf[EnzymeBroadcastAsOfJoinExec]
        val exchanges = allNodes(exec.right).collect { case b: BroadcastExchangeExec => b }
        assert(exchanges.size == 1 && exchanges.head.getClass == classOf[BroadcastExchangeExec], exec.treeString)
        assert(exchanges.head.mode.isInstanceOf[AsOfBroadcastMode] && exchanges.head.mode == exec.mode)
        assert(exchanges.head.metrics("dataSize").value > 0)
        val all = nodes(df)
        assert(!all.exists(_.isInstanceOf[ShuffleExchangeExec]) && !all.exists(_.isInstanceOf[SortExec]), exec.treeString)
        assert(exec.metrics("numOutputRows").value == 100)
        assert(exec.toString.contains("EnzymeBroadcastAsOfJoin"))
      }
    }

    test(s"broadcast: two as-of joins over the same right side reuse one exchange (AQE $aqe)") {
      withSQLConf(ASOF -> "true", AQE -> aqe.toString) {
        val (l, r) = tables()
        val l2 = l.where("lid % 2 = 0")
        def q: DataFrame = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner")
          .union(joinAsOf(l2, r, l2("t"), r("rt"), l2("k") === r("rk"), "inner"))
        val df = q
        val rows = sortedRows(df)
        val all = nodes(df)
        assert(all.count(_.isInstanceOf[EnzymeBroadcastAsOfJoinExec]) == 2)
        assert(all.count(_.isInstanceOf[BroadcastExchangeExec]) == 1, df.queryExecution.executedPlan.treeString)
        assert(all.exists(_.isInstanceOf[ReusedExchangeExec]), df.queryExecution.executedPlan.treeString)
        assert(rows == runVanilla(q))
      }
    }

    test(s"broadcast: a different tie rule or as-of column is a different exchange (AQE $aqe)") {
      withSQLConf(ASOF -> "true", AQE -> aqe.toString) {
        val (l, r) = tables()
        val df = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner")
          .union(joinAsOf(l, r, l("t"), r("rid"), l("k") === r("rk"), "inner"))
        df.collect()
        assert(nodes(df).count(_.isInstanceOf[BroadcastExchangeExec]) == 2)
      }
    }
  }

  test("broadcast or shuffled: threshold, hint, switch, as-of type") {
    val (l, r) = tables()
    def kind(df: DataFrame): String = {
      df.collect()
      enzymeExecs(df).map(_.nodeName).mkString(",")
    }
    def q(right: DataFrame = r): DataFrame = joinAsOf(l, right, l("t"), right("rt"), l("k") === right("rk"), "inner")
    withSQLConf(ASOF -> "true") {
      assert(kind(q()) == "EnzymeBroadcastAsOfJoin")
      withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "-1") {
        assert(kind(q()) == "EnzymeAsOfJoin")
        // the hint is honoured, also below a projection
        assert(kind(q(r.hint("broadcast"))) == "EnzymeBroadcastAsOfJoin")
        assert(kind(q(org.apache.spark.sql.functions.broadcast(r).select("rk", "rt", "v"))) == "EnzymeBroadcastAsOfJoin")
        withSQLConf(BROADCAST -> "false") {
          assert(kind(q(r.hint("broadcast"))) == "EnzymeAsOfJoin")
        }
      }
      withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "100") {
        assert(kind(q()) == "EnzymeAsOfJoin")
      }
      // a decimal of more than 18 digits has no long form: shuffled, and the same answer
      val l2 = l.selectExpr("lid", "k", "cast(t as decimal(25, 2)) as t")
      val r2 = r.selectExpr("rid", "rk", "cast(rt as decimal(25, 2)) as rt")
      def wide: DataFrame = joinAsOf(l2, r2, l2("t"), r2("rt"), l2("k") === r2("rk"), "inner")
      assert(kind(wide) == "EnzymeAsOfJoin")
      assert(sortedRows(wide) == runVanilla(wide))
    }
  }

  test("broadcast or shuffled: shuffle hints and the outermost hint of a side, as Spark's join selection") {
    val (l, r) = tables()
    def kind(df: DataFrame): String = {
      df.collect()
      enzymeExecs(df).map(_.nodeName).mkString(",")
    }
    def q(left: DataFrame = l, right: DataFrame = r, how: String = "inner"): DataFrame =
      joinAsOf(left, right, left("t"), right("rt"), left("k") === right("rk"), how)
    // what Spark's own join does with the same hints on the same tables
    def sparkJoin(left: DataFrame, right: DataFrame, how: String = "inner"): String = {
      val p = left.join(right, left("k") === right("rk"), how).queryExecution.executedPlan
      if (allNodes(p).exists(_.isInstanceOf[BroadcastHashJoinExec])) "broadcast"
      else if (allNodes(p).exists(_.isInstanceOf[SortMergeJoinExec])) "merge"
      else if (allNodes(p).exists(_.isInstanceOf[ShuffledHashJoinExec])) "hash"
      else if (allNodes(p).exists(_.isInstanceOf[CartesianProductExec])) "cartesian"
      else p.treeString
    }
    val v = runVanilla(q())
    val vOuter = runVanilla(q(how = "left"))
    withSQLConf(ASOF -> "true", AQE -> "false") {
      assert(kind(q()) == "EnzymeBroadcastAsOfJoin")
      // a sort-merge hint on either side (also below a projection): shuffled, with the same answer
      assert(sparkJoin(l, r.hint("merge")) == "merge" && sparkJoin(l.hint("merge"), r) == "merge")
      assert(kind(q(right = r.hint("merge"))) == "EnzymeAsOfJoin")
      assert(kind(q(right = r.hint("shuffle_merge").select("rk", "rt", "v"))) == "EnzymeAsOfJoin")
      assert(kind(q(left = l.hint("mergejoin"))) == "EnzymeAsOfJoin")
      assert(sortedRows(q(right = r.hint("merge"))) == v)
      assert(sortedRows(q(left = l.hint("merge"))) == v)
      // a shuffled hash or shuffle-and-replicate hint on either side: Spark takes that strategy before the
      // sizes, the as-of join stays shuffled
      for ((h, spark) <- Seq("shuffle_hash" -> "hash", "shuffle_replicate_nl" -> "cartesian");
           (left, right) <- Seq((l.hint(h), r), (l, r.hint(h)))) {
        assert(sparkJoin(left, right) == spark, h)
        assert(kind(q(left, right)) == "EnzymeAsOfJoin", h)
        assert(sortedRows(q(left, right)) == v, h)
      }
      // left outer: a shuffled hash join builds either side, so SHUFFLE_HASH applies; Spark has no cartesian
      // product for an outer join, so SHUFFLE_REPLICATE_NL does not apply and the size decides
      for ((left, right) <- Seq((l.hint("shuffle_hash"), r), (l, r.hint("shuffle_hash")))) {
        assert(sparkJoin(left, right, "left") == "hash")
        assert(kind(q(left, right, "left")) == "EnzymeAsOfJoin")
        assert(sortedRows(q(left, right, "left")) == vOuter)
      }
      for ((left, right) <- Seq((l.hint("shuffle_replicate_nl"), r), (l, r.hint("shuffle_replicate_nl")))) {
        assert(sparkJoin(left, right, "left") == "broadcast")
        assert(kind(q(left, right, "left")) == "EnzymeBroadcastAsOfJoin")
        assert(sortedRows(q(left, right, "left")) == vOuter)
      }
      // a broadcast hint on the right side wins over a sort-merge hint on the left one
      assert(sparkJoin(l.hint("merge"), r.hint("broadcast")) == "broadcast")
      assert(kind(q(left = l.hint("merge"), right = r.hint("broadcast"))) == "EnzymeBroadcastAsOfJoin")
      for (h <- Seq("shuffle_hash", "shuffle_replicate_nl")) {
        assert(sparkJoin(l.hint(h), r.hint("broadcast")) == "broadcast", h)
        assert(kind(q(left = l.hint(h), right = r.hint("broadcast"))) == "EnzymeBroadcastAsOfJoin", h)
      }
      // two strategy hints on one side: the outermost one counts
      assert(sparkJoin(l, r.hint("merge").hint("broadcast")) == "broadcast")
      assert(sparkJoin(l, r.hint("broadcast").hint("merge")) == "merge")
      assert(kind(q(right = r.hint("merge").hint("broadcast"))) == "EnzymeBroadcastAsOfJoin")
      assert(kind(q(right = r.hint("broadcast").hint("merge"))) == "EnzymeAsOfJoin")
      // a join without a key is no equi-join: Spark has no sort-merge join for it, so the hint does not apply
      def keyless(right: DataFrame, how: String = "left"): DataFrame = joinAsOf(l, right, l("t"), right("rt"), null,
        how, lit(7L), true, "nearest")
      assert(kind(keyless(r.hint("merge"))) == "EnzymeBroadcastAsOfJoin")
      assert(kind(keyless(r.hint("shuffle_hash"), "inner")) == "EnzymeBroadcastAsOfJoin")
      assert(kind(keyless(r.hint("shuffle_replicate_nl"))) == "EnzymeBroadcastAsOfJoin")
      // but an inner one with SHUFFLE_REPLICATE_NL is Spark's cartesian product: no broadcast, so Spark keeps it
      val replicated = keyless(r.hint("shuffle_replicate_nl"), "inner")
      assert(kind(replicated) == "")
      assert(sortedRows(replicated) == runVanilla(keyless(r, "inner")))
    }
  }

  test("broadcastable: hints and thresholds, estimated and runtime statistics, as Spark's join selection") {
    val small = SizedLeaf(1000, runtime = false)
    val smallRuntime = SizedLeaf(1000, runtime = true)
    def h(s: Option[JoinStrategyHint]): Option[HintInfo] = s.map(x => HintInfo(strategy = Some(x)))
    def b(plan: LogicalPlan, left: Option[JoinStrategyHint] = None, right: Option[JoinStrategyHint] = None,
        keyed: Boolean = true, joinType: JoinType = Inner): Boolean =
      CaptureAsOfJoin.broadcastable(plan, org.apache.spark.sql.types.LongType, JoinHint(h(left), h(right)), joinType,
        keyed, spark.sessionState.conf)
    val auto = "spark.sql.autoBroadcastJoinThreshold"
    val adaptive = "spark.sql.adaptive.autoBroadcastJoinThreshold"
    withSQLConf(auto -> "10000") {
      assert(b(small))
      assert(!b(SizedLeaf(20000, runtime = false)))
      // hints: SHUFFLE_MERGE on either side and NO_BROADCAST_HASH on the right side keep it shuffled
      assert(!b(small, right = Some(SHUFFLE_MERGE)) && !b(small, left = Some(SHUFFLE_MERGE)))
      assert(!b(small, right = Some(NO_BROADCAST_HASH)))
      // NO_BROADCAST_HASH on the left side is about the left side, which is never broadcast
      assert(b(small, left = Some(NO_BROADCAST_HASH)))
      // BROADCAST on the right side: whatever the size and the other side's hint
      assert(b(SizedLeaf(20000, runtime = false), right = Some(BroadcastHint)))
      assert(b(small, left = Some(SHUFFLE_MERGE), right = Some(BroadcastHint)))
      // SHUFFLE_HASH on either side, inner and left outer (either side can build); SHUFFLE_REPLICATE_NL on either
      // side of an inner join only (no cartesian product for an outer join: the size decides)
      for (jt <- Seq(Inner, LeftOuter)) {
        assert(!b(small, left = Some(SHUFFLE_HASH), joinType = jt))
        assert(!b(small, right = Some(SHUFFLE_HASH), joinType = jt))
        assert(!b(small, right = Some(SHUFFLE_MERGE), joinType = jt))
        assert(b(small, left = Some(SHUFFLE_HASH), right = Some(BroadcastHint), joinType = jt))
        assert(b(small, left = Some(SHUFFLE_REPLICATE_NL), right = Some(BroadcastHint), joinType = jt))
      }
      assert(!b(small, left = Some(SHUFFLE_REPLICATE_NL)) && !b(small, right = Some(SHUFFLE_REPLICATE_NL)))
      assert(b(small, left = Some(SHUFFLE_REPLICATE_NL), joinType = LeftOuter))
      assert(b(small, right = Some(SHUFFLE_REPLICATE_NL), joinType = LeftOuter))
      assert(!b(SizedLeaf(20000, runtime = false), right = Some(SHUFFLE_REPLICATE_NL), joinType = LeftOuter))
      // no key: no equi-join, only the broadcast hint and the size count
      assert(b(small, right = Some(SHUFFLE_MERGE), keyed = false))
      assert(b(small, right = Some(NO_BROADCAST_HASH), keyed = false))
      assert(b(small, right = Some(SHUFFLE_HASH), keyed = false))
      // ...except SHUFFLE_REPLICATE_NL on an inner join: Spark's cartesian product
      assert(!b(small, right = Some(SHUFFLE_REPLICATE_NL), keyed = false))
      assert(!b(small, left = Some(SHUFFLE_REPLICATE_NL), keyed = false))
      assert(b(small, right = Some(SHUFFLE_REPLICATE_NL), keyed = false, joinType = LeftOuter))
      // Spark's internal no-broadcast hints: NO_BROADCAST_HASH is about hash joins only, NO_BROADCAST_AND_REPLICATION
      // also stops the broadcast nested loop join of a join without a key
      assert(!b(small, right = Some(NO_BROADCAST_AND_REPLICATION)))
      assert(!b(small, right = Some(NO_BROADCAST_AND_REPLICATION), keyed = false))
      assert(b(small, left = Some(SHUFFLE_REPLICATE_NL), right = Some(BroadcastHint), keyed = false))
      // the switch
      withSQLConf(BROADCAST -> "false") { assert(!b(small, right = Some(BroadcastHint))) }
      // runtime statistics without the adaptive threshold: the non-adaptive one
      assert(b(smallRuntime))
      withSQLConf(adaptive -> "-1") {
        assert(!b(smallRuntime))
        assert(b(small)) // an estimate still uses spark.sql.autoBroadcastJoinThreshold
      }
    }
    withSQLConf(auto -> "-1", adaptive -> "10000") {
      assert(b(smallRuntime))
      assert(!b(small))
      assert(!b(SizedLeaf(20000, runtime = true)))
      assert(!b(smallRuntime, right = Some(SHUFFLE_MERGE)))
      assert(!b(smallRuntime, left = Some(SHUFFLE_HASH)))
      assert(!b(smallRuntime, right = Some(SHUFFLE_REPLICATE_NL)))
      assert(b(smallRuntime, right = Some(SHUFFLE_REPLICATE_NL), joinType = LeftOuter))
    }
  }

  test("adaptive execution: a shuffled right side is broadcast at the re-plan by the adaptive threshold") {
    val (l, _) = tables()
    // estimated at megabytes (a filter does not lower the estimate without CBO), 100 rows at runtime
    val r = spark.range(1000000).selectExpr("id as rid", "id % 5 as rk", "id * 3 - 1 as rt", "cast(id as double) as v")
      .where("rid < 100")
    def q: DataFrame = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner")
    val v = runVanilla(q)
    def run(conf: (String, String)*): String = withSQLConf((Seq(ASOF -> "true", AQE -> "true") ++ conf): _*) {
      val d = q
      assert(sortedRows(d) == v)
      enzymeExecs(d).map(_.nodeName).mkString(",")
    }
    val auto = "spark.sql.autoBroadcastJoinThreshold"
    val adaptive = "spark.sql.adaptive.autoBroadcastJoinThreshold"
    assert(run(auto -> "-1") == "EnzymeAsOfJoin")
    assert(run(auto -> "-1", adaptive -> "10MB") == "EnzymeBroadcastAsOfJoin")
    // without the adaptive threshold the runtime size is compared with spark.sql.autoBroadcastJoinThreshold
    assert(run(auto -> "1MB") == "EnzymeBroadcastAsOfJoin")
    assert(run(auto -> "1MB", adaptive -> "-1") == "EnzymeAsOfJoin")
    // a shuffle hint keeps it shuffled at the re-plan too
    for (h <- Seq("merge", "shuffle_hash", "shuffle_replicate_nl")) {
      def hinted: DataFrame = joinAsOf(l, r.hint(h), l("t"), r("rt"), l("k") === r("rk"), "inner")
      withSQLConf(ASOF -> "true", AQE -> "true", auto -> "-1", adaptive -> "10MB") {
        assert(sortedRows(hinted) == v, h)
        assert(enzymeExecs(hinted).map(_.nodeName) == Seq("EnzymeAsOfJoin"), h)
      }
    }
  }

  test("EXPLAIN: one entry per as-of join; the broadcast relation once it is built; no block without one") {
    val (l, r) = tables()
    def q: DataFrame = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "left", lit(9L), false, "nearest")
    withSQLConf(ASOF -> "true", AQE -> "false") {
      val d = q
      val before = org.apache.spark.sql.enzyme.EnzymeFeatures.explain(d.queryExecution.executedPlan)
      assert(before.contains("asof:\nas-of join 1: broadcast, keys [k] = [rk], as-of t / rt, nearest, " +
        "no exact matches, tolerance, left outer, ties any\n"), before)
      assert(before.contains("not built yet"), before)
      d.collect()
      val after = org.apache.spark.sql.enzyme.EnzymeFeatures.explain(d.queryExecution.executedPlan)
      assert(after.contains("as-of relation: 100 entries of 100 right rows on 5 keys, values v2 records, " +
        "as-of value read from the record"), after)
      // the directory (5 unique consecutive keys) is a relation of the broadcast feature: dense direct records
      assert(after.contains("directory: dense direct index, key long"), after)
    }
    withSQLConf(ASOF -> "true", BROADCAST -> "false", TIES -> "last") {
      val d = q
      d.collect()
      val text = org.apache.spark.sql.enzyme.EnzymeFeatures.explain(d.queryExecution.executedPlan)
      assert(text.contains("as-of join 1: shuffled sort-merge") && text.contains("ties last"), text)
    }
    withSQLConf(ASOF -> "false") {
      val d = q
      d.collect()
      assert(!org.apache.spark.sql.enzyme.EnzymeFeatures.explain(d.queryExecution.executedPlan).contains("asof:"))
    }
  }

  test("a side already hash partitioned by the key is not shuffled again") {
    withSQLConf(ASOF -> "true", BROADCAST -> "false", AQE -> "false") {
      val (l0, r) = tables()
      val l = l0.repartition(4, l0("k"))
      val df = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner")
      assert(df.count() > 0)
      val exec = enzymeExecs(df).head
      assert(allNodes(exec.left).count(_.isInstanceOf[ShuffleExchangeExec]) == 1, exec.treeString)
    }
  }

  test("direction, exact flag and tolerance are recovered for all 12 settings") {
    withSQLConf(ASOF -> "true") {
      val (l, r) = tables()
      for (dir <- Seq("backward", "forward", "nearest"); exact <- Seq(true, false); tol <- Seq(null, lit(5L))) {
        val df = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner", tol, exact, dir)
        val node = enzymeNode(df.queryExecution.analyzed).getOrElse(fail(s"not captured: $dir $exact"))
        val expected = dir match {
          case "backward" => Backward
          case "forward" => Forward
          case _ => Nearest
        }
        assert(node.direction == expected && node.allowExactMatches == exact && node.hasTolerance == (tol != null))
        assert(node.leftAsOf.references.subsetOf(node.left.outputSet))
        assert(node.rightAsOf.references.subsetOf(node.right.outputSet))
        assert(node.leftKeys.size == 1 && node.rightKeys.size == 1)
      }
    }
  }

  test("no equality key: captured only for the broadcast operator") {
    val (l, r) = tables()
    def q: DataFrame = joinAsOf(l, r, l("t"), r("rt"), null, "left", lit(7L), true, "nearest")
    val v = runVanilla(q)
    for (aqe <- Seq(false, true)) assert(runBroadcast(aqe)(q) == v)
    // a right side that would be shuffled (switch off, or over the threshold): Spark's plan, not one partition
    assertFallback(q, BROADCAST -> "false")
    assertFallback(q, "spark.sql.autoBroadcastJoinThreshold" -> "-1")
    // a hint still broadcasts it
    withSQLConf(ASOF -> "true", "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
      def h: DataFrame = joinAsOf(l, r.hint("broadcast"), l("t"), r("rt"), null, "left", lit(7L), true, "nearest")
      assert(sortedRows(h) == v)
      assert(enzymeExecs(h).map(_.getClass) == Seq(classOf[EnzymeBroadcastAsOfJoinExec]))
    }
  }

  test("fallback: a condition over both sides that is not an equality") {
    val (l, r) = tables()
    assertFallback(joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk") && l("lid") < r("rid"), "left"))
    assertFallback(joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk") || l("lid") === r("rid"), "inner"))
    assertFallback(joinAsOf(l, r, l("t"), r("rt"), l("k") < r("rk"), "inner"))
    assertFallback(joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk") && (r("v") > 3 || l("lid") > 5), "inner"))
  }

  test("residual predicates over one side: where they go in the plan") {
    withSQLConf(ASOF -> "true") {
      val (l, r) = tables()
      def node(how: String): EnzymeAsOfJoin = enzymeNode(joinAsOf(l, r, l("t"), r("rt"),
        l("k") === r("rk") && r("v") > 3 && l("lid") % 3 === 0 && r("rid") === r("rk") * 7, how)
        .queryExecution.analyzed).get
      val inner = node("inner")
      assert(inner.leftKeys.size == 1 && inner.leftCondition.isEmpty)
      assert(inner.right.isInstanceOf[Filter] &&
        splitConjunctivePredicates(inner.right.asInstanceOf[Filter].condition).size == 2)
      assert(inner.left.isInstanceOf[Filter])
      val outer = node("left")
      assert(outer.right.isInstanceOf[Filter] && !outer.left.isInstanceOf[Filter])
      assert(outer.leftCondition.exists(_.references.map(_.name).toSet == Set("lid")))
    }
  }

  test("fallback: null-safe key") {
    val (l, r) = tables()
    assertFallback(joinAsOf(l, r, l("t"), r("rt"), l("k") <=> r("rk"), "inner"))
  }

  test("fallback: float / double as-of value or key") {
    val (l0, r0) = tables()
    val l = l0.selectExpr("lid", "k", "cast(t as double) as t", "cast(k as float) as fk")
    val r = r0.selectExpr("rid", "rk", "cast(rt as double) as rt", "cast(rk as float) as rfk")
    assertFallback(joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner"))
    assertFallback(joinAsOf(l, r, l("lid"), r("rid"), l("fk") === r("rfk"), "inner"))
  }

  test("fallback: collated string key (Spark 4)") {
    assume(VersionTestSupport.collatedString("UTF8_LCASE").isDefined, "no collations before Spark 4")
    val (l0, r0) = tables()
    val l = l0.selectExpr("lid", "cast(k as string) collate UTF8_LCASE as k", "t")
    val r = r0.selectExpr("rid", "cast(rk as string) collate UTF8_LCASE as rk", "rt")
    assertFallback(joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner"))
  }

  test("fallback: as-of operand over both sides or without columns") {
    // (Spark's analysis rejects non-deterministic keys and as-of expressions itself)
    val (l, r) = tables()
    assertFallback(joinAsOf(l, r, l("t") + r("rid"), r("rt"), l("k") === r("rk"), "inner"))
    assertFallback(joinAsOf(l, r, lit(5L), r("rt"), l("k") === r("rk"), "inner"))
  }

  test("fallback: streaming left side") {
    withSQLConf(ASOF -> "true") {
      val (_, r) = tables()
      val s = spark.readStream.format("rate").load().selectExpr("value as lid", "value % 5 as k", "value as t")
      val df = joinAsOf(s, r, s("t"), r("rt"), s("k") === r("rk"), "inner")
      assert(df.isStreaming)
      assert(enzymeNode(df.queryExecution.analyzed).isEmpty)
      assert(sparkNode(df.queryExecution.analyzed).isDefined)
    }
  }

  test("fallback answers equal the answers with the feature off") {
    val (l, r) = tables()
    def q: DataFrame = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk") && r("v") > 3, "left")
    val off = runVanilla(q)
    val on = withSQLConf(ASOF -> "true")(sortedRows(q))
    assert(on == off)
    def fallback: DataFrame = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk") && l("lid") < r("rid"), "left")
    assert(withSQLConf(ASOF -> "true")(sortedRows(fallback)) == runVanilla(fallback))
  }

  test("analysis errors of the tolerance are Spark's, feature on") {
    withSQLConf(ASOF -> "true") {
      val (l, r) = tables()
      val e1 = intercept[AnalysisException] {
        joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner", l("lid"))
      }
      assert(VersionTestSupport.errorCondition(e1) == "AS_OF_JOIN.TOLERANCE_IS_UNFOLDABLE")
      val e2 = intercept[AnalysisException] {
        joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner", lit(-1L))
      }
      assert(VersionTestSupport.errorCondition(e2) == "AS_OF_JOIN.TOLERANCE_IS_NON_NEGATIVE")
    }
  }

  test("optimizer: a filter on left columns moves below the join, one on right columns stays above") {
    withSQLConf(ASOF -> "true") {
      val (l, r) = tables()
      def q: DataFrame = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "left")
        .where("lid > 50 and (v is null or v > 10) and k = 2")
      val opt = q.queryExecution.optimizedPlan
      val node = enzymeNode(opt).get
      // (the two left predicates, pushed further down through the left side's projection)
      val below = node.left.collect { case f: Filter => splitConjunctivePredicates(f.condition).size }
      assert(below == Seq(2), opt.treeString)
      assert(node.right.collect { case f: Filter => f }.isEmpty, opt.treeString)
      val above = opt.collect { case f @ Filter(_, _: EnzymeAsOfJoin) => f.condition.references.map(_.name).toSet }
      assert(above == Seq(Set("v")), opt.treeString)
      assert(sortedRows(q) == runVanilla(q))
    }
  }

  test("statistics: one row per left row, not the product of the sides") {
    withSQLConf(ASOF -> "true") {
      val (l, r) = tables()
      val node = enzymeNode(joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "inner").queryExecution.optimizedPlan).get
      val product = node.left.stats.sizeInBytes * node.right.stats.sizeInBytes
      assert(node.stats.sizeInBytes < product / 10)
      assert(node.stats.sizeInBytes > node.left.stats.sizeInBytes)
      assert(node.maxRows == node.left.maxRows)
    }
  }

  test("under other operators: aggregate above, joins and unions around, two as-of joins in one query") {
    val (l, r) = tables()
    def one: DataFrame = joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), "left")
    def q1: DataFrame = one.groupBy("k").agg(expr("count(*)"), expr("sum(v)"), expr("max(rt)"))
    def q2: DataFrame = {
      val a = one.select("lid", "rid")
      val r2 = r.selectExpr("rid as rid2", "rk as rk2", "rt + 1 as rt2")
      val b = joinAsOf(l, r2, l("t"), r2("rt2"), l("k") === r2("rk2"), "inner", null, false, "forward")
        .selectExpr("lid as lid2", "rid2")
      a.join(b, a("lid") === b("lid2")).union(a.selectExpr("lid", "rid", "lid", "rid"))
    }
    for (aqe <- Seq(false, true)) {
      val v1 = runVanilla(q1)
      assert(runBoth(aqe)(q1) == v1)
      val v2 = runVanilla(q2)
      withSQLConf(ASOF -> "true", AQE -> aqe.toString) {
        val d = q2
        assert(sortedRows(d) == v2)
        assert(enzymeExecs(d).size >= 2)
      }
    }
  }

  test("self join") {
    val (l, _) = tables()
    def q: DataFrame = joinAsOf(l, l, l("t"), l("t"), l("k") === l("k"), "left", null, false, "backward")
    // the condition of a self join is ambiguous as written; whatever Spark resolves, both paths agree
    val v = runVanilla(q)
    val e = withSQLConf(ASOF -> "true")(sortedRows(q))
    assert(e == v)
  }

  // ---- Spark's DataFrameAsOfJoinSuite (3.5 to 4.3), feature on (the broadcast operator: the tables are tiny). The
  // original cases have no equality key; the `b` variants add the `usingColumns` key.

  private def prepareForAsOfJoin(): (DataFrame, DataFrame) = {
    val schema1 = StructType(StructField("a", IntegerType, false) :: StructField("b", StringType, false) ::
      StructField("left_val", StringType, false) :: Nil)
    val rows1 = java.util.Arrays.asList(Row(1, "x", "a"), Row(5, "y", "b"), Row(10, "z", "c"))
    val schema2 = StructType(StructField("a", IntegerType) :: StructField("b", StringType) ::
      StructField("right_val", IntegerType) :: Nil)
    val rows2 = java.util.Arrays.asList(Row(1, "v", 1), Row(2, "w", 2), Row(3, "x", 3), Row(6, "y", 6), Row(7, "z", 7))
    (spark.createDataFrame(rows1, schema1), spark.createDataFrame(rows2, schema2))
  }

  private def upstream(using: Seq[String], how: String, tolerance: org.apache.spark.sql.Column, exact: Boolean,
      direction: String, self: Boolean = false): Seq[Row] = withSQLConf(ASOF -> "true") {
    val (df1, df2) = prepareForAsOfJoin()
    val other = if (self) df1 else df2
    val df =
      if (using.isEmpty) joinAsOf(df1, other, df1.col("a"), other.col("a"), null, how, tolerance, exact, direction)
      else joinAsOfUsing(df1, other, df1.col("a"), other.col("a"), using, how, tolerance, exact, direction)
    val rows = df.collect().toSeq.sortBy(_.toString)
    assert(enzymeExecs(df).size == 1)
    rows
  }

  private def same(got: Seq[Row], expected: Seq[Row]): Unit = assert(got == expected.sortBy(_.toString))

  test("upstream: as-of join - simple") {
    same(upstream(Nil, "inner", null, true, "backward"),
      Seq(Row(1, "x", "a", 1, "v", 1), Row(5, "y", "b", 3, "x", 3), Row(10, "z", "c", 7, "z", 7)))
  }

  test("upstream: as-of join - usingColumns") {
    same(upstream(Seq("b"), "inner", null, true, "backward"), Seq(Row(10, "z", "c", 7, "z", 7)))
  }

  test("upstream: as-of join - usingColumns, left outer") {
    same(upstream(Seq("b"), "left", null, true, "backward"),
      Seq(Row(1, "x", "a", null, null, null), Row(5, "y", "b", null, null, null), Row(10, "z", "c", 7, "z", 7)))
  }

  test("upstream: as-of join - tolerance = 1") {
    same(upstream(Nil, "inner", lit(1), true, "backward"), Seq(Row(1, "x", "a", 1, "v", 1)))
    same(upstream(Seq("b"), "inner", lit(1), true, "backward"), Nil)
    same(upstream(Seq("b"), "inner", lit(3), true, "backward"), Seq(Row(10, "z", "c", 7, "z", 7)))
  }

  test("upstream: as-of join - allowExactMatches = false") {
    same(upstream(Nil, "inner", null, false, "backward"),
      Seq(Row(5, "y", "b", 3, "x", 3), Row(10, "z", "c", 7, "z", 7)))
    same(upstream(Seq("b"), "inner", null, false, "backward"), Seq(Row(10, "z", "c", 7, "z", 7)))
    // tolerance boundary of Spark 3.5 to 4.3 with exact matches off: the bound is strict (10 - 3 = 7 is out)
    same(upstream(Seq("b"), "inner", lit(3), false, "backward"), Nil)
    same(upstream(Seq("b"), "inner", lit(4), false, "backward"), Seq(Row(10, "z", "c", 7, "z", 7)))
  }

  test("upstream: as-of join - direction = \"forward\"") {
    same(upstream(Nil, "inner", null, true, "forward"),
      Seq(Row(1, "x", "a", 1, "v", 1), Row(5, "y", "b", 6, "y", 6)))
    same(upstream(Seq("b"), "inner", null, true, "forward"), Seq(Row(1, "x", "a", 3, "x", 3), Row(5, "y", "b", 6, "y", 6)))
  }

  test("upstream: as-of join - direction = \"nearest\"") {
    same(upstream(Nil, "inner", null, true, "nearest"),
      Seq(Row(1, "x", "a", 1, "v", 1), Row(5, "y", "b", 6, "y", 6), Row(10, "z", "c", 7, "z", 7)))
    same(upstream(Seq("b"), "inner", null, true, "nearest"),
      Seq(Row(1, "x", "a", 3, "x", 3), Row(5, "y", "b", 6, "y", 6), Row(10, "z", "c", 7, "z", 7)))
  }

  test("upstream: as-of join - self") {
    same(upstream(Nil, "left", null, false, "nearest", self = true),
      Seq(Row(1, "x", "a", 5, "y", "b"), Row(5, "y", "b", 1, "x", "a"), Row(10, "z", "c", 5, "y", "b")))
    same(upstream(Seq("b"), "left", null, false, "nearest", self = true),
      Seq(Row(1, "x", "a", null, null, null), Row(5, "y", "b", null, null, null), Row(10, "z", "c", null, null, null)))
  }

  test("ties: the default is 'any', without a secondary sort; 'last' / 'first' sort by the other right columns") {
    assert(spark.sessionState.conf.getConf(AsOfConf.TIES) == AsOfConf.TiesAny)
    val (left, right) = tied(seed = 23, nLeft = 200, nRight = 200, keys = 3)
    val (l, r) = (leftDf(left), rightDf(right))
    def q: DataFrame = query(l, r, Combo("backward", exact = true, None, "inner"))
    // the right side's sort of the shuffled operator: (key, as-of) only for 'any', plus rid and v otherwise
    def rightSortWidth(ties: Option[String]): Int =
      withSQLConf((Seq(ASOF -> "true", BROADCAST -> "false", AQE -> "false") ++ ties.map(TIES -> _)): _*) {
        val d = q
        d.collect()
        val exec = enzymeExecs(d).head
        allNodes(exec.right).collect { case s: SortExec => s.sortOrder.size }.head
      }
    assert(rightSortWidth(None) == 2)
    assert(rightSortWidth(Some("last")) == 4 && rightSortWidth(Some("first")) == 4)
    def tieOrder(ties: Option[String]): Int =
      withSQLConf((Seq(ASOF -> "true", AQE -> "false") ++ ties.map(TIES -> _)): _*) {
        val d = q
        d.collect()
        enzymeExecs(d).head.asInstanceOf[EnzymeBroadcastAsOfJoinExec].mode.tieOrder.size
      }
    assert(tieOrder(None) == 0 && tieOrder(Some("last")) == 2)
    // with the default, some row of the tie: the same (left row, key, as-of value) as 'last' and as vanilla
    val c = Combo("backward", exact = true, None, "inner")
    for (aqe <- Seq(false, true)) {
      val default = withSQLConf(ASOF -> "true", AQE -> aqe.toString) {
        val d = query(l, r, c).select("lid", "k", "rk", "rt")
        val rows = sortedRows(d)
        assert(enzymeExecs(d).size == 1)
        rows
      }
      val shuffledLast = runEnzyme(aqe)(query(l, r, c).select("lid", "k", "rk", "rt"))
      assert(default == shuffledLast)
      assert(runVanilla(query(l, r, c).select("lid", "k", "rk", "rt")) == default)
    }
  }

  test("constant right columns: one right row of integral columns; one as-of value for every right row") {
    val l = spark.range(20).selectExpr("id as lid", "id % 2 as k", "id as t")
    val one = spark.range(1).selectExpr("0L as rk", "5L as rt", "3 as n")
    val same = spark.range(30).selectExpr("id % 2 as rk", "7L as rt", "id as rid")
    for (d <- Seq("backward", "forward", "nearest"); e <- Seq(true, false); h <- Seq("inner", "left")) {
      def q1: DataFrame = joinAsOf(l, one, l("t"), one("rt"), l("k") === one("rk"), h, lit(4L), e, d)
      assert(runBoth(aqe = false)(q1) == runVanilla(q1), s"one row: $d $e $h")
      // (ties: every right row of a key has the same as-of value, so only (lid, rk, rt) is defined)
      def q2: DataFrame = joinAsOf(l, same, l("t"), same("rt"), l("k") === same("rk"), h, null, e, d)
        .select("lid", "rk", "rt")
      assert(runBoth(aqe = false)(q2) == runVanilla(q2), s"one as-of value: $d $e $h")
    }
  }

  test("nearest: a right row before and one after at the same distance, the backward one wins") {
    // no ties on the right: rows at 8 and 12, the left row at 10; also with tolerance 2 (both within)
    val left = Seq(L(1, Some(1), Some(10), "a"), L(2, Some(2), Some(5), "b"))
    val right = Seq(R(5, Some(1), Some(8), Some(1.0)), R(9, Some(1), Some(12), Some(2.0)),
      R(3, Some(2), Some(7), None), R(4, Some(2), Some(3), None))
    val (l, r) = (leftDf(left), rightDf(right))
    for (tol <- Seq(None, Some(2L)); how <- Seq("inner", "left"); aqe <- Seq(false, true)) {
      val c = Combo("nearest", exact = true, tol, how)
      val rows = runBoth(aqe, TIES -> "any")(query(l, r, c).select("lid", "rid"))
      assert(rows == Seq("[1,5]", "[2,4]"), s"$c AQE=$aqe")
    }
  }

  test("hand-made ties: last / first by the remaining right columns; nearest prefers the backward row") {
    val left = Seq(L(1, Some(1), Some(10), "a"))
    val right = Seq(R(5, Some(1), Some(8), Some(1.0)), R(7, Some(1), Some(8), Some(0.0)), R(6, Some(1), Some(8), None),
      R(9, Some(1), Some(12), Some(2.0)), R(8, Some(1), Some(12), Some(3.0)))
    val (l, r) = (leftDf(left), rightDf(right))
    def rid(direction: String, ties: String): Long =
      withSQLConf(ASOF -> "true", TIES -> ties) {
        query(l, r, Combo(direction, exact = true, None, "inner")).select("rid").head().getLong(0)
      }
    assert(rid("backward", "last") == 7 && rid("backward", "first") == 5)
    assert(rid("forward", "last") == 9 && rid("forward", "first") == 8)
    // 8 and 12 are both 2 away from 10
    assert(rid("nearest", "last") == 7 && rid("nearest", "first") == 5)
  }
}
