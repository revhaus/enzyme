/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import scala.util.Random

import org.apache.spark.sql.{Column, DataFrame, Row}
import org.apache.spark.sql.execution.joins.CompactSessionTestBase
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{abs, col, last, lit, struct, when}

/** Left test row. */
case class L(lid: Long, k: Option[Int], t: Option[Long], lv: String)

/** Right test row. */
case class R(rid: Long, rk: Option[Int], rt: Option[Long], v: Option[Double])

/** One setting of `joinAsOf`; `tol` in units of the as-of column. */
case class Combo(direction: String, exact: Boolean, tol: Option[Long], how: String) {
  def leftOuter: Boolean = how == "left"
  override def toString: String = s"$direction exact=$exact tol=${tol.getOrElse("-")} $how"
}

object Combo {
  def all(tol: Long): Seq[Combo] =
    for (d <- Seq("backward", "forward", "nearest"); e <- Seq(true, false); t <- Seq(None, Some(tol));
         h <- Seq("inner", "left")) yield Combo(d, e, t, h)
}

/**
 * Session (extension installed, `spark.enzyme.asof.enabled` set per query), data generators, the private
 * `joinAsOf` API and a brute-force reference of the as-of join for the (L, R) tables.
 */
trait AsOfTestSupport extends CompactSessionTestBase {
  protected val ASOF = "spark.enzyme.asof.enabled"
  protected val TIES = "spark.enzyme.asof.ties"
  protected val BROADCAST = "spark.enzyme.asof.broadcast.enabled"

  /**
   * Spark's `private[sql]` `Dataset.joinAsOf` (what PySpark `_joinAsOf`, pandas-on-Spark `merge_asof` and Spark
   * Connect call), by reflection: it lives on `Dataset` in Spark 3.5 and on `classic.Dataset` in Spark 4.
   */
  protected def joinAsOf(l: DataFrame, r: DataFrame, la: Column, ra: Column, on: Column, how: String,
      tolerance: Column = null, exact: Boolean = true, direction: String = "backward"): DataFrame =
    invokeJoinAsOf(l, classOf[Column], r, la, ra, on, how, tolerance, Boolean.box(exact), direction)

  /** The `usingColumns` variant of [[joinAsOf]]. */
  protected def joinAsOfUsing(l: DataFrame, r: DataFrame, la: Column, ra: Column, using: Seq[String], how: String,
      tolerance: Column = null, exact: Boolean = true, direction: String = "backward"): DataFrame =
    invokeJoinAsOf(l, classOf[scala.collection.Seq[_]], r, la, ra, using, how, tolerance, Boolean.box(exact),
      direction)

  private def invokeJoinAsOf(l: DataFrame, fourth: Class[_], args: AnyRef*): DataFrame = {
    val m = l.getClass.getMethods.find { m =>
      m.getName == "joinAsOf" && m.getParameterCount == 8 && fourth.isAssignableFrom(m.getParameterTypes()(3))
    }.getOrElse(fail(s"no joinAsOf method with a ${fourth.getSimpleName} as its 4th parameter"))
    try m.invoke(l, args: _*).asInstanceOf[DataFrame]
    catch { case e: java.lang.reflect.InvocationTargetException => throw e.getCause }
  }

  protected def leftDf(rows: Seq[L]): DataFrame = spark.createDataFrame(rows)
  protected def rightDf(rows: Seq[R]): DataFrame = spark.createDataFrame(rows)

  /** The (L, R) query of a combo: key `k = rk`, as-of `t` / `rt`. */
  protected def query(l: DataFrame, r: DataFrame, c: Combo): DataFrame =
    joinAsOf(l, r, l("t"), r("rt"), l("k") === r("rk"), c.how, c.tol.map(lit(_)).orNull, c.exact, c.direction)

  protected def enzymeExecs(df: DataFrame): Seq[EnzymeAsOfExec] =
    nodes(df).collect { case e: EnzymeAsOfExec => e }

  /**
   * The settings of a run of the feature. The brute-force [[reference]] picks a deterministic row among ties,
   * so the runs use `ties=last` unless `extra` sets the rule (the default, `any`, has its own tests).
   */
  private def featureConf(broadcast: Boolean, aqe: Boolean, extra: Seq[(String, String)]): Seq[(String, String)] =
    Seq(ASOF -> "true", BROADCAST -> broadcast.toString, AQE -> aqe.toString) ++
      (if (extra.exists(_._1 == TIES)) Nil else Seq(TIES -> "last")) ++ extra

  /**
   * Runs `df` with the feature on and the broadcast variant off, checks that the shuffled sort-merge
   * operator ran (once), returns the sorted rows.
   */
  protected def runEnzyme(aqe: Boolean, extra: (String, String)*)(df: => DataFrame): Seq[String] =
    withSQLConf(featureConf(broadcast = false, aqe, extra): _*) {
      val d = df
      val rows = sortedRows(d)
      val execs = enzymeExecs(d)
      assert(execs.size == 1 && execs.head.isInstanceOf[EnzymeAsOfJoinExec], d.queryExecution.executedPlan.treeString)
      rows
    }

  /** The same with the broadcast operator (the test tables are far below the broadcast threshold). */
  protected def runBroadcast(aqe: Boolean, extra: (String, String)*)(df: => DataFrame): Seq[String] =
    withSQLConf(featureConf(broadcast = true, aqe, extra): _*) {
      val d = df
      val rows = sortedRows(d)
      val execs = enzymeExecs(d)
      assert(execs.size == 1 && execs.head.isInstanceOf[EnzymeBroadcastAsOfJoinExec],
        d.queryExecution.executedPlan.treeString)
      rows
    }

  /** Both operators; their answers must be equal. */
  protected def runBoth(aqe: Boolean, extra: (String, String)*)(df: => DataFrame): Seq[String] = {
    val shuffled = runEnzyme(aqe, extra: _*)(df)
    val broadcast = runBroadcast(aqe, extra: _*)(df)
    assert(broadcast == shuffled, "the broadcast operator differs from the shuffled one")
    shuffled
  }

  /**
   * The union + last rewrite of the as-of join of the (L, R) tables (a window over the union of both sides),
   * written out for every direction, exact flag, tolerance (the bounds of Spark 3.5 to 4.3) and join type, with the
   * residual predicates applied the way the as-of join defines them: `rightFilter` on the right table before
   * the match, `leftFilter` as "no match" for the left rows that fail it. Vanilla DataFrame code only.
   */
  protected def unionLast(l: DataFrame, r: DataFrame, c: Combo, rightFilter: Option[Column] = None,
      leftFilter: Option[Column] = None): DataFrame = {
    val rs = struct(col("rid"), col("rt"), col("v"))
    val rsType = r.select(rs.as("rs")).schema("rs").dataType
    val lu = l.select(col("lid"), col("k"), col("t"), col("lv"), lit(1).as("side"), lit(null).cast(rsType).as("rs"),
      leftFilter.getOrElse(lit(true)).as("lok"))
    val ru = rightFilter.map(r.where(_)).getOrElse(r).where("rk is not null and rt is not null")
      .select(lit(null).cast("bigint").as("lid"), col("rk").as("k"), col("rt").as("t"), lit(null).cast("string").as("lv"),
        lit(0).as("side"), rs.as("rs"), lit(true).as("lok"))
    // at equal times the right rows come first in a window when exact matches are allowed, else last
    val tieBreak = if (c.exact) col("side") else -col("side")
    val asc = Window.partitionBy("k").orderBy(col("t"), tieBreak).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    val desc = Window.partitionBy("k").orderBy(col("t").desc, tieBreak)
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    val u = lu.unionByName(ru)
    val lastRow = last(col("rs"), ignoreNulls = true)
    val matched = c.direction match {
      case "backward" => u.withColumn("m0", lastRow.over(asc))
      case "forward" => u.withColumn("m0", lastRow.over(desc))
      case "nearest" =>
        u.withColumn("mb", lastRow.over(asc)).withColumn("mf", lastRow.over(desc))
          .withColumn("m0", when(col("mf").isNull ||
            (col("mb").isNotNull && (col("t") - col("mb.rt") <= col("mf.rt") - col("t"))), col("mb")).otherwise(col("mf")))
    }
    val distance = abs(col("t") - col("m0.rt"))
    val within = c.tol.map(x => if (c.exact) distance <= x else distance < x).getOrElse(lit(true))
    val ok = col("k").isNotNull && col("t").isNotNull && col("lok") && col("m0").isNotNull && within
    val out = matched.where(col("side") === 1).withColumn("m", when(ok, col("m0")))
    (if (c.leftOuter) out else out.where(col("m").isNotNull))
      .select(col("lid"), col("k"), col("t"), col("lv"), col("m.rid").as("rid"),
        when(col("m").isNotNull, col("k")).as("rk"), col("m.rt").as("rt"), col("m.v").as("v"))
  }

  /** Runs `df` with the feature off (Spark's rewrite), returns the sorted rows. */
  protected def runVanilla(df: => DataFrame): Seq[String] = withSQLConf(ASOF -> "false") {
    val d = df
    val rows = sortedRows(d)
    assert(enzymeExecs(d).isEmpty)
    rows
  }

  // ---- data

  /**
   * Random tables without ties: (rk, rt) is unique on the right, and no left time is at the same distance
   * from two right times of its key (right times are multiples of 3; a left time is either not a multiple
   * of 3, so never a midpoint, or a right time of its key that is not the midpoint of two others).
   *
   * @param hot share of the rows on key 0 (0 = uniform keys)
   * @param nulls share of NULL keys and of NULL as-of values on both sides
   */
  protected def tieFree(seed: Long, nLeft: Int, nRight: Int, keys: Int, hot: Double = 0, nulls: Double = 0,
      range: Int = 400): (Seq[L], Seq[R]) = {
    val rnd = new Random(seed)
    def key(): Int = if (hot > 0 && rnd.nextDouble() < hot) 0 else rnd.nextInt(keys)
    val seen = scala.collection.mutable.HashSet[(Int, Long)]()
    val right = Seq.tabulate(nRight) { i =>
      val k = key()
      var t = 3L * rnd.nextInt(range)
      var tries = 0
      while (!seen.add((k, t)) && tries < 50) { t = 3L * rnd.nextInt(range); tries += 1 }
      if (tries == 50) null else R(i, Some(k), Some(t), if (rnd.nextInt(10) == 0) None else Some(rnd.nextInt(1000) / 4.0))
    }.filter(_ != null)
    val byKey: Map[Int, Array[Long]] = right.groupBy(_.rk.get).map { case (k, rs) => k -> rs.map(_.rt.get).toArray }
    def midpoint(k: Int, t: Long): Boolean = {
      val ts = byKey(k).toSet
      ts.exists(a => a < t && ts.contains(2 * t - a))
    }
    val left = Seq.tabulate(nLeft) { i =>
      val k = key()
      val exactTimes = byKey.getOrElse(k, Array.empty[Long])
      val t =
        if (exactTimes.nonEmpty && rnd.nextInt(4) == 0) {
          val x = exactTimes(rnd.nextInt(exactTimes.length))
          if (midpoint(k, x)) x + 1 else x
        } else {
          val x = rnd.nextInt(3 * range + 30).toLong - 15
          if (x % 3 == 0) x + 1 else x
        }
      L(i, Some(k), Some(t), s"l$i")
    }
    withNulls(rnd, nulls, left, right)
  }

  /** Random tables with many ties: equal (rk, rt) on the right, equal distances, duplicate left rows. */
  protected def tied(seed: Long, nLeft: Int, nRight: Int, keys: Int, range: Int = 40, nulls: Double = 0)
      : (Seq[L], Seq[R]) = {
    val rnd = new Random(seed)
    val right = Seq.tabulate(nRight) { i =>
      R(i, Some(rnd.nextInt(keys)), Some(2L * rnd.nextInt(range)), Some(rnd.nextInt(5).toDouble))
    }
    val left = Seq.tabulate(nLeft)(i => L(i, Some(rnd.nextInt(keys)), Some(rnd.nextInt(2 * range + 6).toLong - 3), "x"))
    withNulls(rnd, nulls, left, right)
  }

  private def withNulls(rnd: Random, share: Double, left: Seq[L], right: Seq[R]): (Seq[L], Seq[R]) =
    if (share <= 0) (left, right)
    else (
      left.map { l =>
        l.copy(k = if (rnd.nextDouble() < share) None else l.k, t = if (rnd.nextDouble() < share) None else l.t)
      },
      right.map { r =>
        r.copy(rk = if (rnd.nextDouble() < share) None else r.rk, rt = if (rnd.nextDouble() < share) None else r.rt)
      })

  // ---- brute-force reference

  /**
   * The as-of join of the (L, R) tables by definition (the rules of Spark 3.5 to 4.3: with `exact = false` the
   * tolerance bound is strict too), with Enzyme's tie rules: the backward row on
   * equal distance (nearest), then the last (or first) row by `rid` among equal (rk, rt). Sorted row strings.
   */
  protected def reference(left: Seq[L], right: Seq[R], c: Combo, tiesLast: Boolean = true,
      rightOk: R => Boolean = _ => true, leftOk: L => Boolean = _ => true, keyed: Boolean = true): Seq[String] = {
    // without an equality key every right row is a candidate
    val byKey = right.filter(r => (!keyed || r.rk.isDefined) && r.rt.isDefined && rightOk(r))
      .groupBy(r => if (keyed) r.rk.get else 0)
    def ok(t: Long, rt: Long): Boolean = {
      val base = c.direction match {
        case "backward" => if (c.exact) rt <= t else rt < t
        case "forward" => if (c.exact) rt >= t else rt > t
        case "nearest" => c.exact || rt != t
      }
      val low = c.direction != "forward"
      val high = c.direction != "backward"
      base && c.tol.forall { x =>
        (!low || (if (c.exact) rt >= t - x else rt > t - x)) && (!high || (if (c.exact) rt <= t + x else rt < t + x))
      }
    }
    left.flatMap { l =>
      val candidates =
        if ((keyed && l.k.isEmpty) || l.t.isEmpty || !leftOk(l)) Nil
        else byKey.getOrElse(if (keyed) l.k.get else 0, Nil).filter(r => ok(l.t.get, r.rt.get))
      val best =
        if (candidates.isEmpty) None
        else {
          val t = l.t.get
          val d = candidates.map(r => math.abs(t - r.rt.get)).min
          val closest = candidates.filter(r => math.abs(t - r.rt.get) == d)
          val time = closest.map(_.rt.get).min // nearest: the backward row wins
          val rows = closest.filter(_.rt.get == time)
          Some(if (tiesLast) rows.maxBy(_.rid) else rows.minBy(_.rid))
        }
      def box[T <: AnyRef](o: Option[T]): Any = o.orNull
      val leftPart = Seq[Any](l.lid, box(l.k.map(Int.box)), box(l.t.map(Long.box)), l.lv)
      best match {
        case Some(r) =>
          Some(Row.fromSeq(leftPart ++ Seq[Any](r.rid, box(r.rk.map(Int.box)), box(r.rt.map(Long.box)),
            box(r.v.map(Double.box)))))
        case None if c.leftOuter => Some(Row.fromSeq(leftPart ++ Seq[Any](null, null, null, null)))
        case None => None
      }
    }.map(_.toString).sorted
  }
}
