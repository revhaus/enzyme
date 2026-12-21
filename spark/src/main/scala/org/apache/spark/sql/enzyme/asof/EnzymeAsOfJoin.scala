/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, EqualTo, ExprId, Expression, GreaterThan,
  GreaterThanOrEqual, If, LessThan, LessThanOrEqual, Literal, Not, PredicateHelper, RowOrdering,
  SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.{AsOfJoinDirection, Backward, Forward, Inner, InnerLike, JoinType,
  LeftOuter, Nearest}
import org.apache.spark.sql.catalyst.optimizer.JoinSelectionHelper
import org.apache.spark.sql.catalyst.plans.logical.{AsOfJoin, BinaryNode, Filter, HintInfo, JoinHint, LogicalPlan,
  ResolvedHint, Statistics, UnaryNode}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy}
import org.apache.spark.sql.execution.adaptive.{BroadcastQueryStageExec, LogicalQueryStage}
import org.apache.spark.sql.execution.joins.{AsOfLong, AsOfShims}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, BooleanType, ByteType, DataType, DateType, DecimalType,
  IntegerType, LongType, ShortType, StringType, TimestampNTZType, TimestampType}

/**
 * Enzyme's as-of join: for every left row, the right row with the same `leftKeys` / `rightKeys` values that is
 * closest in `leftAsOf` / `rightAsOf` in the given direction; at most one output row per left row
 * (the contract of the running Spark version's `Dataset.joinAsOf`). Spark's optimizer does not know the node, so `RewriteAsOfJoin` does
 * not touch it.
 *
 * The decomposed fields drive the scan (which right row is the candidate); Spark's own `asOfCondition` is
 * kept and evaluated on the candidate (it holds the tolerance bounds and the exact-match rule as the running
 * Spark version defines them), and `orderExpression` (the distance) decides between the two candidates of
 * `Nearest`.
 *
 * @param leftKeys / rightKeys the equality keys; a NULL in any of them never matches. Empty: no key, every
 *                             right row is a candidate of every left row
 * @param allowExactMatches false: a right row with `rightAsOf = leftAsOf` is not a match
 * @param hasTolerance for display only (the bounds are in `asOfCondition`)
 * @param leftCondition left outer only: the join condition's conjuncts over left columns; a left row for
 *                      which it is not true has no match (and is kept with NULLs)
 * @param hint the join strategy hints of the two sides when the join was captured (Spark drops the hint nodes
 *             in the optimizer; the strategy reads them from here)
 */
case class EnzymeAsOfJoin(
    left: LogicalPlan,
    right: LogicalPlan,
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    leftAsOf: Expression,
    rightAsOf: Expression,
    direction: AsOfJoinDirection,
    allowExactMatches: Boolean,
    hasTolerance: Boolean,
    asOfCondition: Expression,
    orderExpression: Expression,
    joinType: JoinType,
    leftCondition: Option[Expression] = None,
    hint: JoinHint = JoinHint.NONE) extends BinaryNode {

  require(joinType == Inner || joinType == LeftOuter, s"Unsupported as-of join type $joinType")

  override def output: Seq[Attribute] = joinType match {
    case LeftOuter => left.output ++ right.output.map(_.withNullability(true))
    case _ => left.output ++ right.output
  }

  override def maxRows: Option[Long] = left.maxRows

  /**
   * At most one row per left row (the default for an unknown binary node is the product of the children).
   * Row count: the left side's, an upper bound for an inner join.
   */
  override def stats: Statistics = statsCache.getOrElse {
    val l = left.stats
    val leftRowSize = EstimationUtils.getSizePerRow(left.output)
    val size = (l.sizeInBytes * EstimationUtils.getSizePerRow(output) / leftRowSize).max(BigInt(1))
    val s = Statistics(sizeInBytes = size, rowCount = l.rowCount)
    statsCache = Some(s)
    s
  }

  override protected def withNewChildrenInternal(newLeft: LogicalPlan, newRight: LogicalPlan): EnzymeAsOfJoin =
    copy(left = newLeft, right = newRight)
}

/**
 * Replaces Spark's `AsOfJoin` with [[EnzymeAsOfJoin]] when `spark.enzyme.asof.enabled` is on and the shape is
 * supported; any other `AsOfJoin` is left untouched and runs as Spark's `RewriteAsOfJoin` subquery.
 *
 * Supported: a batch plan; the as-of operands are deterministic, one per side, of an integral, decimal, date
 * or timestamp type; every conjunct of the join condition is one of
 *  - `left expr = right expr` over a key type below: an equality key (none is allowed when the
 *    right side goes to the broadcast operator: one group; not captured when it would be shuffled, which
 *    would put the join on one partition);
 *  - a predicate over right columns only (or no column): a `Filter` below the right side. Spark's plan
 *    filters the right rows by the condition before it picks the closest one, which is the as-of join over
 *    the filtered right side;
 *  - a predicate over left columns only: a left row that fails it has no candidate, so an inner join filters
 *    the left side and a left outer join keeps the row without a match ([[EnzymeAsOfJoin.leftCondition]]).
 * Not captured: a conjunct over both sides that is not such an equality (the closest row that satisfies it
 * may be any row back, which needs a buffered scan), `<=>` keys, float / double keys or as-of values (NaN
 * and -0.0 rules), collated strings, streaming, Spark 4.3+ SQL ASOF JOIN.
 */
case class CaptureAsOfJoin(session: SparkSession) extends Rule[LogicalPlan] with PredicateHelper with Logging {

  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!AsOfConf.enabled(session.sessionState.conf)) plan
    else plan.resolveOperatorsUp {
      case j: AsOfJoin if j.resolved =>
        CaptureAsOfJoin.capture(j, session.sessionState.conf) match {
          case Right(node) => node
          case Left(reason) =>
            logDebug(s"enzyme asof: AsOfJoin kept ($reason)")
            j
        }
    }
}

object CaptureAsOfJoin extends PredicateHelper with JoinSelectionHelper {

  /** Types whose equality is the equality of their hash-partitioning and ordering (no NaN, -0.0, collation). */
  private def keyTypeSupported(dt: DataType): Boolean = dt match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType | TimestampType |
         TimestampNTZType | BinaryType => true
    case _: DecimalType => true
    // the default (UTF8_BINARY) string type only: a collated StringType is not equal to the object
    case s: StringType => s == StringType
    case _ => false
  }

  private def asOfTypeSupported(dt: DataType): Boolean = dt match {
    case ByteType | ShortType | IntegerType | LongType | DateType | TimestampType | TimestampNTZType => true
    case _: DecimalType => true
    case _ => false
  }

  private def plain(e: Expression): Boolean = e.deterministic && !SubqueryExpression.hasSubquery(e)

  /**
   * Whether an attribute is produced in both subtrees (the output of any node). Spark 3.5's
   * `DeduplicateRelations` renews the relations of a self join and the attributes the join's output would
   * repeat, but not an attribute that a re-aliasing projection hides from the output: in
   * `l.toDF(l.columns: _*)` or `l.select(col(c).as(c))` over a window or an aggregate of `l`, the right side is
   * `Project [rn#1 AS rn#2]` over a copy of the left side's `Window [... AS rn#1]`. The optimizer's
   * `RemoveRedundantAliases` protects only Spark's `Join` from merging the attributes of its two sides; it
   * removes such an alias below the Enzyme node, whose two sides would then output the same attribute (a
   * right column bound to the left one, an as-of condition `x#1 > x#1`). Spark 4.0+ renews these aliases in
   * the analyzer; this check keeps any such plan with Spark on every version.
   */
  private def sharedAttributes(left: LogicalPlan, right: LogicalPlan): Boolean = {
    def produced(p: LogicalPlan): Set[ExprId] = p.collect { case n => n.output.map(_.exprId) }.flatten.toSet
    val l = produced(left)
    produced(right).exists(l.contains)
  }

  /** The Enzyme node, or why this `AsOfJoin` stays with Spark. */
  def capture(j: AsOfJoin, conf: SQLConf): Either[String, EnzymeAsOfJoin] = {
    val leftSet = j.left.outputSet
    val rightSet = j.right.outputSet
    def onLeft(e: Expression): Boolean = e.references.nonEmpty && e.references.subsetOf(leftSet)
    def onRight(e: Expression): Boolean = e.references.nonEmpty && e.references.subsetOf(rightSet)

    // Spark 4.3+ SQL ASOF JOIN (match condition, USING columns, Spark's own sort-merge operator) stays with Spark
    if (!AsOfShims.isDataFrameAsOfJoin(j)) return Left("SQL ASOF JOIN")
    if (j.isStreaming) return Left("streaming plan")
    if (j.joinType != Inner && j.joinType != LeftOuter) return Left(s"join type ${j.joinType}")
    if (!plain(j.asOfCondition) || !plain(j.orderExpression)) return Left("non-deterministic as-of expression")
    if (sharedAttributes(j.left, j.right)) return Left("both sides produce a common attribute (self join)")

    // direction, exactness and the two operands, from the shapes `AsOfJoin.apply` builds (the analyzer may
    // have added casts around the operands and replaced Subtract by a datetime difference, so the operands are
    // read from the comparisons, not from the subtraction)
    val hasTolerance = j.toleranceAssertion.isDefined
    val shape: Option[(AsOfJoinDirection, Boolean, Expression, Expression)] = j.orderExpression match {
      case If(GreaterThan(l, r), _, _) =>
        val exact = (hasTolerance, j.asOfCondition) match {
          case (false, Literal.TrueLiteral) => Some(true)
          case (false, Not(EqualTo(a, b))) if a.semanticEquals(l) && b.semanticEquals(r) => Some(false)
          case (true, And(_: GreaterThanOrEqual, _: LessThanOrEqual)) => Some(true)
          case (true, And(Not(EqualTo(a, b)), And(_: GreaterThan, _: LessThan)))
            if a.semanticEquals(l) && b.semanticEquals(r) => Some(false)
          case _ => None
        }
        exact.map(e => (Nearest, e, l, r))
      case _ =>
        val base = j.asOfCondition match {
          case And(b, _) if hasTolerance => b
          case b => b
        }
        base match {
          case GreaterThanOrEqual(l, r) => Some((Backward, true, l, r))
          case GreaterThan(l, r) => Some((Backward, false, l, r))
          case LessThanOrEqual(l, r) => Some((Forward, true, l, r))
          case LessThan(l, r) => Some((Forward, false, l, r))
          case _ => None
        }
    }
    val (direction, exact, leftAsOf, rightAsOf) = shape.getOrElse(return Left("unknown as-of condition shape"))
    if (!onLeft(leftAsOf) || !onRight(rightAsOf)) return Left("as-of operands are not one per side")
    if (leftAsOf.dataType != rightAsOf.dataType || !asOfTypeSupported(leftAsOf.dataType)) {
      return Left(s"as-of type ${leftAsOf.dataType.simpleString} / ${rightAsOf.dataType.simpleString}")
    }
    if (direction == Nearest && !RowOrdering.isOrderable(j.orderExpression.dataType)) {
      return Left(s"distance type ${j.orderExpression.dataType.simpleString}")
    }

    val keys = Seq.newBuilder[(Expression, Expression)]
    val rightOnly = Seq.newBuilder[Expression]
    val leftOnly = Seq.newBuilder[Expression]
    j.condition.toSeq.flatMap(splitConjunctivePredicates).foreach {
      case EqualTo(a, b) if onLeft(a) && onRight(b) => keys += ((a, b))
      case EqualTo(b, a) if onLeft(a) && onRight(b) => keys += ((a, b))
      case c if plain(c) && c.references.subsetOf(rightSet) => rightOnly += c
      case c if plain(c) && c.references.subsetOf(leftSet) => leftOnly += c
      case _ => return Left("a join condition over both sides that is not a left = right equality")
    }
    val (leftKeys, rightKeys) = keys.result().unzip
    if (!(leftKeys ++ rightKeys).forall(plain)) return Left("non-deterministic key")
    leftKeys.zip(rightKeys).find { case (a, b) => a.dataType != b.dataType || !keyTypeSupported(a.dataType) }
      .foreach { case (a, _) => return Left(s"key type ${a.dataType.simpleString}") }

    val right = rightOnly.result().reduceOption(And).map(Filter(_, j.right)).getOrElse(j.right)
    val hint = JoinHint(strategyHint(j.left), strategyHint(j.right))
    // Without a key the shuffled operator would run on one partition: such a join is captured only when its
    // right side goes to the broadcast operator, else Spark keeps it.
    if (leftKeys.isEmpty && !broadcastable(right, rightAsOf.dataType, hint, j.joinType, keyed = false, conf)) {
      return Left("no equality key and the right side is not broadcast")
    }
    val leftPredicate = leftOnly.result().reduceOption(And)
    val (left, leftCondition) = j.joinType match {
      case Inner => (leftPredicate.map(Filter(_, j.left)).getOrElse(j.left), None)
      case _ => (j.left, leftPredicate)
    }
    Right(EnzymeAsOfJoin(left, right, leftKeys, rightKeys, leftAsOf, rightAsOf, direction, exact,
      hasTolerance, j.asOfCondition, j.orderExpression, j.joinType, leftCondition, hint))
  }

  /**
   * Whether the broadcast operator takes a right side: the switch is on, the as-of type has a long form, and
   * Spark's `JoinSelection` (3.5 to 4.3 alike) would broadcast the right side of an equi-join with these hints:
   *  - a `BROADCAST` hint on the right side: broadcast, whatever its size;
   *  - else a strategy hint Spark applies before the sizes keeps the join shuffled: `SHUFFLE_MERGE` on either
   *    side, `SHUFFLE_HASH` on a side that can build the hash table for the join type (either side for inner
   *    and left outer), `SHUFFLE_REPLICATE_NL` on either side of an inner join (Spark's cartesian product);
   *  - else by size, unless the right side has a `NO_BROADCAST_HASH` hint: at most
   *    `spark.sql.autoBroadcastJoinThreshold` on the estimate, and under adaptive execution, on a finished
   *    stage's runtime statistics, at most `spark.sql.adaptive.autoBroadcastJoinThreshold`
   *    (`spark.sql.autoBroadcastJoinThreshold` when that is not set).
   * A `SHUFFLE_REPLICATE_NL` hint on a left outer join does not apply in Spark (no cartesian product for it):
   * the size decides. A join without an equality key (`keyed` false) is no equi-join: as in Spark, the
   * `BROADCAST` hint, then `SHUFFLE_REPLICATE_NL` on an inner join, then the size count.
   * The checks are Spark's own `JoinSelectionHelper`.
   */
  private[asof] def broadcastable(right: LogicalPlan, asOfType: DataType, hint: JoinHint, joinType: JoinType,
      keyed: Boolean, conf: SQLConf): Boolean =
    conf.getConf(AsOfConf.BROADCAST_ENABLED) && AsOfLong.supported(asOfType) && (
      hintToBroadcastRight(hint) ||
        !shuffleHinted(hint, joinType, keyed) && canBroadcastBySize(right, conf) &&
          !(if (keyed) hintToNotBroadcastRight(hint) else hintToNotBroadcastAndReplicateRight(hint)))

  /**
   * A strategy hint that Spark's `JoinSelection` applies after a broadcast hint and before the sizes: a sort-merge
   * or shuffled hash join for an equi-join, a cartesian product for an inner join.
   */
  private def shuffleHinted(hint: JoinHint, joinType: JoinType, keyed: Boolean): Boolean = {
    val cartesian = hintToShuffleReplicateNL(hint) && joinType.isInstanceOf[InnerLike] &&
      !hintToNotBroadcastAndReplicate(hint)
    cartesian || keyed && (hintToSortMergeJoin(hint) ||
      hintToShuffleHashJoinLeft(hint) && canBuildShuffledHashJoinLeft(joinType) ||
      hintToShuffleHashJoinRight(hint) && canBuildShuffledHashJoinRight(joinType))
  }

  /**
   * The join strategy hint of one side, as Spark collects it: through hint and unary nodes, the outermost
   * strategy wins.
   */
  private[asof] def strategyHint(plan: LogicalPlan): Option[HintInfo] = plan match {
    case h: ResolvedHint if h.hints.strategy.isDefined => Some(HintInfo(strategy = h.hints.strategy))
    case h: ResolvedHint => strategyHint(h.child)
    case u: UnaryNode => strategyHint(u.child)
    case _ => None
  }
}

/**
 * `Filter` over an as-of join: the leading deterministic conjuncts that read only left columns move below the
 * join (every left row gives at most one output row with its left columns unchanged, for inner and left
 * outer). Predicates on right columns must stay above: below the join they would change which right row is
 * the closest.
 */
object PushLeftFilterThroughAsOfJoin extends Rule[LogicalPlan] with PredicateHelper {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case f @ Filter(condition, j: EnzymeAsOfJoin) =>
      val (candidates, nonDeterministic) = splitConjunctivePredicates(condition).span(_.deterministic)
      val (push, stay) = candidates.partition { p =>
        p.references.nonEmpty && p.references.subsetOf(j.left.outputSet) && !SubqueryExpression.hasSubquery(p)
      }
      if (push.isEmpty) f
      else {
        val pushed = j.copy(left = Filter(push.reduce(And), j.left))
        (stay ++ nonDeterministic).reduceOption(And).map(Filter(_, pushed)).getOrElse(pushed)
      }
  }
}

/**
 * Plans [[EnzymeAsOfJoin]]: the broadcast operator when Spark would broadcast the right side
 * ([[CaptureAsOfJoin.broadcastable]]: hints, then the size against the broadcast threshold) and its as-of type
 * has a long form, else the shuffled sort-merge operator (a join without an equality key is always the
 * broadcast operator). Under adaptive execution the strategy runs again on the plan with finished stages: a
 * right side that already is a broadcast stage stays a broadcast; any other right side is decided again by the
 * same rule, on the stage's runtime statistics (`spark.sql.adaptive.autoBroadcastJoinThreshold`).
 */
case class AsOfJoinStrategy(session: SparkSession) extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case j: EnzymeAsOfJoin =>
      val conf = session.sessionState.conf
      val ties = conf.getConf(AsOfConf.TIES)
      val broadcast = j.right match {
        // a join without a key was captured only because its right side is broadcast (CaptureAsOfJoin); it
        // stays a broadcast even when the size estimate changes at a re-plan
        case _ if j.leftKeys.isEmpty => true
        // under adaptive execution a right side that already is a broadcast stage stays one
        case stage: LogicalQueryStage if stage.physicalPlan.isInstanceOf[BroadcastQueryStageExec] => true
        case right => CaptureAsOfJoin.broadcastable(right, j.rightAsOf.dataType, j.hint, j.joinType, keyed = true,
          conf)
      }
      val exec =
        if (broadcast) {
          EnzymeBroadcastAsOfJoinExec(j.leftKeys, j.rightKeys, j.leftAsOf, j.rightAsOf, j.direction,
            j.allowExactMatches, j.hasTolerance, j.asOfCondition, j.orderExpression, j.leftCondition, j.joinType,
            ties, planLater(j.left), planLater(j.right))
        } else {
          EnzymeAsOfJoinExec(j.leftKeys, j.rightKeys, j.leftAsOf, j.rightAsOf, j.direction, j.allowExactMatches,
            j.hasTolerance, j.asOfCondition, j.orderExpression, j.leftCondition, j.joinType, ties,
            planLater(j.left), planLater(j.right))
        }
      exec :: Nil
    case _ => Nil
  }
}
