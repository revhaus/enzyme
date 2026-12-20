/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BasePredicate, BindReferences, Expression, GenericInternalRow,
  JoinedRow, Predicate, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.plans.{AsOfJoinDirection, Backward, Forward, JoinType, LeftOuter, Nearest}
import org.apache.spark.sql.catalyst.plans.physical.{BroadcastDistribution, Distribution, Partitioning,
  UnspecifiedDistribution}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.joins.{AsOfBroadcastMode, AsOfHashedRelation, AsOfLong, AsOfRelation, HashJoin}
import org.apache.spark.sql.execution.metric.SQLMetric

/**
 * Broadcast as-of join: the right side is broadcast as an
 * [[AsOfRelation]] (per key a run of rows sorted by the as-of value, built on the driver by
 * [[AsOfBroadcastMode]]); every left row looks its key up and binary-searches the run. The left side is neither
 * shuffled nor sorted, and keeps its partitioning and order.
 *
 * Same answers as [[EnzymeAsOfJoinExec]]: the run holds one row per as-of value (the tie rule's winner), the
 * candidate is the neighbour the direction asks for, nearest compares Spark's `orderExpression` of the two
 * neighbours (the backward one wins on equal distance), and the candidate is a match when Spark's own
 * `asOfCondition` holds for it (tolerance).
 */
case class EnzymeBroadcastAsOfJoinExec(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    leftAsOf: Expression,
    rightAsOf: Expression,
    direction: AsOfJoinDirection,
    allowExactMatches: Boolean,
    hasTolerance: Boolean,
    asOfCondition: Expression,
    orderExpression: Expression,
    leftCondition: Option[Expression],
    joinType: JoinType,
    ties: String,
    left: SparkPlan,
    right: SparkPlan) extends EnzymeAsOfExec {

  override def nodeName: String = "EnzymeBroadcastAsOfJoin"

  override protected def stringArgs: Iterator[Any] =
    Iterator(leftKeys, rightKeys, leftAsOf, rightAsOf, direction, s"exact=$allowExactMatches",
      s"tolerance=$hasTolerance", joinType, s"ties=$ties") ++ leftCondition.map(c => s"left condition: $c")

  /** What the right side is broadcast as; equal for equal joins over the same right side (exchange reuse). */
  lazy val mode: AsOfBroadcastMode = AsOfBroadcastMode.create(
    BindReferences.bindReferences(rightKeys, right.output),
    BindReferences.bindReference(rightAsOf, right.output),
    tieOrder.map(o => BindReferences.bindReference(o: Expression, right.output).asInstanceOf[SortOrder]),
    ties != AsOfConf.TiesFirst,
    right.output.map(_.dataType),
    conf)

  override def requiredChildDistribution: Seq[Distribution] =
    UnspecifiedDistribution :: BroadcastDistribution(mode) :: Nil

  // one output row per left row at most, in the left side's order
  override def outputPartitioning: Partitioning = left.outputPartitioning
  override def outputOrdering: Seq[SortOrder] = left.outputOrdering

  override protected def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    val relation = right.executeBroadcast[AsOfHashedRelation]()
    val leftOutput = left.output
    val joinedOutput = leftOutput ++ right.output
    val keyExprs = if (leftKeys.isEmpty) Nil else HashJoin.rewriteKeyExpr(leftKeys)
    val asOfExpr = leftAsOf
    val asOfType = leftAsOf.dataType
    val resultOutput = output
    val dir = direction
    val exact = allowExactMatches
    val condition = asOfCondition
    val distanceExpr = orderExpression
    val leftOnly = leftCondition
    val leftOuter = joinType == LeftOuter
    val rightWidth = right.output.size
    left.execute().mapPartitions { leftIter =>
      new AsOfBroadcastIterator(
        leftIter, relation.value.relation.asReadOnlyCopy(),
        if (keyExprs.isEmpty) null else UnsafeProjection.create(keyExprs, leftOutput),
        UnsafeProjection.create(asOfExpr :: Nil, leftOutput),
        AsOfLong.reader(asOfType, 0),
        dir, exact,
        Predicate.create(condition, joinedOutput),
        leftOnly.map(Predicate.create(_, leftOutput)).orNull,
        if (dir == Nearest) BindReferences.bindReference(distanceExpr, joinedOutput) else null,
        if (dir == Nearest) TypeUtils.getInterpretedOrdering(distanceExpr.dataType) else null,
        leftOuter, rightWidth,
        UnsafeProjection.create(resultOutput, resultOutput),
        numOutputRows)
    }
  }

  override protected def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan)
      : EnzymeBroadcastAsOfJoinExec = copy(left = newLeft, right = newRight)
}

/** The probe of one partition of the left side; see [[EnzymeBroadcastAsOfJoinExec]]. */
private[asof] final class AsOfBroadcastIterator(
    leftIter: Iterator[InternalRow],
    probe: AsOfRelation#Probe,
    keyProjection: UnsafeProjection,
    asOfProjection: UnsafeProjection,
    asOfValue: InternalRow => Long,
    direction: AsOfJoinDirection,
    allowExactMatches: Boolean,
    asOfCondition: BasePredicate,
    leftCondition: BasePredicate,
    distance: Expression,
    distanceOrdering: Ordering[Any],
    leftOuter: Boolean,
    rightWidth: Int,
    resultProjection: UnsafeProjection,
    numOutputRows: SQLMetric) extends Iterator[InternalRow] {

  private[this] val joined = new JoinedRow()
  private[this] val nullRight = new GenericInternalRow(rightWidth)
  private[this] var nextRow: InternalRow = _

  /** The candidate entry of a left row whose key's run the probe is on; -1 when there is none. */
  private def candidate(leftRow: InternalRow, t: Long): Int = direction match {
    case Backward => probe.floor(t, strict = !allowExactMatches)
    case Forward => probe.ceiling(t, strict = !allowExactMatches)
    case Nearest =>
      // only rows that pass Spark's condition (tolerance) are compared, as Spark evaluates the distance
      val b = probe.floor(t, strict = !allowExactMatches)
      val before = if (b >= 0 && asOfCondition.eval(joined(leftRow, probe.rowAt(b)))) b else -1
      val a = probe.ceiling(t, strict = true)
      val after = if (a >= 0 && asOfCondition.eval(joined(leftRow, probe.rowAt(a)))) a else -1
      if (before < 0) after
      else if (after < 0) before
      else {
        val back = distance.eval(joined(leftRow, probe.rowAt(before)))
        val forth = distance.eval(joined(leftRow, probe.rowAt(after)))
        // the tie rule of nearest: the backward candidate wins on equal distance
        if (distanceOrdering.compare(forth, back) < 0) after else before
      }
  }

  private def findNext(): Boolean = {
    while (leftIter.hasNext) {
      val leftRow = leftIter.next()
      var matched: UnsafeRow = null
      if (leftCondition == null || leftCondition.eval(leftRow)) {
        val asOf = asOfProjection(leftRow)
        if (!asOf.isNullAt(0)) {
          val key = if (keyProjection == null) null else keyProjection(leftRow)
          if ((key == null || !key.anyNull) && probe.seek(key)) {
            val entry = candidate(leftRow, asOfValue(asOf))
            if (entry >= 0) {
              val row = probe.rowAt(entry)
              if (asOfCondition.eval(joined(leftRow, row))) matched = row
            }
          }
        }
      }
      if (matched != null) {
        nextRow = resultProjection(joined(leftRow, matched))
        return true
      } else if (leftOuter) {
        nextRow = resultProjection(joined(leftRow, nullRight))
        return true
      }
    }
    false
  }

  override def hasNext: Boolean = nextRow != null || findNext()

  override def next(): InternalRow = {
    if (!hasNext) throw new NoSuchElementException
    val row = nextRow
    nextRow = null
    numOutputRows += 1
    row
  }
}
