/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, BasePredicate, BindReferences,
  BoundReference, Expression, GenericInternalRow, JoinedRow, Predicate, RowOrdering, SortOrder, UnsafeProjection,
  UnsafeRow}
import org.apache.spark.sql.catalyst.plans.{AsOfJoinDirection, Backward, Forward, JoinType, LeftOuter, Nearest}
import org.apache.spark.sql.catalyst.plans.physical.{AllTuples, ClusteredDistribution, Distribution, Partitioning}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.execution.{BinaryExecNode, SparkPlan}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.unsafe.Platform

/**
 * Shuffled sort-merge as-of join with a cursor. Both sides are hash
 * partitioned by the equality keys and sorted by (keys, as-of value); Spark's `EnsureRequirements` adds the
 * exchanges and sorts. One pass: the left side drives, a cursor over the right side only moves forward, and
 * the state is three right rows per task whatever the size of a key group (no per-group buffer, no rescan).
 *
 * Same idea as the cursor scan of upstream Spark's `SortMergeAsOfJoinExec` (SPARK-56887, SPARK-60744 and
 * follow-ups, Spark 4.3 / 4.4); this is an independent implementation with the semantics of the running Spark
 * version's `Dataset.joinAsOf`, no upstream code is copied.
 *
 * No whole-stage codegen and no skew handling: a hot key is one task.
 *
 * @param ties `spark.enzyme.asof.ties` ([[AsOfConf.TIES]])
 */
case class EnzymeAsOfJoinExec(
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

  override def nodeName: String = "EnzymeAsOfJoin"

  override protected def stringArgs: Iterator[Any] =
    Iterator(leftKeys, rightKeys, leftAsOf, rightAsOf, direction, s"exact=$allowExactMatches",
      s"tolerance=$hasTolerance", joinType, s"ties=$ties") ++ leftCondition.map(c => s"left condition: $c")

  // no equality key: one group, so one partition
  override def requiredChildDistribution: Seq[Distribution] =
    if (leftKeys.isEmpty) AllTuples :: AllTuples :: Nil
    else ClusteredDistribution(leftKeys) :: ClusteredDistribution(rightKeys) :: Nil

  override def requiredChildOrdering: Seq[Seq[SortOrder]] =
    (leftKeys :+ leftAsOf).map(SortOrder(_, Ascending)) ::
      ((rightKeys :+ rightAsOf).map(SortOrder(_, Ascending)) ++ tieOrder) :: Nil

  // rows leave in the order of the left side
  override def outputPartitioning: Partitioning = left.outputPartitioning
  override def outputOrdering: Seq[SortOrder] = (leftKeys :+ leftAsOf).map(SortOrder(_, Ascending))

  override protected def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    val leftOutput = left.output
    val rightOutput = right.output
    val joinedOutput = leftOutput ++ rightOutput
    val leftExprs = leftKeys :+ leftAsOf
    val rightExprs = rightKeys :+ rightAsOf
    val keyTypes = leftKeys.map(_.dataType)
    val asOfOrdinal = leftKeys.size
    val asOfType = leftAsOf.dataType
    val resultOutput = output
    val dir = direction
    val exact = allowExactMatches
    val condition = asOfCondition
    val distanceExpr = orderExpression
    val leftOuter = joinType == LeftOuter
    val tiesLast = ties != AsOfConf.TiesFirst
    val leftOnly = leftCondition
    left.execute().zipPartitions(right.execute()) { (leftIter, rightIter) =>
      val distance: Expression = BindReferences.bindReference(distanceExpr, joinedOutput)
      new AsOfMergeIterator(
        leftIter, rightIter,
        UnsafeProjection.create(leftExprs, leftOutput),
        UnsafeProjection.create(rightExprs, rightOutput),
        // both read the projected rows (keys..., as-of value)
        RowOrdering.createNaturalAscendingOrdering(keyTypes),
        RowOrdering.create(
          Seq(SortOrder(BoundReference(asOfOrdinal, asOfType, nullable = true), Ascending)), Seq.empty),
        dir, exact, tiesLast,
        Predicate.create(condition, joinedOutput),
        leftOnly.map(Predicate.create(_, leftOutput)).orNull,
        if (dir == Nearest) distance else null,
        if (dir == Nearest) TypeUtils.getInterpretedOrdering(distanceExpr.dataType) else null,
        leftOuter, leftExprs.size, rightOutput.size,
        UnsafeProjection.create(resultOutput, resultOutput),
        numOutputRows)
    }
  }

  override protected def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): EnzymeAsOfJoinExec =
    copy(left = newLeft, right = newRight)
}

/** What the two physical as-of operators share. */
trait EnzymeAsOfExec extends BinaryExecNode {
  def leftKeys: Seq[Expression]
  def rightKeys: Seq[Expression]
  def leftAsOf: Expression
  def rightAsOf: Expression
  def direction: AsOfJoinDirection
  def allowExactMatches: Boolean
  def hasTolerance: Boolean
  def joinType: JoinType
  def ties: String

  override def output: Seq[Attribute] = joinType match {
    case LeftOuter => left.output ++ right.output.map(_.withNullability(true))
    case _ => left.output ++ right.output
  }

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  /**
   * The tie rule's secondary order (THE place to change the rule, with `tiesLast` of [[AsOfMergeIterator]]
   * and of the broadcast relation's build): right rows with equal (keys, as-of value) are ordered by the
   * remaining sortable right columns, in output order. Nothing for `ties=any`.
   */
  protected def tieOrder: Seq[SortOrder] =
    if (ties == AsOfConf.TiesAny) Nil
    else right.output.filter { a =>
      RowOrdering.isOrderable(a.dataType) && !rightKeys.exists(_.semanticEquals(a)) && !rightAsOf.semanticEquals(a)
    }.map(SortOrder(_, Ascending))
}

/** A copy of one row in a buffer of its own that is reused from row to row. */
private[asof] final class RowSlot(numFields: Int) {
  private var buffer = new Array[Byte](64)
  val row = new UnsafeRow(numFields)

  def set(src: UnsafeRow): Unit = {
    val size = src.getSizeInBytes
    if (buffer.length < size) buffer = new Array[Byte](math.max(size, buffer.length * 2))
    Platform.copyMemory(src.getBaseObject, src.getBaseOffset, buffer, Platform.BYTE_ARRAY_OFFSET, size)
    row.pointTo(buffer, size)
  }
}

/** One distinct (keys, as-of value) of the right side: the projected (keys, as-of) row and the winning row. */
private[asof] final class RightPoint(keyFields: Int, rowFields: Int) {
  val key = new RowSlot(keyFields)
  val row = new RowSlot(rowFields)
  var valid = false
}

/**
 * The merge of one partition. Inputs: left rows sorted by (keys, as-of), right rows sorted by (keys, as-of,
 * tie order), ascending, NULLs first.
 *
 * The right side is read as a sequence of *points*: runs of rows with equal (keys, as-of value) collapse into
 * one row (the last of the run when `tiesLast`, else the first); rows with a NULL key or as-of value are
 * skipped (they never match). Three points are kept: `head` (the first point not yet passed) and the two
 * points passed last (`prev`, `prev2`). For a left row (K, t) the cursor passes every point that is before key
 * K, or has key K and an as-of value below t, or equal to t when `passEqual`; it never moves back because the
 * left rows ascend. Then, among the points with key K:
 *  - backward: the candidate is `prev` (the last point <= t, or < t when exact matches are not allowed);
 *  - forward: the candidate is `head` (the first point >= t, or > t);
 *  - nearest: `prev` (the last point <= t; when exact matches are not allowed and `prev` is at t, `prev2`)
 *    against `head` (the first point > t), the smaller `distance` wins, **the backward one on equal distance**
 *    (as pandas does; Spark's plan picks arbitrarily).
 * The candidate is a match when Spark's own `asOfCondition` holds for it (tolerance bounds; a closer row than
 * the candidate does not exist, so no other row can pass when it fails).
 *
 * @param leftCondition left outer joins: a left row for which it is not true has no match; or null
 * @param keyOrdering compares the key columns of two projected rows
 * @param asOfOrdering compares the as-of column of two projected rows
 * @param keyWidth number of columns of a projected row (keys + 1)
 * @param distance Spark's `orderExpression` bound to (left row, right row); only for nearest
 */
private[asof] final class AsOfMergeIterator(
    leftIter: Iterator[InternalRow],
    rightIter: Iterator[InternalRow],
    leftProjection: UnsafeProjection,
    rightProjection: UnsafeProjection,
    keyOrdering: Ordering[InternalRow],
    asOfOrdering: Ordering[InternalRow],
    direction: AsOfJoinDirection,
    allowExactMatches: Boolean,
    tiesLast: Boolean,
    asOfCondition: BasePredicate,
    leftCondition: BasePredicate,
    distance: Expression,
    distanceOrdering: Ordering[Any],
    leftOuter: Boolean,
    keyWidth: Int,
    rightWidth: Int,
    resultProjection: UnsafeProjection,
    numOutputRows: SQLMetric) extends Iterator[InternalRow] {

  /** Whether the cursor passes a point whose as-of value equals the left row's. */
  private[this] val passEqual: Boolean = direction match {
    case Backward => allowExactMatches
    case Forward => !allowExactMatches
    case Nearest => true
  }

  private[this] var prev2: RightPoint = _
  private[this] var prev: RightPoint = _
  private[this] var head: RightPoint = _
  // the right row read ahead (not copied: valid until the next read) and its projection; null at the end
  private[this] var peekRow: UnsafeRow = _
  private[this] var peekKey: UnsafeRow = _
  private[this] var started = false

  private[this] val joined = new JoinedRow()
  private[this] val nullRight = new GenericInternalRow(rightWidth)
  private[this] var nextRow: InternalRow = _

  private def readPeek(): Unit = {
    peekRow = null
    while (peekRow == null && rightIter.hasNext) {
      val row = rightIter.next().asInstanceOf[UnsafeRow]
      val key = rightProjection(row)
      if (!key.anyNull) {
        peekRow = row
        peekKey = key
      }
    }
  }

  /** `head` becomes the next point of the right side (invalid at the end); the old `head` becomes `prev`. */
  private def advanceHead(): Unit = {
    val free = prev2
    prev2 = prev
    prev = head
    head = free
    if (peekRow == null) {
      head.valid = false
    } else {
      head.key.set(peekKey)
      head.row.set(peekRow)
      head.valid = true
      readPeek()
      val headKey = head.key.row
      while (peekRow != null && keyOrdering.compare(peekKey, headKey) == 0 &&
          asOfOrdering.compare(peekKey, headKey) == 0) {
        if (tiesLast) head.row.set(peekRow)
        readPeek()
      }
    }
  }

  private def start(): Unit = {
    started = true
    prev2 = new RightPoint(keyWidth, rightWidth)
    prev = new RightPoint(keyWidth, rightWidth)
    head = new RightPoint(keyWidth, rightWidth)
    readPeek()
    advanceHead()
  }

  private def sameKey(point: RightPoint, leftKey: UnsafeRow): Boolean =
    point.valid && keyOrdering.compare(point.key.row, leftKey) == 0

  /** The candidate point of a left row, after the cursor has moved; null when there is none. */
  private def candidate(leftRow: InternalRow, leftKey: UnsafeRow): RightPoint = direction match {
    case Backward => if (sameKey(prev, leftKey)) prev else null
    case Forward => if (sameKey(head, leftKey)) head else null
    case Nearest =>
      val before0 =
        if (!sameKey(prev, leftKey)) null
        else if (!allowExactMatches && asOfOrdering.compare(prev.key.row, leftKey) == 0) {
          if (sameKey(prev2, leftKey)) prev2 else null
        } else prev
      // only rows that pass Spark's condition (tolerance) are compared: the distance is evaluated as Spark
      // evaluates it, on matching rows only (an overflow error under ANSI depends on that)
      val before = if (before0 != null && asOfCondition.eval(joined(leftRow, before0.row.row))) before0 else null
      val after0 = if (sameKey(head, leftKey)) head else null
      val after = if (after0 != null && asOfCondition.eval(joined(leftRow, after0.row.row))) after0 else null
      if (before == null) after
      else if (after == null) before
      else {
        val back = distance.eval(joined(leftRow, before.row.row))
        val forth = distance.eval(joined(leftRow, after.row.row))
        // the tie rule of nearest: the backward candidate wins on equal distance
        if (distanceOrdering.compare(forth, back) < 0) after else before
      }
  }

  private def findNext(): Boolean = {
    if (!started) start()
    while (leftIter.hasNext) {
      val leftRow = leftIter.next()
      val leftKey = leftProjection(leftRow)
      var matched: UnsafeRow = null
      if (!leftKey.anyNull && (leftCondition == null || leftCondition.eval(leftRow))) {
        var moving = head.valid
        while (moving) {
          val headKey = head.key.row
          val byKey = keyOrdering.compare(headKey, leftKey)
          val pass = byKey < 0 || (byKey == 0 && {
            val byAsOf = asOfOrdering.compare(headKey, leftKey)
            byAsOf < 0 || (byAsOf == 0 && passEqual)
          })
          if (pass) {
            advanceHead()
            moving = head.valid
          } else {
            moving = false
          }
        }
        val point = candidate(leftRow, leftKey)
        if (point != null && asOfCondition.eval(joined(leftRow, point.row.row))) matched = point.row.row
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
