/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.shims

import org.apache.spark.sql.catalyst.plans.logical.AsOfJoin

/**
 * Spark 4.3 implementation of the version-specific calls: everything else is in [[CommonShims]], [[Spark4Shims]]
 * and [[Spark42PlusShims]].
 */
private[joins] class Spark43Shims extends Spark42PlusShims {

  // `Dataset.joinAsOf` builds the node with `AsOfJoin.apply`, which leaves the 7 fields of SQL ASOF JOIN at
  // their defaults; SQL ASOF JOIN sets the match condition (and `USING` columns), and asks for Spark's
  // sort-merge as-of operator.
  override def isDataFrameAsOfJoin(join: AsOfJoin): Boolean =
    join.usingColumns.isEmpty && join.matchOperator.isEmpty && join.matchLeftOperand.isEmpty &&
      join.matchRightOperand.isEmpty && !join.requiresSortMergeAsOfJoin
}
