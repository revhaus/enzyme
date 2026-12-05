/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.execution.{SparkPlan, SubqueryBroadcastExec}
import org.apache.spark.sql.types.{DataType, StringType}

/** What the shared tests need that differs between Spark versions (here: Spark 4.0 and later). */
object VersionTestSupport {
  /** A string type with the given collation; None where Spark has no collations. */
  def collatedString(collation: String): Option[DataType] = Some(StringType(collation))

  /** The error condition of a Spark error (`getErrorClass` before Spark 4). */
  def errorCondition(e: SparkThrowable): String = e.getCondition

  /** `SubqueryBroadcastExec` over key `index` (Spark 4: a list of indices). */
  def subqueryBroadcast(name: String, index: Int, buildKeys: Seq[Expression], child: SparkPlan): SubqueryBroadcastExec =
    SubqueryBroadcastExec(name, Seq(index), buildKeys, child)
}
