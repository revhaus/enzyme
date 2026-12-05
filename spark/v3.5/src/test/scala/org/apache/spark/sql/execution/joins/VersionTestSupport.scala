/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.execution.{SparkPlan, SubqueryBroadcastExec}
import org.apache.spark.sql.types.DataType

/** What the shared tests need that differs between Spark versions (here: Spark 3.5). */
object VersionTestSupport {
  /** A string type with the given collation; None where Spark has no collations (3.5). */
  def collatedString(collation: String): Option[DataType] = None

  /**
   * The error class (Spark 4: "condition") of a Spark error. Spark 3.5.10 creates the hash-map error of the
   * built-in bytes relation as `new SparkOutOfMemoryError("_LEGACY_ERROR_TEMP_2107")` (the class passed as the
   * message, no error class; `QueryExecutionErrors.cannotAcquireMemoryToBuildUnsafeHashedRelationError`), and
   * the shim returns that same error: for it, the message.
   */
  def errorCondition(e: SparkThrowable): String =
    Option(e.getErrorClass).getOrElse(e.asInstanceOf[Throwable].getMessage)

  /** `SubqueryBroadcastExec` over key `index` (Spark 3.5: one index). */
  def subqueryBroadcast(name: String, index: Int, buildKeys: Seq[Expression], child: SparkPlan): SubqueryBroadcastExec =
    SubqueryBroadcastExec(name, index, buildKeys, child)
}
