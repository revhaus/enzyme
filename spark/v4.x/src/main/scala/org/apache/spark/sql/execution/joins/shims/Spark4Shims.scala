/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.shims

import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.types.DataType

/** What Spark 4.0 and 4.1 share beyond [[CommonShims]]: the calls that do not exist in Spark 3.5. */
private[joins] abstract class Spark4Shims extends CommonShims {
  // collations exist from 4.0 on (UnsafeRowUtils.scala:207 in 4.0.5 and 4.1.4)
  override def isBinaryStable(dt: DataType): Boolean = UnsafeRowUtils.isBinaryStable(dt)
}
