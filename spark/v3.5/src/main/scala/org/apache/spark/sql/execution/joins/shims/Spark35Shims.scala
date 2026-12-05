/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.shims

import org.apache.spark.sql.types.DataType

/**
 * Spark 3.5 implementation of the version-specific calls. Everything but `isBinaryStable` is in
 * [[CommonShims]] (the calls it makes are the same in 3.5.10).
 */
private[joins] class Spark35Shims extends CommonShims {
  // Spark 3.5 has no collations (`UnsafeRowUtils.isBinaryStable` does not exist): every type compares by its
  // bytes as far as the key is concerned (float / double are handled by the callers, as on 4.x).
  override def isBinaryStable(dt: DataType): Boolean = true
}
