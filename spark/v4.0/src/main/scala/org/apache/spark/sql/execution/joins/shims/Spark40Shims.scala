/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.shims

/**
 * Spark 4.0 implementation of the version-specific calls: everything is in [[CommonShims]] and
 * [[Spark4Shims]] (the calls they make are the same in 4.0.5).
 */
private[joins] class Spark40Shims extends Spark4Shims
