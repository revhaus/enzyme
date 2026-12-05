/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.shims

/** Spark 4.1 implementation of the version-specific calls: everything is in [[CommonShims]] and [[Spark4Shims]]. */
private[joins] class Spark41Shims extends Spark4Shims
