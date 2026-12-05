/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.shims

/**
 * Spark 4.3 implementation of the version-specific calls: everything is in [[CommonShims]], [[Spark4Shims]] and
 * [[Spark42PlusShims]].
 */
private[joins] class Spark43Shims extends Spark42PlusShims
