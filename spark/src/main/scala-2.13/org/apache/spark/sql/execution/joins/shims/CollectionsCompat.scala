/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.shims

import scala.collection.View

/** The Scala-version-specific collection calls of the plan rebuild ([[CommonShims]]); Scala 2.13. */
private[shims] object CollectionsCompat {
  /** A lazy view: left as it is (Spark's own traversal does not enter views either). */
  def isView(x: Any): Boolean = x.isInstanceOf[View[_]]

  /** `s.map(f)`, strict (lazy lists are forced), the same kind of collection. */
  def strictMap(s: Iterable[_], f: Any => AnyRef): Iterable[_] = s match {
    case lazyList: LazyList[_] => lazyList.map(f).force
    case _ => s.map(f)
  }
}
