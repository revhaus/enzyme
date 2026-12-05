/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.shims

import scala.collection.IterableView

/** The Scala-version-specific collection calls of the plan rebuild ([[CommonShims]]); Scala 2.12. */
private[shims] object CollectionsCompat {
  /** A lazy view: left as it is (Spark's own traversal does not enter views either). */
  def isView(x: Any): Boolean = x.isInstanceOf[IterableView[_, _]]

  /** `s.map(f)`, strict (streams are forced), the same kind of collection. */
  def strictMap(s: Iterable[_], f: Any => AnyRef): Iterable[_] = s match {
    case stream: Stream[_] => stream.map(f).force
    case _ => s.map(f)
  }
}
