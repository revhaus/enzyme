/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

/**
 * Re-encodes the stored rows of a relation while the arena gets its final layout: every row becomes a record
 * of {@link #words} 8-byte words (the v2 value format). The core only moves the words; what they mean is the
 * caller's business.
 */
public interface RowTransform {
  /** Size every input row must have in bytes (a multiple of 8), or -1 when rows of any size are accepted. */
  int rowBytes();

  /** Size of every output record in 8-byte words (0 when a row needs no bytes at all). */
  int words();

  /** Encodes the row that starts at {@code src[srcIndex]} into {@code dst[dstIndex ..]} (zeroed before). */
  void apply(long[] src, int srcIndex, long[] dst, int dstIndex);

  /**
   * The transform that writes the records: asked once, right before the pass that writes them (after the
   * sort and the perfect hash of the build). A transform whose faster form is prepared in the background
   * (generated code) returns it here when it is ready; it must write exactly the same words.
   */
  default RowTransform resolve() {
    return this;
  }
}
