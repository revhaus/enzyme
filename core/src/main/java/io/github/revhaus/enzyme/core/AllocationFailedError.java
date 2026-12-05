/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

/**
 * A large array of a compact relation (arena chunk, index table, staging) could not be allocated: the Java heap
 * is exhausted, or the test hook of {@link Alloc} refused the request.
 *
 * <p>Still an {@link OutOfMemoryError}, so code that knows nothing of it treats it as stock code treats an
 * allocation failure. The Spark layer turns it into Spark's {@code SparkOutOfMemoryError} at the boundaries of
 * the build and of deserialization, which fails the task instead of the executor (as stock's
 * {@code TaskMemoryManager} does for its pages).
 */
public final class AllocationFailedError extends OutOfMemoryError {
  private static final long serialVersionUID = 1L;

  private final long requestedBytes;
  private final String what;

  public AllocationFailedError(long requestedBytes, String what, Throwable cause) {
    super("compact relation: cannot allocate " + requestedBytes + " bytes for " + what);
    this.requestedBytes = requestedBytes;
    this.what = what;
    if (cause != null) {
      initCause(cause);
    }
  }

  /** Bytes of the array that could not be allocated (payload, without the array header). */
  public long requestedBytes() {
    return requestedBytes;
  }

  /** What the array was for, one of the {@code Alloc} purposes (e.g. {@link Alloc#ARENA_CHUNK}). */
  public String what() {
    return what;
  }
}
