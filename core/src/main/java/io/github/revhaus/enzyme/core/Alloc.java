/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.util.Arrays;

/**
 * Every large array of the build and of deserialization is allocated here: arena chunks, index and entry
 * tables, perfect-hash pilots, staged keys and rows, sort and grouping buffers. A Java heap
 * {@link OutOfMemoryError} becomes an {@link AllocationFailedError} that names the size and the purpose, which
 * the Spark layer turns into {@code SparkOutOfMemoryError} (task failure, not executor loss).
 *
 * <p>Small fixed-size buffers (I/O buffers, per-row scratch) are not routed through here; an error in one of
 * them is still converted at the Spark boundary, only without the size and purpose.
 *
 * <p>The probe path allocates nothing and does not come here.
 */
public final class Alloc {
  public static final String ARENA_CHUNK = "arena chunk";
  public static final String DENSE_TABLE = "dense index table";
  public static final String PRESENCE_BITMAP = "presence bitmap";
  public static final String ENTRY_TABLE = "entry table";
  public static final String PILOTS = "perfect hash pilots";
  public static final String STAGED_KEYS = "staged keys";
  public static final String STAGING_CHUNK = "staging chunk";
  public static final String BUILD_BUFFER = "build buffer";

  /** Called before every allocation of this class; may throw to simulate an exhausted heap. Tests only. */
  public interface Hook {
    void beforeAllocate(long bytes, String what);
  }

  private static volatile Hook hook;

  private Alloc() {}

  /** Tests only: installs {@code h} (null removes it). Process-wide. */
  public static void setHookForTests(Hook h) {
    hook = h;
  }

  private static void check(long bytes, String what) {
    Hook h = hook;
    if (h != null) {
      h.beforeAllocate(bytes, what);
    }
  }

  private static AllocationFailedError failed(long bytes, String what, OutOfMemoryError e) {
    return e instanceof AllocationFailedError ? (AllocationFailedError) e : new AllocationFailedError(bytes, what, e);
  }

  public static long[] longs(int n, String what) {
    long bytes = 8L * n;
    try {
      check(bytes, what);
      return new long[n];
    } catch (OutOfMemoryError e) {
      throw failed(bytes, what, e);
    }
  }

  public static int[] ints(int n, String what) {
    long bytes = 4L * n;
    try {
      check(bytes, what);
      return new int[n];
    } catch (OutOfMemoryError e) {
      throw failed(bytes, what, e);
    }
  }

  public static byte[] bytes(int n, String what) {
    long bytes = n;
    try {
      check(bytes, what);
      return new byte[n];
    } catch (OutOfMemoryError e) {
      throw failed(bytes, what, e);
    }
  }

  public static long[] copyOf(long[] array, int n, String what) {
    long bytes = 8L * n;
    try {
      check(bytes, what);
      return Arrays.copyOf(array, n);
    } catch (OutOfMemoryError e) {
      throw failed(bytes, what, e);
    }
  }

  public static int[] copyOf(int[] array, int n, String what) {
    long bytes = 4L * n;
    try {
      check(bytes, what);
      return Arrays.copyOf(array, n);
    } catch (OutOfMemoryError e) {
      throw failed(bytes, what, e);
    }
  }
}
