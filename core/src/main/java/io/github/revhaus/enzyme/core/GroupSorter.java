/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

/**
 * Sorts the (key or hash, staging address) pairs so that equal keys become adjacent runs. LSD radix sort on
 * the 64-bit value (unsigned order), stable, so rows of a group keep their insertion order. Bytes that are the
 * same in all values are skipped.
 */
public final class GroupSorter {
  private GroupSorter() {}

  /** Sorts {@code keys[0, n)} in place and applies the same permutation to {@code payload} (may be null). */
  public static void sort(long[] keys, long[] payload, int n) {
    if (n < 2) {
      return;
    }
    long or = 0;
    long and = -1;
    for (int i = 0; i < n; i++) {
      or |= keys[i];
      and &= keys[i];
    }
    long varying = or ^ and;
    if (varying == 0) {
      return;
    }
    long[] srcKeys = keys;
    long[] dstKeys = Alloc.longs(n, Alloc.BUILD_BUFFER);
    long[] srcPayload = payload;
    long[] dstPayload = payload == null ? null : Alloc.longs(n, Alloc.BUILD_BUFFER);
    int[] counts = new int[256];
    for (int shift = 0; shift < 64; shift += 8) {
      if (((varying >>> shift) & 0xFF) == 0) {
        continue;
      }
      java.util.Arrays.fill(counts, 0);
      for (int i = 0; i < n; i++) {
        counts[(int) (srcKeys[i] >>> shift) & 0xFF]++;
      }
      int sum = 0;
      for (int b = 0; b < 256; b++) {
        int c = counts[b];
        counts[b] = sum;
        sum += c;
      }
      if (payload == null) {
        for (int i = 0; i < n; i++) {
          long k = srcKeys[i];
          dstKeys[counts[(int) (k >>> shift) & 0xFF]++] = k;
        }
      } else {
        for (int i = 0; i < n; i++) {
          long k = srcKeys[i];
          int to = counts[(int) (k >>> shift) & 0xFF]++;
          dstKeys[to] = k;
          dstPayload[to] = srcPayload[i];
        }
      }
      long[] t = srcKeys;
      srcKeys = dstKeys;
      dstKeys = t;
      t = srcPayload;
      srcPayload = dstPayload;
      dstPayload = t;
    }
    if (srcKeys != keys) {
      System.arraycopy(srcKeys, 0, keys, 0, n);
      if (payload != null) {
        System.arraycopy(srcPayload, 0, payload, 0, n);
      }
    }
  }

  /** Number of runs of equal values in sorted {@code keys[0, n)}. */
  public static int countRuns(long[] keys, int n) {
    int runs = n == 0 ? 0 : 1;
    for (int i = 1; i < n; i++) {
      if (keys[i] != keys[i - 1]) {
        runs++;
      }
    }
    return runs;
  }
}
