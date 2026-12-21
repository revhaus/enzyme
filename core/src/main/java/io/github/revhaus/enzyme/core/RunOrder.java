/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.util.function.IntConsumer;

/**
 * The order and the parallel loop of a build that keeps runs of rows sorted by a value (the as-of relation of
 * the Spark module): rows are grouped by a primary long (a key or a hash of a key, any consistent order) and
 * sorted by a secondary long (the as-of value, signed order) inside a group.
 */
public final class RunOrder {
  private RunOrder() {}

  /**
   * The indices {@code 0 .. n - 1} ordered by {@code primary} (as unsigned numbers), then by {@code secondary}
   * (signed), then by index: a stable sort. Two stable radix sorts, each on up to {@code threads} threads of the
   * build pool; the result does not depend on {@code threads}. The inputs are not modified.
   */
  public static int[] order(long[] primary, long[] secondary, int n, int threads) {
    if (n < 0 || n > primary.length || n > secondary.length) {
      throw new IllegalArgumentException("n = " + n);
    }
    long[] flipped = Alloc.longs(n, Alloc.BUILD_BUFFER);
    for (int i = 0; i < n; i++) {
      flipped[i] = secondary[i] ^ Long.MIN_VALUE;
    }
    int[] bySecondary = RadixPairs.sortIndexed(flipped, n, threads).payload;
    long[] permuted = flipped; // reused: the flipped values are not needed any more
    for (int i = 0; i < n; i++) {
      permuted[i] = primary[bySecondary[i]];
    }
    return RadixPairs.sort(permuted, bySecondary, n, threads).payload;
  }

  /**
   * Runs {@code body.accept(i)} for every {@code i} in {@code [0, count)} on up to {@code threads} threads of the
   * build pool (the calling thread included); rethrows the first failure. The pieces must be independent.
   */
  public static void forEach(int threads, int count, IntConsumer body) {
    BuildPool.forEach(threads, count, new BuildPool.Body<Object>() {
      @Override
      public Object scratch() {
        return null;
      }

      @Override
      public void run(int index, Object scratch) {
        body.accept(index);
      }
    });
  }
}
