/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

import java.util.Arrays;
import java.util.Comparator;
import java.util.Random;
import java.util.concurrent.atomic.AtomicIntegerArray;
import org.junit.Test;

/** {@link RunOrder}: the order against a comparison sort, for every thread count; the parallel loop. */
public class RunOrderTest {

  private static int[] expected(long[] primary, long[] secondary, int n) {
    Integer[] idx = new Integer[n];
    for (int i = 0; i < n; i++) {
      idx[i] = i;
    }
    Arrays.sort(idx, Comparator.<Integer>comparingLong(i -> primary[i] ^ Long.MIN_VALUE)
        .thenComparingLong(i -> secondary[i]).thenComparingInt(i -> i));
    int[] out = new int[n];
    for (int i = 0; i < n; i++) {
      out[i] = idx[i];
    }
    return out;
  }

  @Test
  public void orderByPrimaryUnsignedThenSecondarySignedThenIndex() {
    Random rnd = new Random(7);
    // sizes below and above the radix sort's small-input limit (4096); few distinct values give long runs of ties
    for (int n : new int[] {0, 1, 2, 17, 4095, 4096, 50_000}) {
      for (int distinct : new int[] {1, 3, 1000, Integer.MAX_VALUE}) {
        long[] primary = new long[n + 3];
        long[] secondary = new long[n + 3];
        for (int i = 0; i < n + 3; i++) {
          // negative primaries sort after positive ones (unsigned); secondaries span the sign
          primary[i] = distinct == Integer.MAX_VALUE ? rnd.nextLong() : rnd.nextInt(distinct) - distinct / 2;
          secondary[i] = distinct == Integer.MAX_VALUE ? rnd.nextLong() : rnd.nextInt(distinct) - distinct / 2;
        }
        int[] want = expected(primary, secondary, n);
        for (int threads : new int[] {1, 4}) {
          assertArrayEquals("n=" + n + " distinct=" + distinct + " threads=" + threads, want,
              RunOrder.order(primary, secondary, n, threads));
        }
      }
    }
  }

  @Test
  public void extremesOfTheSecondary() {
    long[] primary = {5, 5, 5, 5, 5};
    long[] secondary = {Long.MAX_VALUE, Long.MIN_VALUE, 0, -1, Long.MIN_VALUE};
    assertArrayEquals(new int[] {1, 4, 3, 2, 0}, RunOrder.order(primary, secondary, 5, 2));
  }

  @Test
  public void forEachRunsEveryIndexOnce() {
    for (int threads : new int[] {1, 3, 8}) {
      AtomicIntegerArray seen = new AtomicIntegerArray(1000);
      RunOrder.forEach(threads, 1000, seen::incrementAndGet);
      for (int i = 0; i < 1000; i++) {
        assertEquals(1, seen.get(i));
      }
    }
  }
}
