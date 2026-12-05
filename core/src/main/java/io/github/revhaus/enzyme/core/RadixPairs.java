/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.util.Arrays;

/**
 * Sorts (value, payload) pairs by the unsigned 64-bit value. Stable: pairs with equal values keep their input
 * order. The input arrays are not modified.
 *
 * The build sorts key hashes with it. A perfect hash part is a range
 * of the unsigned hash space and a bucket is a range inside its part ({@link Mphf#part},
 * {@link Mphf#bucketInPart} are monotone in the hash), so hashes sorted once are grouped by part and bucket
 * for any number of parts, and equal hashes (duplicate keys) are adjacent.
 *
 * One pass over all pairs splits them by the top 8 varying bits into 256 shards (sequential writes into 256
 * streams); every shard then fits the CPU cache and is finished independently of the others, on several
 * threads when asked: two more radix passes over the next 16 bits, and the few runs of pairs that still tie
 * on all 24 bits are ordered by their whole value. Hashes are uniform, so those runs are short; for values
 * that are not (dense keys, a weak hash in tests) every step degrades to a full radix sort of the shard or
 * the run, never to a quadratic sort.
 */
final class RadixPairs {
  /** Below this size one radix sort over the varying bytes is used. */
  private static final int SMALL = 1 << 12;
  /** Runs of ties up to this length are finished by insertion sort. */
  private static final int INSERTION = 24;

  final long[] values;
  /** Null when the input had no payload. */
  final int[] payload;

  private RadixPairs(long[] values, int[] payload) {
    this.values = values;
    this.payload = payload;
  }

  /** Sorts the values together with their indexes: the payload of value {@code i} is {@code i}. */
  static RadixPairs sortIndexed(long[] values, int n, int threads) {
    return sort(values, null, true, n, threads);
  }

  static RadixPairs sort(long[] values, int[] payload, int n, int threads) {
    return sort(values, payload, false, n, threads);
  }

  private static RadixPairs sort(long[] values, int[] payload, boolean indexed, int n, int threads) {
    long[] v = Alloc.longs(n, Alloc.BUILD_BUFFER);
    int[] p = payload == null && !indexed ? null : Alloc.ints(n, Alloc.BUILD_BUFFER);
    if (n == 0) {
      return new RadixPairs(v, p);
    }
    long or = 0;
    long and = -1;
    for (int i = 0; i < n; i++) {
      or |= values[i];
      and &= values[i];
    }
    long varying = or ^ and;
    if (varying == 0 || n < SMALL) {
      System.arraycopy(values, 0, v, 0, n);
      if (indexed) {
        for (int i = 0; i < n; i++) {
          p[i] = i;
        }
      } else if (p != null) {
        System.arraycopy(payload, 0, p, 0, n);
      }
      if (varying != 0) {
        lsd(v, p, 0, n, 64, Alloc.longs(n, Alloc.BUILD_BUFFER), p == null ? null : Alloc.ints(n, Alloc.BUILD_BUFFER));
      }
      return new RadixPairs(v, p);
    }
    // the top 8 varying bits; all bits above them are the same in every value
    int shift = Math.max(0, 63 - Long.numberOfLeadingZeros(varying) - 7);
    int[] start = new int[257];
    for (int i = 0; i < n; i++) {
      start[((int) (values[i] >>> shift) & 0xFF) + 1]++;
    }
    for (int d = 0; d < 256; d++) {
      start[d + 1] += start[d];
    }
    int[] fill = Arrays.copyOf(start, 256);
    if (p == null) {
      for (int i = 0; i < n; i++) {
        long x = values[i];
        v[fill[(int) (x >>> shift) & 0xFF]++] = x;
      }
    } else if (indexed) {
      for (int i = 0; i < n; i++) {
        long x = values[i];
        int to = fill[(int) (x >>> shift) & 0xFF]++;
        v[to] = x;
        p[to] = i;
      }
    } else {
      for (int i = 0; i < n; i++) {
        long x = values[i];
        int to = fill[(int) (x >>> shift) & 0xFF]++;
        v[to] = x;
        p[to] = payload[i];
      }
    }
    if (shift > 0) {
      int largest = 0;
      for (int d = 0; d < 256; d++) {
        largest = Math.max(largest, start[d + 1] - start[d]);
      }
      final int scratchSize = largest;
      final int lowBits = shift;
      BuildPool.forEach(threads, 256, new BuildPool.Body<long[][]>() {
        @Override
        public long[][] scratch() {
          return new long[1][];
        }

        @Override
        public void run(int d, long[][] holder) {
          int from = start[d];
          int to = start[d + 1];
          if (to - from < 2) {
            return;
          }
          if (holder[0] == null) {
            holder[0] = Alloc.longs(scratchSize, Alloc.BUILD_BUFFER);
          }
          // the int scratch is allocated per shard only when there is a payload; it is small next to the sort
          finishShard(v, p, from, to, lowBits, holder[0], p == null ? null : new int[to - from]);
        }
      });
    }
    return new RadixPairs(v, p);
  }

  /** Orders {@code [from, to)} by the low {@code lowBits} bits (the bits above are equal in the range). */
  private static void finishShard(long[] v, int[] p, int from, int to, int lowBits, long[] sv, int[] sp) {
    if (lowBits <= 16) {
      lsd(v, p, from, to, lowBits, sv, sp);
      return;
    }
    int tieShift = lowBits - 16;
    lsdPass(v, p, from, to, tieShift, sv, sp);
    lsdPass(v, p, from, to, tieShift + 8, sv, sp);
    // runs that agree on everything above tieShift
    int i = from;
    while (i < to) {
      long head = v[i] >>> tieShift;
      int end = i + 1;
      while (end < to && (v[end] >>> tieShift) == head) {
        end++;
      }
      int len = end - i;
      if (len > INSERTION) {
        lsd(v, p, i, end, tieShift, sv, sp);
      } else if (len > 1) {
        insertion(v, p, i, end);
      }
      i = end;
    }
  }

  private static void insertion(long[] v, int[] p, int from, int to) {
    for (int i = from + 1; i < to; i++) {
      long x = v[i];
      int j = i - 1;
      if (Long.compareUnsigned(v[j], x) <= 0) {
        continue;
      }
      int px = p == null ? 0 : p[i];
      while (j >= from && Long.compareUnsigned(v[j], x) > 0) {
        v[j + 1] = v[j];
        if (p != null) {
          p[j + 1] = p[j];
        }
        j--;
      }
      v[j + 1] = x;
      if (p != null) {
        p[j + 1] = px;
      }
    }
  }

  /**
   * One stable counting pass of {@code [from, to)} on the byte at {@code shift}; the result is back in
   * {@code v} / {@code p}. The scratch arrays are indexed from 0.
   */
  private static void lsdPass(long[] v, int[] p, int from, int to, int shift, long[] sv, int[] sp) {
    int n = to - from;
    int[] counts = new int[256];
    for (int i = from; i < to; i++) {
      counts[(int) (v[i] >>> shift) & 0xFF]++;
    }
    int sum = 0;
    for (int b = 0; b < 256; b++) {
      int c = counts[b];
      if (c == n) {
        return; // one digit only
      }
      counts[b] = sum;
      sum += c;
    }
    if (p == null) {
      for (int i = from; i < to; i++) {
        long x = v[i];
        sv[counts[(int) (x >>> shift) & 0xFF]++] = x;
      }
    } else {
      for (int i = from; i < to; i++) {
        long x = v[i];
        int at = counts[(int) (x >>> shift) & 0xFF]++;
        sv[at] = x;
        sp[at] = p[i];
      }
      System.arraycopy(sp, 0, p, from, n);
    }
    System.arraycopy(sv, 0, v, from, n);
  }

  /** Full radix sort of {@code [from, to)} by the low {@code lowBits} bits, least significant byte first. */
  private static void lsd(long[] v, int[] p, int from, int to, int lowBits, long[] sv, int[] sp) {
    long or = 0;
    long and = -1;
    for (int i = from; i < to; i++) {
      or |= v[i];
      and &= v[i];
    }
    long varying = or ^ and;
    if (lowBits < 64) {
      varying &= (1L << lowBits) - 1;
    }
    for (int shift = 0; shift < 64; shift += 8) {
      if (((varying >>> shift) & 0xFF) != 0) {
        lsdPass(v, p, from, to, shift, sv, sp);
      }
    }
  }
}
