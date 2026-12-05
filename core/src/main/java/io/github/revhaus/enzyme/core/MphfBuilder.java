/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Builds a {@link Mphf} from distinct 64-bit key hashes.
 *
 * Keys are split into parts of about {@link #KEYS_PER_PART} keys (so that the working set of the search stays in
 * the CPU cache), each part into buckets of {@code lambda} keys on average. Buckets are placed largest first:
 * for each one the 256 pilots are tried until all its keys land on free slots. If no pilot works, the pilot
 * that collides with the cheapest set of already placed buckets is taken and those buckets are evicted and
 * placed again (the PtrHash displacement scheme).
 *
 * The input of the search is the hashes sorted as unsigned numbers ({@link RadixPairs}): a part is a range of
 * that order and a bucket a range inside its part, so no further grouping is needed. The parts are
 * independent of each other (own keys, own slots, own pilots, own random sequence) and are searched on several
 * threads ({@link BuildPool}); the result is the same for any number of threads.
 *
 * Returns null when the input has duplicate hashes, when the hashes are too skewed, or when the search does
 * not converge; the caller then rehashes the keys with another seed.
 */
public final class MphfBuilder {
  public static final double DEFAULT_LAMBDA = 3.0;
  public static final double DEFAULT_ALPHA = 0.99;
  static final int KEYS_PER_PART = 1 << 18;
  private static final int MAX_BUCKET = 64;
  private static final int RECENT = 16;

  private MphfBuilder() {}

  public static Mphf build(long[] hashes, int n) {
    return build(hashes, n, DEFAULT_LAMBDA, DEFAULT_ALPHA);
  }

  public static Mphf build(long[] hashes, int n, double lambda, double alpha) {
    return build(hashes, n, lambda, alpha, 1);
  }

  /** {@code hashes[0, n)} in any order; the array is not modified. */
  public static Mphf build(long[] hashes, int n, double lambda, double alpha, int threads) {
    checkArguments(n, lambda, alpha);
    long[] sorted = RadixPairs.sort(hashes, null, n, threads).values;
    for (int i = 1; i < n; i++) {
      if (sorted[i] == sorted[i - 1]) {
        return null;
      }
    }
    return buildSorted(sorted, n, lambda, alpha, threads);
  }

  private static void checkArguments(int n, double lambda, double alpha) {
    if (n < 0 || lambda <= 0 || alpha <= 0 || alpha > 1) {
      throw new IllegalArgumentException("n=" + n + " lambda=" + lambda + " alpha=" + alpha);
    }
  }

  /** {@code sorted[0, n)}: distinct hashes in unsigned order. */
  static Mphf buildSorted(long[] sorted, int n, double lambda, double alpha, int threads) {
    checkArguments(n, lambda, alpha);
    // A single part below 2 * KEYS_PER_PART keys; above that the 1% slack absorbs the binomial spread of
    // the part sizes (about 5 standard deviations at 2^18 keys per part).
    int numParts = n < 2 * KEYS_PER_PART ? 1 : (int) ((n + (long) KEYS_PER_PART - 1) / KEYS_PER_PART);
    double keysPerPart = (double) n / numParts;
    long slotsPerPartL = Math.max(1L, (long) Math.ceil(keysPerPart / alpha));
    long bucketsPerPartL = Math.max(1L, (long) Math.ceil(keysPerPart / lambda));
    if (slotsPerPartL * numParts > Integer.MAX_VALUE - 16 || bucketsPerPartL * numParts > Integer.MAX_VALUE - 16) {
      return null;
    }
    int slotsPerPart = (int) slotsPerPartL;
    int bucketsPerPart = (int) bucketsPerPartL;

    // part p = sorted[partStart[p], partStart[p + 1])
    int[] partStart = new int[numParts + 1];
    partStart[numParts] = n;
    for (int part = 1; part < numParts; part++) {
      int lo = partStart[part - 1];
      int hi = n;
      while (lo < hi) {
        int mid = (lo + hi) >>> 1;
        if (Mphf.part(sorted[mid], numParts) < part) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      partStart[part] = lo;
    }

    byte[] pilots = Alloc.bytes(numParts * bucketsPerPart, Alloc.PILOTS);
    AtomicBoolean failed = new AtomicBoolean();
    BuildPool.forEach(threads, numParts, new BuildPool.Body<PartSearch>() {
      @Override
      public PartSearch scratch() {
        return new PartSearch(sorted, pilots, numParts, slotsPerPart, bucketsPerPart);
      }

      @Override
      public void run(int part, PartSearch search) {
        if (!failed.get() && !search.run(part, partStart[part], partStart[part + 1])) {
          failed.set(true);
        }
      }
    });
    return failed.get() ? null : new Mphf(numParts, slotsPerPart, bucketsPerPart, pilots);
  }

  /** Pilot search for one part; one instance per thread, its scratch arrays are reused across parts. */
  private static final class PartSearch {
    private final long[] byBucket;
    private final byte[] pilots;
    private final int numParts;
    private final int slotsPerPart;
    private final int bucketsPerPart;
    /** Bucket b of the current part = byBucket[start[b], start[b + 1]). */
    private final int[] start;
    /** Slot -> local bucket + 1, 0 when free. */
    private final int[] owner;
    /** One bit per slot, set when taken: the test of the common case stays in the first-level cache. */
    private final long[] taken;
    private final int[] order;
    private final int[] slots = new int[MAX_BUCKET];
    private final int[] recent = new int[RECENT];
    private int[] stack = new int[64];
    private int stackSize;
    private int recentPos;
    private long rng;
    private int base;

    PartSearch(long[] byBucket, byte[] pilots, int numParts, int slotsPerPart, int bucketsPerPart) {
      this.byBucket = byBucket;
      this.pilots = pilots;
      this.numParts = numParts;
      this.slotsPerPart = slotsPerPart;
      this.bucketsPerPart = bucketsPerPart;
      this.start = new int[bucketsPerPart + 1];
      this.owner = new int[slotsPerPart];
      this.taken = new long[(slotsPerPart + 63) >>> 6];
      this.order = new int[bucketsPerPart];
    }

    private int size(int bucket) {
      return start[bucket + 1] - start[bucket];
    }

    boolean run(int part, int from, int to) {
      base = part * bucketsPerPart;
      if (to - from > slotsPerPart) {
        return false;
      }
      // the keys of the part are sorted, so they are grouped by bucket already: find the bucket boundaries
      int bucket = 0;
      start[0] = from;
      for (int i = from; i < to; i++) {
        int b = Mphf.bucketInPart(byBucket[i], numParts, bucketsPerPart);
        if (b < bucket) {
          throw new IllegalStateException("hashes are not sorted");
        }
        while (bucket < b) {
          start[++bucket] = i;
        }
      }
      while (bucket < bucketsPerPart) {
        start[++bucket] = to;
      }
      for (int b = 0; b < bucketsPerPart; b++) {
        if (size(b) > MAX_BUCKET) {
          return false;
        }
      }
      Arrays.fill(owner, 0);
      Arrays.fill(taken, 0L);
      Arrays.fill(recent, -1);
      stackSize = 0;
      recentPos = 0;
      // the random sequence of a part depends on the part only: the same pilots for any number of threads
      rng = 0x2545F4914F6CDD1DL ^ (part * 0x9E3779B97F4A7C15L);
      if (rng == 0) {
        rng = 0x2545F4914F6CDD1DL;
      }
      // Buckets by decreasing size (counting sort on the size).
      int[] bySize = new int[MAX_BUCKET + 2];
      for (int b = 0; b < bucketsPerPart; b++) {
        bySize[MAX_BUCKET - size(b) + 1]++;
      }
      for (int i = 0; i <= MAX_BUCKET; i++) {
        bySize[i + 1] += bySize[i];
      }
      for (int b = 0; b < bucketsPerPart; b++) {
        order[bySize[MAX_BUCKET - size(b)]++] = b;
      }
      long evictions = 0;
      long maxEvictions = 50L * bucketsPerPart + 10_000;
      for (int i = 0; i < bucketsPerPart; i++) {
        push(order[i]);
        while (stackSize > 0) {
          int b = stack[--stackSize];
          int evicted = place(b);
          if (evicted < 0) {
            return false;
          }
          evictions += evicted;
          if (evictions > maxEvictions) {
            return false;
          }
        }
      }
      return true;
    }

    private void push(int bucket) {
      if (stackSize == stack.length) {
        stack = Arrays.copyOf(stack, stackSize * 2);
      }
      stack[stackSize++] = bucket;
    }

    private int nextRandom() {
      rng ^= rng << 13;
      rng ^= rng >>> 7;
      rng ^= rng << 17;
      return (int) (rng >>> 32);
    }

    /** Fills {@code slots} for a pilot; false when two keys of the bucket share a slot. */
    private boolean computeSlots(int s, int k, int pilot) {
      for (int j = 0; j < k; j++) {
        int slot = Mphf.slotInPart(byBucket[s + j], pilot, slotsPerPart);
        for (int q = 0; q < j; q++) {
          if (slots[q] == slot) {
            return false;
          }
        }
        slots[j] = slot;
      }
      return true;
    }

    private boolean isRecent(int bucket) {
      for (int i = 0; i < RECENT; i++) {
        if (recent[i] == bucket) {
          return true;
        }
      }
      return false;
    }

    /** Places a bucket; returns the number of buckets it evicted, or -1 when no pilot is usable. */
    private int place(int b) {
      int s = start[b];
      int k = start[b + 1] - s;
      if (k == 0) {
        return 0;
      }
      int first = nextRandom() & 0xFF;
      // 1. A pilot with all slots free.
      for (int i = 0; i < 256; i++) {
        int pilot = (first + i) & 0xFF;
        boolean free = true;
        for (int j = 0; j < k && free; j++) {
          int slot = Mphf.slotInPart(byBucket[s + j], pilot, slotsPerPart);
          if ((taken[slot >>> 6] & (1L << slot)) != 0) {
            free = false;
          } else {
            for (int q = 0; q < j; q++) {
              if (slots[q] == slot) {
                free = false;
                break;
              }
            }
            slots[j] = slot;
          }
        }
        if (free) {
          assign(b, pilot, k);
          return 0;
        }
      }
      // 2. The pilot whose collisions are cheapest to redo, not touching recently moved buckets.
      int best = -1;
      long bestCost = Long.MAX_VALUE;
      for (int pass = 0; pass < 2 && best < 0; pass++) {
        for (int i = 0; i < 256; i++) {
          int pilot = (first + i) & 0xFF;
          if (!computeSlots(s, k, pilot)) {
            continue;
          }
          long cost = 0;
          for (int j = 0; j < k && cost < bestCost; j++) {
            int o = owner[slots[j]];
            if (o != 0) {
              if (pass == 0 && isRecent(o - 1)) {
                cost = Long.MAX_VALUE;
              } else {
                long size = size(o - 1);
                cost += size * size;
              }
            }
          }
          if (cost < bestCost) {
            bestCost = cost;
            best = pilot;
          }
        }
      }
      if (best < 0) {
        return -1;
      }
      computeSlots(s, k, best);
      int evicted = 0;
      for (int j = 0; j < k; j++) {
        int o = owner[slots[j]];
        if (o != 0) {
          evict(o - 1);
          evicted++;
        }
      }
      assign(b, best, k);
      recent[recentPos++ & (RECENT - 1)] = b;
      return evicted;
    }

    private void assign(int b, int pilot, int k) {
      pilots[base + b] = (byte) pilot;
      for (int j = 0; j < k; j++) {
        int slot = slots[j];
        owner[slot] = b + 1;
        taken[slot >>> 6] |= 1L << slot;
      }
    }

    private void evict(int b) {
      int s = start[b];
      int e = start[b + 1];
      int pilot = pilots[base + b] & 0xFF;
      for (int i = s; i < e; i++) {
        int slot = Mphf.slotInPart(byBucket[i], pilot, slotsPerPart);
        owner[slot] = 0;
        taken[slot >>> 6] &= ~(1L << slot);
      }
      push(b);
    }
  }
}
