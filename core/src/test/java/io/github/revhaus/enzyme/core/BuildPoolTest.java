/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicIntegerArray;
import org.junit.Test;

/**
 * Builds started from many threads at once, as several queries of one driver broadcast at the same time: every
 * piece runs exactly once, failures reach their own caller, helpers are always returned, and the built index
 * does not depend on what else runs.
 */
public class BuildPoolTest {

  private static final int CALLERS = 16;

  /**
   * Runs {@code task} on {@code callers} threads released together and waits for all of them (at most five
   * minutes), so that no caller outlives the test even when one fails; rethrows the first failure.
   */
  private static <T> List<T> concurrently(int callers, Callable<T> task) throws Exception {
    ExecutorService pool = Executors.newFixedThreadPool(callers);
    try {
      CountDownLatch start = new CountDownLatch(1);
      List<Future<T>> futures = new ArrayList<>();
      for (int c = 0; c < callers; c++) {
        futures.add(pool.submit(() -> {
          start.await();
          return task.call();
        }));
      }
      start.countDown();
      long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(5);
      List<T> results = new ArrayList<>();
      Throwable first = null;
      for (Future<T> f : futures) {
        try {
          results.add(f.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS));
        } catch (ExecutionException e) {
          first = first == null ? e.getCause() : first;
        } catch (TimeoutException e) {
          first = first == null ? new AssertionError("callers still running after five minutes") : first;
          break;
        }
      }
      if (first instanceof Exception) {
        throw (Exception) first;
      } else if (first instanceof Error) {
        throw (Error) first;
      }
      return results;
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(1, TimeUnit.MINUTES);
    }
  }

  private static <T> List<T> concurrently(Callable<T> task) throws Exception {
    return concurrently(CALLERS, task);
  }

  private static void assertAllHelpersFree() {
    assertEquals("helpers returned", BuildPool.MAX_HELPERS, BuildPool.freeHelpers());
  }

  @Test
  public void everyPieceRunsOnceUnderConcurrentBuilds() throws Exception {
    concurrently(() -> {
      for (int round = 0; round < 50; round++) {
        int count = 1 + round * 37;
        AtomicIntegerArray runs = new AtomicIntegerArray(count);
        BuildPool.forEach(4, count, new BuildPool.Body<Thread>() {
          @Override
          public Thread scratch() {
            return Thread.currentThread();
          }

          @Override
          public void run(int index, Thread owner) {
            assertSame("scratch belongs to its thread", Thread.currentThread(), owner);
            runs.incrementAndGet(index);
          }
        });
        for (int i = 0; i < count; i++) {
          assertEquals("piece " + i + " of " + count, 1, runs.get(i));
        }
      }
      return null;
    });
    assertAllHelpersFree();
  }

  @Test
  public void aFailureReachesItsOwnCallerAndReturnsTheHelpers() throws Exception {
    List<Integer> caught = concurrently(() -> {
      int failures = 0;
      for (int round = 0; round < 50; round++) {
        String tag = Thread.currentThread().getName() + "/" + round;
        try {
          BuildPool.forEach(4, 200, new BuildPool.Body<Void>() {
            @Override
            public Void scratch() {
              return null;
            }

            @Override
            public void run(int index, Void scratch) {
              if (index == 117) {
                throw new IllegalArgumentException(tag);
              }
            }
          });
          fail("no failure for " + tag);
        } catch (IllegalArgumentException e) {
          assertEquals(tag, e.getMessage());
          failures++;
        }
      }
      return failures;
    });
    for (int failures : caught) {
      assertEquals(50, failures);
    }
    assertAllHelpersFree();
  }

  @Test
  public void anInterruptedCallerFinishesTheBuildAndKeepsTheFlag() throws Exception {
    concurrently(() -> {
      AtomicIntegerArray runs = new AtomicIntegerArray(500);
      Thread.currentThread().interrupt();
      try {
        BuildPool.forEach(4, 500, new BuildPool.Body<Void>() {
          @Override
          public Void scratch() {
            return null;
          }

          @Override
          public void run(int index, Void scratch) {
            runs.incrementAndGet(index);
          }
        });
        assertTrue("interrupt flag kept", Thread.currentThread().isInterrupted());
      } finally {
        Thread.interrupted();
      }
      for (int i = 0; i < 500; i++) {
        assertEquals(1, runs.get(i));
      }
      return null;
    });
    assertAllHelpersFree();
  }

  private static CompactIndex build(boolean longKeys, long[] keys, byte[][] rows, int threads)
      throws BuildFallbackException {
    CompactIndexBuilder.Options o = new CompactIndexBuilder.Options();
    o.threads = threads;
    CompactIndexBuilder builder = new CompactIndexBuilder(longKeys, o);
    byte[] key = new byte[12];
    for (int i = 0; i < keys.length; i++) {
      byte[] row = rows[i];
      if (longKeys) {
        builder.appendLong(keys[i], row, Mem.BYTE_ARRAY_OFFSET, row.length);
      } else {
        long k = keys[i];
        for (int b = 0; b < 8; b++) {
          key[b] = (byte) (k >>> (8 * b));
        }
        builder.appendBytes(key, Mem.BYTE_ARRAY_OFFSET, key.length, row, Mem.BYTE_ARRAY_OFFSET, row.length);
      }
    }
    return builder.build();
  }

  @Test
  public void concurrentBuildsMatchASingleThreadedBuild() throws Exception {
    Random random = new Random(11);
    int n = 200_000;
    long[] keys = new long[n];
    byte[][] rows = new byte[n][];
    for (int i = 0; i < n; i++) {
      // sparse keys with duplicates: the perfect hash, the radix sort on several threads
      keys[i] = random.nextLong() >>> 20;
      if (i % 5 == 0 && i > 0) {
        keys[i] = keys[random.nextInt(i)];
      }
      rows[i] = new byte[8 + random.nextInt(24)];
      random.nextBytes(rows[i]);
    }
    for (boolean longKeys : new boolean[] {true, false}) {
      byte[] reference = TestSupport.serialize(build(longKeys, keys, rows, 1));
      List<byte[]> built = concurrently(() -> TestSupport.serialize(build(longKeys, keys, rows, 4)));
      for (byte[] b : built) {
        assertArrayEquals("long keys " + longKeys, reference, b);
      }
      assertAllHelpersFree();
    }
  }

  @Test
  public void concurrentPerfectHashSearchesInPartsMatchASingleThreadedOne() throws Exception {
    // above 2 * KEYS_PER_PART keys the pilot search runs part by part on the helpers
    int n = 2 * MphfBuilder.KEYS_PER_PART + 100_000;
    long[] hashes = new long[n];
    for (int i = 0; i < n; i++) {
      hashes[i] = Hash64.hashLong(i, 5);
    }
    Mphf one = MphfBuilder.build(hashes, n, MphfBuilder.DEFAULT_LAMBDA, MphfBuilder.DEFAULT_ALPHA, 1);
    assertTrue("parts " + one.numParts(), one.numParts() > 1);
    byte[] reference = bytes(one);
    List<byte[]> built = concurrently(4, () ->
        bytes(MphfBuilder.build(hashes, n, MphfBuilder.DEFAULT_LAMBDA, MphfBuilder.DEFAULT_ALPHA, 4)));
    for (byte[] b : built) {
      assertArrayEquals(reference, b);
    }
    assertAllHelpersFree();
  }

  private static byte[] bytes(Mphf mphf) throws java.io.IOException {
    java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
    mphf.writeTo(new java.io.DataOutputStream(out));
    return out.toByteArray();
  }
}
