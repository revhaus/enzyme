/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Test;

/**
 * Heap exhaustion in a large allocation of the build or of deserialization surfaces as
 * {@link AllocationFailedError} with its size and purpose (the Spark layer turns it into
 * {@code SparkOutOfMemoryError}). The failure is injected through {@link Alloc#setHookForTests}; the hook
 * throws a plain {@link OutOfMemoryError}, as the JVM would.
 */
public class AllocTest {

  @After
  public void clearHook() {
    Alloc.setHookForTests(null);
  }

  /** Fails every allocation for {@code target}; counts them. */
  private static AtomicInteger failOn(String target) {
    AtomicInteger hits = new AtomicInteger();
    Alloc.setHookForTests((bytes, what) -> {
      if (what.equals(target)) {
        hits.incrementAndGet();
        throw new OutOfMemoryError("Java heap space (injected)");
      }
    });
    return hits;
  }

  private static CompactIndexBuilder.Options options(int threads) {
    CompactIndexBuilder.Options o = new CompactIndexBuilder.Options();
    o.chunkShift = 12;
    o.threads = threads;
    return o;
  }

  /** Long keys with 16-byte rows; {@code range} > 0 keeps the keys in [0, range) (dense index). */
  private static CompactIndexBuilder longBuilder(int rows, long range, int threads) {
    CompactIndexBuilder builder = new CompactIndexBuilder(true, options(threads));
    Random random = new Random(7);
    byte[] row = new byte[16];
    for (int i = 0; i < rows; i++) {
      long key = range > 0 ? i % range : random.nextLong();
      random.nextBytes(row);
      builder.appendLong(key, row, Mem.BYTE_ARRAY_OFFSET, row.length);
    }
    return builder;
  }

  private static CompactIndexBuilder bytesBuilder(int rows) {
    CompactIndexBuilder builder = new CompactIndexBuilder(false, options(1));
    Random random = new Random(11);
    byte[] key = new byte[12];
    byte[] row = new byte[24];
    for (int i = 0; i < rows; i++) {
      random.nextBytes(key);
      random.nextBytes(row);
      builder.appendBytes(key, Mem.BYTE_ARRAY_OFFSET, key.length, row, Mem.BYTE_ARRAY_OFFSET, row.length);
    }
    return builder;
  }

  private static void assertFailure(AllocationFailedError e, String target, AtomicInteger hits) {
    assertEquals(target, e.what());
    assertTrue(e.requestedBytes() >= 0);
    assertTrue(e.getMessage(), e.getMessage().contains(target));
    assertNotNull("the heap error is the cause", e.getCause());
    assertTrue(hits.get() > 0);
  }

  @Test
  public void helpersWrapHeapErrors() {
    AtomicInteger hits = failOn(Alloc.ARENA_CHUNK);
    try {
      Alloc.longs(1000, Alloc.ARENA_CHUNK);
      fail();
    } catch (AllocationFailedError e) {
      assertFailure(e, Alloc.ARENA_CHUNK, hits);
      assertEquals(8000, e.requestedBytes());
    }
    // other purposes are not affected
    assertEquals(10, Alloc.ints(10, Alloc.DENSE_TABLE).length);
    assertEquals(3, Alloc.copyOf(new long[2], 3, Alloc.STAGED_KEYS).length);
  }

  @Test
  public void anErrorOfTheHookItselfIsKept() {
    AllocationFailedError mine = new AllocationFailedError(1, "x", null);
    Alloc.setHookForTests((bytes, what) -> {
      throw mine;
    });
    try {
      Alloc.bytes(5, Alloc.PILOTS);
      fail();
    } catch (AllocationFailedError e) {
      assertSame(mine, e);
    }
  }

  /** A real heap error, without the hook: an array larger than the test heap (-Xmx4g) is refused at once. */
  @Test
  public void realHeapError() {
    try {
      long[] a = Alloc.longs(Integer.MAX_VALUE - 16, Alloc.ARENA_CHUNK);
      fail("allocated " + a.length);
    } catch (AllocationFailedError e) {
      assertEquals(Alloc.ARENA_CHUNK, e.what());
      assertEquals(8L * (Integer.MAX_VALUE - 16), e.requestedBytes());
      assertTrue(e.getCause() instanceof OutOfMemoryError);
    }
  }

  @Test
  public void buildFailures() throws Exception {
    // staged keys grow while rows arrive (threads = 4 below puts some allocations on helper threads)
    AtomicInteger hits = failOn(Alloc.STAGED_KEYS);
    try {
      longBuilder(5000, 0, 4);
      fail();
    } catch (AllocationFailedError e) {
      assertFailure(e, Alloc.STAGED_KEYS, hits);
    }

    // the other purposes are allocated by build()
    String[][] builds = {
        {"long mphf", Alloc.ARENA_CHUNK, Alloc.BUILD_BUFFER, Alloc.ENTRY_TABLE, Alloc.PILOTS},
        {"long dense", Alloc.DENSE_TABLE},
        {"bytes", Alloc.ARENA_CHUNK, Alloc.BUILD_BUFFER, Alloc.ENTRY_TABLE, Alloc.PILOTS},
    };
    for (String[] b : builds) {
      for (int i = 1; i < b.length; i++) {
        String target = b[i];
        Alloc.setHookForTests(null);
        CompactIndexBuilder builder =
            b[0].equals("long mphf") ? longBuilder(5000, 0, 4)
                : b[0].equals("long dense") ? longBuilder(5000, 3000, 4) : bytesBuilder(3000);
        hits = failOn(target);
        try {
          builder.build();
          fail(b[0] + ": " + target);
        } catch (AllocationFailedError e) {
          assertFailure(e, target, hits);
        }
      }
    }
  }

  @Test
  public void deserializationFailures() throws Exception {
    String[][] reads = {
        {"long mphf", Alloc.ARENA_CHUNK, Alloc.PILOTS, Alloc.ENTRY_TABLE},
        {"long dense", Alloc.ARENA_CHUNK, Alloc.DENSE_TABLE},
        {"bytes", Alloc.ARENA_CHUNK, Alloc.PILOTS, Alloc.ENTRY_TABLE},
    };
    for (String[] r : reads) {
      CompactIndex index =
          (r[0].equals("long mphf") ? longBuilder(5000, 0, 1)
              : r[0].equals("long dense") ? longBuilder(5000, 3000, 1) : bytesBuilder(3000)).build();
      byte[] bytes = TestSupport.serialize(index);
      for (int i = 1; i < r.length; i++) {
        AtomicInteger hits = failOn(r[i]);
        try {
          TestSupport.deserialize(bytes);
          fail(r[0] + ": " + r[i]);
        } catch (AllocationFailedError e) {
          assertFailure(e, r[i], hits);
        }
        Alloc.setHookForTests(null);
        assertEquals(index.numKeys(), TestSupport.deserialize(bytes).numKeys());
      }
    }
  }

  @Test
  public void stagingChunk() {
    AtomicInteger hits = failOn(Alloc.STAGING_CHUNK);
    try {
      new StagingBuffer().append(null, 0L, 0, new byte[8], Mem.BYTE_ARRAY_OFFSET, 8);
      fail();
    } catch (AllocationFailedError e) {
      assertFailure(e, Alloc.STAGING_CHUNK, hits);
    }
  }
}
