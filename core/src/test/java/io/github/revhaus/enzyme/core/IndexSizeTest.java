/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import java.util.Locale;
import org.junit.Test;

/** Index bytes per key and arena overhead on synthetic sizes. */
public class IndexSizeTest {

  private static void report(String name, CompactIndex index, long n, long payloadBytes, long buildMillis,
      long readMillis, int serializedBytes) {
    long arena = index.arena().sizeInBytes();
    TestSupport.measure(String.format(Locale.ROOT,
        "%s n=%d index_bytes_per_key=%.3f arena_bytes=%d payload_bytes=%d arena_overhead_per_key=%.3f "
            + "total_bytes_per_key=%.3f chunks=%d serialized_bytes_per_key=%.3f build_ms=%d read_ms=%d",
        name, n, (double) index.indexSizeInBytes() / n, arena, payloadBytes,
        (double) (arena - payloadBytes) / n, (double) index.sizeInBytes() / n, index.arena().chunks().length,
        (double) serializedBytes / n, buildMillis, readMillis));
  }

  private void longKeys(String name, int n, boolean sparse, int rowBytes, double maxIndexBytesPerKey)
      throws Exception {
    CompactIndexBuilder builder = new CompactIndexBuilder(true, new CompactIndexBuilder.Options());
    byte[] row = new byte[rowBytes];
    long t0 = System.nanoTime();
    for (int i = 0; i < n; i++) {
      long key = sparse ? Hash64.hashLong(i, 99) : 1_000_000L + i;
      builder.appendLong(key, row, Mem.BYTE_ARRAY_OFFSET, rowBytes);
    }
    CompactIndex index = builder.build();
    long buildMillis = (System.nanoTime() - t0) / 1_000_000;
    builder = null;
    byte[] bytes = TestSupport.serialize(index);
    t0 = System.nanoTime();
    CompactIndex copy = TestSupport.deserialize(bytes);
    long readMillis = (System.nanoTime() - t0) / 1_000_000;
    report(name, index, n, (long) n * rowBytes, buildMillis, readMillis, bytes.length);
    assertEquals(!sparse, index.longIndex().isDense());
    assertTrue((double) index.indexSizeInBytes() / n <= maxIndexBytesPerKey);
    for (int i = 0; i < n; i += Math.max(1, n / 100_000)) {
      long key = sparse ? Hash64.hashLong(i, 99) : 1_000_000L + i;
      assertNotEquals(0, index.lookupLong(key));
      assertEquals(index.lookupLong(key), copy.lookupLong(key));
      assertEquals(0, copy.lookupLong(sparse ? Hash64.hashLong(i, 98) : -key));
    }
  }

  private void bytesKeys(String name, int n, int keyBytes, int rowBytes) throws Exception {
    CompactIndexBuilder builder = new CompactIndexBuilder(false, new CompactIndexBuilder.Options());
    byte[] row = new byte[rowBytes];
    long[] key = new long[keyBytes / 8];
    long t0 = System.nanoTime();
    for (int i = 0; i < n; i++) {
      key[0] = i;
      key[key.length - 1] = ~(long) i;
      builder.appendBytes(key, Mem.LONG_ARRAY_OFFSET, keyBytes, row, Mem.BYTE_ARRAY_OFFSET, rowBytes);
    }
    CompactIndex index = builder.build();
    long buildMillis = (System.nanoTime() - t0) / 1_000_000;
    builder = null;
    byte[] bytes = TestSupport.serialize(index);
    t0 = System.nanoTime();
    CompactIndex copy = TestSupport.deserialize(bytes);
    long readMillis = (System.nanoTime() - t0) / 1_000_000;
    report(name, index, n, (long) n * (keyBytes + rowBytes), buildMillis, readMillis, bytes.length);
    assertTrue((double) index.indexSizeInBytes() / n <= 5.45 + 200.0 / n);
    for (int i = 0; i < n; i += Math.max(1, n / 100_000)) {
      key[0] = i;
      key[key.length - 1] = ~(long) i;
      assertNotEquals(0, copy.lookupBytes(key, Mem.LONG_ARRAY_OFFSET, keyBytes));
      key[0] = -i - 1;
      assertEquals(0, copy.lookupBytes(key, Mem.LONG_ARRAY_OFFSET, keyBytes));
    }
  }

  @Test
  public void longMphf() throws Exception {
    longKeys("long_mphf_unique_row24", 1_000, true, 24, 5.6);
    longKeys("long_mphf_unique_row24", 100_000, true, 24, 5.45);
    longKeys("long_mphf_unique_row24", 1_000_000, true, 24, 5.45);
    longKeys("long_mphf_unique_row24", 10_000_000, true, 24, 5.45);
  }

  @Test
  public void longDense() throws Exception {
    longKeys("long_dense_unique_row24", 1_000, false, 24, 4.1);
    longKeys("long_dense_unique_row24", 1_000_000, false, 24, 4.01);
    longKeys("long_dense_unique_row24", 10_000_000, false, 24, 4.01);
  }

  @Test
  public void bytesKeys() throws Exception {
    bytesKeys("bytes_unique_key16_row24", 1_000, 16, 24);
    bytesKeys("bytes_unique_key16_row24", 1_000_000, 16, 24);
    bytesKeys("bytes_unique_key16_row24", 10_000_000, 16, 24);
    bytesKeys("bytes_unique_key32_row304", 1_000_000, 32, 304);
  }
}
