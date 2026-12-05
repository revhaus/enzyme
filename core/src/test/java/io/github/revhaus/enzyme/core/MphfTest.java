/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.BitSet;
import java.util.Locale;
import org.junit.Test;

public class MphfTest {

  private static long[] hashes(int n, long seed) {
    long[] h = new long[n];
    for (int i = 0; i < n; i++) {
      h[i] = Hash64.hashLong(i, seed); // a bijection of i: distinct
    }
    return h;
  }

  private static Mphf buildAndCheck(int n, long seed) {
    long[] h = hashes(n, seed);
    long t0 = System.nanoTime();
    Mphf mphf = MphfBuilder.build(h, n);
    long millis = (System.nanoTime() - t0) / 1_000_000;
    assertNotNull("n=" + n + " seed=" + seed, mphf);
    BitSet seen = new BitSet(mphf.numSlots());
    for (int i = 0; i < n; i++) {
      int slot = mphf.slot(h[i]);
      assertTrue(slot >= 0 && slot < mphf.numSlots());
      assertFalse("slot taken twice, n=" + n, seen.get(slot));
      seen.set(slot);
    }
    if (n >= 100_000) {
      TestSupport.measure(String.format(Locale.ROOT,
          "mphf n=%d parts=%d pilot_bits_per_key=%.3f slots_per_key=%.4f build_ms=%d",
          n, mphf.numParts(), 8.0 * mphf.numBuckets() / n, (double) mphf.numSlots() / n, millis));
    }
    return mphf;
  }

  @Test
  public void tinySets() {
    for (int n = 0; n <= 40; n++) {
      for (long seed = 1; seed <= 20; seed++) {
        buildAndCheck(n, seed);
      }
    }
    Mphf empty = MphfBuilder.build(new long[0], 0);
    assertEquals(1, empty.numSlots());
    assertEquals(0, empty.slot(12345L));
  }

  @Test
  public void thousand() {
    for (long seed = 1; seed <= 50; seed++) {
      Mphf mphf = buildAndCheck(1000, seed);
      assertTrue(8.0 * mphf.numBuckets() / 1000 <= 3.0);
      assertTrue(mphf.numSlots() <= 1011);
    }
  }

  @Test
  public void aroundThePartThreshold() {
    for (int n : new int[] {MphfBuilder.KEYS_PER_PART - 1, 2 * MphfBuilder.KEYS_PER_PART - 1,
        2 * MphfBuilder.KEYS_PER_PART, 2 * MphfBuilder.KEYS_PER_PART + 1}) {
      buildAndCheck(n, 7);
    }
  }

  @Test
  public void million() {
    Mphf mphf = buildAndCheck(1_000_000, 42);
    assertTrue(mphf.numParts() > 1);
    assertTrue(8.0 * mphf.numBuckets() / 1e6 <= 3.0);
    assertTrue(mphf.numSlots() / 1e6 <= 1.011);
  }

  @Test
  public void tenMillion() {
    Mphf mphf = buildAndCheck(10_000_000, 43);
    assertTrue(8.0 * mphf.numBuckets() / 1e7 <= 3.0);
    assertTrue(mphf.numSlots() / 1e7 <= 1.011);
  }

  @Test
  public void duplicateHashesAreRejected() {
    long[] h = hashes(1000, 3);
    h[999] = h[17];
    assertNull(MphfBuilder.build(h, 1000));
    assertNull(MphfBuilder.build(new long[] {5, 5}, 2));
  }

  @Test
  public void skewedHashesAreRejectedNotLooped() {
    // all hashes in one bucket: distinct, but no usable distribution
    long[] h = new long[5000];
    for (int i = 0; i < h.length; i++) {
      h[i] = i;
    }
    assertNull(MphfBuilder.build(h, h.length));
  }

  @Test
  public void roundTrip() throws Exception {
    int n = 600_000;
    long[] h = hashes(n, 9);
    Mphf mphf = MphfBuilder.build(h, n);
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    mphf.writeTo(new DataOutputStream(bytes));
    assertEquals(12 + mphf.numBuckets(), bytes.size());
    Mphf copy = Mphf.readFrom(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    assertEquals(mphf.numSlots(), copy.numSlots());
    for (int i = 0; i < n; i++) {
      assertEquals(mphf.slot(h[i]), copy.slot(h[i]));
    }
  }

  @Test
  public void otherParameters() {
    long[] h = hashes(200_000, 11);
    for (double lambda : new double[] {2.0, 2.5, 3.0, 3.3}) {
      Mphf mphf = MphfBuilder.build(h, h.length, lambda, 0.99);
      assertNotNull("lambda " + lambda, mphf);
    }
  }
}
