/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Query side of the perfect hash (PtrHash-style: partitioned, one 8-bit pilot per bucket).
 *
 * A key hash selects a part and a bucket in it (two multiply-high reductions, no memory access), the
 * bucket's pilot is read (the only memory access), and the pilot together with the hash gives the slot inside
 * the part. Slots are not remapped to [0, n): the table has about 1% more slots than keys and the free ones
 * simply stay empty in the entry table.
 */
public final class Mphf {
  static final long C = 0x517CC1B727220A95L;
  static final long PILOT_C = 0x9E3779B97F4A7C15L;

  private final int numParts;
  private final int slotsPerPart;
  private final int bucketsPerPart;
  private final byte[] pilots;

  Mphf(int numParts, int slotsPerPart, int bucketsPerPart, byte[] pilots) {
    this.numParts = numParts;
    this.slotsPerPart = slotsPerPart;
    this.bucketsPerPart = bucketsPerPart;
    this.pilots = pilots;
  }

  /** Total number of slots; {@link #slot} returns values in [0, numSlots). */
  public int numSlots() {
    return numParts * slotsPerPart;
  }

  public int numBuckets() {
    return pilots.length;
  }

  public int numParts() {
    return numParts;
  }

  static int part(long hash, int numParts) {
    return (int) Mem.mulHiU(hash, numParts);
  }

  static int bucketInPart(long hash, int numParts, int bucketsPerPart) {
    return (int) Mem.mulHiU(hash * numParts, bucketsPerPart);
  }

  static int slotInPart(long hash, int pilot, int slotsPerPart) {
    return (int) Mem.mulHiU((hash ^ (pilot * PILOT_C)) * C, slotsPerPart);
  }

  /** The slot of a key hash. For a hash that was not in the build set the result is an arbitrary slot. */
  public int slot(long hash) {
    int part = part(hash, numParts);
    int bucket = part * bucketsPerPart + bucketInPart(hash, numParts, bucketsPerPart);
    return part * slotsPerPart + slotInPart(hash, pilots[bucket] & 0xFF, slotsPerPart);
  }

  public long sizeInBytes() {
    return 16 + pilots.length + 32;
  }

  public void writeTo(DataOutput out) throws IOException {
    out.writeInt(numParts);
    out.writeInt(slotsPerPart);
    out.writeInt(bucketsPerPart);
    out.write(pilots);
  }

  public static Mphf readFrom(DataInput in) throws IOException {
    int numParts = in.readInt();
    int slotsPerPart = in.readInt();
    int bucketsPerPart = in.readInt();
    if (numParts <= 0 || slotsPerPart <= 0 || bucketsPerPart <= 0
        || (long) numParts * slotsPerPart > Integer.MAX_VALUE
        || (long) numParts * bucketsPerPart > Integer.MAX_VALUE) {
      throw new IOException("corrupt perfect hash header");
    }
    byte[] pilots = Alloc.bytes(numParts * bucketsPerPart, Alloc.PILOTS);
    in.readFully(pilots);
    return new Mphf(numParts, slotsPerPart, bucketsPerPart, pilots);
  }
}
