/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

/**
 * key hash -> arena position of the only group that can hold the key, or 0 when the slot is empty or its
 * fingerprint differs. The caller compares the key bytes.
 */
public final class BytesIndex {
  private final long seed;
  private final Mphf mphf;
  private final long[] entries;

  BytesIndex(long seed, Mphf mphf, long[] entries) {
    this.seed = seed;
    this.mphf = mphf;
    this.entries = entries;
  }

  public long hash(Object base, long offset, int length) {
    return Hash64.hashBytes(base, offset, length, seed);
  }

  public long candidate(long hash) {
    long entry = EntryTable.get(entries, mphf.slot(hash));
    if ((entry >>> 32) != Hash64.fingerprint(hash)) {
      return 0;
    }
    return entry & 0xFFFFFFFFL;
  }

  Mphf mphf() {
    return mphf;
  }

  public long sizeInBytes() {
    return mphf.sizeInBytes() + EntryTable.sizeInBytes(entries);
  }
}
