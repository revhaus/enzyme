/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.util.ArrayList;

/**
 * Build-time store of the incoming records before they are grouped; dropped after the build.
 *
 * A record is {@code [key length u32 << 32 | row length u32] [key bytes, padded to 8] [row bytes, padded
 * to 8]} in a list of long[] chunks. Its address is {@code chunk index << 32 | word index}. Records can be
 * read back in insertion order, which is what a fallback to the stock relation replays.
 */
public final class StagingBuffer {
  /**
   * 4 MiB including the 16-byte array header: a chunk of exactly 2^19 words would need one more G1 region than
   * its payload (humongous objects occupy whole regions), i.e. +25% .. +100% heap for regions of 1 .. 4 MiB.
   */
  private static final int CHUNK_WORDS = (1 << 19) - 2;

  private final ArrayList<long[]> chunks = new ArrayList<>();
  private final ArrayList<Integer> usedWords = new ArrayList<>();
  private long[] current;
  private int currentUsed;
  private long records;
  private long bytes;

  public long records() {
    return records;
  }

  /** Heap bytes held by the buffer. */
  public long allocatedBytes() {
    return bytes;
  }

  public long append(Object keyBase, long keyOffset, int keyLength, Object rowBase, long rowOffset, int rowLength) {
    int keyWords = (int) Mem.words(keyLength);
    int rowWords = (int) Mem.words(rowLength);
    long words = 1L + keyWords + rowWords;
    if (current == null || currentUsed + words > current.length) {
      closeCurrent();
      if (words > Integer.MAX_VALUE - 16) {
        throw new IllegalArgumentException("record of " + words * 8 + " bytes");
      }
      current = Alloc.longs((int) Math.max(CHUNK_WORDS, words), Alloc.STAGING_CHUNK);
      currentUsed = 0;
      chunks.add(current);
      bytes += 16 + 8L * current.length;
    }
    int index = currentUsed;
    current[index] = ((long) keyLength << 32) | (rowLength & 0xFFFFFFFFL);
    long offset = Mem.LONG_ARRAY_OFFSET + 8L * (index + 1);
    if (keyLength > 0) {
      Mem.copy(keyBase, keyOffset, current, offset, keyLength);
    }
    if (rowLength > 0) {
      Mem.copy(rowBase, rowOffset, current, offset + 8L * keyWords, rowLength);
    }
    currentUsed += (int) words;
    records++;
    return ((long) (chunks.size() - 1) << 32) | index;
  }

  private void closeCurrent() {
    if (current != null) {
      usedWords.add(currentUsed);
      current = null;
    }
  }

  /** The array holding the record at {@code address}; offsets below are relative to it. */
  public long[] base(long address) {
    return chunks.get((int) (address >>> 32));
  }

  public int keyLength(long address) {
    return (int) (base(address)[(int) address] >>> 32);
  }

  public int rowLength(long address) {
    return (int) base(address)[(int) address];
  }

  public long keyOffset(long address) {
    return Mem.LONG_ARRAY_OFFSET + 8L * ((int) address + 1);
  }

  public long rowOffset(long address) {
    return keyOffset(address) + 8L * Mem.words(keyLength(address));
  }

  /** Address of the first record, or -1 when empty. */
  public long first() {
    return records == 0 ? -1 : 0;
  }

  /** Address of the record after {@code address} in insertion order, or -1. */
  public long next(long address) {
    int chunk = (int) (address >>> 32);
    int index = (int) address;
    long[] array = chunks.get(chunk);
    long meta = array[index];
    int end = index + 1 + (int) Mem.words((int) (meta >>> 32)) + (int) Mem.words((int) meta);
    int used = chunk == chunks.size() - 1 && current != null ? currentUsed : usedWords.get(chunk);
    if (end < used) {
      return ((long) chunk << 32) | end;
    }
    return chunk + 1 < chunks.size() ? ((long) (chunk + 1) << 32) : -1;
  }
}
