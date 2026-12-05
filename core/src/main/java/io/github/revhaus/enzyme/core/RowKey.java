/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * How the long key of a group is recomputed from its stored row. Used in
 * perfect-hash mode instead of a stored key word: a lookup verifies its candidate group by reading the key
 * back from the first row of the group.
 *
 * The key is one or more fixed-width integral fields of the row, each a whole 8-byte word at a fixed word
 * index (the null-bit words of the row included), combined the way Spark packs integral join keys into a
 * long: {@code key = ext(f0); key = (key << width_i) | (ext(f_i) & mask(width_i))} for the further fields,
 * where {@code ext} sign-extends the low {@code bits} bits of the word (the column value). One 64-bit field is
 * the plain case: the key is the word itself.
 */
public final class RowKey {
  public static final int MAX_PARTS = 8;

  private final int[] word;
  private final int[] bits;
  private final int[] width;
  /** The word index when the key is one 64-bit field, else -1. */
  private final int plainWord;
  private final int maxWord;

  /**
   * @param word word index of each field inside the row, from the most significant key field
   * @param bits size of each column value: 8, 16, 32 or 64
   * @param width size of each field inside the key; 64 for the first one
   */
  public RowKey(int[] word, int[] bits, int[] width) {
    int n = word.length;
    if (n < 1 || n > MAX_PARTS || bits.length != n || width.length != n || width[0] != 64) {
      throw new IllegalArgumentException("row key with " + n + " parts");
    }
    int max = 0;
    for (int p = 0; p < n; p++) {
      boolean sized = bits[p] == 8 || bits[p] == 16 || bits[p] == 32 || bits[p] == 64;
      if (!sized || word[p] < 0 || (p > 0 && (width[p] < bits[p] || width[p] > 63))) {
        throw new IllegalArgumentException("row key part " + p + ": word " + word[p] + ", " + bits[p]
            + " bits in a field of " + width[p]);
      }
      max = Math.max(max, word[p]);
    }
    this.word = word.clone();
    this.bits = bits.clone();
    this.width = width.clone();
    this.plainWord = n == 1 && bits[0] == 64 ? word[0] : -1;
    this.maxWord = max;
  }

  /** The key is the 8-byte field at this word of the row; -1 when it has to be computed by {@link #read}. */
  public int plainWord() {
    return plainWord;
  }

  /** Rows must have at least this many words. */
  public int minRowWords() {
    return maxWord + 1;
  }

  /** The key of the row whose first word is {@code chunk[rowIndex]}. */
  public long read(long[] chunk, int rowIndex) {
    if (plainWord >= 0) {
      return chunk[rowIndex + plainWord];
    }
    long key = extend(chunk[rowIndex + word[0]], bits[0]);
    for (int p = 1; p < word.length; p++) {
      int w = width[p];
      key = (key << w) | (extend(chunk[rowIndex + word[p]], bits[p]) & ((1L << w) - 1));
    }
    return key;
  }

  private static long extend(long value, int bits) {
    int shift = 64 - bits;
    return (value << shift) >> shift;
  }

  void writeTo(DataOutput out) throws IOException {
    out.writeByte(word.length);
    for (int p = 0; p < word.length; p++) {
      out.writeInt(word[p]);
      out.writeByte(bits[p]);
      out.writeByte(width[p]);
    }
  }

  static RowKey readFrom(DataInput in, int parts) throws IOException {
    if (parts < 1 || parts > MAX_PARTS) {
      throw new IOException("corrupt row key: " + parts + " parts");
    }
    int[] word = new int[parts];
    int[] bits = new int[parts];
    int[] width = new int[parts];
    for (int p = 0; p < parts; p++) {
      word[p] = in.readInt();
      bits[p] = in.readByte();
      width[p] = in.readByte();
    }
    try {
      return new RowKey(word, bits, width);
    } catch (IllegalArgumentException e) {
      throw new IOException("corrupt row key: " + e.getMessage());
    }
  }

  @Override
  public String toString() {
    StringBuilder s = new StringBuilder("RowKey(");
    for (int p = 0; p < word.length; p++) {
      s.append(p == 0 ? "" : ",").append(bits[p]).append('@').append(word[p]).append('/').append(width[p]);
    }
    return s.append(')').toString();
  }
}
