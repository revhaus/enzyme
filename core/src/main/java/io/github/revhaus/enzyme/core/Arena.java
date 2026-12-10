/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;

/**
 * Write-once storage of the groups: a list of long[] chunks (never one huge array), addressed by a position
 * in 8-byte words: {@code chunk = position >>> shift}, {@code index = position & mask}. Positions fit in
 * 32 bits. Every chunk is allocated once at the exact number of words used in it.
 *
 * A unit (a group head with its first row, or a further row) never crosses a chunk boundary: when it does not
 * fit into the rest of a chunk, the writer leaves the rest unused and starts the next chunk. A sequential
 * reader finds that out without any marker: a unit start whose index equals the chunk's length continues at
 * the next chunk ({@link #nextUnit}).
 *
 * The rows of a group with a length word before every row (VALUE_VAR) lie in one chunk: such a group that does
 * not fit into the rest of a chunk starts the next one, and a relation with a group larger than the configured
 * chunk is built with chunks large enough for it ({@link #shift()} is per arena). Groups of rows of one size may
 * continue in the next chunk(s), row by row.
 */
public final class Arena {
  /** Default chunk: 2^22 words = 32 MiB. */
  public static final int DEFAULT_CHUNK_SHIFT = 22;
  public static final int MIN_CHUNK_SHIFT = 3;
  public static final int MAX_CHUNK_SHIFT = 27;
  /** Chunks of at least 2^17 words (1 MiB) leave room for the array header, see {@link Placer}. */
  static final int HEADER_SLACK_MIN_SHIFT = 17;
  /** Position 0 holds this word, so 0 can mean "no group". */
  static final long HEADER_WORD = 0x434F4D5041435431L;
  private static final int IO_BUFFER = 1 << 18;

  private final long[][] chunks;
  private final int shift;
  private final long mask;

  Arena(long[][] chunks, int shift) {
    this.chunks = chunks;
    this.shift = shift;
    this.mask = (1L << shift) - 1;
  }

  public long[][] chunks() {
    return chunks;
  }

  public int shift() {
    return shift;
  }

  /**
   * Words a chunk may hold (see {@link Placer}): a unit that would end behind this index starts the next
   * chunk at word 0.
   */
  public long usableWords() {
    return usableWords(shift);
  }

  static long usableWords(int shift) {
    return shift >= HEADER_SLACK_MIN_SHIFT ? (1L << shift) - 2 : 1L << shift;
  }

  public long word(long position) {
    return chunks[(int) (position >>> shift)][(int) (position & mask)];
  }

  /** The start of the unit at or after {@code position}: skips the unused tail of a chunk. */
  public long nextUnit(long position) {
    int chunk = (int) (position >>> shift);
    // a unit of no words (a row without bytes) can sit right behind the last chunk: there is nothing to skip
    if (chunk < chunks.length && (position & mask) == chunks[chunk].length) {
      return ((position >>> shift) + 1) << shift;
    }
    return position;
  }

  public long sizeInBytes() {
    long size = 16 + 8L * chunks.length;
    for (long[] chunk : chunks) {
      size += 16 + 8L * chunk.length;
    }
    return size;
  }

  /** Words in all chunks. */
  public long usedWords() {
    long words = 0;
    for (long[] chunk : chunks) {
      words += chunk.length;
    }
    return words;
  }

  public void writeTo(DataOutput out) throws IOException {
    out.writeInt(shift);
    out.writeInt(chunks.length);
    byte[] buffer = new byte[IO_BUFFER];
    for (long[] chunk : chunks) {
      out.writeInt(chunk.length);
      long done = 0;
      long total = 8L * chunk.length;
      while (done < total) {
        int step = (int) Math.min(buffer.length, total - done);
        Mem.copy(chunk, Mem.LONG_ARRAY_OFFSET + done, buffer, Mem.BYTE_ARRAY_OFFSET, step);
        out.write(buffer, 0, step);
        done += step;
      }
    }
  }

  /** Reads chunk by chunk, each chunk allocated at its final size and filled in place. */
  public static Arena readFrom(DataInput in) throws IOException {
    int shift = in.readInt();
    int numChunks = in.readInt();
    if (shift < MIN_CHUNK_SHIFT || shift > MAX_CHUNK_SHIFT || numChunks < 1
        || ((long) numChunks << shift) > (1L << 32)) {
      throw new IOException("corrupt arena header: shift=" + shift + " chunks=" + numChunks);
    }
    long[][] chunks = new long[numChunks][];
    byte[] buffer = new byte[IO_BUFFER];
    for (int c = 0; c < numChunks; c++) {
      int length = in.readInt();
      if (length < 0 || length > (1L << shift)) {
        throw new IOException("corrupt arena chunk length " + length);
      }
      long[] chunk = Alloc.longs(length, Alloc.ARENA_CHUNK);
      long done = 0;
      long total = 8L * length;
      while (done < total) {
        int step = (int) Math.min(buffer.length, total - done);
        in.readFully(buffer, 0, step);
        Mem.copy(buffer, Mem.BYTE_ARRAY_OFFSET, chunk, Mem.LONG_ARRAY_OFFSET + done, step);
        done += step;
      }
      chunks[c] = chunk;
    }
    if (chunks[0].length == 0 || chunks[0][0] != HEADER_WORD) {
      throw new IOException("corrupt arena: header word missing (written on a platform with another byte order?)");
    }
    return new Arena(chunks, shift);
  }

  /**
   * Assigns positions to units. The builder runs the same sequence of {@link #place} calls twice: once to
   * learn the chunk sizes, once (after {@link #allocate}) to write. Both runs yield the same positions.
   */
  static final class Placer {
    private final int shift;
    private final long chunkWords;
    /**
     * Words a chunk may hold. From 1 MiB chunks on, two words less than the addressable 2^shift, so that the
     * array with its 16-byte header is exactly 2^shift * 8 bytes: a chunk of exactly 2^shift words is a G1
     * humongous object that needs one region more than its payload.
     */
    private final long usableWords;
    private final long mask;
    private final long maxWords;
    private long cursor;
    private int[] used = new int[4];
    private int numChunks;

    Placer(int shift, long maxWords) {
      this.shift = shift;
      this.chunkWords = 1L << shift;
      this.usableWords = shift >= HEADER_SLACK_MIN_SHIFT ? chunkWords - 2 : chunkWords;
      this.mask = chunkWords - 1;
      // positions must fit in 32 bits, also for an empty unit placed at the very end
      this.maxWords = Math.min(maxWords, (1L << 32) - 1);
    }

    void reset() {
      cursor = 0;
    }

    /** Position of a unit of {@code words} contiguous words. */
    long place(long words) throws BuildFallbackException {
      if (words > usableWords) {
        throw new BuildFallbackException("unitTooLarge",
            "a group head or row of " + (words * 8) + " bytes does not fit into an arena chunk of "
                + (usableWords * 8) + " bytes");
      }
      long index = cursor & mask;
      if (index + words > usableWords) {
        cursor = (cursor | mask) + 1;
        index = 0;
      }
      long position = cursor;
      cursor += words;
      if (cursor > maxWords) {
        throw new BuildFallbackException("arenaTooLarge",
            "the arena would exceed " + (maxWords * 8) + " bytes of address space");
      }
      if (words > 0) {
        int chunk = (int) (position >>> shift);
        if (chunk >= used.length) {
          used = Arrays.copyOf(used, Math.max(chunk + 1, used.length * 2));
        }
        used[chunk] = (int) (index + words);
        numChunks = Math.max(numChunks, chunk + 1);
      }
      return position;
    }

    Arena allocate() {
      long[][] chunks = new long[numChunks][];
      for (int c = 0; c < numChunks; c++) {
        chunks[c] = Alloc.longs(used[c], Alloc.ARENA_CHUNK);
      }
      return new Arena(chunks, shift);
    }
  }
}
