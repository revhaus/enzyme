/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.util.Arrays;

/**
 * An arena that is written while its size is not known yet: the build appends every incoming row to it, in
 * arrival order. Positions follow the rule of {@link Arena}: a unit
 * that does not fit into the rest of a chunk starts the next chunk.
 *
 * Chunks are allocated when the cursor reaches them. The first chunk starts small and doubles, so a build
 * side of a few rows costs a few hundred bytes; later chunks are allocated whole. A chunk that is left with
 * unused words at its end is cut to the words used (one copy of that chunk), because readers recognise the
 * end of a chunk by its length. When all units have one size ({@code unitWords > 0}) a chunk is allocated
 * with exactly the words its units fill, and no copy is needed.
 *
 * With {@code exact} sizes (from a dry run of the same sequence of {@link #place} calls) every chunk is
 * allocated once at its final length. A dry instance allocates nothing and only computes positions and
 * chunk sizes.
 */
final class RawArena {
  private static final int FIRST_WORDS = 128;

  final int shift;
  final long mask;
  /** Words a chunk may hold, see {@link Arena.Placer}. */
  final long usable;
  private final long maxWords;
  private int unitWords;
  private final boolean dry;
  private final int[] exact;
  long[][] chunks = new long[4][];
  int[] used = new int[4];
  int numChunks;
  private long cursor;

  /**
   * @param unitWords the size of every unit when all have the same size (chunk capacities are then exact),
   *     else 0
   * @param dry compute positions only
   * @param exact final length of every chunk, or null
   */
  RawArena(int shift, long maxWords, int unitWords, boolean dry, int[] exact) throws BuildFallbackException {
    this.shift = shift;
    this.mask = (1L << shift) - 1;
    long chunkWords = 1L << shift;
    this.usable = shift >= Arena.HEADER_SLACK_MIN_SHIFT ? chunkWords - 2 : chunkWords;
    // positions must fit in 32 bits, also for an empty unit placed at the very end
    this.maxWords = Math.min(maxWords, (1L << 32) - 1);
    this.unitWords = unitWords;
    this.dry = dry;
    this.exact = exact;
    long header = place(1);
    if (!dry) {
      chunks[0][(int) header] = Arena.HEADER_WORD;
    }
  }

  /** Declares that every unit will have this size (0: sizes differ). Before the first unit is placed. */
  void unitWords(int words) {
    this.unitWords = words;
  }

  /** Words a unit may have. */
  static long usableWords(int shift) {
    long chunkWords = 1L << shift;
    return shift >= Arena.HEADER_SLACK_MIN_SHIFT ? chunkWords - 2 : chunkWords;
  }

  boolean isDry() {
    return dry;
  }

  /**
   * Starts a group of {@code words} words in all: when it fits into a chunk but not into the rest of the
   * current one, the rest is left unused and the group starts the next chunk.
   *
   * @return whether the group fits into one chunk
   */
  boolean startGroup(long words) {
    if (words > usable) {
      return false;
    }
    long index = cursor & mask;
    if (index != 0 && index + words > usable) {
      if (!dry) {
        close((int) (cursor >>> shift));
      }
      cursor = (cursor | mask) + 1;
    }
    return true;
  }

  /** Position of a unit of {@code words} contiguous words; its chunk is allocated and large enough. */
  long place(long words) throws BuildFallbackException {
    if (words > usable) {
      throw new BuildFallbackException("unitTooLarge",
          "a group head or row of " + (words * 8) + " bytes does not fit into an arena chunk of "
              + (usable * 8) + " bytes");
    }
    long next = cursor;
    long index = next & mask;
    if (index + words > usable) {
      next = (next | mask) + 1;
      index = 0;
    }
    if (next + words > maxWords) {
      throw new BuildFallbackException("arenaTooLarge",
          "the arena would exceed " + (maxWords * 8) + " bytes of address space");
    }
    if (next != cursor && !dry) {
      close((int) (cursor >>> shift));
    }
    long position = next;
    cursor = next + words;
    if (words > 0) {
      int chunk = (int) (position >>> shift);
      int end = (int) (index + words);
      if (chunk >= used.length) {
        int length = Math.max(chunk + 1, used.length * 2);
        used = Arrays.copyOf(used, length);
        chunks = Arrays.copyOf(chunks, length);
      }
      used[chunk] = end;
      numChunks = Math.max(numChunks, chunk + 1);
      if (!dry) {
        ensure(chunk, end);
      }
    }
    return position;
  }

  private int capacity(int chunk) {
    if (exact != null) {
      return exact[chunk];
    }
    if (unitWords > 0) {
      long first = chunk == 0 ? 1 : 0;
      return (int) (first + (usable - first) / unitWords * unitWords);
    }
    return (int) usable;
  }

  private void ensure(int chunk, int end) {
    long[] array = chunks[chunk];
    if (array == null) {
      int capacity = capacity(chunk);
      int length = chunk == 0 && exact == null ? Math.min(capacity, FIRST_WORDS) : capacity;
      chunks[chunk] = Alloc.longs(Math.max(length, end), Alloc.ARENA_CHUNK);
    } else if (array.length < end) {
      int capacity = capacity(chunk);
      chunks[chunk] = Alloc.copyOf(array, Math.max(end, (int) Math.min(capacity, 2L * array.length)), Alloc.ARENA_CHUNK);
    }
  }

  /** Cuts a chunk nothing more is written to down to the words used. */
  private void close(int chunk) {
    if (chunk < numChunks && chunks[chunk] != null && chunks[chunk].length != used[chunk]) {
      chunks[chunk] = Alloc.copyOf(chunks[chunk], used[chunk], Alloc.ARENA_CHUNK);
    }
  }

  /**
   * Cuts the chunk that is being filled down to the words used. The build does it before it allocates
   * anything else: the copy then happens while little else is alive, and the unused part of the last chunk
   * (up to a whole chunk) is not held through the rest of the build.
   */
  void trim() {
    if (numChunks > 0) {
      close(numChunks - 1);
    }
  }

  /** Words written so far, over all chunks. */
  long usedWords() {
    long words = 0;
    for (int c = 0; c < numChunks; c++) {
      words += used[c];
    }
    return words;
  }

  /** The chunk sizes of a dry run, for the {@code exact} argument. */
  int[] usedPerChunk() {
    return Arrays.copyOf(used, numChunks);
  }

  /** The finished arena: every chunk at exactly its used length. */
  Arena toArena() {
    long[][] result = new long[numChunks][];
    for (int c = 0; c < numChunks; c++) {
      close(c);
      result[c] = chunks[c] == null ? Alloc.longs(used[c], Alloc.ARENA_CHUNK) : chunks[c];
    }
    return new Arena(result, shift);
  }

  /** Heap bytes of the chunks that are allocated now. */
  long allocatedBytes() {
    long bytes = 0;
    for (int c = 0; c < numChunks; c++) {
      if (chunks[c] != null) {
        bytes += 16 + 8L * chunks[c].length;
      }
    }
    return bytes;
  }
}
