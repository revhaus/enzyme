/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Field;
import java.nio.ByteOrder;
import sun.misc.Unsafe;

/**
 * Raw memory access addressed as (base object, offset), the same convention as Spark's Platform, so that
 * arena chunks can be handed to UnsafeRow.pointTo without copies while this module has no Spark dependency.
 */
public final class Mem {
  private static final Unsafe U;
  public static final long LONG_ARRAY_OFFSET;
  public static final long INT_ARRAY_OFFSET;
  public static final long BYTE_ARRAY_OFFSET;
  /** All formats of this module are native-order; only little-endian platforms are supported. */
  public static final boolean LITTLE_ENDIAN = ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN;

  static {
    try {
      Field f = Unsafe.class.getDeclaredField("theUnsafe");
      f.setAccessible(true);
      U = (Unsafe) f.get(null);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
    LONG_ARRAY_OFFSET = U.arrayBaseOffset(long[].class);
    INT_ARRAY_OFFSET = U.arrayBaseOffset(int[].class);
    BYTE_ARRAY_OFFSET = U.arrayBaseOffset(byte[].class);
  }

  /**
   * {@code Math.unsignedMultiplyHigh} (JDK 18+, one {@code umulh} / {@code mulx} instruction), or null on
   * JDK 17. The module is compiled for Java 17, so the method is looked up once at class initialization; a
   * static final method handle is a constant for the JIT, and the null test below folds away.
   */
  private static final MethodHandle UNSIGNED_MULTIPLY_HIGH = findUnsignedMultiplyHigh();

  private static MethodHandle findUnsignedMultiplyHigh() {
    if ("false".equals(System.getProperty("enzyme.unsignedMultiplyHigh"))) {
      return null;
    }
    try {
      return MethodHandles.publicLookup().findStatic(Math.class, "unsignedMultiplyHigh",
          MethodType.methodType(long.class, long.class, long.class));
    } catch (ReflectiveOperationException | RuntimeException e) {
      return null;
    }
  }

  /** True when {@link #mulHiU} uses {@code Math.unsignedMultiplyHigh}. */
  public static boolean usesUnsignedMultiplyHigh() {
    return UNSIGNED_MULTIPLY_HIGH != null;
  }

  private Mem() {}

  public static long getLong(Object base, long offset) {
    return U.getLong(base, offset);
  }

  public static void putLong(Object base, long offset, long value) {
    U.putLong(base, offset, value);
  }

  public static byte getByte(Object base, long offset) {
    return U.getByte(base, offset);
  }

  public static void copy(Object src, long srcOffset, Object dst, long dstOffset, long bytes) {
    U.copyMemory(src, srcOffset, dst, dstOffset, bytes);
  }

  /** Byte-wise equality of two ranges. */
  public static boolean equalBytes(Object a, long aOffset, Object b, long bOffset, int length) {
    int i = 0;
    for (; i <= length - 8; i += 8) {
      if (U.getLong(a, aOffset + i) != U.getLong(b, bOffset + i)) {
        return false;
      }
    }
    for (; i < length; i++) {
      if (U.getByte(a, aOffset + i) != U.getByte(b, bOffset + i)) {
        return false;
      }
    }
    return true;
  }

  /** Number of 8-byte words that hold {@code bytes} bytes. */
  public static long words(long bytes) {
    return (bytes + 7) >>> 3;
  }

  /** High 64 bits of the unsigned product of {@code a} and a non-negative {@code n}. */
  public static long mulHiU(long a, long n) {
    if (UNSIGNED_MULTIPLY_HIGH != null) {
      try {
        return (long) UNSIGNED_MULTIPLY_HIGH.invokeExact(a, n);
      } catch (Throwable t) {
        throw new AssertionError(t);
      }
    }
    return mulHiUPortable(a, n);
  }

  /** The Java 17 form: signed multiply-high plus a correction for a negative {@code a}. */
  static long mulHiUPortable(long a, long n) {
    return Math.multiplyHigh(a, n) + ((a >> 63) & n);
  }
}
