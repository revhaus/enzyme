/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.util.concurrent.ConcurrentHashMap

import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.codegen.{CodeAndComment, CodeGenerator, GeneratedClass}
import org.apache.spark.sql.enzyme.OutcomeCounters
import org.apache.spark.unsafe.Platform

import io.github.revhaus.enzyme.core.Mem

/**
 * Rebuilds the `UnsafeRow` bytes of one stored row from its v2 record ([[V2Format]]) and its key.
 *
 * A decoder has no state of its own: one instance serves every read-only copy of a relation, each with its
 * own output buffer.
 */
abstract class V2Decoder {
  /**
   * @param chunk the arena chunk that holds the record
   * @param rec offset of the record inside `chunk` (an `Unsafe` offset, array header included)
   * @param key the long key of the row (relations indexed by a long)
   * @param keyBase,keyOff where the stored key bytes of the row are (bytes relations): the first field of
   *                       the key row, its null-bit words are not stored
   * @param out receives the row: null-bit words, one 8-byte slot per column, variable-length parts; at least
   *            `maxRowBytes` of the format and one word more (an empty variable-length key part zeroes a
   *            word at its place instead of testing for "empty")
   * @return the size of the row in bytes
   */
  def decode(chunk: Array[Long], rec: Long, key: Long, keyBase: AnyRef, keyOff: Long, out: Array[Long]): Int
}

/**
 * The decoder without generated code: a loop over the column descriptions. 2-3 times slower than the
 * generated one; used by tests, when
 * `spark.enzyme.broadcast.values.v2.codegen` is false, and when generating or compiling the code fails.
 */
private[joins] final class InterpretedV2Decoder(format: V2Format) extends V2Decoder {
  private[this] val n = format.numFields
  private[this] val kinds = format.kinds
  private[this] val a = format.a
  private[this] val b = format.b
  private[this] val nullBit = format.nullBit
  private[this] val offset = format.offset
  private[this] val base = format.base
  private[this] val bitsetWords = format.bitsetBytes >>> 3
  private[this] val fixedBytes = format.fixedBytes
  private[this] val keyBitsetBytes = format.keyBitsetBytes

  private def mask(bits: Int): Long = if (bits >= 64) -1L else (1L << bits) - 1

  /** `width` bytes at byte `o` of the record, read as whole words of the record only. */
  private def read(chunk: Array[Long], rec: Long, o: Int, width: Int): Long = {
    if (width == 0) {
      0L
    } else {
      val word = rec + ((o >> 3) << 3)
      val at = (o & 7) << 3
      var v = Platform.getLong(chunk, word) >>> at
      if (at + 8 * width > 64) v |= Platform.getLong(chunk, word + 8) << (64 - at)
      v & mask(8 * width)
    }
  }

  override def decode(
      chunk: Array[Long], rec: Long, key: Long, keyBase: AnyRef, keyOff: Long, out: Array[Long]): Int = {
    var w = 0
    while (w < bitsetWords) {
      out(w) = 0L
      w += 1
    }
    var cursor = fixedBytes
    var f = 0
    while (f < n) {
      val kind = kinds(f).toInt
      if (kind >= V2Kind.For) {
        val bit = nullBit(f)
        if (bit >= 0 && ((Platform.getLong(chunk, rec + ((bit >> 6) << 3)) >>> (bit & 63)) & 1L) != 0) {
          out(f >> 6) |= 1L << (f & 63)
          out(bitsetWords + f) = 0L
        } else if (kind == V2Kind.For) {
          out(bitsetWords + f) = (read(chunk, rec, offset(f), a(f)) + base(f)) & mask(b(f))
        } else {
          out(bitsetWords + f) = read(chunk, rec, offset(f), if (kind == V2Kind.Raw4) 4 else 8)
        }
      } else if (kind == V2Kind.KeyLong) {
        out(bitsetWords + f) = (key >>> a(f)) & mask(b(f))
      } else {
        val keyWord = Platform.getLong(keyBase, keyOff + 8L * a(f))
        if (kind == V2Kind.KeyFixed) {
          out(bitsetWords + f) = keyWord
        } else {
          val length = keyWord.toInt
          val padded = (length + 7) & ~7
          // No test for an empty part (see the generated code): the last word of the padded bytes is zeroed, for
          // an empty part the spare word at the cursor; and at least one byte is copied (Unsafe.copyMemory
          // returns early for none), for an empty part from the key's first field onto that zeroed word.
          val empty = (length - 1) >> 31
          out((cursor + padded - 8 + ((empty & 1) << 3)) >> 3) = 0L
          val from = ((keyOff + (keyWord >>> 32) - keyBitsetBytes) & ~empty.toLong) | (keyOff & empty.toLong)
          Mem.copy(keyBase, from, out, Platform.LONG_ARRAY_OFFSET + cursor, length | (empty & 1))
          out(bitsetWords + f) = (cursor.toLong << 32) | length
          cursor += padded
        }
      }
      f += 1
    }
    cursor
  }
}

/**
 * Decoders generated per format signature and compiled with Janino through Spark's `CodeGenerator` (the
 * compiler and class cache every executor already uses for its queries). The generated class is straight-line
 * code for the columns of one format; the frames of reference are data of the instance, so relations that
 * differ only in them share the class. Classes are cached per JVM by signature.
 */
private[joins] object V2Decoders extends Logging {
  private val MaxCached = 512
  private val classes = new ConcurrentHashMap[String, GeneratedClass]()
  private val Out = "org.apache.spark.unsafe.Platform.LONG_ARRAY_OFFSET"
  private val P = "org.apache.spark.unsafe.Platform"
  private val MemClass = "io.github.revhaus.enzyme.core.Mem"

  /** Tests only: the generated source is replaced by text that does not compile. */
  @volatile private[joins] var breakCodegenForTests = false

  /** Counts for tests and the metrics source: `generated` (compiled now), `cached`, `interpreted`, `failed`. */
  val stats = new OutcomeCounters

  /**
   * @param codegen false: always the interpreted decoder
   */
  def create(format: V2Format, codegen: Boolean): V2Decoder = {
    if (!codegen) {
      stats.count("interpreted")
      return new InterpretedV2Decoder(format)
    }
    try {
      // not `format.signature`: that would keep the string on the format, which the relation ships and whose
      // size is counted without it; every reader resolves its decoder, also on the driver
      val signature = format.signatureText
      var clazz = if (breakCodegenForTests) null else classes.get(signature)
      if (clazz == null) {
        val code = if (breakCodegenForTests) "this is not Java" else source(format)
        val (compiled, _) = CodeGenerator.compile(new CodeAndComment(code, Map.empty))
        if (classes.size() >= MaxCached) classes.clear()
        classes.put(signature, compiled)
        clazz = compiled
        stats.count("generated")
      } else {
        stats.count("cached")
      }
      clazz.generate(Array[Any](format.base.clone())).asInstanceOf[V2Decoder]
    } catch {
      case NonFatal(e) =>
        stats.count("failed")
        logWarning(s"compact hashed relations: the generated v2 row decoder could not be compiled for $format; " +
          "using the interpreted decoder, which is slower", e)
        new InterpretedV2Decoder(format)
    }
  }

  private def hex(v: Long): String = "0x" + java.lang.Long.toHexString(v) + "L"

  private def mask(bits: Int): Long = if (bits >= 64) -1L else (1L << bits) - 1

  /** The Java source of the decoder class of a format. */
  def source(format: V2Format): String = {
    val n = format.numFields
    val bitsetWords = format.bitsetBytes >>> 3
    val words = format.recordWords

    /** An expression for `width` bytes at byte `o` of the record; every read stays inside the record. */
    def read(o: Int, width: Int): String = {
      if (width == 8 && (o & 7) == 0) {
        s"$P.getLong(chunk, rec + ${o}L)"
      } else if (o + 8 <= 8 * words) {
        val m = if (width == 8) "" else s" & ${hex(mask(8 * width))}"
        s"($P.getLong(chunk, rec + ${o}L)$m)"
      } else {
        // the last bytes of the record: the field lies inside the last word
        val last = 8 * (words - 1)
        s"(($P.getLong(chunk, rec + ${last}L) >>> ${8 * (o - last)}) & ${hex(mask(8 * width))})"
      }
    }

    def field(f: Int): String = {
      val slot = s"$Out + ${8L * (bitsetWords + f)}L"
      val kind = format.kinds(f).toInt
      val a = format.a(f)
      val b = format.b(f)
      kind match {
        case V2Kind.KeyLong =>
          val m = if (b >= 64) "" else s" & ${hex(mask(b))}"
          s"    $P.putLong(out, $slot, (key >>> $a)$m);\n"
        case V2Kind.KeyFixed =>
          s"    $P.putLong(out, $slot, $P.getLong(keyBase, keyOff + ${8L * a}L));\n"
        case V2Kind.KeyVar =>
          s"""    {
             |      long kw = $P.getLong(keyBase, keyOff + ${8L * a}L);
             |      int len = (int) kw;
             |      int pad = (len + 7) & ~7;
             |      long empty = (long) ((len - 1) >> 31);
             |      $P.putLong(out, $Out + cursor + pad - 8 + ((empty & 1L) << 3), 0L);
             |      long from = ((keyOff + (kw >>> 32) - ${format.keyBitsetBytes}L) & ~empty) | (keyOff & empty);
             |      $MemClass.copy(keyBase, from, out, $Out + cursor, len | (int) (empty & 1L));
             |      $P.putLong(out, $slot, ((long) cursor << 32) | (long) len);
             |      cursor += pad;
             |    }
             |""".stripMargin
        case _ =>
          val value = kind match {
            case V2Kind.For =>
              val raw = if (a == 0) s"base[$f]" else s"(${read(format.offset(f), a)} + base[$f])"
              if (b >= 64) raw else s"($raw & ${hex(mask(b))})"
            case V2Kind.Raw4 => read(format.offset(f), 4)
            case _ => read(format.offset(f), 8)
          }
          val bit = format.nullBit(f)
          if (bit < 0) {
            s"    $P.putLong(out, $slot, $value);\n"
          } else {
            s"""    {
               |      long z = (nb${bit >> 6} >>> ${bit & 63}) & 1L;
               |      nulls |= z << ${f & 63};
               |      $P.putLong(out, $slot, $value & (z - 1L));
               |    }
               |""".stripMargin
          }
      }
    }

    // one method per null-bit word of the row (64 columns): methods stay small enough for the JIT
    val groups = (0 until n).grouped(64).toSeq
    def body(group: Seq[Int], g: Int): String = {
      val bitmapWords = group.filter(f => format.stored(f) && format.nullBit(f) >= 0)
        .map(f => format.nullBit(f) >> 6).distinct
      val loads = bitmapWords.map(w => s"    final long nb$w = $P.getLong(chunk, rec + ${8L * w}L);\n").mkString
      s"    long nulls = 0L;\n$loads${group.map(field).mkString}    $P.putLong(out, $Out + ${8L * g}L, nulls);\n"
    }
    val args = "long[] chunk, long rec, long key, Object keyBase, long keyOff, long[] out"
    val methods =
      if (groups.length <= 1) {
        s"""  public int decode($args) {
           |    final long[] base = this.base;
           |    int cursor = ${format.fixedBytes};
           |${groups.headOption.map(body(_, 0)).getOrElse("")}    return cursor;
           |  }
           |""".stripMargin
      } else {
        val parts = groups.zipWithIndex.map { case (group, g) =>
          s"""  private int part$g($args, int cursor, long[] base) {
             |${body(group, g)}    return cursor;
             |  }
             |""".stripMargin
        }.mkString
        val calls = groups.indices
          .map(g => s"    cursor = part$g(chunk, rec, key, keyBase, keyOff, out, cursor, base);\n").mkString
        s"""$parts
           |  public int decode($args) {
           |    int cursor = ${format.fixedBytes};
           |$calls    return cursor;
           |  }
           |""".stripMargin
      }
    s"""public java.lang.Object generate(Object[] references) {
       |  return new GeneratedV2Decoder(references);
       |}
       |
       |/* ${format.signatureText} */
       |final class GeneratedV2Decoder extends org.apache.spark.sql.execution.joins.V2Decoder {
       |  private final long[] base;
       |
       |  public GeneratedV2Decoder(Object[] references) {
       |    this.base = (long[]) references[0];
       |  }
       |
       |$methods}
       |""".stripMargin
  }
}
