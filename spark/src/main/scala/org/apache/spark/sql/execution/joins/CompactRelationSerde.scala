/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.{DataInput, DataOutput, IOException}

import io.github.revhaus.enzyme.core.{CompactIndex, FormatHeader}

/**
 * The state of a compact relation; what both relation classes hold and serialize.
 *
 * @param keyEncoding how the bytes relation feeds its key to the index (always NativeKey in the long relation)
 * @param v2Codegen v2 rows are decoded by generated code (`spark.enzyme.broadcast.values.v2.codegen`)
 */
private[joins] final case class CompactRelationState(
    numFields: Int,
    numKeyFields: Int,
    layout: ValueLayout,
    index: CompactIndex,
    keyEncoding: Byte = CompactRelationState.NativeKey,
    v2Codegen: Boolean = true) {

  /** The v2 format of the stored rows, or null. */
  def v2: V2Format = layout match {
    case ValueLayout.EncodedRows(format) => format
    case _ => null
  }

  /** The decoder of the stored rows (one per deserialized relation, shared by its copies), or null. */
  lazy val v2Decoder: V2Decoder = if (v2 == null) null else V2Decoders.create(v2, v2Codegen)

  /** A reader for one read-only copy. */
  def newReader(): RowReader = new RowReader(index, numFields, v2, () => v2Decoder)
}

private[joins] object CompactRelationState {
  /** Long relation: the long key. Bytes relation: the bytes of the key row. */
  val NativeKey: Byte = 0
  /** Bytes relation: the key row has one 8-byte field (timestamp, decimal up to 18 digits); indexed as a long. */
  val LongField: Byte = 1
  /** Bytes relation: the key row has one 4-byte field (date); indexed as its sign-extended value. */
  val IntField: Byte = 2
}

/**
 * The one implementation of write/read behind `Externalizable` and `KryoSerializable` of both relations
 * (`ObjectOutput` is a `DataOutput`; Kryo streams are wrapped in `KryoDataOutput`/`KryoDataInput`).
 */
private[joins] object CompactRelationSerde {
  val KIND_LONG: Byte = 1
  val KIND_BYTES: Byte = 2

  def write(out: DataOutput, kind: Byte, state: CompactRelationState): Unit = {
    out.writeByte(kind)
    out.writeInt(state.numFields)
    out.writeInt(state.numKeyFields)
    out.writeByte(state.keyEncoding)
    out.writeBoolean(state.v2Codegen)
    ValueLayout.write(state.layout, out)
    state.index.writeTo(out)
  }

  /** Heap exhaustion fails the task, not the executor (`CompactMemory`). */
  def read(in: DataInput, kind: Byte): CompactRelationState = CompactMemory.guard(readState(in, kind))

  private def readState(in: DataInput, kind: Byte): CompactRelationState = {
    val found = in.readByte()
    if (found != kind) {
      throw new IOException(s"compact relation kind $found where $kind was expected")
    }
    val numFields = in.readInt()
    val numKeyFields = in.readInt()
    val keyEncoding = in.readByte()
    if (keyEncoding < CompactRelationState.NativeKey || keyEncoding > CompactRelationState.IntField) {
      throw new IOException(s"unknown key encoding $keyEncoding")
    }
    val v2Codegen = in.readBoolean()
    val layout = ValueLayout.read(in)
    val index = CompactIndex.readFrom(in)
    val encoded = index.header().valueMode == FormatHeader.VALUE_ENCODED
    if (encoded != layout.isInstanceOf[ValueLayout.EncodedRows]) {
      throw new IOException("corrupt compact relation: the value layout does not match the arena")
    }
    CompactRelationState(numFields, numKeyFields, layout, index, keyEncoding, v2Codegen)
  }
}
