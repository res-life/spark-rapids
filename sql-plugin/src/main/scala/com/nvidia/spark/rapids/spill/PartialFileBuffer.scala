/*
 * Copyright (c) 2026, NVIDIA CORPORATION.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.nvidia.spark.rapids.spill

import java.io.{FileOutputStream, IOException}
import java.nio.ByteBuffer
import java.nio.channels.{GatheringByteChannel, WritableByteChannel}
import java.util.{ArrayList, IdentityHashMap}

import ai.rapids.cudf.HostMemoryBuffer
import com.nvidia.spark.rapids.SegmentedHostOutputStream.OwnedBuffer

/** Storage owned by one partial-file handle. Reads/spills/close use the handle's locks. */
private[spill] sealed trait PartialFileBuffer extends AutoCloseable {
  def capacity: Long
  def setByte(offset: Long, value: Byte): Unit
  def setBytes(offset: Long, bytes: Array[Byte], start: Int, length: Int): Unit
  def getBytes(bytes: Array[Byte], start: Int, offset: Long, length: Int): Unit
  def writeTo(out: FileOutputStream, length: Long): Unit
  def transferTo(offset: Long, length: Long, target: WritableByteChannel): Long
}

private[spill] final class ContiguousPartialFileBuffer(val buffer: HostMemoryBuffer)
    extends PartialFileBuffer {
  override def capacity: Long = buffer.getLength
  override def setByte(offset: Long, value: Byte): Unit = buffer.setByte(offset, value)
  override def setBytes(offset: Long, bytes: Array[Byte], start: Int, length: Int): Unit =
    buffer.setBytes(offset, bytes, start, length)
  override def getBytes(bytes: Array[Byte], start: Int, offset: Long, length: Int): Unit =
    buffer.getBytes(bytes, start, offset, length)
  override def writeTo(out: FileOutputStream, length: Long): Unit = {
    val bytes = buffer.asByteBuffer()
    bytes.limit(Math.toIntExact(length))
    while (bytes.hasRemaining) {
      out.getChannel.write(bytes)
    }
  }
  override def transferTo(offset: Long, length: Long, target: WritableByteChannel): Long = {
    if (length <= 0) return 0L
    val toWrite = math.min(length, Int.MaxValue.toLong).toInt
    val bb = buffer.asByteBuffer(offset, toWrite)
    if (target.isInstanceOf[GatheringByteChannel]) {
      var total = 0L
      while (bb.hasRemaining) {
        val w = target.write(bb)
        if (w < 0) throw new IOException("Target channel closed during write")
        total += w
      }
      total
    } else {
      target.write(bb).toLong
    }
  }
  override def close(): Unit = buffer.close()
}

private[spill] final class OwnedRecordBuffer extends PartialFileBuffer {
  private final class Chunk(
      val start: Long,
      val buffer: HostMemoryBuffer,
      val bufOffset: Int,
      var length: Int)

  private val MAX_GATHER_BUFFERS = 64
  private val DEFAULT_TAIL_SIZE = 64 * 1024

  private val chunks = new ArrayList[Chunk]()
  private val ownedSlabs = new IdentityHashMap[HostMemoryBuffer, java.lang.Boolean]()
  private val ownedSlabList = new ArrayList[HostMemoryBuffer]()
  private var sharedTail: HostMemoryBuffer = null
  private var sharedTailPos: Int = 0
  private var size: Long = 0L
  private var allocatedBytes: Long = 0L

  override def capacity: Long = allocatedBytes

  private def appendChunk(buf: HostMemoryBuffer, bufOff: Int, len: Int): Unit = {
    if (len <= 0) return
    val n = chunks.size()
    if (n > 0) {
      val last = chunks.get(n - 1)
      if ((last.buffer eq buf) && last.bufOffset + last.length == bufOff) {
        last.length += len
        size += len
        return
      }
    }
    chunks.add(new Chunk(size, buf, bufOff, len))
    size += len
  }

  private def adoptOrDropSlabRef(buf: HostMemoryBuffer): Unit = {
    if (ownedSlabs.put(buf, java.lang.Boolean.TRUE) == null) {
      ownedSlabList.add(buf)
      allocatedBytes += buf.getLength
    } else {
      buf.close()
    }
  }

  def estimatedAddedCapacity(data: OwnedBuffer): Long = {
    val slices = data.peekSlices()
    var added = 0L
    var i = 0
    while (i < slices.size()) {
      val s = slices.get(i)
      if (s.isNative) {
        val hmb = s.hostBuffer()
        if (!ownedSlabs.containsKey(hmb)) {
          added += hmb.getLength
        }
      }
      i += 1
    }
    added
  }

  def append(data: OwnedBuffer): Unit = {
    val count = data.getCount
    if (count <= 0) {
      data.close()
      return
    }
    val slices = data.detachSlices()
    val numSlices = slices.size()
    var i = 0
    try {
      while (i < numSlices) {
        val s = slices.get(i)
        require(s.isNative, "OwnedRecordBuffer only adopts native host slices")
        val hmb = s.hostBuffer()
        adoptOrDropSlabRef(hmb)
        appendChunk(hmb, s.offset, s.length)
        i += 1
      }
    } catch {
      case t: Throwable =>
        while (i < numSlices) {
          val s = slices.get(i)
          if (s.isNative) {
            try {
              s.hostBuffer().close()
            } catch {
              case closeErr: Throwable => t.addSuppressed(closeErr)
            }
          }
          i += 1
        }
        throw t
    }
  }

  private def ensureSharedTailSpace(minBytes: Int): HostMemoryBuffer = {
    if (sharedTail == null || (sharedTail.getLength - sharedTailPos) < minBytes) {
      val allocSize = math.max(DEFAULT_TAIL_SIZE, minBytes)
      val buf = HostMemoryBuffer.allocate(allocSize, false)
      try {
        adoptOrDropSlabRef(buf)
      } catch {
        case t: Throwable =>
          buf.close()
          throw t
      }
      sharedTail = buf
      sharedTailPos = 0
    }
    sharedTail
  }

  override def setByte(offset: Long, value: Byte): Unit = {
    require(offset == size)
    val tail = ensureSharedTailSpace(1)
    tail.setByte(sharedTailPos, value)
    appendChunk(tail, sharedTailPos, 1)
    sharedTailPos += 1
  }

  override def setBytes(offset: Long, bytes: Array[Byte], start: Int, length: Int): Unit = {
    require(offset == size)
    var pos = start
    var rem = length
    while (rem > 0) {
      val tail = ensureSharedTailSpace(math.min(rem, DEFAULT_TAIL_SIZE))
      val avail = (tail.getLength - sharedTailPos).toInt
      val amount = math.min(rem, avail)
      tail.setBytes(sharedTailPos, bytes, pos, amount)
      appendChunk(tail, sharedTailPos, amount)
      sharedTailPos += amount
      pos += amount
      rem -= amount
    }
  }

  private def findChunkIndex(offset: Long): Int = {
    var low = 0
    var high = chunks.size() - 1
    while (low < high) {
      val mid = low + (high - low + 1) / 2
      if (chunks.get(mid).start <= offset) low = mid else high = mid - 1
    }
    low
  }

  override def getBytes(bytes: Array[Byte], start: Int, offset: Long, length: Int): Unit = {
    if (start < 0 || length < 0 || start > bytes.length - length ||
        offset < 0 || offset > size - length) {
      throw new IndexOutOfBoundsException()
    }
    if (length == 0) return
    var index = findChunkIndex(offset)
    var position = offset
    var destination = start
    var remaining = length
    while (remaining > 0) {
      val chunk = chunks.get(index)
      val inChunk = (position - chunk.start).toInt
      val count = math.min(remaining, chunk.length - inChunk)
      chunk.buffer.getBytes(bytes, destination, chunk.bufOffset + inChunk, count)
      position += count
      destination += count
      remaining -= count
      index += 1
    }
  }

  override def writeTo(out: FileOutputStream, length: Long): Unit = {
    require(length == size)
    transferTo(0L, length, out.getChannel)
  }

  override def transferTo(offset: Long, length: Long, target: WritableByteChannel): Long = {
    if (offset < 0 || length < 0 || offset > size - length) {
      throw new IndexOutOfBoundsException()
    }
    if (length == 0) return 0L
    var index = findChunkIndex(offset)
    var position = offset
    var remaining = length
    target match {
      case gathering: GatheringByteChannel =>
        val batch = new Array[ByteBuffer](MAX_GATHER_BUFFERS)
        var used = 0
        var totalWritten = 0L
        while (remaining > 0) {
          val chunk = chunks.get(index)
          val inChunk = (position - chunk.start).toInt
          val count = math.min(remaining, (chunk.length - inChunk).toLong).toInt
          batch(used) = chunk.buffer.asByteBuffer(chunk.bufOffset + inChunk, count)
          used += 1
          totalWritten += count
          position += count
          remaining -= count
          index += 1
          if (used == batch.length) {
            OwnedBuffer.writeBatch(gathering, batch, used)
            used = 0
          }
        }
        if (used > 0) {
          OwnedBuffer.writeBatch(gathering, batch, used)
        }
        totalWritten
      case _ =>
        val chunk = chunks.get(index)
        val inChunk = (position - chunk.start).toInt
        val count = math.min(remaining, (chunk.length - inChunk).toLong).toInt
        val bb = chunk.buffer.asByteBuffer(chunk.bufOffset + inChunk, count)
        target.write(bb).toLong
    }
  }

  override def close(): Unit = {
    var failure: Throwable = null
    try {
      ownedSlabList.forEach { buf =>
        try {
          buf.close()
        } catch {
          case t: Throwable => failure = SpillFramework.addFailure(failure, t)
        }
      }
    } finally {
      ownedSlabList.clear()
      ownedSlabs.clear()
      chunks.clear()
      sharedTail = null
      sharedTailPos = 0
      size = 0L
      allocatedBytes = 0L
    }
    if (failure != null) throw failure
  }
}
