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

import java.io.FileOutputStream
import java.nio.ByteBuffer
import java.nio.channels.{GatheringByteChannel, WritableByteChannel}
import java.util.{ArrayList, IdentityHashMap, Objects}

import ai.rapids.cudf.HostMemoryBuffer
import com.nvidia.spark.rapids.SegmentedHostOutputStream.OwnedBuffer

/** Storage owned by one partial-file handle. Reads/spills/close use the handle's locks. */
private[spill] sealed trait PartialFileBuffer extends AutoCloseable {
  def capacity: Long
  def setByte(offset: Long, value: Byte): Unit
  def setBytes(offset: Long, bytes: Array[Byte], start: Int, length: Int): Unit
  def getBytes(bytes: Array[Byte], start: Int, offset: Long, length: Int): Unit
  def writeTo(out: FileOutputStream, length: Long): Unit
  /**
   * Perform a single non-blocking write attempt to `target` for up to `length` bytes starting at
   * `offset`. Callers targeting blocking channels (e.g. FileChannel) should loop while remaining
   * bytes exist; non-blocking channels (e.g. Netty SocketChannel) rely on returning 0 when not
   * writable.
   */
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
    target.write(bb).toLong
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
    if (ownedSlabs.containsKey(buf)) {
      buf.close()
    } else {
      try {
        ownedSlabList.add(buf)
        try {
          ownedSlabs.put(buf, java.lang.Boolean.TRUE)
        } catch {
          case t: Throwable =>
            ownedSlabList.remove(ownedSlabList.size() - 1)
            throw t
        }
        allocatedBytes += buf.getLength
      } catch {
        case t: Throwable =>
          try {
            buf.close()
          } catch {
            case closeErr: Throwable => t.addSuppressed(closeErr)
          }
          throw t
      }
    }
  }

  def estimatedAddedCapacityForWrite(length: Int): Long = {
    if (length <= 0) {
      0L
    } else if (sharedTail == null) {
      math.max(DEFAULT_TAIL_SIZE, length).toLong
    } else {
      val avail = sharedTail.getLength - sharedTailPos
      if (avail >= length) {
        0L
      } else {
        math.max(DEFAULT_TAIL_SIZE.toLong, length - avail)
      }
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
        // Advance before handing refCount to adoptOrDropSlabRef so the catch block never
        // double-closes an already adopted or dropped slice.
        i += 1
        adoptOrDropSlabRef(hmb)
        appendChunk(hmb, s.offset, s.length)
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
      adoptOrDropSlabRef(buf)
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
    Objects.requireNonNull(bytes, "bytes")
    if (start < 0 || length < 0 || start > bytes.length - length) {
      throw new IndexOutOfBoundsException()
    }
    if (length == 0) return
    val currentTail = sharedTail
    val currentAvail =
      if (currentTail == null) 0 else (currentTail.getLength - sharedTailPos).toInt
    if (currentAvail >= length) {
      currentTail.setBytes(sharedTailPos, bytes, start, length)
      appendChunk(currentTail, sharedTailPos, length)
      sharedTailPos += length
    } else {
      // Allocate the replacement tail before mutating any state so an allocation failure leaves
      // `size` and `chunks` unchanged for SpillablePartialFileHandle's disk fallback.
      val secondLen = length - currentAvail
      val allocSize = math.max(DEFAULT_TAIL_SIZE, secondLen)
      val nextTail = HostMemoryBuffer.allocate(allocSize, false)
      adoptOrDropSlabRef(nextTail)
      if (currentAvail > 0) {
        currentTail.setBytes(sharedTailPos, bytes, start, currentAvail)
        appendChunk(currentTail, sharedTailPos, currentAvail)
      }
      nextTail.setBytes(0, bytes, start + currentAvail, secondLen)
      appendChunk(nextTail, 0, secondLen)
      sharedTail = nextTail
      sharedTailPos = secondLen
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
    if (length == 0L) return
    val channel = out.getChannel
    val batch = new Array[ByteBuffer](MAX_GATHER_BUFFERS)
    var used = 0
    var index = 0
    val numChunks = chunks.size()
    while (index < numChunks) {
      val chunk = chunks.get(index)
      batch(used) = chunk.buffer.asByteBuffer(chunk.bufOffset, chunk.length)
      used += 1
      index += 1
      if (used == batch.length) {
        OwnedBuffer.writeBatch(channel, batch, used)
        used = 0
      }
    }
    if (used > 0) {
      OwnedBuffer.writeBatch(channel, batch, used)
    }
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
        while (remaining > 0 && used < batch.length) {
          val chunk = chunks.get(index)
          val inChunk = (position - chunk.start).toInt
          val count = math.min(remaining, (chunk.length - inChunk).toLong).toInt
          batch(used) = chunk.buffer.asByteBuffer(chunk.bufOffset + inChunk, count)
          used += 1
          position += count
          remaining -= count
          index += 1
        }
        // Single gathering write attempt so non-blocking channels (e.g. Netty SocketChannel)
        // return 0 immediately when not writable instead of spinning.
        gathering.write(batch, 0, used)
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
