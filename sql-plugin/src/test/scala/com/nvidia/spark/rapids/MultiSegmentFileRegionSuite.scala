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

package com.nvidia.spark.rapids

import java.io.{ByteArrayOutputStream, IOException}
import java.nio.ByteBuffer
import java.nio.channels.{GatheringByteChannel, WritableByteChannel}
import java.nio.file.Files

import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.spill.{SpillablePartialFileHandle, SpillFramework}
import org.mockito.ArgumentMatchers.{any, anyLong}
import org.mockito.Mockito.{verify, when}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.mockito.MockitoSugar.mock

class MultiSegmentFileRegionSuite extends AnyFunSuite {

  test("transferTo returns zero when the target channel is not writable") {
    val data = "shuffle-data".getBytes("UTF-8")
    val handle = mock[SpillablePartialFileHandle]
    when(handle.transferTo(anyLong(), anyLong(), any[WritableByteChannel]()))
      .thenAnswer(invocation => {
        val position = invocation.getArgument[Long](0).toInt
        val length = invocation.getArgument[Long](1).toInt
        val target = invocation.getArgument[WritableByteChannel](2)
        val toCopy = math.min(length, data.length - position)
        if (toCopy > 0) {
          target.write(ByteBuffer.wrap(data, position, toCopy)).toLong
        } else {
          -1L
        }
      })

    val region = new MultiSegmentFileRegion(
      Seq(PartitionSegment(handle, 0, data.length)), Seq(handle))
    val channel = new ZeroThenWriteChannel

    try {
      assert(region.transferTo(channel, 0) === 0)
      assert(region.transferred() === 0)
      assert(channel.writeCalls === 1)

      assert(region.transferTo(channel, 0) === data.length)
      assert(region.transferred() === data.length)
      assert(channel.bytes === data)
    } finally {
      assert(region.release())
    }

    verify(handle).acquireRead()
    verify(handle).releaseRead()
  }

  test("transferTo throws IOException on source EOF (-1)") {
    val handle = mock[SpillablePartialFileHandle]
    when(handle.transferTo(anyLong(), anyLong(), any[WritableByteChannel]())).thenReturn(-1L)

    val region = new MultiSegmentFileRegion(
      Seq(PartitionSegment(handle, 0, 16)), Seq(handle))
    val channel = new ZeroThenWriteChannel
    try {
      assertThrows[IOException] {
        region.transferTo(channel, 0)
      }
    } finally {
      assert(region.release())
    }
  }

  test("transferTo returns 0 immediately for non-blocking GatheringByteChannel on real handles") {
    SpillFramework.initialize(new RapidsConf(Map.empty[String, String]))
    try {
      val partA = Array.tabulate[Byte](4096)(i => (i * 3 + 1).toByte)
      val partB = Array.tabulate[Byte](4096)(i => (i * 7 + 5).toByte)
      val expected = partA ++ partB

      for (retainRecords <- Seq(true, false)) {
        val spillFile = Files.createTempFile(s"region-gather-$retainRecords", ".bin").toFile
        withResource(SpillablePartialFileHandle.createMemoryWithSpill(
            initialCapacity = 16 * 1024L,
            maxBufferSize = 1024 * 1024L,
            memoryThreshold = 1.0,
            spillFile = spillFile,
            retainRecords = retainRecords)) { handle =>
          if (retainRecords) {
            withResource(new SegmentedHostOutputStream(2048)) { s =>
              s.write(partA)
              withResource(s.takeBuffer())(handle.writeRecord)
            }
            withResource(new SegmentedHostOutputStream(2048)) { s =>
              s.write(partB)
              withResource(s.takeBuffer())(handle.writeRecord)
            }
          } else {
            handle.write(expected, 0, expected.length)
          }
          handle.finishWrite()

          val region = new MultiSegmentFileRegion(
            Seq(PartitionSegment(handle, 0, expected.length)), Seq(handle))
          val channel = new NonBlockingGatheringChannel(maxBytesPerCall = 1500)
          try {
            // First call must return 0 without spinning on GatheringByteChannel.
            assert(region.transferTo(channel, 0) === 0L)
            assert(region.transferred() === 0L)
            assert(channel.calls === 1)

            var pos = 0L
            while (pos < expected.length) {
              val w = region.transferTo(channel, pos)
              assert(w >= 0)
              pos += w
            }
            assert(region.transferred() === expected.length)
            assert(channel.bytes === expected)
          } finally {
            assert(region.release())
          }
        }
      }
    } finally {
      SpillFramework.shutdown()
    }
  }

  private final class ZeroThenWriteChannel extends WritableByteChannel {
    private val output = new ByteArrayOutputStream()
    private var open = true
    var writeCalls: Int = 0

    override def write(src: ByteBuffer): Int = {
      writeCalls += 1
      if (writeCalls == 1) {
        0
      } else {
        val bytes = new Array[Byte](src.remaining())
        src.get(bytes)
        output.write(bytes)
        bytes.length
      }
    }

    override def isOpen: Boolean = open

    override def close(): Unit = {
      open = false
    }

    def bytes: Array[Byte] = output.toByteArray
  }

  private final class NonBlockingGatheringChannel(maxBytesPerCall: Int)
      extends GatheringByteChannel {
    private val output = new ByteArrayOutputStream()
    private var open = true
    var calls: Int = 0

    override def write(srcs: Array[ByteBuffer], offset: Int, length: Int): Long = {
      calls += 1
      // Return 0 on first and every third call to simulate non-blocking TCP backpressure.
      if (calls == 1 || calls % 3 == 0) {
        return 0L
      }
      var written = 0
      var i = offset
      while (i < offset + length && written < maxBytesPerCall) {
        val b = srcs(i)
        val take = math.min(b.remaining(), maxBytesPerCall - written)
        if (take > 0) {
          val tmp = new Array[Byte](take)
          b.get(tmp)
          output.write(tmp)
          written += take
        }
        i += 1
      }
      written.toLong
    }

    override def write(srcs: Array[ByteBuffer]): Long = write(srcs, 0, srcs.length)

    override def write(src: ByteBuffer): Int = write(Array(src), 0, 1).toInt

    override def isOpen: Boolean = open

    override def close(): Unit = {
      open = false
    }

    def bytes: Array[Byte] = output.toByteArray
  }
}
