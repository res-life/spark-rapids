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

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.channels.WritableByteChannel
import java.nio.file.Files

import com.nvidia.spark.rapids.{RapidsConf, SegmentedHostOutputStream}
import com.nvidia.spark.rapids.Arm.withResource
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite

class OwnedRecordBufferSuite extends AnyFunSuite with BeforeAndAfterEach {

  override def beforeEach(): Unit = {
    super.beforeEach()
    SpillFramework.initialize(new RapidsConf(Map.empty[String, String]))
  }

  override def afterEach(): Unit = {
    try {
      SpillFramework.shutdown()
    } finally {
      super.afterEach()
    }
  }

  test("OwnedRecordBuffer deduplicates shared slabs, coalesces chunks, and transfers zero-copy") {
    val file1 = Files.createTempFile("owned-slab-src", ".bin").toFile
    val file2 = Files.createTempFile("owned-slab-dst", ".bin").toFile
    val a = Array.tabulate[Byte](10000)(i => (i * 7).toByte)
    val b = Array.tabulate[Byte](12000)(i => (i * 19 + 3).toByte)
    val expected = a ++ b

    withResource(new SegmentedHostOutputStream.SlabPool()) { pool =>
      val recA = withResource(new SegmentedHostOutputStream(pool)) { s =>
        s.write(a)
        s.takeBuffer()
      }
      val recB = withResource(new SegmentedHostOutputStream(pool)) { s =>
        s.write(b)
        s.takeBuffer()
      }
      val slabCap = recA.peekSlices().get(0).hostBuffer().getLength

      withResource(SpillablePartialFileHandle.createMemoryWithSpill(
          initialCapacity = 1024L,
          maxBufferSize = 4L * 1024 * 1024,
          memoryThreshold = 1.0,
          spillFile = file1,
          retainRecords = true)) { handle =>
        withResource(recA)(handle.writeRecord)
        withResource(recB)(handle.writeRecord)
        // Both records came from the same 64 KiB slab; capacity must count it once.
        assert(handle.host.get.capacity == slabCap)
        handle.finishWrite()

        // Verify readAt across record boundary
        val actual = new Array[Byte](expected.length)
        assert(handle.readAt(0, actual, 0, actual.length) == actual.length)
        assert(actual.sameElements(expected))

        // Verify WritableByteChannel transferTo (non-gathering path used by Netty FileRegion)
        val out = new ByteArrayOutputStream()
        val channel = new WritableByteChannel {
          private var open = true
          override def write(src: ByteBuffer): Int = {
            val n = math.min(src.remaining(), 1024)
            val tmp = new Array[Byte](n)
            src.get(tmp)
            out.write(tmp)
            n
          }
          override def isOpen: Boolean = open
          override def close(): Unit = { open = false }
        }
        var pos = 0L
        while (pos < expected.length) {
          val w = handle.transferTo(pos, expected.length - pos, channel)
          assert(w > 0)
          pos += w
        }
        assert(out.toByteArray.sameElements(expected))

        // Verify writeFrom into a FILE_ONLY destination handle (zero-copy merge path)
        withResource(SpillablePartialFileHandle.createFileOnly(file2)) { dst =>
          dst.writeFrom(handle, 0, a.length)
          dst.writeFrom(handle, a.length, b.length)
          dst.finishWrite()
          assert(Files.readAllBytes(file2.toPath).sameElements(expected))
        }

        // Verify spillForCommit writes exact bytes
        assert(handle.spillForCommit() == expected.length)
        assert(Files.readAllBytes(file1.toPath).sameElements(expected))
      }
    }
    assert(!file1.exists())
    assert(!file2.exists())
  }

  test("writeRecord spills to disk when estimated capacity exceeds maxBufferSize") {
    val file = Files.createTempFile("owned-spill-limit", ".bin").toFile
    val a = Array.tabulate[Byte](100)(_.toByte)
    val b = Array.tabulate[Byte](100)(i => (i + 50).toByte)
    val expected = a ++ b
    withResource(SpillablePartialFileHandle.createMemoryWithSpill(
        initialCapacity = 1024L,
        maxBufferSize = 150L,
        memoryThreshold = 1.0,
        spillFile = file,
        retainRecords = true)) { handle =>
      withResource(new SegmentedHostOutputStream(100)) { s =>
        s.write(a)
        withResource(s.takeBuffer())(handle.writeRecord)
      }
      assert(!handle.isSpilled)
      withResource(new SegmentedHostOutputStream(100)) { s =>
        s.write(b)
        withResource(s.takeBuffer())(handle.writeRecord)
      }
      assert(handle.isSpilled)
      handle.finishWrite()
      val actual = new Array[Byte](expected.length)
      assert(handle.readAt(0, actual, 0, actual.length) == actual.length)
      assert(actual.sameElements(expected))
    }
    assert(!file.exists())
  }
}
