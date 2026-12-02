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
import java.nio.channels.{GatheringByteChannel, WritableByteChannel}
import java.nio.file.Files
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}

import ai.rapids.cudf.{PageableMemoryPool, PinnedMemoryPool}
import com.nvidia.spark.rapids.{HostAlloc, RapidsConf, SegmentedHostOutputStream}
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

        // Verify out-of-range transferTo signals source EOF (-1)
        val dummyOut = new ByteArrayOutputStream()
        val nonGatherChannel = new WritableByteChannel {
          private var open = true
          override def write(src: ByteBuffer): Int = {
            val n = math.min(src.remaining(), 1024)
            val tmp = new Array[Byte](n)
            src.get(tmp)
            dummyOut.write(tmp)
            n
          }
          override def isOpen: Boolean = open
          override def close(): Unit = { open = false }
        }
        assert(handle.transferTo(expected.length, 10, nonGatherChannel) == -1L)

        // Verify non-gathering WritableByteChannel transferTo
        var pos = 0L
        while (pos < expected.length) {
          val w = handle.transferTo(pos, expected.length - pos, nonGatherChannel)
          assert(w > 0)
          pos += w
        }
        assert(dummyOut.toByteArray.sameElements(expected))

        // Verify non-blocking GatheringByteChannel (like Netty SocketChannel) returns 0
        // without spinning when the channel is not writable.
        val gatherOut = new ByteArrayOutputStream()
        var gatherCalls = 0
        val nonBlockingGather = new GatheringByteChannel {
          private var open = true
          override def write(srcs: Array[ByteBuffer], offset: Int, length: Int): Long = {
            gatherCalls += 1
            if (gatherCalls == 1) {
              return 0L
            }
            var written = 0
            var i = offset
            while (i < offset + length && written < 2048) {
              val bb = srcs(i)
              val take = math.min(bb.remaining(), 2048 - written)
              if (take > 0) {
                val tmp = new Array[Byte](take)
                bb.get(tmp)
                gatherOut.write(tmp)
                written += take
              }
              i += 1
            }
            written.toLong
          }
          override def write(srcs: Array[ByteBuffer]): Long = write(srcs, 0, srcs.length)
          override def write(src: ByteBuffer): Int = write(Array(src), 0, 1).toInt
          override def isOpen: Boolean = open
          override def close(): Unit = { open = false }
        }
        assert(handle.transferTo(0, expected.length, nonBlockingGather) == 0L)
        assert(gatherCalls == 1)
        pos = 0L
        while (pos < expected.length) {
          val w = handle.transferTo(pos, expected.length - pos, nonBlockingGather)
          assert(w > 0)
          pos += w
        }
        assert(gatherOut.toByteArray.sameElements(expected))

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

  test("writeRecord spills when record falls back to heap segments under HostAlloc pressure") {
    assume(PinnedMemoryPool.getTotalPoolSizeBytes == 0L &&
      PageableMemoryPool.getTotalPoolSizeBytes == 0L,
      "Requires uninitialized pinned/pageable pools so HostAlloc(0) triggers heap fallback")
    val file = Files.createTempFile("owned-heap-fallback", ".bin").toFile
    val nativePart = Array.tabulate[Byte](512)(i => (i * 3).toByte)
    val heapPart = Array.tabulate[Byte](512)(i => (i * 5 + 1).toByte)
    val expected = nativePart ++ heapPart

    try {
      withResource(SpillablePartialFileHandle.createMemoryWithSpill(
          initialCapacity = 1024L,
          maxBufferSize = 4L * 1024 * 1024,
          memoryThreshold = 1.0,
          spillFile = file,
          retainRecords = true)) { handle =>
        withResource(new SegmentedHostOutputStream(512)) { s =>
          s.write(nativePart)
          withResource(s.takeBuffer()) { owned =>
            assert(!owned.hasHeapSegments)
            handle.writeRecord(owned)
          }
        }
        assert(!handle.isSpilled)

        // Exhaust HostAlloc budget so SegmentedHostOutputStream falls back to a heap slice.
        HostAlloc.initialize(0L)
        withResource(new SegmentedHostOutputStream(512)) { s =>
          s.write(heapPart)
          withResource(s.takeBuffer()) { owned =>
            assert(owned.hasHeapSegments)
            handle.writeRecord(owned)
          }
        }
        assert(handle.isSpilled)
        handle.finishWrite()

        val actual = new Array[Byte](expected.length)
        assert(handle.readAt(0, actual, 0, actual.length) == actual.length)
        assert(actual.sameElements(expected))
      }
    } finally {
      HostAlloc.initialize(-1L)
    }
    assert(!file.exists())
  }

  test("raw write on retainRecords handle spills when exceeding maxBufferSize") {
    val file = Files.createTempFile("owned-raw-write-limit", ".bin").toFile
    val payload = Array.tabulate[Byte](80 * 1024)(i => (i & 0xff).toByte)
    withResource(SpillablePartialFileHandle.createMemoryWithSpill(
        initialCapacity = 1024L,
        maxBufferSize = 32 * 1024L,
        memoryThreshold = 1.0,
        spillFile = file,
        retainRecords = true)) { handle =>
      handle.write(payload, 0, payload.length)
      assert(handle.isSpilled)
      handle.finishWrite()
      val actual = new Array[Byte](payload.length)
      assert(handle.readAt(0, actual, 0, actual.length) == actual.length)
      assert(actual.sameElements(payload))
    }
    assert(!file.exists())
  }

  test("writeRecord and writeFrom after close throw IllegalStateException") {
    val file1 = Files.createTempFile("owned-closed-dst", ".bin").toFile
    val file2 = Files.createTempFile("owned-closed-src", ".bin").toFile
    val srcData = Array.tabulate[Byte](128)(_.toByte)

    val handle = SpillablePartialFileHandle.createMemoryWithSpill(
      initialCapacity = 1024L,
      maxBufferSize = 1024 * 1024L,
      memoryThreshold = 1.0,
      spillFile = file1,
      retainRecords = true)
    handle.close()

    withResource(new SegmentedHostOutputStream(128)) { s =>
      s.write(srcData)
      withResource(s.takeBuffer()) { owned =>
        assertThrows[IllegalStateException] {
          handle.writeRecord(owned)
        }
      }
    }

    withResource(SpillablePartialFileHandle.createFileOnly(file2)) { src =>
      src.write(srcData, 0, srcData.length)
      src.finishWrite()
      assertThrows[IllegalStateException] {
        handle.writeFrom(src, 0, srcData.length)
      }
    }
  }

  test("concurrent pressure spill and spillForCommit always yield a complete committed file") {
    val file = Files.createTempFile("owned-concurrent-commit", ".bin").toFile
    val payload = Array.tabulate[Byte](2 * 1024 * 1024)(i => (i * 17).toByte)
    val pool = Executors.newFixedThreadPool(2)
    try {
      withResource(SpillablePartialFileHandle.createMemoryWithSpill(
          initialCapacity = 1024L,
          maxBufferSize = 8L * 1024 * 1024,
          memoryThreshold = 1.0,
          spillFile = file,
          retainRecords = true)) { handle =>
        withResource(new SegmentedHostOutputStream.SlabPool()) { slabs =>
          withResource(new SegmentedHostOutputStream(slabs)) { s =>
            s.write(payload)
            withResource(s.takeBuffer())(handle.writeRecord)
          }
        }
        handle.finishWrite()

        val startGate = new CountDownLatch(1)
        val pressureFuture = pool.submit(new Callable[Long] {
          override def call(): Long = {
            startGate.await(5, TimeUnit.SECONDS)
            handle.spill()
          }
        })
        val commitFuture = pool.submit(new Callable[Long] {
          override def call(): Long = {
            startGate.await(5, TimeUnit.SECONDS)
            handle.spillForCommit()
          }
        })
        startGate.countDown()
        val pBytes = pressureFuture.get(10, TimeUnit.SECONDS)
        val cBytes = commitFuture.get(10, TimeUnit.SECONDS)
        assert((pBytes > 0L) ^ (cBytes > 0L),
          s"Exactly one spill should perform IO: pressure=$pBytes, commit=$cBytes")
        assert(handle.isSpilled)
        assert(Files.readAllBytes(file.toPath).sameElements(payload))
      }
    } finally {
      pool.shutdownNow()
    }
    assert(!file.exists())
  }

  test("writeRecord into contiguous handle copies native slices, expands, and spills") {
    val file = Files.createTempFile("contiguous-write-record", ".bin").toFile
    val part1 = Array.tabulate[Byte](400)(i => (i * 3).toByte)
    val part2 = Array.tabulate[Byte](1000)(i => (i * 5 + 2).toByte)
    val part3 = Array.tabulate[Byte](1500)(i => (i * 11 + 7).toByte)
    val expected = part1 ++ part2 ++ part3

    withResource(SpillablePartialFileHandle.createMemoryWithSpill(
        initialCapacity = 512L,
        maxBufferSize = 2048L,
        memoryThreshold = 1.0,
        spillFile = file,
        retainRecords = false)) { handle =>
      withResource(new SegmentedHostOutputStream(256)) { s =>
        s.write(part1)
        withResource(s.takeBuffer())(handle.writeRecord)
      }
      assert(!handle.isSpilled)
      assert(handle.getExpansionCount == 0)
      assert(handle.approxSizeInBytes == 512L)
      assert(SpillFramework.stores.hostStore.totalSize == 512L)

      withResource(new SegmentedHostOutputStream(512)) { s =>
        s.write(part2)
        withResource(s.takeBuffer())(handle.writeRecord)
      }
      assert(!handle.isSpilled)
      assert(handle.getExpansionCount >= 1)
      assert(handle.approxSizeInBytes >= (part1.length + part2.length).toLong)
      assert(SpillFramework.stores.hostStore.totalSize == handle.approxSizeInBytes)

      withResource(new SegmentedHostOutputStream(512)) { s =>
        s.write(part3)
        withResource(s.takeBuffer())(handle.writeRecord)
      }
      assert(handle.isSpilled)
      assert(SpillFramework.stores.hostStore.totalSize == 0L)
      handle.finishWrite()

      val actual = new Array[Byte](expected.length)
      assert(handle.readAt(0, actual, 0, actual.length) == actual.length)
      assert(actual.sameElements(expected))
    }
    assert(!file.exists())
  }

  test("raw write exceeding shared tail spills cleanly on allocation failure without duplicating") {
    assume(PinnedMemoryPool.getTotalPoolSizeBytes == 0L &&
      PageableMemoryPool.getTotalPoolSizeBytes == 0L,
      "Requires uninitialized pinned/pageable pools so HostAlloc enforces the tight budget")
    val file = Files.createTempFile("owned-tail-alloc-fail", ".bin").toFile
    val prefix = Array.tabulate[Byte](100)(i => (i + 1).toByte)
    val large = Array.tabulate[Byte](100 * 1024)(i => ((i * 13) & 0xff).toByte)
    val expected = prefix ++ large

    HostAlloc.initialize(64L * 1024L)
    try {
      withResource(SpillablePartialFileHandle.createMemoryWithSpill(
          initialCapacity = 1024L,
          maxBufferSize = 4L * 1024 * 1024,
          memoryThreshold = 1.0,
          spillFile = file,
          retainRecords = true)) { handle =>
        // Allocates the initial 64 KiB sharedTail, exhausting the 64 KiB HostAlloc budget.
        handle.write(prefix, 0, prefix.length)
        assert(!handle.isSpilled)

        // Writing 100 KiB needs a second tail slab; HostAlloc rejects the allocation before
        // OwnedRecordBuffer mutates `size`, so fallback spills `prefix` cleanly and writes `large`.
        handle.write(large, 0, large.length)
        assert(handle.isSpilled)
        handle.finishWrite()

        val actual = new Array[Byte](expected.length)
        assert(handle.readAt(0, actual, 0, actual.length) == actual.length)
        assert(actual.sameElements(expected))
      }
    } finally {
      HostAlloc.initialize(-1L)
    }
    assert(!file.exists())
  }

  test("finishWrite after closeRequest is a no-op and does not register in hostStore") {
    val file = Files.createTempFile("owned-finish-after-close", ".bin").toFile
    val payload = Array.tabulate[Byte](2048)(i => (i * 3).toByte)
    val handle = SpillablePartialFileHandle.createMemoryWithSpill(
      initialCapacity = 1024L,
      maxBufferSize = 4L * 1024 * 1024,
      memoryThreshold = 1.0,
      spillFile = file,
      retainRecords = true)
    try {
      withResource(new SegmentedHostOutputStream(2048)) { s =>
        s.write(payload)
        withResource(s.takeBuffer())(handle.writeRecord)
      }
      // Hold a read lease so close() sets closeRequested without freeing host immediately.
      handle.acquireRead()
      try {
        handle.close()
        handle.finishWrite()
        assert(!handle.spillable)
        assert(SpillFramework.stores.hostStore.numHandles == 0)
      } finally {
        handle.releaseRead()
      }
    } finally {
      handle.close()
    }
    assert(!file.exists())
  }

  test("raw write validates null and bounds without corrupting writePosition or spilling") {
    val file = Files.createTempFile("owned-write-bounds", ".bin").toFile
    val payload = Array.tabulate[Byte](256)(i => (i * 7).toByte)
    withResource(SpillablePartialFileHandle.createMemoryWithSpill(
        initialCapacity = 1024L,
        maxBufferSize = 4L * 1024 * 1024,
        memoryThreshold = 1.0,
        spillFile = file,
        retainRecords = true)) { handle =>
      handle.write(payload, 0, payload.length)
      assert(!handle.isSpilled)

      assertThrows[NullPointerException](handle.write(null, 0, 1))
      assertThrows[IndexOutOfBoundsException](handle.write(payload, -1, 1))
      assertThrows[IndexOutOfBoundsException](handle.write(payload, 0, -5))
      assertThrows[IndexOutOfBoundsException](handle.write(payload, 200, 100))

      // Invalid writes must not spill the handle or corrupt writePosition.
      assert(!handle.isSpilled)
      handle.write(payload, 0, 0)
      handle.write(payload, 0, payload.length)
      handle.finishWrite()

      val expected = payload ++ payload
      val actual = new Array[Byte](expected.length)
      assert(handle.readAt(0, actual, 0, actual.length) == actual.length)
      assert(actual.sameElements(expected))
    }
    assert(!file.exists())
  }
}
