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
package org.apache.spark.sql.rapids

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream,
  EOFException, IOException}
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.util.Random

import ai.rapids.cudf.HostMemoryBuffer
import com.nvidia.spark.rapids.{DirectKudoInputStreams, GpuCompSerializedBatchIterator,
  GpuCompShuffleJni, GpuCompTableColumn, KudoSerializedTableColumn,
  MixedGpuCompOrKudoBatchIterator, NoopMetric, RapidsConf, ZeroCopyLz4InputStream}
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.spill.SpillFramework
import io.netty.buffer.Unpooled
import net.jpountz.lz4.LZ4BlockOutputStream
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.network.buffer.{FileSegmentManagedBuffer, NettyManagedBuffer, NioManagedBuffer}

class ZeroCopyLz4InputStreamSuite extends AnyFunSuite {

  private def compressConcatenatedLz4(chunks: Seq[Array[Byte]], blockSize: Int = 32 * 1024):
      Array[Byte] = {
    val out = new ByteArrayOutputStream()
    chunks.foreach { chunk =>
      val lz4 = new LZ4BlockOutputStream(out, blockSize)
      lz4.write(chunk)
      lz4.close()
    }
    out.toByteArray
  }

  private def readIntoHostBuffer(in: ZeroCopyLz4InputStream, totalLen: Int): Array[Byte] = {
    val result = new Array[Byte](totalLen)
    // Exercise mixed byte reads and bulk HostMemoryBuffer decompression
    val head = math.min(13, totalLen)
    var pos = 0
    while (pos < head) {
      val b = in.read()
      assert(b >= 0)
      result(pos) = b.toByte
      pos += 1
    }
    val rem = totalLen - pos
    if (rem > 0) {
      withResource(HostMemoryBuffer.allocate(rem, false)) { dst =>
        in.readFullyIntoHostBuffer(dst, 0L, rem)
        dst.getBytes(result, pos, 0L, rem)
      }
    }
    assert(in.read() == -1)
    result
  }

  test("decompresses concatenated LZ4 streams from single and composite direct Netty buffers") {
    val rng = new Random(7)
    val compressible = Array.tabulate[Byte](70000)(i => (i % 19).toByte)
    val incompressible = new Array[Byte](40000)
    rng.nextBytes(incompressible)
    val expected = compressible ++ incompressible
    val compressed = compressConcatenatedLz4(Seq(compressible, incompressible))

    // Single direct ByteBuf
    val singleBuf = Unpooled.directBuffer(compressed.length)
    singleBuf.writeBytes(compressed)
    val singleManaged = new NettyManagedBuffer(singleBuf)
    try {
      withResource(new ZeroCopyLz4InputStream(singleManaged)) { in =>
        assert(readIntoHostBuffer(in, expected.length).sameElements(expected))
      }
    } finally {
      singleManaged.release()
    }
    assert(singleBuf.refCnt() == 0)

    // Multi-slice CompositeByteBuf splitting headers and block payloads across slice boundaries
    val composite = Unpooled.compositeBuffer()
    var off = 0
    val sliceLen = 17
    while (off < compressed.length) {
      val len = math.min(sliceLen, compressed.length - off)
      val part = Unpooled.directBuffer(len)
      part.writeBytes(compressed, off, len)
      composite.addComponent(true, part)
      off += len
    }
    val compositeManaged = new NettyManagedBuffer(composite)
    try {
      withResource(new ZeroCopyLz4InputStream(compositeManaged)) { in =>
        assert(readIntoHostBuffer(in, expected.length).sameElements(expected))
      }
    } finally {
      compositeManaged.release()
    }
    assert(composite.refCnt() == 0)
  }

  test("lazily opens FileSegmentManagedBuffer and reads across 256 KiB read-ahead boundary") {
    val rng = new Random(99)
    val payload = new Array[Byte](400000)
    rng.nextBytes(payload)
    val compressed = compressConcatenatedLz4(Seq(payload), blockSize = 64 * 1024)
    val prefix = Array[Byte](1, 2, 3, 4, 5)
    val tmp = Files.createTempFile("zc-lz4-file", ".bin").toFile
    try {
      Files.write(tmp.toPath, prefix ++ compressed)
      val seg = new FileSegmentManagedBuffer(null, tmp, prefix.length.toLong, compressed.length)
      withResource(new ZeroCopyLz4InputStream(seg)) { in =>
        assert(readIntoHostBuffer(in, payload.length).sameElements(payload))
      }
    } finally {
      tmp.delete()
    }
  }

  test("falls back cleanly for heap buffers and detects corrupted streams") {
    val payload = Array.tabulate[Byte](10000)(i => (i % 7).toByte)
    val compressed = compressConcatenatedLz4(Seq(payload))

    val heapManaged = new NioManagedBuffer(ByteBuffer.wrap(compressed))
    withResource(new ZeroCopyLz4InputStream(heapManaged)) { in =>
      assert(readIntoHostBuffer(in, payload.length).sameElements(payload))
    }

    val corrupted = compressed.clone()
    corrupted(corrupted.length / 2) = (corrupted(corrupted.length / 2) ^ 0xff).toByte
    val corruptManaged = new NioManagedBuffer(ByteBuffer.wrap(corrupted))
    withResource(new ZeroCopyLz4InputStream(corruptManaged)) { in =>
      intercept[IOException] {
        readIntoHostBuffer(in, payload.length)
      }
    }
  }

  test("ReaderSlabPool slices small buffers from shared slabs and skips oversized requests") {
    withResource(new DirectKudoInputStreams.ReaderSlabPool()) { pool =>
      assert(pool.trySlice(0) == null)
      assert(pool.trySlice(-1) == null)
      val a = pool.trySlice(4096)
      val b = pool.trySlice(8192)
      assert(a != null && a.getLength == 4096)
      assert(b != null && b.getLength == 8192)
      assert(pool.trySlice(DirectKudoInputStreams.ReaderSlabPool.MAX_SLICE_BYTES + 1) == null)
      a.close()
      b.close()
    }
  }

  test("ReaderSlabPool returns null after close and falls back cleanly on allocator failure") {
    val allocCount = new AtomicInteger(0)
    val pool = new DirectKudoInputStreams.ReaderSlabPool((size: Int) => {
      if (allocCount.incrementAndGet() == 1) {
        HostMemoryBuffer.allocate(size, false)
      } else {
        null
      }
    })
    val slices = new ArrayBuffer[HostMemoryBuffer]()
    try {
      // First slab (2 MiB): carve three 512 KiB slices leaving 512 KiB, then one 400 KiB slice
      // leaving 112 KiB (>= 64 KiB retain threshold).
      slices += pool.trySlice(512 * 1024)
      slices += pool.trySlice(512 * 1024)
      slices += pool.trySlice(512 * 1024)
      slices += pool.trySlice(400 * 1024)
      assert(slices.forall(_ != null))
      assert(allocCount.get() == 1)

      // Requesting 200 KiB cannot fit in the 112 KiB slab, triggers allocator which returns null,
      // draining idle slabs and returning null cleanly without throwing.
      assert(pool.trySlice(200 * 1024) == null)
      assert(allocCount.get() == 2)
    } finally {
      slices.foreach(s => if (s != null) s.close())
      pool.close()
    }
    assert(pool.trySlice(1024) == null)
  }

  test("ReaderSlabPool retains usable smaller slabs when a larger slice misses") {
    val allocCount = new AtomicInteger(0)
    val slices = new ArrayBuffer[HostMemoryBuffer]()
    withResource(new DirectKudoInputStreams.ReaderSlabPool((size: Int) => {
      allocCount.incrementAndGet()
      HostMemoryBuffer.allocate(size, false)
    })) { pool =>
      try {
        // Fill first slab down to 128 KiB remaining (>= 64 KiB retain threshold).
        slices += pool.trySlice(512 * 1024)
        slices += pool.trySlice(512 * 1024)
        slices += pool.trySlice(512 * 1024)
        slices += pool.trySlice(384 * 1024)
        assert(allocCount.get() == 1)

        // Larger 256 KiB request allocates slab #2 (1792 KiB remaining) and retains slab #1.
        slices += pool.trySlice(256 * 1024)
        assert(allocCount.get() == 2)

        // Exhaust slab #2 completely (3 * 512 KiB + 256 KiB = 1792 KiB) so only slab #1 remains.
        slices += pool.trySlice(512 * 1024)
        slices += pool.trySlice(512 * 1024)
        slices += pool.trySlice(512 * 1024)
        slices += pool.trySlice(256 * 1024)
        assert(allocCount.get() == 2)

        // Subsequent 64 KiB request must hit retained slab #1 without allocating slab #3.
        slices += pool.trySlice(64 * 1024)
        assert(allocCount.get() == 2)
      } finally {
        slices.foreach(s => if (s != null) s.close())
      }
    }
  }

  test("read(byte[], off, len), available(), dstOffset > 0, and argument/close validation") {
    val payload = Array.tabulate[Byte](100000)(i => ((i * 31) & 0xff).toByte)
    val compressed = compressConcatenatedLz4(Seq(payload), blockSize = 16 * 1024)

    val directBuf = Unpooled.directBuffer(compressed.length)
    directBuf.writeBytes(compressed)
    val managed = new NettyManagedBuffer(directBuf)
    try {
      val in = new ZeroCopyLz4InputStream(managed)
      try {
        val out = new Array[Byte](payload.length)
        // Bulk byte-array read across partial block
        var pos = 0
        while (pos < 20000) {
          val n = in.read(out, pos, math.min(1379, 20000 - pos))
          assert(n > 0)
          pos += n
        }
        assert(in.available() > 0)

        // Read into non-zero dstOffset with sentinel guard bytes before and after
        val rem = payload.length - pos
        val prefix = 37
        val suffix = 29
        withResource(HostMemoryBuffer.allocate(prefix + rem + suffix, false)) { dst =>
          dst.setMemory(0, prefix + rem + suffix, 0x5a.toByte)
          in.readFullyIntoHostBuffer(dst, prefix.toLong, rem)
          dst.getBytes(out, pos, prefix.toLong, rem)
          val before = new Array[Byte](prefix)
          val after = new Array[Byte](suffix)
          dst.getBytes(before, 0, 0L, prefix)
          dst.getBytes(after, 0, (prefix + rem).toLong, suffix)
          assert(before.forall(_ == 0x5a.toByte))
          assert(after.forall(_ == 0x5a.toByte))

          intercept[IndexOutOfBoundsException] {
            in.readFullyIntoHostBuffer(dst, -1L, 1)
          }
          intercept[IndexOutOfBoundsException] {
            in.readFullyIntoHostBuffer(dst, dst.getLength, 1)
          }
          intercept[IndexOutOfBoundsException] {
            in.readFullyIntoHostBuffer(dst, Long.MaxValue, 1)
          }
        }
        assert(out.sameElements(payload))
        assert(in.read(new Array[Byte](8), 0, 0) == 0)
        assert(in.read(new Array[Byte](8), 0, 8) == -1)
        intercept[IndexOutOfBoundsException] {
          in.read(new Array[Byte](4), 2, 4)
        }
      } finally {
        in.close()
      }
      assert(in.available() == 0)
      intercept[IOException](in.read())
      intercept[IOException](in.read(new Array[Byte](4), 0, 4))
      withResource(HostMemoryBuffer.allocate(16, false)) { dst =>
        intercept[IOException](in.readFullyIntoHostBuffer(dst, 0L, 4))
      }
    } finally {
      managed.release()
    }
    assert(directBuf.refCnt() == 0)

    withResource(HostMemoryBuffer.allocate(16, false)) { dst =>
      intercept[IndexOutOfBoundsException] {
        DirectKudoInputStreams.copyFromStreamPooled(
          dst, 12L, new ByteArrayInputStream(new Array[Byte](8)), 8)
      }
      intercept[IndexOutOfBoundsException] {
        DirectKudoInputStreams.copyFromStreamPooled(
          dst, Long.MaxValue, new ByteArrayInputStream(new Array[Byte](8)), 1)
      }
    }
  }

  test("rejects oversized compressed length and malformed LZ4 tokens without OOM or over-read") {
    val payload = Array.tabulate[Byte](4096)(i => (i % 13).toByte)
    val compressed = compressConcatenatedLz4(Seq(payload), blockSize = 4096)

    // 1. Corrupt header claiming 1 GiB compressedLen on a tiny direct Netty buffer must fail
    //    with EOFException immediately rather than allocating a 1 GiB scratch buffer.
    val hugeLenBytes = compressed.clone()
    val hugeLen = 1 << 30
    hugeLenBytes(9) = (hugeLen & 0xff).toByte
    hugeLenBytes(10) = ((hugeLen >>> 8) & 0xff).toByte
    hugeLenBytes(11) = ((hugeLen >>> 16) & 0xff).toByte
    hugeLenBytes(12) = ((hugeLen >>> 24) & 0xff).toByte
    val hugeNetty = Unpooled.directBuffer(hugeLenBytes.length)
    hugeNetty.writeBytes(hugeLenBytes)
    val hugeManaged = new NettyManagedBuffer(hugeNetty)
    try {
      withResource(new ZeroCopyLz4InputStream(hugeManaged)) { in =>
        intercept[EOFException] {
          readIntoHostBuffer(in, payload.length)
        }
      }
    } finally {
      hugeManaged.release()
    }
    assert(hugeNetty.refCnt() == 0)

    // 2. Malformed LZ4 sequence with 0xFF literal/match length extensions at end of direct buffer
    //    must throw IOException via safe bounds-checked decompression instead of reading OOB.
    val badToken = compressed.clone()
    val hdrLen = 21
    val compLen = (badToken(9) & 0xff) | ((badToken(10) & 0xff) << 8) |
      ((badToken(11) & 0xff) << 16) | ((badToken(12) & 0xff) << 24)
    assert(compLen > 4)
    for (i <- hdrLen until (hdrLen + compLen)) {
      badToken(i) = 0xff.toByte
    }
    val badBuf = Unpooled.directBuffer(badToken.length)
    badBuf.writeBytes(badToken)
    val badManaged = new NettyManagedBuffer(badBuf)
    try {
      withResource(new ZeroCopyLz4InputStream(badManaged)) { in =>
        intercept[IOException] {
          readIntoHostBuffer(in, payload.length)
        }
      }
    } finally {
      badManaged.release()
    }
    assert(badBuf.refCnt() == 0)
  }

  test("throws EOFException on truncated FileSegmentManagedBuffer") {
    val payload = Array.tabulate[Byte](10000)(i => (i % 11).toByte)
    val compressed = compressConcatenatedLz4(Seq(payload), blockSize = 4096)
    val tmp = Files.createTempFile("zc-lz4-trunc", ".bin").toFile
    try {
      // Case 1: file ends cleanly on a block boundary before advertised segment length
      Files.write(tmp.toPath, compressed)
      val overAdvertised = new FileSegmentManagedBuffer(null, tmp, 0L, compressed.length + 64L)
      withResource(new ZeroCopyLz4InputStream(overAdvertised)) { in =>
        intercept[EOFException] {
          readIntoHostBuffer(in, payload.length)
        }
      }

      // Case 2: file is shorter than segment offset
      val pastOffset = new FileSegmentManagedBuffer(null, tmp, compressed.length + 100L, 64L)
      withResource(new ZeroCopyLz4InputStream(pastOffset)) { in =>
        intercept[EOFException] {
          in.read()
        }
      }
    } finally {
      tmp.delete()
    }
  }

  test("heap NettyManagedBuffer fallback preserves original readerIndex and refCnt") {
    val payload = Array.tabulate[Byte](8192)(i => (i % 23).toByte)
    val compressed = compressConcatenatedLz4(Seq(payload))
    val heapBuf = Unpooled.buffer(compressed.length)
    heapBuf.writeBytes(compressed)
    assert(!heapBuf.isDirect)
    val managed = new NettyManagedBuffer(heapBuf)
    try {
      assert(heapBuf.readerIndex() == 0)
      withResource(new ZeroCopyLz4InputStream(managed)) { in =>
        assert(readIntoHostBuffer(in, payload.length).sameElements(payload))
      }
      // Original ByteBuf's readerIndex must remain at 0 so corruption diagnosis can re-read it.
      assert(heapBuf.readerIndex() == 0)
    } finally {
      managed.release()
    }
    assert(heapBuf.refCnt() == 0)
  }

  test("failed lazy FileChannel open keeps throwing IOException on subsequent reads") {
    val tmp = Files.createTempFile("zc-lz4-missing", ".bin").toFile
    assert(tmp.delete())
    val seg = new FileSegmentManagedBuffer(null, tmp, 0L, 64L)
    withResource(new ZeroCopyLz4InputStream(seg)) { in =>
      intercept[IOException](in.read())
      intercept[IOException](in.read())
    }
  }

  test("rejects truncated block header with 32 MiB origLen before allocating stage buffer") {
    val hdr = new Array[Byte](32)
    val magic = "LZ4Block".getBytes("US-ASCII")
    System.arraycopy(magic, 0, hdr, 0, magic.length)
    hdr(8) = 0x2f.toByte // METHOD_LZ4 with compressionLevel = 25 (max 32 MiB)
    val compLen = 5000
    val origLen = 32 * 1024 * 1024
    hdr(9) = (compLen & 0xff).toByte
    hdr(10) = ((compLen >>> 8) & 0xff).toByte
    hdr(11) = ((compLen >>> 16) & 0xff).toByte
    hdr(12) = ((compLen >>> 24) & 0xff).toByte
    hdr(13) = (origLen & 0xff).toByte
    hdr(14) = ((origLen >>> 8) & 0xff).toByte
    hdr(15) = ((origLen >>> 16) & 0xff).toByte
    hdr(16) = ((origLen >>> 24) & 0xff).toByte

    def makeManaged(): (io.netty.buffer.ByteBuf, NettyManagedBuffer) = {
      val bb = Unpooled.directBuffer(hdr.length)
      bb.writeBytes(hdr)
      (bb, new NettyManagedBuffer(bb))
    }

    // Exercise refillStage() path via read()
    val (bb1, m1) = makeManaged()
    try {
      withResource(new ZeroCopyLz4InputStream(m1)) { in =>
        intercept[EOFException](in.read())
      }
    } finally {
      m1.release()
    }
    assert(bb1.refCnt() == 0)

    // Exercise partial-block stage path via readFullyIntoHostBuffer(len < blkOrigLen)
    val (bb2, m2) = makeManaged()
    try {
      withResource(new ZeroCopyLz4InputStream(m2)) { in =>
        withResource(HostMemoryBuffer.allocate(16, false)) { dst =>
          intercept[EOFException](in.readFullyIntoHostBuffer(dst, 0L, 16))
        }
      }
    } finally {
      m2.release()
    }
    assert(bb2.refCnt() == 0)
  }

  private def makeGcp1Record(
      numRows: Int,
      numCols: Int,
      decodedBytes: Int,
      body: Array[Byte]): Array[Byte] = {
    val total = GpuCompShuffleJni.PART_HEADER_BYTES + body.length
    val out = new Array[Byte](total)
    val bb = ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN)
    bb.putInt(0, GpuCompShuffleJni.MAGIC)
    bb.putInt(4, numRows)
    bb.putInt(8, numCols)
    bb.putInt(12, total)
    bb.putInt(16, decodedBytes)
    bb.putInt(20, 0)
    System.arraycopy(body, 0, out, GpuCompShuffleJni.PART_HEADER_BYTES, body.length)
    out
  }

  private def makeLz4KudoRecord(numRows: Int, payload: Array[Byte]): Array[Byte] = {
    val raw = new ByteArrayOutputStream()
    val dos = new DataOutputStream(raw)
    dos.writeInt(0x4B554430) // "KUD0"
    dos.writeInt(0) // offset
    dos.writeInt(numRows)
    dos.writeInt(0) // validityBufferLen
    dos.writeInt(0) // offsetBufferLen
    dos.writeInt(payload.length) // totalDataLen
    dos.writeInt(1) // numColumns
    dos.writeByte(0) // hasValidityBuffer
    dos.write(payload)
    dos.flush()
    compressConcatenatedLz4(Seq(raw.toByteArray), blockSize = 4096)
  }

  test("GpuCompSerializedBatchIterator uses exact decoded_bytes header field when present") {
    val body = Array.tabulate[Byte](64)(i => (i * 3).toByte)
    val recExact = makeGcp1Record(256, 1, 17412, body)
    val recLegacy = makeGcp1Record(256, 1, 0, body)
    val combined = recExact ++ recLegacy

    val managed = new NioManagedBuffer(ByteBuffer.wrap(combined))
    withResource(new ZeroCopyLz4InputStream(managed)) { in =>
      assert(in.isGpuCompBlock())
      val iter = new GpuCompSerializedBatchIterator(in, in, null, NoopMetric)
      assert(iter.hasNext)
      val (_, b1) = iter.next()
      withResource(b1) { _ =>
        val col = b1.column(0).asInstanceOf[GpuCompTableColumn]
        assert(col.numRows == 256)
        assert(col.estUncompressedBytes == 17412L)
      }
      assert(iter.hasNext)
      val (_, b2) = iter.next()
      withResource(b2) { _ =>
        val col = b2.column(0).asInstanceOf[GpuCompTableColumn]
        assert(col.numRows == 256)
        assert(col.estUncompressedBytes == 256L * 8L)
      }
      assert(!iter.hasNext)
    }
  }

  test("MixedGpuCompOrKudoBatchIterator reads mixed GCP1 and LZ4B/Kudo streams on all backends") {
    SpillFramework.initialize(new RapidsConf(Map.empty[String, String]))
    try {
      val gcpBody1 = Array.tabulate[Byte](120)(i => (i ^ 0x5A).toByte)
      val gcpBody2 = Array.tabulate[Byte](200)(i => (i * 7 + 1).toByte)
      val kudoData1 = Array.tabulate[Byte](5000)(i => (i % 31).toByte)
      val kudoData2 = Array.tabulate[Byte](333)(i => ((i * 13) & 0xFF).toByte)

      val gcp1 = makeGcp1Record(10, 2, 12345, gcpBody1)
      val gcp2 = makeGcp1Record(20, 2, 67890, gcpBody2)
      val lz4Kudo1 = makeLz4KudoRecord(15, kudoData1)
      val lz4Kudo2 = makeLz4KudoRecord(25, kudoData2)

      val patterns: Seq[(String, Seq[(String, Array[Byte], Int, Int, Array[Byte])])] = Seq(
        ("GCP1 -> LZ4B", Seq(
          ("gcp", gcp1, 10, 12345, gcp1),
          ("kudo", lz4Kudo1, 15, kudoData1.length, kudoData1))),
        ("LZ4B -> GCP1", Seq(
          ("kudo", lz4Kudo1, 15, kudoData1.length, kudoData1),
          ("gcp", gcp1, 10, 12345, gcp1))),
        ("GCP1 -> LZ4B -> GCP1 -> LZ4B", Seq(
          ("gcp", gcp1, 10, 12345, gcp1),
          ("kudo", lz4Kudo1, 15, kudoData1.length, kudoData1),
          ("gcp", gcp2, 20, 67890, gcp2),
          ("kudo", lz4Kudo2, 25, kudoData2.length, kudoData2))),
        ("pure GCP1", Seq(
          ("gcp", gcp1, 10, 12345, gcp1),
          ("gcp", gcp2, 20, 67890, gcp2))),
        ("pure LZ4B", Seq(
          ("kudo", lz4Kudo1, 15, kudoData1.length, kudoData1),
          ("kudo", lz4Kudo2, 25, kudoData2.length, kudoData2)))
      )

      def verifyStream(
          in: ZeroCopyLz4InputStream,
          expected: Seq[(String, Array[Byte], Int, Int, Array[Byte])]): Unit = {
        val dIn = new DataInputStream(in)
        val iter = new MixedGpuCompOrKudoBatchIterator(
          in, dIn, in, Some(in), null, NoopMetric)
        expected.foreach { case (kind, _, rows, sizeOrDecoded, expectedBytes) =>
          assert(iter.hasNext)
          val (_, batch) = iter.next()
          withResource(batch) { _ =>
            assert(batch.numRows() == rows)
            kind match {
              case "gcp" =>
                val col = batch.column(0).asInstanceOf[GpuCompTableColumn]
                assert(col.estUncompressedBytes == sizeOrDecoded.toLong)
                val actual = new Array[Byte](col.compBytes)
                col.buffer.getBytes(actual, 0, 0L, col.compBytes)
                assert(actual.sameElements(expectedBytes))
              case "kudo" =>
                val col = batch.column(0).asInstanceOf[KudoSerializedTableColumn]
                assert(col.spillableKudoTable.header.getTotalDataLen == sizeOrDecoded)
                val actual = new Array[Byte](sizeOrDecoded)
                withResource(col.spillableKudoTable.makeKudoTable) { kt =>
                  kt.getBuffer.getBytes(actual, 0, 0L, sizeOrDecoded)
                }
                assert(actual.sameElements(expectedBytes))
            }
          }
        }
        assert(!iter.hasNext)
      }

      patterns.foreach { case (label, recs) =>
        val bytes = recs.flatMap(_._2).toArray

        // 1. Multi-slice composite direct NettyManagedBuffer (17-byte slices split 21B LZ4 EOF)
        val comp = Unpooled.compositeBuffer()
        var off = 0
        while (off < bytes.length) {
          val len = math.min(17, bytes.length - off)
          val part = Unpooled.directBuffer(len)
          part.writeBytes(bytes, off, len)
          comp.addComponent(true, part)
          off += len
        }
        val nettyManaged = new NettyManagedBuffer(comp)
        try {
          withResource(new ZeroCopyLz4InputStream(nettyManaged)) { in =>
            verifyStream(in, recs)
          }
        } finally {
          nettyManaged.release()
        }
        assert(comp.refCnt() == 0, s"$label leaked composite ByteBuf")

        // 2. FileSegmentManagedBuffer
        val tmp = Files.createTempFile("zc-mixed", ".bin").toFile
        try {
          Files.write(tmp.toPath, bytes)
          val seg = new FileSegmentManagedBuffer(null, tmp, 0L, bytes.length)
          withResource(new ZeroCopyLz4InputStream(seg)) { in =>
            verifyStream(in, recs)
          }
        } finally {
          tmp.delete()
        }

        // 3. Heap fallback InputStream
        val heapManaged = new NioManagedBuffer(ByteBuffer.wrap(bytes))
        withResource(new ZeroCopyLz4InputStream(heapManaged)) { in =>
          verifyStream(in, recs)
        }

        // 4. Direct InputStream constructor with short segmented reads (skipMerge catalog path)
        var closed = false
        val segIn = new ByteArrayInputStream(bytes) {
          override def read(b: Array[Byte], off: Int, len: Int): Int =
            super.read(b, off, math.min(13, len))
          override def close(): Unit = {
            closed = true
            super.close()
          }
        }
        withResource(new ZeroCopyLz4InputStream(segIn)) { in =>
          verifyStream(in, recs)
        }
        assert(closed, s"$label did not close underlying InputStream")
      }
    } finally {
      SpillFramework.shutdown()
    }
  }
}
