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

import java.io.{ByteArrayOutputStream, IOException}
import java.nio.ByteBuffer
import java.nio.file.Files

import scala.util.Random

import ai.rapids.cudf.HostMemoryBuffer
import com.nvidia.spark.rapids.{DirectKudoInputStreams, ZeroCopyLz4InputStream}
import com.nvidia.spark.rapids.Arm.withResource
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
      val a = pool.trySlice(4096)
      val b = pool.trySlice(8192)
      assert(a != null && a.getLength == 4096)
      assert(b != null && b.getLength == 8192)
      assert(pool.trySlice(DirectKudoInputStreams.ReaderSlabPool.MAX_SLICE_BYTES + 1) == null)
      a.close()
      b.close()
    }
  }
}
