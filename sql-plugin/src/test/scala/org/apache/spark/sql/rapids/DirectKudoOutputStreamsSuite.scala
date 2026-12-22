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

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.ByteBuffer
import java.nio.channels.GatheringByteChannel

import scala.util.Random

import ai.rapids.cudf.{HostMemoryBuffer, PageableMemoryPool, PinnedMemoryPool}
import com.github.luben.zstd.ZstdInputStream
import com.nvidia.spark.rapids.{DirectKudoOutputStreams, HostAlloc, SegmentedHostOutputStream}
import com.nvidia.spark.rapids.Arm.withResource
import org.apache.commons.io.IOUtils
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.SparkConf
import org.apache.spark.io.{LZ4CompressionCodec, ZStdCompressionCodec}

class DirectKudoOutputStreamsSuite extends AnyFunSuite {

  private def toBytes(buf: SegmentedHostOutputStream.OwnedBuffer): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    buf.writeTo(out)
    out.toByteArray
  }

  test("SegmentedHostOutputStream preserves bytes across fixed segments and short writes") {
    val bytes = Array.tabulate[Byte](33)(_.toByte)
    withResource(new SegmentedHostOutputStream(7)) { out =>
      out.write(bytes, 0, 7)
      out.write(bytes(7).toInt)
      out.write(bytes, 8, bytes.length - 8)
      withResource(out.takeBuffer()) { owned =>
        assert(owned.getCount == bytes.length)
        assert(toBytes(owned).sameElements(bytes))

        val gathered = new ByteArrayOutputStream()
        val channel = new GatheringByteChannel {
          private var open = true
          override def write(srcs: Array[ByteBuffer], offset: Int, length: Int): Long = {
            var written = 0
            var i = offset
            while (i < offset + length && written < 5) {
              val b = srcs(i)
              while (b.hasRemaining && written < 5) {
                gathered.write(b.get() & 0xff)
                written += 1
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
        owned.writeToChannel(channel)
        assert(gathered.toByteArray.sameElements(bytes))
      }
    }
  }

  test("SlabPool packs multiple records into shared native slabs without corrupting data") {
    val payloadA = Array.tabulate[Byte](4096)(i => (i * 13).toByte)
    val payloadB = Array.tabulate[Byte](8192)(i => (i * 29 + 7).toByte)
    withResource(new SegmentedHostOutputStream.SlabPool()) { pool =>
      val recA = withResource(new SegmentedHostOutputStream(pool)) { s =>
        s.write(payloadA)
        s.takeBuffer()
      }
      val recB = withResource(new SegmentedHostOutputStream(pool)) { s =>
        s.write(payloadB)
        s.takeBuffer()
      }
      withResource(recA) { a =>
        withResource(recB) { b =>
          assert(a.peekSlices().size() == 1)
          assert(b.peekSlices().size() == 1)
          assert(a.peekSlices().get(0).hostBuffer() eq b.peekSlices().get(0).hostBuffer())
          assert(toBytes(a).sameElements(payloadA))
          assert(toBytes(b).sameElements(payloadB))
        }
      }
    }
  }

  test("SlabPool honors maxSlabSize cap") {
    val maxCap = 128 * 1024
    val payload = Array.tabulate[Byte](300 * 1024)(i => (i & 0xff).toByte)
    withResource(new SegmentedHostOutputStream.SlabPool(maxCap)) { pool =>
      val rec = withResource(new SegmentedHostOutputStream(pool)) { s =>
        s.write(payload)
        s.takeBuffer()
      }
      withResource(rec) { owned =>
        val slices = owned.peekSlices()
        var i = 0
        while (i < slices.size()) {
          assert(slices.get(i).hostBuffer().getLength <= maxCap)
          i += 1
        }
        assert(toBytes(owned).sameElements(payload))
      }
    }
  }

  test("DirectKudoOutputStreams.Uncompressed copies HostMemoryBuffer slices directly") {
    val payload = Array.tabulate[Byte](20000)(i => (i & 0xff).toByte)
    withResource(HostMemoryBuffer.allocate(payload.length, false)) { src =>
      src.setBytes(0, payload, 0, payload.length)
      withResource(new SegmentedHostOutputStream.SlabPool()) { pool =>
        withResource(new SegmentedHostOutputStream(pool)) { target =>
          withResource(new DirectKudoOutputStreams.Uncompressed(target)) { out =>
            out.write(payload(0).toInt)
            out.write(payload, 1, 999)
            out.write(src, 1000, payload.length - 1000)
          }
          withResource(target.takeBuffer()) { owned =>
            assert(toBytes(owned).sameElements(payload))
          }
        }
      }
    }
  }

  test("DirectKudoOutputStreams.Lz4 output is bit-compatible with LZ4BlockInputStream") {
    val rng = new Random(42)
    val compressible = Array.tabulate[Byte](90000)(i => (i % 17).toByte)
    val incompressible = new Array[Byte](45000)
    rng.nextBytes(incompressible)
    val payload = compressible ++ incompressible

    withResource(HostMemoryBuffer.allocate(payload.length, false)) { src =>
      src.setBytes(0, payload, 0, payload.length)
      withResource(new SegmentedHostOutputStream.SlabPool()) { pool =>
        withResource(new DirectKudoOutputStreams.ScratchPool()) { scratchPool =>
          withResource(new SegmentedHostOutputStream(pool)) { target =>
            withResource(new DirectKudoOutputStreams.Lz4(target, 32 * 1024, scratchPool)) { out =>
              out.write(payload(0).toInt)
              out.write(payload, 1, 500)
              out.write(src, 501, 70000)
              out.write(src, 70501, payload.length - 70501)
            }
            withResource(target.takeBuffer()) { owned =>
              val compressed = toBytes(owned)
              val codec = new LZ4CompressionCodec(new SparkConf(false))
              val decoded = withResource(
                  codec.compressedInputStream(new ByteArrayInputStream(compressed))) { in =>
                IOUtils.toByteArray(in)
              }
              assert(decoded.sameElements(payload))
            }
          }
        }
      }
    }
  }

  test("DirectKudoOutputStreams.Lz4 concatenated records and fallbackDst reuse decode with Spark") {
    val rng = new Random(99)
    val rec1 = new Array[Byte](40000)
    rng.nextBytes(rec1)
    val rec2 = Array.tabulate[Byte](50000)(i => (i % 13).toByte)
    val codec = new LZ4CompressionCodec(new SparkConf(false))

    val combined = new ByteArrayOutputStream()
    withResource(new DirectKudoOutputStreams.ScratchPool()) { scratchPool =>
      // Use small fixed segments (1 KiB) so every 32 KiB LZ4 block goes through fallbackDst.
      for (payload <- Seq(rec1, rec2)) {
        withResource(HostMemoryBuffer.allocate(payload.length, false)) { src =>
          src.setBytes(0, payload, 0, payload.length)
          withResource(new SegmentedHostOutputStream(1024)) { target =>
            withResource(new DirectKudoOutputStreams.Lz4(target, 32 * 1024, scratchPool)) { out =>
              out.write(src, 0, payload.length)
            }
            withResource(target.takeBuffer()) { owned =>
              owned.writeTo(combined)
            }
          }
        }
      }
    }

    val decoded = withResource(
        codec.compressedInputStream(new ByteArrayInputStream(combined.toByteArray))) { in =>
      IOUtils.toByteArray(in)
    }
    assert(decoded.sameElements(rec1 ++ rec2))
  }

  test("DirectKudoOutputStreams.Zstd output is compatible with ZstdInputStream and Spark codec") {
    assume(DirectKudoOutputStreams.isZstdDirectSupported(),
      "Direct Zstd streaming requires zstd-jni 1.5.5+ with EndDirective")

    val rng = new Random(123)
    val payload1 = new Array[Byte](80000)
    for (i <- 0 until 50000) { payload1(i) = (i % 11).toByte }
    val tail = new Array[Byte](30000)
    rng.nextBytes(tail)
    System.arraycopy(tail, 0, payload1, 50000, tail.length)
    val payload2 = Array.tabulate[Byte](32000)(i => ((i * 7) & 0xff).toByte)

    val combined = new ByteArrayOutputStream()
    withResource(new SegmentedHostOutputStream.SlabPool()) { pool =>
      withResource(new DirectKudoOutputStreams.ScratchPool()) { scratchPool =>
        // First record exercises single-byte, byte[], small HMB (<4 KiB), and direct HMB paths.
        withResource(HostMemoryBuffer.allocate(payload1.length, false)) { src =>
          src.setBytes(0, payload1, 0, payload1.length)
          withResource(new SegmentedHostOutputStream(pool)) { target =>
            withResource(new DirectKudoOutputStreams.Zstd(target, 1, scratchPool)) { out =>
              out.write(payload1(0).toInt)
              out.write(payload1, 1, 120)
              out.write(src, 121, 1024)
              out.write(src, 1145, payload1.length - 1145)
            }
            withResource(target.takeBuffer()) { owned =>
              val compressed = toBytes(owned)
              val decoded = withResource(
                  new ZstdInputStream(new ByteArrayInputStream(compressed))) { in =>
                IOUtils.toByteArray(in)
              }
              assert(decoded.sameElements(payload1))
              combined.write(compressed)
            }
          }
        }
        // Second record reuses the pooled ZstdCompressCtx and tests concatenated Zstd frames.
        withResource(HostMemoryBuffer.allocate(payload2.length, false)) { src =>
          src.setBytes(0, payload2, 0, payload2.length)
          withResource(new SegmentedHostOutputStream(pool)) { target =>
            withResource(new DirectKudoOutputStreams.Zstd(target, 1, scratchPool)) { out =>
              out.write(src, 0, payload2.length)
            }
            withResource(target.takeBuffer()) { owned =>
              owned.writeTo(combined)
            }
          }
        }
      }
    }

    val codec = new ZStdCompressionCodec(new SparkConf(false))
    val decodedAll = withResource(
        codec.compressedInputStream(new ByteArrayInputStream(combined.toByteArray))) { in =>
      IOUtils.toByteArray(in)
    }
    assert(decodedAll.sameElements(payload1 ++ payload2))
  }

  test("DirectKudoOutputStreams Lz4 and Zstd close cleanly on target failure without poisoning") {
    val payload = Array.tabulate[Byte](40 * 1024)(i => (i % 23).toByte)
    withResource(new DirectKudoOutputStreams.ScratchPool()) { scratchPool =>
      // LZ4: closing target before flushing throws on write; close() skips tail/EOF without error.
      val closedLz4Target = new SegmentedHostOutputStream(1024)
      closedLz4Target.close()
      val lz4 = new DirectKudoOutputStreams.Lz4(closedLz4Target, 32 * 1024, scratchPool)
      assertThrows[IllegalStateException] {
        lz4.write(payload, 0, payload.length)
      }
      lz4.close()

      // Subsequent LZ4 stream using the same ScratchPool still compresses and decodes cleanly.
      withResource(new SegmentedHostOutputStream(4096)) { target =>
        withResource(new DirectKudoOutputStreams.Lz4(target, 32 * 1024, scratchPool)) { out =>
          out.write(payload, 0, payload.length)
        }
        withResource(target.takeBuffer()) { owned =>
          val codec = new LZ4CompressionCodec(new SparkConf(false))
          val decoded = withResource(
              codec.compressedInputStream(new ByteArrayInputStream(toBytes(owned)))) { in =>
            IOUtils.toByteArray(in)
          }
          assert(decoded.sameElements(payload))
        }
      }

      if (DirectKudoOutputStreams.isZstdDirectSupported()) {
        // Zstd: target failure during write marks stream failed so close() discards the context
        // instead of returning a dirty ZstdCompressCtx to ScratchPool.
        val closedZstdTarget = new SegmentedHostOutputStream(1024)
        closedZstdTarget.close()
        val zstd = new DirectKudoOutputStreams.Zstd(closedZstdTarget, 1, scratchPool)
        assertThrows[IllegalStateException] {
          zstd.write(payload, 0, payload.length)
        }
        zstd.close()

        withResource(new SegmentedHostOutputStream(4096)) { target =>
          withResource(new DirectKudoOutputStreams.Zstd(target, 1, scratchPool)) { out =>
            out.write(payload, 0, payload.length)
          }
          withResource(target.takeBuffer()) { owned =>
            val decoded = withResource(
                new ZstdInputStream(new ByteArrayInputStream(toBytes(owned)))) { in =>
              IOUtils.toByteArray(in)
            }
            assert(decoded.sameElements(payload))
          }
        }
      }
    }
  }

  test("SlabPool does not recycle heap-fallback slabs into subsequent native records") {
    assume(PinnedMemoryPool.getTotalPoolSizeBytes == 0L &&
      PageableMemoryPool.getTotalPoolSizeBytes == 0L,
      "Requires uninitialized pinned/pageable pools so HostAlloc(0) triggers heap fallback")
    val payloadA = Array.tabulate[Byte](2048)(i => (i * 5).toByte)
    val payloadB = Array.tabulate[Byte](2048)(i => (i * 9 + 1).toByte)

    try {
      withResource(new SegmentedHostOutputStream.SlabPool()) { pool =>
        HostAlloc.initialize(0L)
        val recA = withResource(new SegmentedHostOutputStream(pool)) { s =>
          s.write(payloadA)
          s.takeBuffer()
        }
        withResource(recA) { a =>
          assert(a.hasHeapSegments)
          assert(toBytes(a).sameElements(payloadA))
        }

        // Restore native memory headroom; the next record must get a native slab rather than
        // reusing the leftover heap-fallback slab from recA.
        HostAlloc.initialize(-1L)
        val recB = withResource(new SegmentedHostOutputStream(pool)) { s =>
          s.write(payloadB)
          s.takeBuffer()
        }
        withResource(recB) { b =>
          assert(!b.hasHeapSegments)
          assert(toBytes(b).sameElements(payloadB))
        }
      }
    } finally {
      HostAlloc.initialize(-1L)
    }
  }

  test("DirectKudoOutputStreams validates byte array and HostMemoryBuffer write bounds") {
    withResource(HostMemoryBuffer.allocate(16, false)) { src =>
      withResource(new SegmentedHostOutputStream(64)) { target =>
        assertThrows[NullPointerException](target.writeFromHostBuffer(null, 0L, 0))
        assertThrows[IndexOutOfBoundsException](target.writeFromHostBuffer(src, -1L, 1))
        assertThrows[IndexOutOfBoundsException](target.writeFromHostBuffer(src, 0L, -1))
        assertThrows[IndexOutOfBoundsException](target.writeFromHostBuffer(src, 10L, 8))
        val streams = Seq(
          new DirectKudoOutputStreams.Uncompressed(target),
          new DirectKudoOutputStreams.Lz4(target, 1024)) ++
          (if (DirectKudoOutputStreams.isZstdDirectSupported()) {
            Seq(new DirectKudoOutputStreams.Zstd(target, 1))
          } else {
            Seq.empty
          })
        for (out <- streams) {
          withResource(out) { s =>
            assertThrows[NullPointerException](s.write(null.asInstanceOf[Array[Byte]], 0, 0))
            assertThrows[IndexOutOfBoundsException](s.write(new Array[Byte](4), -1, 1))
            assertThrows[IndexOutOfBoundsException](s.write(new Array[Byte](4), 0, -1))
            assertThrows[IndexOutOfBoundsException](s.write(new Array[Byte](4), 2, 3))
            assertThrows[NullPointerException](s.write(null.asInstanceOf[HostMemoryBuffer], 0L, 0))
            assertThrows[IndexOutOfBoundsException](s.write(src, -1L, 1))
            assertThrows[IndexOutOfBoundsException](s.write(src, 0L, -1))
            assertThrows[IndexOutOfBoundsException](s.write(src, 10L, 8))
          }
        }
      }
    }
  }

  test("DirectKudoOutputStreams Lz4 and Zstd compress accurately into heap-fallback slabs") {
    assume(PinnedMemoryPool.getTotalPoolSizeBytes == 0L &&
      PageableMemoryPool.getTotalPoolSizeBytes == 0L,
      "Requires uninitialized pinned/pageable pools so HostAlloc(0) forces heap-fallback slabs")
    val rng = new Random(77)
    val payload = new Array[Byte](48 * 1024)
    for (i <- 0 until 32 * 1024) { payload(i) = (i % 19).toByte }
    val randomTail = new Array[Byte](16 * 1024)
    rng.nextBytes(randomTail)
    System.arraycopy(randomTail, 0, payload, 32 * 1024, randomTail.length)

    withResource(HostMemoryBuffer.allocate(payload.length, false)) { src =>
      src.setBytes(0, payload, 0, payload.length)
      HostAlloc.initialize(0L)
      try {
        withResource(new DirectKudoOutputStreams.ScratchPool()) { scratchPool =>
          // LZ4 into heap-fallback slab
          withResource(new SegmentedHostOutputStream.SlabPool()) { pool =>
            withResource(new SegmentedHostOutputStream(pool)) { target =>
              val lz4 = new DirectKudoOutputStreams.Lz4(target, 32 * 1024, scratchPool)
              withResource(lz4) { out =>
                out.write(src, 0, payload.length)
              }
              withResource(target.takeBuffer()) { owned =>
                assert(owned.hasHeapSegments)
                val codec = new LZ4CompressionCodec(new SparkConf(false))
                val decoded = withResource(codec.compressedInputStream(
                    new ByteArrayInputStream(toBytes(owned)))) { in =>
                  IOUtils.toByteArray(in)
                }
                assert(decoded.sameElements(payload))
              }
            }
          }

          // Zstd into heap-fallback slab (covers writeDirectCompressedStream heap-scratch path)
          if (DirectKudoOutputStreams.isZstdDirectSupported()) {
            withResource(new SegmentedHostOutputStream.SlabPool()) { pool =>
              withResource(new SegmentedHostOutputStream(pool)) { target =>
                withResource(new DirectKudoOutputStreams.Zstd(target, 1, scratchPool)) { out =>
                  out.write(payload, 0, 500)
                  out.write(src, 500, payload.length - 500)
                }
                withResource(target.takeBuffer()) { owned =>
                  assert(owned.hasHeapSegments)
                  val codec = new ZStdCompressionCodec(new SparkConf(false))
                  val decoded = withResource(codec.compressedInputStream(
                      new ByteArrayInputStream(toBytes(owned)))) { in =>
                    IOUtils.toByteArray(in)
                  }
                  assert(decoded.sameElements(payload))
                }
              }
            }
          }
        }
      } finally {
        HostAlloc.initialize(-1L)
      }
    }
  }
}
