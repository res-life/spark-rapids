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

import ai.rapids.cudf.HostMemoryBuffer
import com.github.luben.zstd.ZstdInputStream
import com.nvidia.spark.rapids.{DirectKudoOutputStreams, SegmentedHostOutputStream}
import com.nvidia.spark.rapids.Arm.withResource
import net.jpountz.lz4.LZ4BlockInputStream
import org.apache.commons.io.IOUtils
import org.scalatest.funsuite.AnyFunSuite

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
        withResource(new SegmentedHostOutputStream(pool)) { target =>
          withResource(new DirectKudoOutputStreams.Lz4(target, 32 * 1024)) { out =>
            out.write(payload(0).toInt)
            out.write(payload, 1, 500)
            out.write(src, 501, 70000)
            out.write(src, 70501, payload.length - 70501)
          }
          withResource(target.takeBuffer()) { owned =>
            val compressed = toBytes(owned)
            val decoded = withResource(
                new LZ4BlockInputStream(new ByteArrayInputStream(compressed))) { in =>
              IOUtils.toByteArray(in)
            }
            assert(decoded.sameElements(payload))
          }
        }
      }
    }
  }

  test("DirectKudoOutputStreams.Zstd output is compatible with ZstdInputStream") {
    val rng = new Random(123)
    val payload = new Array[Byte](80000)
    for (i <- 0 until 50000) { payload(i) = (i % 11).toByte }
    val tail = new Array[Byte](30000)
    rng.nextBytes(tail)
    System.arraycopy(tail, 0, payload, 50000, tail.length)

    withResource(HostMemoryBuffer.allocate(payload.length, false)) { src =>
      src.setBytes(0, payload, 0, payload.length)
      withResource(new SegmentedHostOutputStream.SlabPool()) { pool =>
        withResource(new SegmentedHostOutputStream(pool)) { target =>
          withResource(new DirectKudoOutputStreams.Zstd(target, 1)) { out =>
            out.write(payload(0).toInt)
            out.write(payload, 1, 120)
            out.write(src, 121, 1024)
            out.write(src, 1145, payload.length - 1145)
          }
          withResource(target.takeBuffer()) { owned =>
            val compressed = toBytes(owned)
            val decoded = withResource(
                new ZstdInputStream(new ByteArrayInputStream(compressed))) { in =>
              IOUtils.toByteArray(in)
            }
            assert(decoded.sameElements(payload))
          }
        }
      }
    }
  }
}
