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

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, File, ObjectInputStream, ObjectOutputStream}
import java.nio.file.Files
import java.util.concurrent.{Callable, CyclicBarrier, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

import ai.rapids.cudf.{DefaultHostMemoryAllocator, HostMemoryAllocator, HostMemoryBuffer}
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.spill.{DiskHandleStore, SpillableDeviceStore, SpillableHostStore, SpillablePartialFileHandle, SpillableStores, SpillFramework}
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.when
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.mockito.MockitoSugar.mock

import org.apache.spark.{SparkConf, SparkContext, TaskContext}
import org.apache.spark.sql.rapids.GpuTaskMetrics
import org.apache.spark.sql.rapids.execution.TrampolineUtil
import org.apache.spark.util.TaskCompletionListener

class HostAllocTaskMetricsSuite extends AnyFunSuite with BeforeAndAfterEach {
  private var savedAllocator: HostMemoryAllocator = _

  override def beforeEach(): Unit = {
    savedAllocator = DefaultHostMemoryAllocator.get()
    ScalableTaskCompletion.reset()
    TrampolineUtil.unsetTaskContext()
    HostAlloc.initialize(-1L)
  }

  override def afterEach(): Unit = {
    try {
      ScalableTaskCompletion.reset()
    } finally {
      TrampolineUtil.unsetTaskContext()
      SpillFramework.shutdown()
      HostAlloc.initialize(-1L)
      if (savedAllocator != null) {
        DefaultHostMemoryAllocator.set(savedAllocator)
      }
    }
  }

  private def mockTaskContext(
      attemptId: Long): (TaskContext,
      scala.collection.mutable.ArrayBuffer[TaskContext => Unit]) = {
    val tc = mock[TaskContext]
    val listeners = scala.collection.mutable.ArrayBuffer[TaskContext => Unit]()
    when(tc.taskAttemptId()).thenReturn(attemptId)
    when(tc.addTaskCompletionListener(any[TaskCompletionListener]())).thenAnswer { inv =>
      val l = inv.getArgument[TaskCompletionListener](0)
      listeners += ((ctx: TaskContext) => l.onTaskCompletion(ctx))
      tc
    }
    when(tc.addTaskCompletionListener[Unit](any[TaskContext => Unit]())).thenAnswer { inv =>
      listeners += inv.getArgument[TaskContext => Unit](0)
      tc
    }
    (tc, listeners)
  }

  test("getRegisteredOrNull returns null unless registered and cleans up on completion") {
    assert(GpuTaskMetrics.getRegisteredOrNull == null)

    val (tc, listeners) = mockTaskContext(1001L)
    TrampolineUtil.setTaskContext(tc)
    assert(GpuTaskMetrics.getRegisteredOrNull == null)

    val registered = new GpuTaskMetrics()
    GpuTaskMetrics.registerOnTask(registered)
    assert(GpuTaskMetrics.getRegisteredOrNull eq registered)
    assert(GpuTaskMetrics.get eq registered)

    listeners.foreach(_.apply(tc))
    assert(GpuTaskMetrics.getRegisteredOrNull == null)
  }

  test("GpuTaskMetrics serialization preserves atomic host peak watermarks") {
    val conf = new SparkConf(false)
      .setMaster("local[1]")
      .setAppName("HostAllocTaskMetricsSuite")
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      val orig = new GpuTaskMetrics()
      orig.register(sc)
      val baos = new ByteArrayOutputStream()
      withResource(new ObjectOutputStream(baos)) { oos =>
        oos.writeObject(orig)
      }
      val deserialized = withResource(
          new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray))) { ois =>
        ois.readObject().asInstanceOf[GpuTaskMetrics]
      }
      assert(deserialized.getMaxHostBytesAllocated == 0L)
      assert(deserialized.getMaxPageableBytesAllocated == 0L)
      assert(deserialized.getMaxPinnedBytesAllocated == 0L)

      val baseline = GpuTaskMetrics.getHostBytesAllocated
      GpuTaskMetrics.incHostBytesAllocated(4096L, isPinned = false, deserialized)
      try {
        GpuTaskMetrics.incHostBytesAllocated(2048L, isPinned = true, deserialized)
        try {
          assert(GpuTaskMetrics.getHostBytesAllocated == baseline + 6144L)
          assert(deserialized.getMaxHostBytesAllocated >= baseline + 6144L)
          assert(deserialized.getMaxPageableBytesAllocated >= 4096L)
          assert(deserialized.getMaxPinnedBytesAllocated >= 2048L)
        } finally {
          GpuTaskMetrics.decHostBytesAllocated(2048L, isPinned = true)
        }
      } finally {
        GpuTaskMetrics.decHostBytesAllocated(4096L, isPinned = false)
      }
      assert(GpuTaskMetrics.getHostBytesAllocated == baseline)
    } finally {
      sc.stop()
    }
  }

  test("background HostAlloc updates global counters and optional task metrics") {
    val baseline = GpuTaskMetrics.getHostBytesAllocated
    val taskMetrics = new GpuTaskMetrics()
    val pool = Executors.newSingleThreadExecutor()
    try {
      val res = pool.submit(new Callable[(Long, Long)] {
        override def call(): (Long, Long) = {
          assert(TaskContext.get() == null)
          val duringNullMetrics = withResource(HostMemoryBuffer.allocate(8192L, false)) { _ =>
            GpuTaskMetrics.getHostBytesAllocated
          }
          val duringPassedMetrics = withResource(
              HostAlloc.alloc(16384L, preferPinned = false, taskMetrics)) { _ =>
            GpuTaskMetrics.getHostBytesAllocated
          }
          withResource(HostAlloc.tryAlloc(32768L, preferPinned = false, taskMetrics).get) { _ =>
            assert(GpuTaskMetrics.getHostBytesAllocated == baseline + 32768L)
          }
          (duringNullMetrics, duringPassedMetrics)
        }
      }).get(30, TimeUnit.SECONDS)

      assert(res._1 == baseline + 8192L)
      assert(res._2 == baseline + 16384L)
      assert(GpuTaskMetrics.getHostBytesAllocated == baseline)
      assert(taskMetrics.getMaxHostBytesAllocated >= baseline + 32768L)
      assert(taskMetrics.getMaxPageableBytesAllocated >= 32768L)
    } finally {
      pool.shutdownNow()
    }
  }

  test("concurrent background threads atomically record peak watermarks on shared GpuTaskMetrics") {
    val numThreads = 8
    val segSize = 64L * 1024
    val baseline = GpuTaskMetrics.getHostBytesAllocated
    val taskMetrics = new GpuTaskMetrics()
    val barrier = new CyclicBarrier(numThreads)
    val pool = Executors.newFixedThreadPool(numThreads)
    try {
      val futures = (0 until numThreads).map { _ =>
        pool.submit(new Callable[Unit] {
          override def call(): Unit = {
            assert(TaskContext.get() == null)
            withResource(HostAlloc.alloc(segSize, preferPinned = false, taskMetrics)) { _ =>
              barrier.await(30, TimeUnit.SECONDS)
            }
            var i = 0
            while (i < 500) {
              withResource(HostAlloc.alloc(4096L, preferPinned = false, taskMetrics)) { _ => }
              i += 1
            }
          }
        })
      }
      futures.foreach(_.get(30, TimeUnit.SECONDS))
      assert(GpuTaskMetrics.getHostBytesAllocated == baseline)
      assert(taskMetrics.getMaxHostBytesAllocated >= baseline + numThreads * segSize)
      assert(taskMetrics.getMaxPageableBytesAllocated >= numThreads * segSize)
    } finally {
      pool.shutdownNow()
    }
  }

  test("HostAlloc.alloc delegates to custom DefaultHostMemoryAllocator wrapper") {
    val delegate = DefaultHostMemoryAllocator.get()
    val observedBytes = new AtomicLong(0L)
    val wrapper = new HostMemoryAllocator {
      override def allocate(bytes: Long, preferPinned: Boolean): HostMemoryBuffer = {
        observedBytes.addAndGet(bytes)
        delegate.allocate(bytes, preferPinned)
      }

      override def allocate(bytes: Long): HostMemoryBuffer = {
        observedBytes.addAndGet(bytes)
        delegate.allocate(bytes)
      }
    }
    DefaultHostMemoryAllocator.set(wrapper)
    try {
      val taskMetrics = new GpuTaskMetrics()
      withResource(HostAlloc.alloc(1234L, preferPinned = false, taskMetrics)) { buf =>
        assert(buf.getLength == 1234L)
      }
      assert(observedBytes.get() == 1234L)
    } finally {
      DefaultHostMemoryAllocator.set(delegate)
    }
  }

  test("SpillablePartialFileHandle propagates taskMetrics on background thread and drops ref") {
    val conf = new SparkConf(false)
    SpillFramework.storesInternal = new SpillableStores {
      override var deviceStore: SpillableDeviceStore = new SpillableDeviceStore
      override var hostStore: SpillableHostStore = new SpillableHostStore(None)
      override var diskStore: DiskHandleStore = new DiskHandleStore(conf)
    }

    val dir = Files.createTempDirectory("hostalloc-metrics-handle-").toFile
    val taskMetrics = new GpuTaskMetrics()
    val pool = Executors.newSingleThreadExecutor()
    try {
      val payload = new Array[Byte](12 * 1024)
      val handle = pool.submit(new Callable[SpillablePartialFileHandle] {
        override def call(): SpillablePartialFileHandle = {
          assert(TaskContext.get() == null)
          val h = SpillablePartialFileHandle.createMemoryWithSpill(
            initialCapacity = 4L * 1024,
            maxBufferSize = 64L * 1024,
            memoryThreshold = 0.9,
            spillFile = new File(dir, "partial.tmp"),
            taskMetrics = taskMetrics)
          h.write(payload, 0, payload.length)
          h.finishWrite()
          h
        }
      }).get(30, TimeUnit.SECONDS)

      withResource(handle) { h =>
        assert(taskMetrics.getMaxHostBytesAllocated >= 12L * 1024)
        assert(taskMetrics.getMaxPageableBytesAllocated >= 12L * 1024)

        val handleField = classOf[SpillablePartialFileHandle].getDeclaredField("taskMetrics")
        handleField.setAccessible(true)
        assert(handleField.get(h) == null)
      }
    } finally {
      pool.shutdownNow()
      dir.listFiles().foreach(_.delete())
      dir.delete()
    }
  }
}
