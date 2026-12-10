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

import java.util.concurrent.{Callable, CyclicBarrier, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import ai.rapids.cudf.{DefaultHostMemoryAllocator, HostMemoryAllocator, HostMemoryBuffer, MemoryBuffer, PageableMemoryPool, PinnedMemoryPool}
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.jni.RmmSpark
import com.nvidia.spark.rapids.spill.{DiskHandleStore, SpillableDeviceStore, SpillableHostStore, SpillableStores, SpillFramework}
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.SparkConf
import org.apache.spark.sql.rapids.GpuTaskMetrics

class HostAllocConcurrencySuite extends AnyFunSuite with BeforeAndAfterEach with BeforeAndAfterAll {
  private var savedAllocator: HostMemoryAllocator = _
  private var savedPinnedPoolSize: Long = 0L

  override def beforeAll(): Unit = {
    savedPinnedPoolSize = PinnedMemoryPool.getTotalPoolSizeBytes
  }

  override def beforeEach(): Unit = {
    savedAllocator = DefaultHostMemoryAllocator.get()
    PageableMemoryPool.shutdown()
    PinnedMemoryPool.shutdown()
    val conf = new SparkConf(false)
    SpillFramework.storesInternal = new SpillableStores {
      override var deviceStore: SpillableDeviceStore = new SpillableDeviceStore
      override var hostStore: SpillableHostStore = new SpillableHostStore(None)
      override var diskStore: DiskHandleStore = new DiskHandleStore(conf)
    }
    HostAlloc.initialize(-1L)
  }

  override def afterEach(): Unit = {
    SpillFramework.shutdown()
    PageableMemoryPool.shutdown()
    PinnedMemoryPool.shutdown()
    HostAlloc.initialize(-1L)
    if (savedAllocator != null) {
      DefaultHostMemoryAllocator.set(savedAllocator)
    }
  }

  override def afterAll(): Unit = {
    if (savedPinnedPoolSize > 0L && !PinnedMemoryPool.isInitialized) {
      PinnedMemoryPool.initialize(savedPinnedPoolSize)
      HostAlloc.initialize(-1L)
    }
  }

  test("bounded nonPinnedLimit strictly caps concurrent tryAlloc and restores usage on close") {
    val chunkSize = 16L * 1024
    val maxChunks = 4
    HostAlloc.initialize(chunkSize * maxChunks)

    val numThreads = 8
    val barrier = new CyclicBarrier(numThreads)
    val acquired = new AtomicInteger(0)
    val pool = Executors.newFixedThreadPool(numThreads)
    try {
      val futures = (0 until numThreads).map { _ =>
        pool.submit(new Callable[Option[HostMemoryBuffer]] {
          override def call(): Option[HostMemoryBuffer] = {
            barrier.await(30, TimeUnit.SECONDS)
            val opt = HostAlloc.tryAlloc(chunkSize, preferPinned = false)
            if (opt.isDefined) {
              acquired.incrementAndGet()
            }
            opt
          }
        })
      }
      val results = futures.map(_.get(30, TimeUnit.SECONDS))
      try {
        assert(acquired.get() == maxChunks)
        assert(HostAlloc.getUsageRatio() == 1.0)
        assert(HostAlloc.tryAlloc(1L, preferPinned = false).isEmpty)
      } finally {
        results.foreach(_.foreach(_.close()))
      }
      assert(HostAlloc.getUsageRatio() == 0.0)
    } finally {
      pool.shutdownNow()
    }
  }

  test("size checks reject oversized requests for both preferPinned=true and preferPinned=false") {
    val budget = new HostMemoryBudget(
      pinnedLimit = 8192L,
      pageableLimit = 0L,
      nonPinnedLimit = 4096L)
    assert(budget.canNeverSucceed(16384L))
    assert(!budget.canNeverSucceed(6144L))
    assert(!budget.canNeverSucceed(4096L))
    assertThrows[IllegalArgumentException] {
      budget.checkSize(16384L)
    }

    HostAlloc.initialize(4096L)
    assert(HostAlloc.tryAlloc(Long.MaxValue, preferPinned = false).isEmpty)
    assert(HostAlloc.tryAlloc(Long.MaxValue, preferPinned = true).isEmpty)
    assertThrows[IllegalArgumentException] {
      HostAlloc.alloc(Long.MaxValue, preferPinned = false)
    }
    assertThrows[IllegalArgumentException] {
      HostAlloc.alloc(Long.MaxValue, preferPinned = true)
    }
    assert(HostAlloc.getUsageRatio() == 0.0)

    HostAlloc.initialize(0L)
    assert(HostAlloc.tryAlloc(1L, preferPinned = false).isEmpty)
    assertThrows[IllegalArgumentException] {
      HostAlloc.alloc(1L, preferPinned = false)
    }
    withResource(HostAlloc.alloc(0L, preferPinned = false)) { buf =>
      assert(buf.getLength == 0L)
    }
  }

  test("failed allocateRaw rolls back reserved non-pinned budget") {
    HostAlloc.initialize(Long.MaxValue)
    assertThrows[OutOfMemoryError] {
      HostAlloc.tryAlloc(Long.MaxValue - 16L, preferPinned = false)
    }
    assert(HostAlloc.getUsageRatio() == 0.0)
    assert(HostAlloc.getRawAllocatedBytes == 0L)
    withResource(HostAlloc.alloc(4096L, preferPinned = false)) { buf =>
      assert(buf.getLength == 4096L)
      assert(HostAlloc.getRawAllocatedBytes == 4096L)
    }
    assert(HostAlloc.getUsageRatio() == 0.0)
    assert(HostAlloc.getRawAllocatedBytes == 0L)
  }

  test("tryAllocNoSpill returns None without spilling host store") {
    val budget = 8192L
    HostAlloc.initialize(budget)
    val initial = HostAlloc.alloc(budget, preferPinned = false)
    withResource(SpillableHostBuffer(initial, initial.getLength, 0L)) { handle =>
      assert(HostAlloc.tryAllocNoSpill(4096L, preferPinned = false).isEmpty)
      // Spillable handle must remain in host memory (not spilled to disk).
      assert(SpillFramework.stores.hostStore.numHandles == 1)
      assert(SpillFramework.stores.diskStore.numHandles == 0)
    }
    assert(HostAlloc.getUsageRatio() == 0.0)
  }

  test("getUsageRatio and isUsageBelowThreshold reflect unlimited and bounded states") {
    HostAlloc.initialize(-1L)
    withResource(HostAlloc.alloc(8192L, preferPinned = false)) { _ =>
      assert(HostAlloc.getUsageRatio() == 0.0)
      assert(HostAlloc.isUsageBelowThreshold(0.01))
    }

    HostAlloc.initialize(8192L)
    withResource(HostAlloc.alloc(4096L, preferPinned = false)) { _ =>
      assert(HostAlloc.getUsageRatio() == 0.5)
      assert(HostAlloc.isUsageBelowThreshold(0.6))
      assert(!HostAlloc.isUsageBelowThreshold(0.5))
    }
    assert(HostAlloc.getUsageRatio() == 0.0)
  }

  test("setInitialEventHandler and addEventHandler compose and preserve final-close-only flag") {
    val calls = new AtomicInteger(0)
    val h1 = new MemoryBuffer.EventHandler {
      override def invokeOnlyOnFinalClose(): Boolean = true
      override def onClosed(refCount: Int): Unit = if (refCount == 0) calls.addAndGet(1)
    }
    val h2 = new MemoryBuffer.EventHandler {
      override def invokeOnlyOnFinalClose(): Boolean = true
      override def onClosed(refCount: Int): Unit = if (refCount == 0) calls.addAndGet(10)
    }
    withResource(HostMemoryBuffer.allocateRaw(64L)) { buf =>
      HostAlloc.setInitialEventHandler(buf, h1)
      assert(buf.getEventHandler.invokeOnlyOnFinalClose)
      assert(HostAlloc.findEventHandler(buf) { case h if h eq h1 => h }.isDefined)
      HostAlloc.setInitialEventHandler(buf, h2)
      assert(buf.getEventHandler.invokeOnlyOnFinalClose)
      assert(HostAlloc.findEventHandler(buf) { case h if h eq h1 => h }.isDefined)
      assert(HostAlloc.findEventHandler(buf) { case h if h eq h2 => h }.isDefined)
      HostAlloc.removeEventHandler(buf, h1)
      assert(HostAlloc.findEventHandler(buf) { case h if h eq h1 => h }.isEmpty)
      HostAlloc.addEventHandler(buf, h1)
    }
    assert(calls.get() == 11)
  }

  test("concurrent lock-free alloc and close preserves exact accounting in bounded mode") {
    val baseline = GpuTaskMetrics.getHostBytesAllocated
    val taskMetrics = new GpuTaskMetrics()
    HostAlloc.initialize(64L * 1024 * 1024)

    val numThreads = 8
    val iters = 2000
    val pool = Executors.newFixedThreadPool(numThreads)
    try {
      val futures = (0 until numThreads).map { _ =>
        pool.submit(new Callable[Unit] {
          override def call(): Unit = {
            var i = 0
            while (i < iters) {
              withResource(HostAlloc.alloc(4096L, preferPinned = false, taskMetrics)) { buf =>
                assert(buf.getLength == 4096L)
              }
              i += 1
            }
          }
        })
      }
      futures.foreach(_.get(60, TimeUnit.SECONDS))
      assert(HostAlloc.getUsageRatio() == 0.0)
      assert(HostAlloc.getRawAllocatedBytes == 0L)
      assert(GpuTaskMetrics.getHostBytesAllocated == baseline)
      assert(taskMetrics.getMaxHostBytesAllocated >= baseline + 4096L)
      assert(RmmSpark.canSkipCpuRmmFastPath())
    } finally {
      pool.shutdownNow()
    }
  }
}
