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

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.LongAdder

import scala.collection.mutable

import com.nvidia.spark.rapids.RmmRapidsRetryIterator.{BOOKKEEP_MEMORY, BOOKKEEP_MEMORY_CALLSTACK}

import org.apache.spark.internal.Logging

/**
 * Debug-only per-thread host memory leak/callstack bookkeeping and retry-coverage audit hooks,
 * kept separate from the production HostAlloc allocation hot path.
 */
private[rapids] object HostMemoryDebugBookkeeper extends Logging {
  private trait PerThreadMemoryUsage {
    def add(addr: Long, amount: Long, callstack: String): Unit
    def remove(addr: Long, amount: Long): Unit
  }

  private class SimplePerThreadMemoryUsage extends PerThreadMemoryUsage {
    private val totalMem: LongAdder = new LongAdder()
    override def toString: String = s"${totalMem.sum()} bytes in total"
    override def add(addr: Long, amount: Long, callstack: String): Unit = {
      totalMem.add(amount)
    }
    override def remove(addr: Long, amount: Long): Unit = totalMem.add(-amount)
  }

  private case class MemoryUsageDetail(addr: Long, amount: Long, callStack: String) {
    override def toString: String = s"$amount bytes behind address $addr at $callStack"
  }

  private class PerThreadMemoryUsageInDetails extends PerThreadMemoryUsage {
    private val details: mutable.Map[Long, MemoryUsageDetail] = mutable.Map()
    override def toString: String =
      s"Total ${details.values.map(_.amount).sum} bytes from below callstacks:\n" +
        s"${details.values.mkString("\n")}"

    override def add(addr: Long, amount: Long, callstack: String): Unit =
      details.put(addr, MemoryUsageDetail(addr, amount, callstack))

    override def remove(addr: Long, amount: Long): Unit =
      details.remove(addr)
  }

  private val muPerThreads = new ConcurrentHashMap[Long, PerThreadMemoryUsage]()
  private val addr2threadId = new ConcurrentHashMap[Long, java.lang.Long]()

  def onAlloc(addr: Long, amount: Long): Unit = {
    if (BOOKKEEP_MEMORY) {
      bookkeepAlloc(addr, amount)
    }
    if (AllocationRetryCoverageTracker.ENABLED) {
      AllocationRetryCoverageTracker.checkHostAllocation()
    }
  }

  def onFree(ptr: Long, amount: Long): Unit = {
    if (BOOKKEEP_MEMORY) {
      bookkeepFree(ptr, amount)
    }
  }

  private def bookkeepAlloc(addr: Long, amount: Long): Unit = {
    val threadId = Thread.currentThread().getId
    addr2threadId.put(addr, threadId)
    if (BOOKKEEP_MEMORY_CALLSTACK) {
      val mu = muPerThreads.computeIfAbsent(threadId, _ => new PerThreadMemoryUsageInDetails)
      val callstack = Thread.currentThread().getStackTrace.mkString(" at ")
      mu.add(addr, amount, callstack)
    } else {
      val mu = muPerThreads.computeIfAbsent(threadId, _ => new SimplePerThreadMemoryUsage)
      mu.add(addr, amount, null)
    }
  }

  private def bookkeepFree(ptr: Long, amount: Long): Unit = {
    val threadId = addr2threadId.get(ptr)
    if (threadId != null) {
      val mu = muPerThreads.get(threadId)
      if (mu != null) {
        mu.remove(ptr, amount)
      } else {
        logWarning(s"Could not find MemoryUsage for thread $threadId from address $ptr, " +
          s"bytes: $amount")
      }
      addr2threadId.remove(ptr)
    } else {
      logWarning(s"Could not find thread id for address $ptr, bytes: $amount")
    }
  }

  def summary(): String = {
    val sb = new StringBuilder
    sb.append("<<Host Memory Bookkeeping>>\n")
    muPerThreads.forEach((threadId, mu) => {
      sb.append(s"Thread with ID $threadId memory usage: ${mu.toString}\n\n")
    })
    sb.toString()
  }
}
