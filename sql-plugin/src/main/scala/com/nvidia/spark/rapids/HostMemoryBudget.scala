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

import java.util.concurrent.atomic.{AtomicLong, LongAdder}

/**
 * Lock-free off-heap host memory budget and per-tier allocation accounting.
 *
 * Tracks live bytes separately across pinned pool, pooled pageable, and raw off-heap
 * tiers, enforces optional bounded non-pinned limits via overflow-safe CAS, and exposes
 * usage ratio and size-feasibility checks without global monitor locking.
 */
private[rapids] final class HostMemoryBudget(
    val pinnedLimit: Long,
    val pageableLimit: Long,
    val nonPinnedLimit: Long) {
  val isUnlimited: Boolean = nonPinnedLimit < 0L
  val isPinnedOnly: Boolean = nonPinnedLimit == 0L
  val maxTierLimit: Long = math.max(math.max(pinnedLimit, pageableLimit), nonPinnedLimit)
  val totalLimit: Long = {
    if (isUnlimited) {
      Long.MaxValue
    } else {
      pinnedLimit + pageableLimit + nonPinnedLimit
    }
  }

  private val pinnedAllocated = new LongAdder()
  private val pageableAllocated = new LongAdder()
  private val unlimitedRawAllocated = new LongAdder()
  private val boundedRawAllocated = new AtomicLong(0L)

  def getPinnedAllocated: Long = pinnedAllocated.sum()

  def getPageableAllocated: Long = pageableAllocated.sum()

  def getRawAllocated: Long = {
    if (isUnlimited) {
      unlimitedRawAllocated.sum()
    } else {
      boundedRawAllocated.get()
    }
  }

  def getCurrentAllocated: Long = {
    getRawAllocated + pageableAllocated.sum() + pinnedAllocated.sum()
  }

  def getUsageRatio: Double = {
    if (totalLimit == Long.MaxValue) {
      0.0
    } else {
      getCurrentAllocated.toDouble / totalLimit.toDouble
    }
  }

  /**
   * Returns true if no backing tier (pinned, pooled pageable, or raw) can ever satisfy
   * a request of `amount` bytes regardless of fallback ordering.
   */
  def canNeverSucceed(amount: Long): Boolean = {
    !isUnlimited && amount > pinnedLimit && amount > pageableLimit && amount > nonPinnedLimit
  }

  def checkSize(amount: Long): Unit = {
    if (canNeverSucceed(amount)) {
      throw new IllegalArgumentException(
        s"The amount requested $amount is larger than the maximum pool size $maxTierLimit")
    }
  }

  def recordPinned(amount: Long): Unit = pinnedAllocated.add(amount)

  def releasePinned(amount: Long): Unit = pinnedAllocated.add(-amount)

  def recordPageable(amount: Long): Unit = pageableAllocated.add(amount)

  def releasePageable(amount: Long): Unit = pageableAllocated.add(-amount)

  def tryReserveRaw(amount: Long): Boolean = {
    if (isUnlimited) {
      unlimitedRawAllocated.add(amount)
      true
    } else if (isPinnedOnly && amount > 0L) {
      false
    } else {
      var reserved = false
      var done = false
      while (!done) {
        val current = boundedRawAllocated.get()
        if (amount > nonPinnedLimit - current) {
          done = true
        } else if (boundedRawAllocated.compareAndSet(current, current + amount)) {
          reserved = true
          done = true
        }
      }
      reserved
    }
  }

  def releaseRaw(amount: Long): Unit = {
    if (isUnlimited) {
      unlimitedRawAllocated.add(-amount)
    } else {
      boundedRawAllocated.addAndGet(-amount)
    }
  }
}
