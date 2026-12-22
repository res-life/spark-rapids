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

import org.apache.spark.sql.internal.SQLConf

/**
 * Caches RapidsConf per SQLConf instance using a lightweight fingerprint of all active conf
 * entries so repeated AQE/planning passes reuse parsed lazy vals without re-copying SQLConf maps.
 */
object GpuRapidsConfCache {
  private final class Entry(
      val size: Int,
      val hash: Long,
      val conf: RapidsConf)

  private val cache = new java.util.WeakHashMap[SQLConf, Entry]()

  private def fingerprint(sqlConf: SQLConf): (Int, Long) = {
    val all = sqlConf.getAllConfs
    var h = 1125899906842597L
    var count = 0
    val it = all.iterator
    while (it.hasNext) {
      val kv = it.next()
      val k = kv._1
      if (k.startsWith("spark.rapids.") || k.startsWith("spark.sql.")) {
        val kh = k.hashCode.toLong
        val vh = if (kv._2 != null) kv._2.hashCode.toLong else 0L
        h ^= ((kh * 0x9E3779B97F4A7C15L) ^ java.lang.Long.rotateLeft(vh, 17))
        count += 1
      }
    }
    (count, h)
  }

  def get(sqlConf: SQLConf): RapidsConf = {
    val (sz, fp) = fingerprint(sqlConf)
    cache.synchronized {
      val existing = cache.get(sqlConf)
      if (existing != null && existing.size == sz && existing.hash == fp) {
        return existing.conf
      }
    }
    val fresh = new RapidsConf(sqlConf)
    cache.synchronized {
      cache.put(sqlConf, new Entry(sz, fp, fresh))
    }
    fresh
  }
}
