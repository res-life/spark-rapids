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

import org.apache.hadoop.conf.Configuration
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.{SparkConf, SparkContext}

class GpuBroadcastHadoopConfCacheSuite extends AnyFunSuite {

  private def withSparkContext(body: SparkContext => Unit): Unit = {
    val conf = new SparkConf(false)
      .setMaster("local[1]")
      .setAppName("GpuBroadcastHadoopConfCacheSuite")
      .set("spark.ui.enabled", "false")
      .set("spark.driver.host", "127.0.0.1")
      .set("spark.driver.bindAddress", "127.0.0.1")
    val sc = new SparkContext(conf)
    try {
      body(sc)
    } finally {
      sc.stop()
    }
  }

  test("reuses broadcast for identical configurations and isolates caller mutations") {
    withSparkContext { sc =>
      val c1 = new Configuration(false)
      c1.set("k1", "v1")
      c1.set("k2", "v2")

      val c2 = new Configuration(false)
      c2.set("k2", "v2")
      c2.set("k1", "v1")

      val bc1 = GpuBroadcastHadoopConfCache.getOrCreate(sc, c1)
      val bc2 = GpuBroadcastHadoopConfCache.getOrCreate(sc, c2)
      assert(bc1.id == bc2.id)

      // Mutating caller's Configuration must not affect cached broadcast value
      c1.set("k1", "mutated")
      assert(bc1.value.value.get("k1") == "v1")

      val bc3 = GpuBroadcastHadoopConfCache.getOrCreate(sc, c1)
      assert(bc3.id != bc1.id)
      assert(bc3.value.value.get("k1") == "mutated")
    }
  }
}
