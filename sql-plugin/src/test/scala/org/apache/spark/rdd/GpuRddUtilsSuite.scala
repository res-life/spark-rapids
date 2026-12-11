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
package org.apache.spark.rdd

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.util.CallSite

class GpuRddUtilsSuite extends AnyFunSuite {

  private def withSparkContext(body: SparkContext => Unit): Unit = {
    val conf = new SparkConf(false)
      .setMaster("local[1]")
      .setAppName("GpuRddUtilsSuite")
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

  test("withCachedCallSite caches call site, restores on exit/exception, and preserves outer") {
    withSparkContext { sc =>
      assert(sc.getLocalProperty(CallSite.SHORT_FORM) == null)
      assert(sc.getLocalProperty(CallSite.LONG_FORM) == null)

      val innerCs = GpuRddUtils.withCachedCallSite(sc) {
        assert(sc.getLocalProperty(CallSite.SHORT_FORM) != null)
        assert(sc.getLocalProperty(CallSite.LONG_FORM) != null)
        sc.getCallSite()
      }
      assert(innerCs.shortForm.nonEmpty)
      assert(sc.getLocalProperty(CallSite.SHORT_FORM) == null)
      assert(sc.getLocalProperty(CallSite.LONG_FORM) == null)

      intercept[IllegalStateException] {
        GpuRddUtils.withCachedCallSite(sc) {
          assert(sc.getLocalProperty(CallSite.SHORT_FORM) != null)
          throw new IllegalStateException("boom")
        }
      }
      assert(sc.getLocalProperty(CallSite.SHORT_FORM) == null)

      sc.setLocalProperty(CallSite.SHORT_FORM, "outer-short")
      sc.setLocalProperty(CallSite.LONG_FORM, "outer-long")
      try {
        GpuRddUtils.withCachedCallSite(sc) {
          assert(sc.getLocalProperty(CallSite.SHORT_FORM) == "outer-short")
          assert(sc.getLocalProperty(CallSite.LONG_FORM) == "outer-long")
        }
        assert(sc.getLocalProperty(CallSite.SHORT_FORM) == "outer-short")
        assert(sc.getLocalProperty(CallSite.LONG_FORM) == "outer-long")
      } finally {
        sc.setLocalProperty(CallSite.SHORT_FORM, null)
        sc.setLocalProperty(CallSite.LONG_FORM, null)
      }
    }
  }

  test("mapPartitionsNoClean constructs MapPartitionsRDD directly") {
    withSparkContext { sc =>
      val base = sc.parallelize(Seq(1, 2, 3, 4), 2)
      val mapped = GpuRddUtils.mapPartitionsNoClean(
        base,
        (_: org.apache.spark.TaskContext, _: Int, it: Iterator[Int]) => it.map(_ * 10))
      assert(mapped.collect().sorted.sameElements(Array(10, 20, 30, 40)))
    }
  }
}
