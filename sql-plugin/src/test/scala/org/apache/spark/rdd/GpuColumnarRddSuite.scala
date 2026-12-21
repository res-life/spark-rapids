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

import java.io.{ByteArrayOutputStream, ObjectOutputStream}

import com.nvidia.spark.rapids._
import com.nvidia.spark.rapids.Arm.withResource
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Ascending, AttributeReference, NamedExpression, SortOrder}
import org.apache.spark.sql.execution.{SparkPlan, SubqueryExec}
import org.apache.spark.sql.rapids.{GpuGreaterThan, GpuScalarSubquery}
import org.apache.spark.sql.types.LongType

class GpuColumnarRddSuite extends AnyFunSuite {
  // A bound scalar subquery can carry both its physical plan and its canonicalized form.
  private class CheckPlanCapture(subquery: SubqueryExec)
      extends ObjectOutputStream(new ByteArrayOutputStream()) {
    private val allowed = Seq(subquery, subquery.canonicalized)
    enableReplaceObject(true)

    override protected def replaceObject(obj: AnyRef): AnyRef = obj match {
      case plan: SparkPlan if !allowed.exists(_.exists(_ eq plan)) =>
        fail(s"Task closure captured ${plan.nodeName}")
      case other => other
    }
  }

  test("columnar RDDs do not capture the enclosing plan or add an operation scope") {
    val spark = SparkSession.builder().master("local[1]")
      .config(RapidsConf.OP_TIME_TRACKING_RDD_ENABLED.key, "false")
      .getOrCreate()
    try {
      val id = AttributeReference("id", LongType, nullable = false)()
      // An empty range has no upstream task closure of its own.
      val input = GpuRangeExec(0L, 0L, 1L, 1, Seq(id), 1024L)
      val order = Seq(SortOrder(id, Ascending))
      val projection = List(GpuAlias(id, "key")())
      val subquery = SubqueryExec("scalar", input.copy(end = 1L))
      val scalar = GpuScalarSubquery(subquery, NamedExpression.newExprId)
      val operators = Seq[GpuExec](
        GpuProjectExec(projection, input)(),
        GpuFilterExec(GpuGreaterThan(id, GpuLiteral(0L)), input)(),
        GpuProjectExec(List(GpuAlias(scalar, "value")()), input)(),
        GpuFilterExec(GpuGreaterThan(id, scalar), input)(),
        GpuCoalesceBatches(GpuProjectExec(Nil, input)(), RequireSingleBatch),
        GpuCoalesceBatches(input, TargetSize(1024L)),
        GpuCoalesceBatches(input, BatchedByKey(order)(order)),
        GpuShuffleCoalesceExec(input, 1024L),
        GpuSortExec(order, false, input, OutOfCoreSort)(order),
        GpuSortExec(order, false, input, SortEachBatch)(order),
        GpuGlobalLimitExec(3, input, offset = 1),
        GpuTopN(3, order, projection, input, offset = 1)(order),
        GpuTopN(3, order, input.output, input)(order))

      operators.foreach { op =>
        withClue(s"${op.nodeName}: ") {
          // Bypass SparkPlan.executeQuery's outer SQL scope to detect mapPartitions.withScope.
          val rdd = op.doExecuteColumnar()
          assert(rdd.isInstanceOf[MapPartitionsRDD[_, _]])
          assert(rdd.scope.isEmpty)
          withResource(new CheckPlanCapture(subquery)) { out =>
            out.writeObject(rdd)
          }
        }
      }
    } finally {
      spark.stop()
    }
  }
}
