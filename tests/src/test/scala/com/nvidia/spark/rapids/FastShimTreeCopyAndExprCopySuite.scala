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

import com.nvidia.spark.rapids.shims.{ShimBinaryExpression, ShimUnaryExpression}
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression, ExprId, Literal}
import org.apache.spark.sql.catalyst.trees.{Origin, TreeNodeTag}
import org.apache.spark.sql.rapids.aggregate.GpuExtractChunk32
import org.apache.spark.sql.types.{DataType, DecimalType, IntegerType, LongType, MetadataBuilder}

private case class TestShimUnaryExpr(child: Expression, tagVal: Int)
    extends ShimUnaryExpression {
  override def dataType: DataType = child.dataType
  override def doGenCode(
      ctx: org.apache.spark.sql.catalyst.expressions.codegen.CodegenContext,
      ev: org.apache.spark.sql.catalyst.expressions.codegen.ExprCode):
      org.apache.spark.sql.catalyst.expressions.codegen.ExprCode =
    throw new UnsupportedOperationException
}

private case class TestShimBinaryInterleaved(
    label: String,
    left: Expression,
    scale: Int,
    right: Expression)
    extends ShimBinaryExpression {
  override def dataType: DataType = left.dataType
  override def doGenCode(
      ctx: org.apache.spark.sql.catalyst.expressions.codegen.CodegenContext,
      ev: org.apache.spark.sql.catalyst.expressions.codegen.ExprCode):
      org.apache.spark.sql.catalyst.expressions.codegen.ExprCode =
    throw new UnsupportedOperationException
}

private case class TestShimOtherArgsUnary(child: Expression)(val extra: String)
    extends ShimUnaryExpression {
  override def otherCopyArgs: Seq[AnyRef] = extra :: Nil
  override def dataType: DataType = child.dataType
  override def doGenCode(
      ctx: org.apache.spark.sql.catalyst.expressions.codegen.CodegenContext,
      ev: org.apache.spark.sql.catalyst.expressions.codegen.ExprCode):
      org.apache.spark.sql.catalyst.expressions.codegen.ExprCode =
    throw new UnsupportedOperationException
}

class FastShimTreeCopyAndExprCopySuite extends AnyFunSuite {

  private val sampleTag = TreeNodeTag[String]("test.fast.copy.tag")

  test("ShimUnaryExpression fast copy preserves origin, tags, non-child args, and identity") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val orig = Origin(line = Some(42), startPosition = Some(7))
    val expr = org.apache.spark.sql.catalyst.trees.CurrentOrigin.withOrigin(orig) {
      TestShimUnaryExpr(a, 99)
    }
    expr.setTagValue(sampleTag, "kept")

    val same = expr.withNewChildren(Seq(a))
    assert(same eq expr)

    val updated = expr.withNewChildren(Seq(b)).asInstanceOf[TestShimUnaryExpr]
    assert(updated.child eq b)
    assert(updated.tagVal == 99)
    assert(updated.origin == orig)
    assert(updated.getTagValue(sampleTag).contains("kept"))
  }

  test("ShimBinaryExpression handles aliased left/right and interleaved non-child args") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val c = AttributeReference("c", IntegerType)()

    // First encounter has left eq right; must fall back without poisoning slot cache.
    val aliased = TestShimBinaryInterleaved("lbl", left = a, scale = 5, right = a)
    val fromAliased =
      aliased.withNewChildren(Seq(b, c)).asInstanceOf[TestShimBinaryInterleaved]
    assert(fromAliased.left eq b)
    assert(fromAliased.right eq c)
    assert(fromAliased.label == "lbl")
    assert(fromAliased.scale == 5)

    // Subsequent distinct call populates cache and preserves interleaved args and slot order.
    val updatedDistinct =
      fromAliased.withNewChildren(Seq(c, a)).asInstanceOf[TestShimBinaryInterleaved]
    assert(updatedDistinct.left eq c)
    assert(updatedDistinct.right eq a)
    assert(updatedDistinct.label == "lbl")
    assert(updatedDistinct.scale == 5)

    assert(updatedDistinct.withNewChildren(Seq(c, a)) eq updatedDistinct)
  }

  test("ShimUnaryExpression falls back cleanly for custom otherCopyArgs") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val expr = TestShimOtherArgsUnary(a)("preserved")
    val updated = expr.withNewChildren(Seq(b)).asInstanceOf[TestShimOtherArgsUnary]
    assert(updated.child eq b)
    assert(updated.extra == "preserved")
  }

  test("GpuCaseWhen caches children and preserves branches, elseValue, and tags") {
    val cond1 = Literal.TrueLiteral
    val cond2 = Literal.FalseLiteral
    val val1 = Literal(1)
    val val2 = Literal(2)
    val else1 = Literal(3)
    val else2 = Literal(4)

    val cw = GpuCaseWhen(Seq((cond1, val1)), Some(else1))
    cw.setTagValue(sampleTag, "cw")
    assert(cw.children eq cw.children)
    assert(cw.withNewChildren(Seq(cond1, val1, else1)) eq cw)

    val cwUpdated = cw.withNewChildren(Seq(cond2, val2, else2)).asInstanceOf[GpuCaseWhen]
    assert(cwUpdated.branches == Seq((cond2, val2)))
    assert(cwUpdated.elseValue.contains(else2))
    assert(cwUpdated.getTagValue(sampleTag).contains("cw"))

    val cwNoElse = GpuCaseWhen(Seq((cond1, val1)), None)
    val cwNoElseUpdated = cwNoElse.withNewChildren(Seq(cond2, val2)).asInstanceOf[GpuCaseWhen]
    assert(cwNoElseUpdated.branches == Seq((cond2, val2)))
    assert(cwNoElseUpdated.elseValue.isEmpty)
  }

  test("GpuAlias, GpuCast, and GpuExtractChunk32 fast copy preserve metadata and tags") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val meta = new MetadataBuilder().putString("k", "v").build()
    val eid = ExprId(12345L)
    val alias = GpuAlias(a, "x")(
      exprId = eid, qualifier = Seq("tbl"), explicitMetadata = Some(meta))
    alias.setTagValue(sampleTag, "alias")
    assert(alias.withNewChildren(Seq(a)) eq alias)
    val alias2 = alias.withNewChildren(Seq(b)).asInstanceOf[GpuAlias]
    assert(alias2.child eq b)
    assert(alias2.exprId == eid)
    assert(alias2.qualifier == Seq("tbl"))
    assert(alias2.explicitMetadata.contains(meta))
    assert(alias2.getTagValue(sampleTag).contains("alias"))

    val orig = Origin(line = Some(77))
    val cast = GpuCast(a, LongType, ansiMode = true)(orig)
    cast.setTagValue(sampleTag, "cast")
    assert(cast.withNewChildren(Seq(a)) eq cast)
    val cast2 = cast.withNewChildren(Seq(b)).asInstanceOf[GpuCast]
    assert(cast2.child eq b)
    assert(cast2.ansiMode)
    assert(cast2.origin == orig)
    assert(cast2.getTagValue(sampleTag).contains("cast"))

    val decA = AttributeReference("d1", DecimalType(20, 2))()
    val decB = AttributeReference("d2", DecimalType(20, 2))()
    val chunk = GpuExtractChunk32(decA, chunkIdx = 2, replaceNullsWithZero = true)
    chunk.setTagValue(sampleTag, "chunk")
    assert(chunk.withNewChildren(Seq(decA)) eq chunk)
    val chunk2 = chunk.withNewChildren(Seq(decB)).asInstanceOf[GpuExtractChunk32]
    assert(chunk2.data eq decB)
    assert(chunk2.chunkIdx == 2)
    assert(chunk2.replaceNullsWithZero)
    assert(chunk2.getTagValue(sampleTag).contains("chunk"))
  }
}
