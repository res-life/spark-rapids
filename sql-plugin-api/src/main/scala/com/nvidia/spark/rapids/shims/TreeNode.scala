/*
 * Copyright (c) 2021-2026, NVIDIA CORPORATION.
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

package com.nvidia.spark.rapids.shims

import java.lang.reflect.Constructor
import java.util.concurrent.ConcurrentHashMap

import org.apache.spark.sql.catalyst.expressions.{BinaryExpression, Expression, TernaryExpression, UnaryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryCommand}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreeNode}
import org.apache.spark.sql.execution.{BinaryExecNode, SparkPlan, UnaryExecNode}

private[shims] object FastShimTreeCopy {
  private final class UnaryMeta(
      val ctor: Constructor[_],
      val arity: Int,
      val childSlot: Int)

  private final class BinaryMeta(
      val ctor: Constructor[_],
      val arity: Int,
      val leftSlot: Int,
      val rightSlot: Int)

  private val FALLBACK = new Object()
  private val unaryCache = new ConcurrentHashMap[Class[_], AnyRef](128)
  private val binaryCache = new ConcurrentHashMap[Class[_], AnyRef](128)

  private def hasCustomOtherCopyArgs(cls: Class[_]): Boolean = {
    try {
      var c: Class[_] = cls
      var found = false
      while (c != null && c != classOf[TreeNode[_]] && !found) {
        try {
          c.getDeclaredMethod("otherCopyArgs")
          found = true
        } catch {
          case _: NoSuchMethodException => c = c.getSuperclass
        }
      }
      found
    } catch {
      case _: Throwable => true
    }
  }

  private def findUniqueCtor(cls: Class[_], arity: Int): Constructor[_] = {
    val ctors = cls.getConstructors
    var matched: Constructor[_] = null
    var dup = false
    var c = 0
    while (c < ctors.length && !dup) {
      if (ctors(c).getParameterCount == arity) {
        if (matched != null) {
          dup = true
          matched = null
        } else {
          matched = ctors(c)
        }
      }
      c += 1
    }
    matched
  }

  private def resolveUnaryMeta[T <: TreeNode[T]](node: T, child: AnyRef): AnyRef = {
    val cls = node.getClass
    val arity = node.productArity
    if (arity <= 0 || hasCustomOtherCopyArgs(cls)) {
      FALLBACK
    } else {
      var slot = -1
      var dup = false
      var i = 0
      while (i < arity && !dup) {
        if (node.productElement(i).asInstanceOf[AnyRef] eq child) {
          if (slot != -1) {
            dup = true
          } else {
            slot = i
          }
        }
        i += 1
      }
      if (dup || slot < 0) {
        FALLBACK
      } else {
        val matched = findUniqueCtor(cls, arity)
        if (matched == null ||
            !matched.getParameterTypes()(slot).isAssignableFrom(child.getClass)) {
          FALLBACK
        } else {
          new UnaryMeta(matched, arity, slot)
        }
      }
    }
  }

  private def resolveBinaryMeta[T <: TreeNode[T]](
      node: T, left: AnyRef, right: AnyRef): AnyRef = {
    val cls = node.getClass
    val arity = node.productArity
    if (arity < 2 || hasCustomOtherCopyArgs(cls)) {
      FALLBACK
    } else {
      var lSlot = -1
      var rSlot = -1
      var dup = false
      var i = 0
      while (i < arity && !dup) {
        val elem = node.productElement(i).asInstanceOf[AnyRef]
        if (elem eq left) {
          if (lSlot >= 0) dup = true else lSlot = i
        } else if (elem eq right) {
          if (rSlot >= 0) dup = true else rSlot = i
        }
        i += 1
      }
      if (dup || lSlot < 0 || rSlot < 0 || lSlot == rSlot) {
        FALLBACK
      } else {
        val matched = findUniqueCtor(cls, arity)
        if (matched == null) {
          FALLBACK
        } else {
          val ptypes = matched.getParameterTypes
          if (!ptypes(lSlot).isAssignableFrom(left.getClass) ||
              !ptypes(rSlot).isAssignableFrom(right.getClass)) {
            FALLBACK
          } else {
            new BinaryMeta(matched, arity, lSlot, rSlot)
          }
        }
      }
    }
  }

  def copyUnary[T <: TreeNode[T]](
      node: T, oldChild: AnyRef, newChild: T): T = {
    if (newChild.asInstanceOf[AnyRef] eq oldChild) {
      node
    } else if (oldChild == null || newChild == null) {
      null.asInstanceOf[T]
    } else {
      val cls = node.getClass
      var meta = unaryCache.get(cls)
      if (meta == null) {
        meta = resolveUnaryMeta(node, oldChild)
        unaryCache.putIfAbsent(cls, meta)
      }
      if (meta ne FALLBACK) {
        val m = meta.asInstanceOf[UnaryMeta]
        if (m.ctor.getParameterTypes()(m.childSlot).isAssignableFrom(newChild.getClass)) {
          val args = new Array[AnyRef](m.arity)
          var i = 0
          while (i < m.arity) {
            args(i) = if (i == m.childSlot) {
              newChild.asInstanceOf[AnyRef]
            } else {
              node.productElement(i).asInstanceOf[AnyRef]
            }
            i += 1
          }
          try {
            val copy = CurrentOrigin.withOrigin(node.origin) {
              m.ctor.newInstance(args: _*).asInstanceOf[T]
            }
            copy.copyTagsFrom(node)
            copy
          } catch {
            case _: Throwable => null.asInstanceOf[T]
          }
        } else {
          null.asInstanceOf[T]
        }
      } else {
        null.asInstanceOf[T]
      }
    }
  }

  def copyBinary[T <: TreeNode[T]](
      node: T, oldLeft: AnyRef, oldRight: AnyRef, newLeft: T, newRight: T): T = {
    if ((newLeft.asInstanceOf[AnyRef] eq oldLeft) &&
        (newRight.asInstanceOf[AnyRef] eq oldRight)) {
      node
    } else if (oldLeft == null || oldRight == null || newLeft == null || newRight == null) {
      null.asInstanceOf[T]
    } else {
      val cls = node.getClass
      var meta = binaryCache.get(cls)
      if (meta == null) {
        if (oldLeft eq oldRight) {
          // Do not cache slot mapping when both children alias the same instance.
          return null.asInstanceOf[T]
        }
        meta = resolveBinaryMeta(node, oldLeft, oldRight)
        binaryCache.putIfAbsent(cls, meta)
      }
      if (meta ne FALLBACK) {
        val m = meta.asInstanceOf[BinaryMeta]
        val ptypes = m.ctor.getParameterTypes
        if (ptypes(m.leftSlot).isAssignableFrom(newLeft.getClass) &&
            ptypes(m.rightSlot).isAssignableFrom(newRight.getClass)) {
          val args = new Array[AnyRef](m.arity)
          var i = 0
          while (i < m.arity) {
            args(i) = if (i == m.leftSlot) {
              newLeft.asInstanceOf[AnyRef]
            } else if (i == m.rightSlot) {
              newRight.asInstanceOf[AnyRef]
            } else {
              node.productElement(i).asInstanceOf[AnyRef]
            }
            i += 1
          }
          try {
            val copy = CurrentOrigin.withOrigin(node.origin) {
              m.ctor.newInstance(args: _*).asInstanceOf[T]
            }
            copy.copyTagsFrom(node)
            copy
          } catch {
            case _: Throwable => null.asInstanceOf[T]
          }
        } else {
          null.asInstanceOf[T]
        }
      } else {
        null.asInstanceOf[T]
      }
    }
  }
}

trait ShimExpression extends Expression {
  override def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression = {
    legacyWithNewChildren(newChildren)
  }
}

trait ShimUnaryExpression extends UnaryExpression {
  override def withNewChildInternal(newChild: Expression): Expression = {
    val fast = FastShimTreeCopy.copyUnary[Expression](this, child, newChild)
    if (fast != null) fast else legacyWithNewChildren(Seq(newChild))
  }
}

trait ShimBinaryExpression extends BinaryExpression {
  override def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Expression = {
    val fast = FastShimTreeCopy.copyBinary[Expression](this, left, right, newLeft, newRight)
    if (fast != null) fast else legacyWithNewChildren(Seq(newLeft, newRight))
  }
}

trait ShimTernaryExpression extends TernaryExpression {
  override def withNewChildrenInternal(
      newFirst: Expression,
      newSecond: Expression,
      newThird: Expression
  ): Expression = {
    legacyWithNewChildren(Seq(newFirst, newSecond, newThird))
  }
}

trait ShimSparkPlan extends SparkPlan {
  override def withNewChildrenInternal(newChildren: IndexedSeq[SparkPlan]): SparkPlan = {
    legacyWithNewChildren(newChildren)
  }
}

trait ShimUnaryExecNode extends UnaryExecNode {
  override def withNewChildInternal(newChild: SparkPlan): SparkPlan = {
    val fast = FastShimTreeCopy.copyUnary[SparkPlan](this, child, newChild)
    if (fast != null) fast else legacyWithNewChildren(Seq(newChild))
  }
}

trait ShimBinaryExecNode extends BinaryExecNode {
  override def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): SparkPlan = {
    val fast = FastShimTreeCopy.copyBinary[SparkPlan](this, left, right, newLeft, newRight)
    if (fast != null) fast else legacyWithNewChildren(Seq(newLeft, newRight))
  }
}

trait ShimUnaryCommand extends UnaryCommand {
  override def withNewChildInternal(newChild: LogicalPlan): LogicalPlan = {
    legacyWithNewChildren(Seq(newChild))
  }
}
