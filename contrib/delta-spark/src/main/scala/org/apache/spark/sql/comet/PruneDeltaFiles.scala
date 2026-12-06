/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.spark.sql.comet

import scala.util.control.NonFatal

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.BuildLeft
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ColumnarToRowExec, DeltaBroadcastKeys, FilterExec, InSubqueryExec, ProjectExec, SparkPlan}
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.types._

import org.apache.comet.CometSparkSessionExtensions.isSpark40Plus
import org.apache.comet.contrib.delta.DeltaScanConf

/** Use only the final join's own broadcast, after Comet has decided which operators to keep. */
object PruneDeltaFiles extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    if (!DeltaScanConf.COMET_DELTA_BROADCAST_FILE_PRUNING_ENABLED.get(conf) ||
      !isSpark40Plus || !conf.adaptiveExecutionEnabled) {
      return plan
    }
    plan.transformUp {
      case join: BroadcastHashJoinExec if join.joinType == Inner && join.condition.isEmpty =>
        try {
          prune(join).getOrElse(join)
        } catch {
          case NonFatal(e) =>
            logDebug("Keeping the original Delta scan because broadcast keys were unavailable", e)
            join
        }
    }
  }

  private def prune(join: BroadcastHashJoinExec): Option[SparkPlan] = {
    val buildLeft = join.buildSide == BuildLeft
    val keys = if (buildLeft) join.rightKeys else join.leftKeys
    val attrs = keys.collect { case a: Attribute if a.dataType.isInstanceOf[IntegralType] => a }
    if (attrs.size < 2 || attrs.size != keys.size) return None

    val probe = if (buildLeft) join.right else join.left
    rewriteProbe(probe, attrs, join).map { pruned =>
      join.withNewChildren(if (buildLeft) Seq(join.left, pruned) else Seq(pruned, join.right))
    }
  }

  // A skipped file never evaluates its filters or projections. Trace direct aliases only and
  // check every expression, even an unrelated payload column that could raise an ANSI error.
  private def rewriteProbe(
      plan: SparkPlan,
      keys: Seq[Attribute],
      join: BroadcastHashJoinExec): Option[SparkPlan] = {
    def descend(mapped: Seq[Attribute]): Option[SparkPlan] =
      rewriteProbe(plan.children.head, mapped, join).map(child =>
        plan.withNewChildren(Seq(child)))

    def project(columns: Seq[NamedExpression]): Option[SparkPlan] = {
      val pairs = columns.collect {
        case a: Attribute => a -> a
        case alias @ Alias(a: Attribute, _) => alias.toAttribute -> a
      }
      val input = AttributeMap(pairs)
      if (pairs.size == columns.size && keys.forall(input.contains)) {
        descend(keys.map(input.apply))
      } else None
    }

    plan match {
      case scan: CometDeltaNativeScanExec
          if scan.dataFilters.forall(safe) && scan.runtimeFilters.forall(safePartitionFilter) &&
            scan.requiredSchema.forall(f => safeRead(f.dataType)) =>
        scan.pruneByBroadcast(keys, ordinal => DeltaBroadcastKeys.extract(join, ordinal))
      case _: ColumnarToRowExec | _: CometColumnarToRowExec => descend(keys)
      case f: FilterExec if safe(f.condition) => descend(keys)
      case f: CometFilterExec if safe(f.condition) => descend(keys)
      case p: ProjectExec => project(p.projectList)
      case p: CometProjectExec => project(p.projectList)
      case _ => None
    }
  }

  // Reading legacy dates and timestamps can itself raise a calendar rebasing error.
  private def safeRead(t: DataType): Boolean = t match {
    case _: NumericType | BooleanType | StringType | BinaryType => true
    case _ => false
  }

  private def safePartitionFilter(e: Expression): Boolean = e match {
    case DynamicPruningExpression(in: InSubqueryExec) => in.child.isInstanceOf[Attribute]
    case DynamicPruningExpression(Literal(true, BooleanType)) => true
    case other => safe(other)
  }

  private def safe(e: Expression): Boolean = e match {
    case _: Attribute | _: Literal => true
    case _: IsNull | _: IsNotNull | _: And | _: Or | _: Not => e.children.forall(safe)
    case c: BinaryComparison if c.left.dataType.isInstanceOf[IntegralType] =>
      c.children.forall(safe)
    case _ => false
  }
}
