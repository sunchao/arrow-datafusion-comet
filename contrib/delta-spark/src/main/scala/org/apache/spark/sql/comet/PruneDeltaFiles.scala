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
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildSide}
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
    rewrite(plan)
  }

  private def rewrite(plan: SparkPlan): SparkPlan = {
    // The native Cartesian product was admitted because each input had one partition.
    // Removing the last file under either child would invalidate that decision.
    plan match {
      case _: CometCartesianProductExec => return plan
      // Comet evaluates build keys inside each join task. Pruning the last probe split
      // can hide an error in any such key, including one in an enclosing broadcast join.
      case j: CometBroadcastHashJoinExec
          if !j.leftKeys.forall(_.isInstanceOf[Attribute]) ||
            !j.rightKeys.forall(_.isInstanceOf[Attribute]) =>
        return plan
      case _ =>
    }
    plan.mapChildren(rewrite) match {
      case join: BroadcastHashJoinExec if join.joinType == Inner && join.condition.isEmpty =>
        prune(
          join,
          join.buildSide,
          join.leftKeys,
          join.rightKeys,
          DeltaBroadcastKeys.extract(join, _))
      case join: CometBroadcastHashJoinExec if join.joinType == Inner && join.condition.isEmpty =>
        prune(
          join,
          join.buildSide,
          join.leftKeys,
          join.rightKeys,
          DeltaNativeBroadcastKeys.extract(join, _))
      case other => other
    }
  }

  private def prune(
      join: SparkPlan,
      buildSide: BuildSide,
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      values: Int => Option[Seq[Literal]]): SparkPlan = {
    val (probe, keys) = if (buildSide == BuildLeft) (1, rightKeys) else (0, leftKeys)
    val attrs = keys.collect { case a: Attribute if a.dataType.isInstanceOf[IntegralType] => a }
    if (attrs.size < 2 || attrs.size != keys.size) return join

    try {
      rewriteProbe(join.children(probe), attrs, values)
        .map(pruned => join.withNewChildren(join.children.updated(probe, pruned)))
        .getOrElse(join)
    } catch {
      case NonFatal(e) =>
        logDebug("Keeping the original Delta scan because broadcast keys were unavailable", e)
        join
    }
  }

  // A skipped file never evaluates its filters or projections. Trace direct aliases only and
  // check every expression, even an unrelated payload column that could raise an ANSI error.
  private def rewriteProbe(
      plan: SparkPlan,
      keys: Seq[Attribute],
      values: Int => Option[Seq[Literal]]): Option[SparkPlan] = {
    def descend(mapped: Seq[Attribute]): Option[SparkPlan] =
      rewriteProbe(plan.children.head, mapped, values).map(child =>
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
        scan.pruneByBroadcast(keys, values)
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
