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

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.delta.stats.{DeltaDataSkippingType, PreparedDeltaFileIndex}
import org.apache.spark.sql.execution.datasources.{FileIndex, HadoopFsRelation, PartitionDirectory}
import org.apache.spark.sql.types.StructType

import org.apache.comet.contrib.delta.{CometDeltaNativeScan, DeltaScanConf}

private[comet] object DeltaBroadcastFilePruning {
  // Bound the additional expression Delta evaluates against the statistics of every file.
  private val MaxValues = 32

  def predicate(
      scan: CometDeltaNativeScanExec,
      keys: Seq[Attribute],
      values: Int => Option[Seq[Literal]]): Option[Expression] = {
    val index = scan.relation.location match {
      case p: PreparedDeltaFileIndex => p
      case _ => return None
    }
    val prepared = index.preparedScan
    if (scan.filePruningFilter.isDefined || keys.size < 2 ||
      prepared.files.size < DeltaScanConf.COMET_DELTA_BROADCAST_FILE_PRUNING_MIN_FILES.get() ||
      prepared.dataSkippingType == DeltaDataSkippingType.limit ||
      prepared.dataSkippingType == DeltaDataSkippingType.filteredLimit ||
      index.metadata.columnMappingMode.name != "none" ||
      CometDeltaNativeScan.isDvShape(scan.originalPlan)) {
      return None
    }

    def matches(schema: StructType, a: Attribute): Boolean =
      schema.exists(f => f.name == a.name && f.dataType == a.dataType)
    def bound(k: Attribute): Boolean = scan.output.filter(_.exprId == k.exprId) match {
      case Seq(a) => a.name == k.name && a.dataType == k.dataType
      case _ => false
    }
    if (!keys.forall(bound)) return None
    val partitions = scan.relation.partitionSchema
    val (key, ordinal) = keys.zipWithIndex.filterNot(k => matches(partitions, k._1)) match {
      case Seq((k, i)) if matches(scan.requiredSchema, k) => (k, i)
      case _ => return None
    }

    // Match the filters CometScanExec passes to listFiles. Otherwise Delta already has to
    // reselect files and the prepared list gives us no useful lower bound on the scan size.
    val static = scan.runtimeFilters.filterNot(_.exists(_.isInstanceOf[PlanExpression[_]]))
    val filters = ExpressionSet(static ++ scan.originalPlan.dataFilters)
    if (filters != prepared.allFilters && filters != prepared.filtersUsedForSkipping) {
      return None
    }

    // Delta reduces an IN list to a single min/max interval. Keep sparse values separate so
    // a file between two keys can be skipped.
    def disjunction(literals: Seq[Literal]): Expression = {
      if (literals.size == 1) EqualTo(key, literals.head)
      else {
        val (left, right) = literals.splitAt(literals.size / 2)
        Or(disjunction(left), disjunction(right))
      }
    }
    values(ordinal)
      .filter(v =>
        v.nonEmpty && v.size <= MaxValues && v.forall(l =>
          l.dataType == key.dataType && l.value != null))
      .filter(_ => !prepared.files.exists(_.deletionVector != null))
      .map(disjunction)
  }

  def forListing(relation: HadoopFsRelation, filter: Expression): HadoopFsRelation =
    relation.location match {
      case index: PreparedDeltaFileIndex =>
        relation.copy(location = new PrunedFileIndex(index, filter))(relation.sparkSession)
      case _ => relation
    }

  // Only the split planner sees this index. Preserve Delta's original partition rows, file
  // metadata and order. Dynamic partition filters still run over the retained directories.
  private class PrunedFileIndex(index: PreparedDeltaFileIndex, filter: Expression)
      extends FileIndex {
    override def rootPaths: Seq[Path] = index.rootPaths
    override def inputFiles: Array[String] = index.inputFiles
    override def refresh(): Unit = index.refresh()
    override def sizeInBytes: Long = index.sizeInBytes
    override def partitionSchema: StructType = index.partitionSchema
    override def metadataOpsTimeNs: Option[Long] = index.metadataOpsTimeNs

    override def listFiles(
        partitionFilters: Seq[Expression],
        dataFilters: Seq[Expression]): Seq[PartitionDirectory] = {
      val original = index.listFiles(partitionFilters, dataFilters)
      val snapshot = index.preparedScan.scannedSnapshot
      val selected = snapshot.filesForScan(partitionFilters ++ dataFilters :+ filter).files
      if (selected.size >= index.preparedScan.files.size) return original

      // Use the same path conversion Delta used to create the original file statuses.
      val paths = selected.iterator.map(f => index.absolutePath(f.path)).toSet
      original.flatMap { dir =>
        val kept = dir.files.filter(f => paths.contains(f.getPath))
        if (kept.isEmpty) None else Some(dir.copy(files = kept))
      }
    }
  }
}
