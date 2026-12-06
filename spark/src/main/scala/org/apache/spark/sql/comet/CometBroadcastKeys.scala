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

import java.io.ByteArrayInputStream

import scala.collection.mutable

import org.apache.arrow.vector.{BigIntVector, IntVector, SmallIntVector, TinyIntVector}
import org.apache.arrow.vector.ipc.ArrowStreamReader
import org.apache.spark.SparkEnv
import org.apache.spark.io.CompressionCodec
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.types.{ByteType, DataType, IntegerType, LongType, ShortType}
import org.apache.spark.util.io.ChunkedByteBuffer

import org.apache.comet.CometArrowAllocator

/** Recover one complete set of integer keys from a small Arrow broadcast on the driver. */
private[comet] object CometBroadcastKeys {
  private val MaxRows = 512
  private val MaxCompressedBytes = 4 * 1024 * 1024
  private val MaxDecodedBytes = 8 * 1024 * 1024

  def read(rows: Long, bytes: Long, column: Int, dataType: DataType)(
      chunks: => Array[ChunkedByteBuffer]): Option[Seq[Literal]] = {
    if (rows <= 0 || rows > MaxRows || bytes <= 0 || bytes > MaxCompressedBytes) return None

    val streams = chunks.iterator
    val codec = CompressionCodec.createCodec(SparkEnv.get.conf)
    val keys = mutable.LinkedHashSet.empty[Literal]
    var remaining = MaxDecodedBytes
    var seen = 0L
    val allocator = CometArrowAllocator.newChildAllocator("broadcast-keys", 0, MaxDecodedBytes)
    try {
      while (streams.hasNext) {
        // Bound the entire decompressed IPC stream, including metadata, before Arrow uses its
        // length fields to allocate buffers. A small compressed payload can expand substantially.
        val in = codec.compressedInputStream(streams.next().toInputStream())
        val ipc =
          try in.readNBytes(remaining + 1)
          finally in.close()
        if (ipc.length > remaining) return None
        remaining -= ipc.length
        val reader = new ArrowStreamReader(new ByteArrayInputStream(ipc), allocator)
        try {
          val root = reader.getVectorSchemaRoot
          if (!reader.getDictionaryVectors.isEmpty) return None
          val vector = root.getVector(column)
          (dataType, vector) match {
            case (ByteType, _: TinyIntVector) | (ShortType, _: SmallIntVector) |
                (IntegerType, _: IntVector) | (LongType, _: BigIntVector) =>
            case _ => return None
          }
          while (reader.loadNextBatch()) {
            seen += root.getRowCount
            if (seen > rows) return None
            var i = 0
            while (i < root.getRowCount) {
              if (!vector.isNull(i)) keys += Literal(vector.getObject(i), dataType)
              i += 1
            }
          }
        } finally reader.close()
      }
      if (seen == rows && keys.nonEmpty) Some(keys.toVector) else None
    } finally allocator.close()
  }
}
