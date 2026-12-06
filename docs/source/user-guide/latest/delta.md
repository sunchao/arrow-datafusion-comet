<!---
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Delta Lake (experimental)

Comet can execute DSv1 Delta Lake table scans natively. Reads planned by
delta-spark run through Comet's native Parquet scan, inheriting row-group
pruning, page-index pruning, and filter pushdown, with deletion vectors
applied inside the scan.

Support is experimental and explicitly opt-in. Two things are required:

1. The `comet-contrib-delta-spark` contrib jar on the classpath, alongside
   `delta-spark`. It is never bundled into `comet-spark`, and no release
   publishes it yet, so build it from source with the steps in the
   [contrib module README](https://github.com/apache/datafusion-comet/blob/main/contrib/delta-spark/README.md#building-and-testing).
2. `spark.comet.scan.delta.enabled=true`. The default is `false`, so
   the jar alone does nothing.

Unsupported tables and features fall back to Spark's reader. See the
[contrib module README](https://github.com/apache/datafusion-comet/blob/main/contrib/delta-spark/README.md)
for the supported Spark/Delta version matrix and build instructions.

Unlike the core native scan, the Delta scan resolves each data file's datetime
calendar-rebase policy from the file's own writer metadata
(`org.apache.spark.legacyDateTime` and friends), the same way Spark's reader
does, selecting the `datetimeRebaseModeInRead` spec for dates and INT64
timestamps and the `int96RebaseModeInRead` spec for INT96 timestamps, at any
nesting depth. As in Spark, the spec follows the type a column is read as: a
timestamp column read as `TIMESTAMP_NTZ` is never rebased (a `DATE` column read
as `TIMESTAMP_NTZ` keeps the date spec), and a column read as `TIMESTAMP` takes
the datetime spec even when the file marks it as not adjusted to UTC. Dates written with the legacy hybrid Julian/Gregorian calendar
are rebased exactly, timestamps are rebased exactly when the file records a
fixed UTC writer time zone, and ancient values whose calendar cannot be
applied natively (non-UTC legacy writer zones, or files that do not declare a
policy under the `EXCEPTION` read mode) raise an error rather than silently
returning shifted values. Modern values are unaffected: dates from 1582-10-15
onward, and timestamps from 1900-01-01T00:00:00Z onward (Spark's own
rebase cutoff). Disable `spark.comet.scan.delta.enabled` for such tables to
read them through Spark.

## Skip files using broadcast join keys

On Spark 4.0 and 4.1, set
`spark.comet.scan.delta.broadcastFilePruning.enabled=true` to let Delta use
keys from a Spark or Comet broadcast hash join when it selects files. This requires
adaptive query execution and the native Delta scan.

For example, suppose `sales` is partitioned by region and each file covers a
narrow range of products. A lookup joins on both region and product. If the join
has already built the lookup and it contains only products 7 and 900, Delta
can skip a file covering products 100 through 200, even in a matching region.
Comet supplies separate equalities for the two products so Delta can skip
files between them. The join still checks both keys and preserves duplicate
matches. The extra predicate applies only to file selection.

The optimization currently handles inner joins with integer keys, exactly
one of which is a data column. Both paths accept at most 512 build rows
and 32 distinct data keys. For a Spark broadcast, Comet reads the existing
hash table if its estimated size is at most 128 MiB. For a Comet broadcast,
the driver opens the existing Arrow streams and extracts the key column.
It limits compressed input to 4 MiB, total decompressed input to 8 MiB and
the Arrow reader's buffer allocation to 8 MiB. These are separate limits.
If Comet cannot read every key, it keeps the original file selection.

Comet also skips this optimization for unsupported probe expressions,
such as a cast that could raise an error on a row the join would discard.
A Comet join evaluates its build keys in each task. When those keys are
computed expressions, Comet keeps the scan because removing every task
could hide an error in a build key.

Delta runs another metadata query on the same snapshot. This can add time
when many files cover the same range or lack usable statistics. Compare
the scan's file count and total query time before enabling it for a workload.

## Configuration

<!-- This table is hand-maintained (the doc build cannot see the contrib's config provider) and
guarded by DeltaScanContribSuite, which checks every DeltaScanConf entry's key, doc, and default. -->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.scan.delta.broadcastFilePruning.enabled` | Let Delta skip files using integer keys from a small Spark or Comet broadcast hash join that adaptive query execution has already materialized. This adds a Delta metadata query and can slow scans when file statistics overlap. | false |
| `spark.comet.scan.delta.broadcastFilePruning.minFiles` | Minimum number of files in the prepared Delta scan before Comet tries broadcast file pruning. | 512 |
| `spark.comet.scan.delta.dv.maxDeletedRowsPerFile` | Upper bound on a single file's deletion-vector cardinality (deleted row count) the native Delta scan will claim. Applying a deletion vector expands it into per-row selectors that are held in memory. This bound caps one file's selectors, not what a task holds: the selectors for every file in a partition stay held until the task finishes. The bound is a deliberately pessimistic planning-time proxy for that memory (deletion vector cardinality, not the exact selector count), so a large but contiguous deletion is declined the same as a large alternating one. Scans whose deletion vectors exceed this bound for any file fall back to Spark's reader. | 1000000 |
| `spark.comet.scan.delta.enabled` | Whether to enable native Delta table scans. When enabled, DSv1 Delta table reads planned by delta-spark are executed through Comet's native Parquet scan, inheriting row-group pruning, page-index pruning, and filter pushdown, with deletion vectors applied inside the scan. Experimental: defaults to false, so adding the contrib jar does not by itself change how any query is read. | false |
<!-- prettier-ignore-end -->

When Spark splits a Parquet file into several tasks, each native Delta scan builds
deletion-vector row selectors only for the row groups owned by its split. Deletion
positions remain relative to the entire file, and positions beyond the file's row
count are still rejected. Each split still fetches and decodes the full deletion
vector and uses the existing conservative whole-file memory admission bound before
building selectors. The per-file cardinality limit above is unchanged.
