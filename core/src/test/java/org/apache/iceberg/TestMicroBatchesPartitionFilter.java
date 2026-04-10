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
package org.apache.iceberg;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

@ExtendWith(ParameterizedTestExtension.class)
public class TestMicroBatchesPartitionFilter extends TestBase {
  @TempDir private File testTableDir = null;

  public static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.IntegerType.get()),
          required(2, "boolean", Types.BooleanType.get()),
          required(3, "int", Types.IntegerType.get()),
          required(4, "long", Types.LongType.get()),
          required(5, "float", Types.FloatType.get()),
          required(6, "double", Types.DoubleType.get()),
          required(7, "date", Types.DateType.get()),
          required(8, "string", Types.StringType.get()),
          required(9, "uuid", Types.UUIDType.get()));

  @TestTemplate
  public void testIdentityPartitionFilterBoolean() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("boolean").build();

    TestTables.TestTable table =
        TestTables.create(testTableDir, "partition_test", SCHEMA, spec, formatVersion);

    table
        .newAppend()
        .appendFile(file("A", spec, "boolean=true"))
        .appendFile(file("B", spec, "boolean=false"))
        .appendFile(file("C", spec, "boolean=true"))
        .appendFile(file("D", spec, "boolean=false"))
        .appendFile(file("E", spec, "boolean=true"))
        .commit();

    MicroBatches.MicroBatch batch =
        MicroBatches.from(table.snapshot(1L), table.io())
            .specsById(table.specs())
            .generate(0, 6, Long.MAX_VALUE, true, Map.of("boolean", "true"));

    assertThat(batch.snapshotId()).isEqualTo(1L);
    assertThat(batch.startFileIndex()).isEqualTo(0);
    assertThat(batch.endFileIndex()).isEqualTo(3);
    assertThat(batch.sizeInBytes()).isEqualTo(30);
    assertThat(batch.lastIndexOfSnapshot()).isTrue();

    filesMatch(Lists.newArrayList("A", "C", "E"), filesToScan(batch.tasks()));
  }

  @TestTemplate
  public void testIdentityPartitionFilterInt() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("int").build();

    TestTables.TestTable table =
        TestTables.create(testTableDir, "partition_test", SCHEMA, spec, formatVersion);

    table
        .newAppend()
        .appendFile(file("A", spec, "int=1"))
        .appendFile(file("B", spec, "int=2"))
        .appendFile(file("C", spec, "int=1"))
        .appendFile(file("D", spec, "int=2"))
        .appendFile(file("E", spec, "int=1"))
        .commit();

    MicroBatches.MicroBatch batch =
        MicroBatches.from(table.snapshot(1L), table.io())
            .specsById(table.specs())
            .generate(0, 6, Long.MAX_VALUE, true, Map.of("int", "1"));

    assertThat(batch.snapshotId()).isEqualTo(1L);
    assertThat(batch.startFileIndex()).isEqualTo(0);
    assertThat(batch.endFileIndex()).isEqualTo(3);
    assertThat(batch.sizeInBytes()).isEqualTo(30);
    assertThat(batch.lastIndexOfSnapshot()).isTrue();

    filesMatch(Lists.newArrayList("A", "C", "E"), filesToScan(batch.tasks()));
  }

  @TestTemplate
  public void testIdentityPartitionFilterLong() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("long").build();

    TestTables.TestTable table =
        TestTables.create(testTableDir, "partition_test", SCHEMA, spec, formatVersion);

    table
        .newAppend()
        .appendFile(file("A", spec, "long=1"))
        .appendFile(file("B", spec, "long=2"))
        .appendFile(file("C", spec, "long=1"))
        .appendFile(file("D", spec, "long=2"))
        .appendFile(file("E", spec, "long=1"))
        .commit();

    MicroBatches.MicroBatch batch =
        MicroBatches.from(table.snapshot(1L), table.io())
            .specsById(table.specs())
            .generate(0, 6, Long.MAX_VALUE, true, Map.of("long", "1"));

    assertThat(batch.snapshotId()).isEqualTo(1L);
    assertThat(batch.startFileIndex()).isEqualTo(0);
    assertThat(batch.endFileIndex()).isEqualTo(3);
    assertThat(batch.sizeInBytes()).isEqualTo(30);
    assertThat(batch.lastIndexOfSnapshot()).isTrue();

    filesMatch(Lists.newArrayList("A", "C", "E"), filesToScan(batch.tasks()));
  }

  @TestTemplate
  public void testIdentityPartitionFilterFloat() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("float").build();

    TestTables.TestTable table =
        TestTables.create(testTableDir, "partition_test", SCHEMA, spec, formatVersion);

    table
        .newAppend()
        .appendFile(file("A", spec, "float=1.23"))
        .appendFile(file("B", spec, "float=4.56"))
        .appendFile(file("C", spec, "float=1.23"))
        .appendFile(file("D", spec, "float=4.56"))
        .appendFile(file("E", spec, "float=1.23"))
        .commit();

    MicroBatches.MicroBatch batch =
        MicroBatches.from(table.snapshot(1L), table.io())
            .specsById(table.specs())
            .generate(0, 6, Long.MAX_VALUE, true, Map.of("float", "1.23"));

    assertThat(batch.snapshotId()).isEqualTo(1L);
    assertThat(batch.startFileIndex()).isEqualTo(0);
    assertThat(batch.endFileIndex()).isEqualTo(3);
    assertThat(batch.sizeInBytes()).isEqualTo(30);
    assertThat(batch.lastIndexOfSnapshot()).isTrue();

    filesMatch(Lists.newArrayList("A", "C", "E"), filesToScan(batch.tasks()));
  }

  @TestTemplate
  public void testIdentityPartitionFilterDouble() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("double").build();

    TestTables.TestTable table =
        TestTables.create(testTableDir, "partition_test", SCHEMA, spec, formatVersion);

    table
        .newAppend()
        .appendFile(file("A", spec, "double=1.23"))
        .appendFile(file("B", spec, "double=4.56"))
        .appendFile(file("C", spec, "double=1.23"))
        .appendFile(file("D", spec, "double=4.56"))
        .appendFile(file("E", spec, "double=1.23"))
        .commit();

    MicroBatches.MicroBatch batch =
        MicroBatches.from(table.snapshot(1L), table.io())
            .specsById(table.specs())
            .generate(0, 6, Long.MAX_VALUE, true, Map.of("double", "1.23"));

    assertThat(batch.snapshotId()).isEqualTo(1L);
    assertThat(batch.startFileIndex()).isEqualTo(0);
    assertThat(batch.endFileIndex()).isEqualTo(3);
    assertThat(batch.sizeInBytes()).isEqualTo(30);
    assertThat(batch.lastIndexOfSnapshot()).isTrue();

    filesMatch(Lists.newArrayList("A", "C", "E"), filesToScan(batch.tasks()));
  }

  @TestTemplate
  public void testIdentityPartitionFilterDate() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("date").build();

    TestTables.TestTable table =
        TestTables.create(testTableDir, "partition_test", SCHEMA, spec, formatVersion);

    table
        .newAppend()
        .appendFile(file("A", spec, "date=2026-04-08"))
        .appendFile(file("B", spec, "date=2026-04-09"))
        .appendFile(file("C", spec, "date=2026-04-08"))
        .appendFile(file("D", spec, "date=2026-04-09"))
        .appendFile(file("E", spec, "date=2026-04-08"))
        .commit();

    MicroBatches.MicroBatch batch =
        MicroBatches.from(table.snapshot(1L), table.io())
            .specsById(table.specs())
            .generate(0, 6, Long.MAX_VALUE, true, Map.of("date", "2026-04-08"));

    assertThat(batch.snapshotId()).isEqualTo(1L);
    assertThat(batch.startFileIndex()).isEqualTo(0);
    assertThat(batch.endFileIndex()).isEqualTo(3);
    assertThat(batch.sizeInBytes()).isEqualTo(30);
    assertThat(batch.lastIndexOfSnapshot()).isTrue();

    filesMatch(Lists.newArrayList("A", "C", "E"), filesToScan(batch.tasks()));
  }

  @TestTemplate
  public void testIdentityPartitionFilterString() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("string").build();

    TestTables.TestTable table =
        TestTables.create(testTableDir, "partition_test", SCHEMA, spec, formatVersion);

    table
        .newAppend()
        .appendFile(file("A", spec, "string=one"))
        .appendFile(file("B", spec, "string=two"))
        .appendFile(file("C", spec, "string=one"))
        .appendFile(file("D", spec, "string=two"))
        .appendFile(file("E", spec, "string=one"))
        .commit();

    MicroBatches.MicroBatch batch =
        MicroBatches.from(table.snapshot(1L), table.io())
            .specsById(table.specs())
            .generate(0, 6, Long.MAX_VALUE, true, Map.of("string", "one"));

    assertThat(batch.snapshotId()).isEqualTo(1L);
    assertThat(batch.startFileIndex()).isEqualTo(0);
    assertThat(batch.endFileIndex()).isEqualTo(3);
    assertThat(batch.sizeInBytes()).isEqualTo(30);
    assertThat(batch.lastIndexOfSnapshot()).isTrue();

    filesMatch(Lists.newArrayList("A", "C", "E"), filesToScan(batch.tasks()));
  }

  @TestTemplate
  public void testIdentityPartitionFilterUUID() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("uuid").build();

    TestTables.TestTable table =
        TestTables.create(testTableDir, "partition_test", SCHEMA, spec, formatVersion);

    String uuidA = UUID.randomUUID().toString();
    String uuidB = UUID.randomUUID().toString();

    table
        .newAppend()
        .appendFile(file("A", spec, "uuid=" + uuidA))
        .appendFile(file("B", spec, "uuid=" + uuidB))
        .appendFile(file("C", spec, "uuid=" + uuidA))
        .appendFile(file("D", spec, "uuid=" + uuidB))
        .appendFile(file("E", spec, "uuid=" + uuidA))
        .commit();

    MicroBatches.MicroBatch batch =
        MicroBatches.from(table.snapshot(1L), table.io())
            .specsById(table.specs())
            .generate(0, 6, Long.MAX_VALUE, true, Map.of("uuid", uuidA));

    assertThat(batch.snapshotId()).isEqualTo(1L);
    assertThat(batch.startFileIndex()).isEqualTo(0);
    assertThat(batch.endFileIndex()).isEqualTo(3);
    assertThat(batch.sizeInBytes()).isEqualTo(30);
    assertThat(batch.lastIndexOfSnapshot()).isTrue();

    filesMatch(Lists.newArrayList("A", "C", "E"), filesToScan(batch.tasks()));
  }

  @TestTemplate
  public void testBucketPartitionFilter() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).bucket("int", 3).build();

    TestTables.TestTable table =
        TestTables.create(testTableDir, "partition_test", SCHEMA, spec, formatVersion);

    table
        .newAppend()
        .appendFile(file("A", spec, "int_bucket=1"))
        .appendFile(file("B", spec, "int_bucket=2"))
        .appendFile(file("C", spec, "int_bucket=1"))
        .appendFile(file("D", spec, "int_bucket=2"))
        .appendFile(file("E", spec, "int_bucket=1"))
        .commit();

    MicroBatches.MicroBatch batch =
        MicroBatches.from(table.snapshot(1L), table.io())
            .specsById(table.specs())
            .generate(0, 6, Long.MAX_VALUE, true, Map.of("int_bucket", "1"));

    assertThat(batch.snapshotId()).isEqualTo(1L);
    assertThat(batch.startFileIndex()).isEqualTo(0);
    assertThat(batch.endFileIndex()).isEqualTo(3);
    assertThat(batch.sizeInBytes()).isEqualTo(30);
    assertThat(batch.lastIndexOfSnapshot()).isTrue();

    filesMatch(Lists.newArrayList("A", "C", "E"), filesToScan(batch.tasks()));
  }

  private static DataFile file(String name, PartitionSpec spec, String partitionPath) {
    return DataFiles.builder(spec)
        .withPath(name + ".parquet")
        .withFileSizeInBytes(10)
        .withPartitionPath(partitionPath) // easy way to set partition data for now
        .withRecordCount(1)
        .build();
  }

  private static void filesMatch(List<String> expected, List<String> actual) {
    Collections.sort(expected);
    Collections.sort(actual);
    assertThat(actual).isEqualTo(expected);
  }

  private static List<String> filesToScan(Iterable<FileScanTask> tasks) {
    Iterable<String> filesToRead =
        Iterables.transform(
            tasks,
            t -> {
              String path = t.file().location();
              return path.split("\\.")[0];
            });
    return org.apache.iceberg.relocated.com.google.common.collect.Lists.newArrayList(filesToRead);
  }
}
