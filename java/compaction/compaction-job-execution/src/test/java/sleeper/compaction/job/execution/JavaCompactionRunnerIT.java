/*
 * Copyright 2022-2026 Crown Copyright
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
package sleeper.compaction.job.execution;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.compaction.core.job.CompactionJob;
import sleeper.compaction.core.job.CompactionRequest;
import sleeper.compaction.core.job.CompactionRunner;
import sleeper.compaction.job.execution.testutils.CompactionRunnerTestBase;
import sleeper.compaction.job.execution.testutils.CompactionRunnerTestData;
import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.properties.model.IngestFileWritingStrategy;
import sleeper.core.row.Row;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.ByteArrayType;
import sleeper.core.schema.type.IntType;
import sleeper.core.schema.type.ListType;
import sleeper.core.schema.type.LongType;
import sleeper.core.schema.type.MapType;
import sleeper.core.schema.type.StringType;
import sleeper.core.statestore.FileReference;
import sleeper.core.statestore.SplitFileReferenceRequest;
import sleeper.core.statestore.testutils.FixedStateStoreProvider;
import sleeper.core.tracker.job.run.RowsProcessed;
import sleeper.core.util.ObjectFactory;
import sleeper.ingest.runner.IngestFactory;
import sleeper.sketches.testutils.SketchesDeciles;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import java.util.stream.LongStream;

import static java.nio.file.Files.createTempDirectory;
import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.compaction.job.execution.testutils.CompactionRunnerTestUtils.assignJobIdToInputFiles;
import static sleeper.compaction.job.execution.testutils.CompactionRunnerTestUtils.createSchemaWithTypesForKeyAndTwoValues;
import static sleeper.core.properties.table.TableProperty.AGGREGATION_CONFIG;
import static sleeper.core.properties.table.TableProperty.INGEST_FILE_WRITING_STRATEGY;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;

class JavaCompactionRunnerIT extends CompactionRunnerTestBase {

    private static final int ROWS_PER_FILE = 100_000;

    @Test
    void shouldMergeFilesWithLongKey() throws Exception {
        // Given
        Schema schema = createSchemaWithTypesForKeyAndTwoValues(new LongType(), new LongType(), new LongType());
        tableProperties.setSchema(schema);
        update(stateStore).initialise(new PartitionsBuilder(schema).singlePartition("root").buildList());

        List<Row> data1 = CompactionRunnerTestData.keyAndTwoValuesSortedEvenLongs();
        List<Row> data2 = CompactionRunnerTestData.keyAndTwoValuesSortedOddLongs();
        FileReference file1 = ingestRowsGetFile(data1);
        FileReference file2 = ingestRowsGetFile(data2);

        CompactionJob compactionJob = compactionFactory().createCompactionJob(List.of(file1, file2), "root");
        assignJobIdToInputFiles(stateStore, compactionJob);

        // When
        runTask(compactionJob);

        // Then
        //  - Read output file and check that it contains the right results
        assertThat(getRowsProcessed(compactionJob)).isEqualTo(new RowsProcessed(200, 200));
        assertThat(CompactionRunnerTestData.readDataFile(schema, compactionJob.getOutputFile()))
                .isEqualTo(CompactionRunnerTestData.combineSortedBySingleKey(data1, data2));
    }

    @Test
    void shouldWriteSketchWhenMergingFiles() throws Exception {
        // Given
        Schema schema = createSchemaWithTypesForKeyAndTwoValues(new LongType(), new LongType(), new LongType());
        tableProperties.setSchema(schema);
        update(stateStore).initialise(new PartitionsBuilder(schema).singlePartition("root").buildList());

        List<Row> data1 = CompactionRunnerTestData.keyAndTwoValuesSortedEvenLongs();
        List<Row> data2 = CompactionRunnerTestData.keyAndTwoValuesSortedOddLongs();
        FileReference file1 = ingestRowsGetFile(data1);
        FileReference file2 = ingestRowsGetFile(data2);

        CompactionJob compactionJob = compactionFactory().createCompactionJob(List.of(file1, file2), "root");
        assignJobIdToInputFiles(stateStore, compactionJob);

        // When
        runTask(compactionJob);

        // Then
        assertThat(SketchesDeciles.from(readSketches(schema, compactionJob.getOutputFile())))
                .isEqualTo(SketchesDeciles.builder()
                        .field("key", deciles -> deciles
                                .min(0L).max(199L)
                                .rank(0.1, 20L).rank(0.2, 40L).rank(0.3, 60L)
                                .rank(0.4, 80L).rank(0.5, 100L).rank(0.6, 120L)
                                .rank(0.7, 140L).rank(0.8, 160L).rank(0.9, 180L))
                        .build());
    }

    @Test
    void shouldOnlyOutputRowsInRegionWhenCompactingFilesOnPartitionThatIsNotALeaf() throws Exception {
        // Given two files written to the root partition, covering keys 0 to 199
        Schema schema = createSchemaWithTypesForKeyAndTwoValues(new LongType(), new LongType(), new LongType());
        tableProperties.setSchema(schema);
        PartitionsBuilder partitions = new PartitionsBuilder(schema).singlePartition("root");
        update(stateStore).initialise(partitions.buildList());
        List<Row> data1 = CompactionRunnerTestData.keyAndTwoValuesSortedEvenLongs();
        List<Row> data2 = CompactionRunnerTestData.keyAndTwoValuesSortedOddLongs();
        FileReference file1 = ingestRowsGetFile(data1);
        FileReference file2 = ingestRowsGetFile(data2);
        // And the root partition is split twice, so the files are referenced on a partition that is not a leaf
        partitions = new PartitionsBuilder(schema)
                .rootFirst("root")
                .splitToNewChildren("root", "L", "R", 100L);
        partitions.applySplit(stateStore, "root");
        partitions.splitToNewChildren("L", "LL", "LR", 50L);
        partitions.applySplit(stateStore, "L");
        // And the files are split to the leaves below the left partition, so references are on L
        update(stateStore).splitFileReferences(List.of(
                SplitFileReferenceRequest.splitFileToChildPartitions(file1, "L", "R"),
                SplitFileReferenceRequest.splitFileToChildPartitions(file2, "L", "R")));
        List<FileReference> leftFiles = stateStore.getFileReferences().stream()
                .filter(file -> file.getPartitionId().equals("L")).toList();
        CompactionJob compactionJob = compactionFactory().createCompactionJob(leftFiles, "L");
        assignJobIdToInputFiles(stateStore, compactionJob);

        // When we compact on L, which has children LL and LR
        runTask(compactionJob);

        // Then the output only holds the rows in L, keys 0 to 99
        List<Row> expected = CompactionRunnerTestData.combineSortedBySingleKey(data1, data2).stream()
                .filter(row -> (long) row.get("key") < 100L)
                .toList();
        assertThat(stateStore.getPartition("L").isLeafPartition()).isFalse();
        assertThat(getRowsProcessed(compactionJob)).isEqualTo(new RowsProcessed(100, 100));
        assertThat(CompactionRunnerTestData.readDataFile(schema, compactionJob.getOutputFile()))
                .isEqualTo(expected);
    }

    @Nested
    @DisplayName("Process string key")
    class ProcessStringKey {
        @Test
        void shouldGenerateTestData200EvenAndOddStrings() {
            // When
            List<Row> evens = CompactionRunnerTestData.keyAndTwoValuesSortedEvenStrings();
            List<Row> odds = CompactionRunnerTestData.keyAndTwoValuesSortedOddStrings();
            List<Row> combined = CompactionRunnerTestData.combineSortedBySingleKey(evens, odds);

            // Then
            assertThat(evens).hasSize(100).elements(0, 99).extracting(e -> e.get("key"))
                    .containsExactly("aa", "hq");
            assertThat(odds).hasSize(100).elements(0, 99).extracting(e -> e.get("key"))
                    .containsExactly("ab", "hr");
            assertThat(combined).hasSize(200)
                    .elements(0, 1, 26, 27, 198, 199).extracting(e -> e.get("key"))
                    .containsExactly("aa", "ab", "ba", "bb", "hq", "hr");
        }

        @Test
        void shouldMergeFilesWithStringKey() throws Exception {
            // Given
            Schema schema = createSchemaWithTypesForKeyAndTwoValues(new StringType(), new StringType(), new LongType());
            tableProperties.setSchema(schema);
            update(stateStore).initialise(new PartitionsBuilder(schema).singlePartition("root").buildList());

            List<Row> data1 = CompactionRunnerTestData.keyAndTwoValuesSortedEvenStrings();
            List<Row> data2 = CompactionRunnerTestData.keyAndTwoValuesSortedOddStrings();
            FileReference file1 = ingestRowsGetFile(data1);
            FileReference file2 = ingestRowsGetFile(data2);

            CompactionJob compactionJob = compactionFactory().createCompactionJob(List.of(file1, file2), "root");
            assignJobIdToInputFiles(stateStore, compactionJob);

            // When
            runTask(compactionJob);

            // Then
            //  - Read output file and check that it contains the right results
            assertThat(getRowsProcessed(compactionJob)).isEqualTo(new RowsProcessed(200, 200));
            assertThat(CompactionRunnerTestData.readDataFile(schema, compactionJob.getOutputFile()))
                    .isEqualTo(CompactionRunnerTestData.combineSortedBySingleKey(data1, data2));
        }
    }

    @Nested
    @DisplayName("Track compaction progress")
    class TrackProgress {

        @Test
        void shouldReportProgress() throws Exception {
            // Given
            Schema schema = createSchemaWithTypesForKeyAndTwoValues(new LongType(), new LongType(), new LongType());
            tableProperties.setSchema(schema);
            update(stateStore).initialise(new PartitionsBuilder(schema).singlePartition("root").buildList());

            List<Row> data1 = CompactionRunnerTestData.keyAndTwoValuesSortedEvenLongs();
            List<Row> data2 = CompactionRunnerTestData.keyAndTwoValuesSortedOddLongs();
            FileReference file1 = ingestRowsGetFile(data1);
            FileReference file2 = ingestRowsGetFile(data2);

            CompactionJob compactionJob = compactionFactory().createCompactionJob(List.of(file1, file2), "root");
            assignJobIdToInputFiles(stateStore, compactionJob);

            AtomicLong progressCount = new AtomicLong(0);

            // When
            runTask(compactionJob, hadoopConfigForECS(), l -> progressCount.set(l));

            // Then
            //  - Read output file and check that it contains the right results
            assertThat(progressCount.get()).isEqualTo(200);
            assertThat(getRowsProcessed(compactionJob)).isEqualTo(new RowsProcessed(200, 200));
            assertThat(CompactionRunnerTestData.readDataFile(schema, compactionJob.getOutputFile()))
                    .isEqualTo(CompactionRunnerTestData.combineSortedBySingleKey(data1, data2));
        }

        @Test
        void shouldReceivePeriodicProgressUpdatesWithShortInterval() throws Exception {
            // Given
            Schema schema = createSchemaWithTypesForKeyAndTwoValues(new LongType(), new LongType(), new LongType());
            tableProperties.setSchema(schema);
            update(stateStore).initialise(new PartitionsBuilder(schema).singlePartition("root").buildList());
            FileReference file1 = ingestRowsGetFile(rowsWithEveryOtherKey(0, ROWS_PER_FILE));
            FileReference file2 = ingestRowsGetFile(rowsWithEveryOtherKey(1, ROWS_PER_FILE));
            CompactionJob compactionJob = compactionFactory().createCompactionJob(List.of(file1, file2), "root");
            List<Long> progressUpdates = new CopyOnWriteArrayList<>();

            // When
            compactWithProgressInterval(compactionJob, progressUpdates::add, Duration.ofMillis(10));

            // Then
            assertThat(progressUpdates)
                    .as("periodic progress updates before the final update")
                    .hasSizeGreaterThan(1)
                    .endsWith(2L * ROWS_PER_FILE);
        }

        private List<Row> rowsWithEveryOtherKey(long firstKey, int numRows) {
            return LongStream.range(0, numRows)
                    .mapToObj(i -> new Row(Map.of("key", firstKey + 2 * i, "value1", i, "value2", i)))
                    .toList();
        }

        private void compactWithProgressInterval(CompactionJob job, LongConsumer progressCallback, Duration interval) throws Exception {
            CompactionRunner runner = new JavaCompactionRunner(ObjectFactory.noUserJars(), hadoopConfigForECS(), createSketchesStore());
            runner.compact(CompactionRequest.builder()
                    .job(job)
                    .tableProperties(tableProperties)
                    .region(stateStore.getPartition(job.getPartitionId()).getRegion())
                    .progressCallback(progressCallback)
                    .progressCallbackInterval(interval)
                    .build());
        }
    }

    @Nested
    @DisplayName("Process byte array key")
    class ProcessByteArrayKey {

        @Test
        void shouldGenerateTestData200EvenAndOddByteArrays() {
            // When
            List<Row> evens = CompactionRunnerTestData.keyAndTwoValuesSortedEvenByteArrays();
            List<Row> odds = CompactionRunnerTestData.keyAndTwoValuesSortedOddByteArrays();
            List<Row> combined = CompactionRunnerTestData.combineSortedBySingleByteArrayKey(evens, odds);

            // Then
            assertThat(evens).hasSize(100)
                    .elements(0, 99).extracting(e -> e.get("key"))
                    .containsExactly(new byte[]{0, 0}, new byte[]{1, 70});
            assertThat(odds).hasSize(100)
                    .elements(0, 99).extracting(e -> e.get("key"))
                    .containsExactly(new byte[]{0, 1}, new byte[]{1, 71});
            assertThat(combined).hasSize(200)
                    .elements(0, 1, 128, 129, 198, 199).extracting(e -> e.get("key"))
                    .containsExactly(
                            new byte[]{0, 0}, new byte[]{0, 1},
                            new byte[]{1, 0}, new byte[]{1, 1},
                            new byte[]{1, 70}, new byte[]{1, 71});
        }

        @Test
        void shouldMergeFilesWithByteArrayKey() throws Exception {
            // Given
            Schema schema = createSchemaWithTypesForKeyAndTwoValues(new ByteArrayType(), new ByteArrayType(), new LongType());
            tableProperties.setSchema(schema);
            update(stateStore).initialise(new PartitionsBuilder(schema).singlePartition("root").buildList());

            List<Row> data1 = CompactionRunnerTestData.keyAndTwoValuesSortedEvenByteArrays();
            List<Row> data2 = CompactionRunnerTestData.keyAndTwoValuesSortedOddByteArrays();
            FileReference file1 = ingestRowsGetFile(data1);
            FileReference file2 = ingestRowsGetFile(data2);

            CompactionJob compactionJob = compactionFactory().createCompactionJob(List.of(file1, file2), "root");
            assignJobIdToInputFiles(stateStore, compactionJob);

            // When
            runTask(compactionJob);

            // Then
            //  - Read output file and check that it contains the right results
            assertThat(getRowsProcessed(compactionJob)).isEqualTo(new RowsProcessed(200, 200));
            assertThat(CompactionRunnerTestData.readDataFile(schema, compactionJob.getOutputFile()))
                    .isEqualTo(CompactionRunnerTestData.combineSortedBySingleByteArrayKey(data1, data2));
        }

        @Test
        void shouldMergeFilesSortedWithBytesOf128OrMoreInKey() throws Exception {
            // Given
            Schema schema = byteArrayKeySchema();
            tableProperties.setSchema(schema);
            update(stateStore).initialise(new PartitionsBuilder(schema).singlePartition("root").buildList());
            FileReference file1 = ingestRowsGetFile(List.of(byteArrayKeyRow(200, 1, 1L), byteArrayKeyRow(10, 1, 1L)));
            FileReference file2 = ingestRowsGetFile(List.of(byteArrayKeyRow(130, 1, 1L), byteArrayKeyRow(20, 1, 1L)));

            CompactionJob compactionJob = compactionFactory().createCompactionJob(List.of(file1, file2), "root");
            assignJobIdToInputFiles(stateStore, compactionJob);

            // When
            runTask(compactionJob);

            // Then
            assertThat(CompactionRunnerTestData.readDataFile(schema, file1)).containsExactly(byteArrayKeyRow(10, 1, 1L), byteArrayKeyRow(200, 1, 1L));
            assertThat(CompactionRunnerTestData.readDataFile(schema, file2)).containsExactly(byteArrayKeyRow(20, 1, 1L), byteArrayKeyRow(130, 1, 1L));
            assertThat(CompactionRunnerTestData.readDataFile(schema, compactionJob.getOutputFile())).containsExactly(
                    byteArrayKeyRow(10, 1, 1L), byteArrayKeyRow(20, 1, 1L), byteArrayKeyRow(130, 1, 1L), byteArrayKeyRow(200, 1, 1L));
        }

        @Test
        void shouldAggregateRowsWithSameKeyWhenFilesHaveBytesOf128OrMoreInKey() throws Exception {
            // Given
            Schema schema = byteArrayKeySchema();
            tableProperties.setSchema(schema);
            tableProperties.set(AGGREGATION_CONFIG, "sum(value)");
            update(stateStore).initialise(new PartitionsBuilder(schema).singlePartition("root").buildList());
            FileReference file1 = ingestRowsGetFile(List.of(byteArrayKeyRow(200, 1, 1L), byteArrayKeyRow(10, 1, 1L)));
            FileReference file2 = ingestRowsGetFile(List.of(byteArrayKeyRow(130, 1, 1L), byteArrayKeyRow(10, 1, 1L)));

            CompactionJob compactionJob = compactionFactory().createCompactionJob(List.of(file1, file2), "root");
            assignJobIdToInputFiles(stateStore, compactionJob);

            // When
            runTask(compactionJob);

            // Then
            assertThat(CompactionRunnerTestData.readDataFile(schema, compactionJob.getOutputFile())).containsExactly(
                    byteArrayKeyRow(10, 1, 2L), byteArrayKeyRow(130, 1, 1L), byteArrayKeyRow(200, 1, 1L));
        }

        @Test
        void shouldKeepRowsWithBytesOf128OrMoreInKeyWhenCompactingFilesWrittenForEachPartition() throws Exception {
            // Given
            Schema schema = byteArrayKeySchema();
            tableProperties.setSchema(schema);
            tableProperties.setEnum(INGEST_FILE_WRITING_STRATEGY, IngestFileWritingStrategy.ONE_FILE_PER_LEAF);
            update(stateStore).initialise(new PartitionsBuilder(schema)
                    .rootFirst("root")
                    .splitToNewChildren("root", "L", "R", new byte[]{60})
                    .buildList());
            List<Row> rows = List.of(byteArrayKeyRow(10, 1, 1L), byteArrayKeyRow(30, 1, 1L), byteArrayKeyRow(110, 1, 1L),
                    byteArrayKeyRow(130, 1, 1L), byteArrayKeyRow(200, 1, 1L), byteArrayKeyRow(250, 1, 1L));
            ingestRows(rows);
            ingestRows(rows);
            CompactionJob leftJob = compactionFactory().createCompactionJob(stateStore.getFileReferences().stream()
                    .filter(file -> file.getPartitionId().equals("L")).toList(), "L");
            CompactionJob rightJob = compactionFactory().createCompactionJob(stateStore.getFileReferences().stream()
                    .filter(file -> file.getPartitionId().equals("R")).toList(), "R");
            assignJobIdToInputFiles(stateStore, leftJob);
            assignJobIdToInputFiles(stateStore, rightJob);

            // When
            runTask(leftJob);
            runTask(rightJob);

            // Then
            assertThat(CompactionRunnerTestData.readDataFile(schema, leftJob.getOutputFile())).containsExactly(
                    byteArrayKeyRow(10, 1, 1L), byteArrayKeyRow(10, 1, 1L), byteArrayKeyRow(30, 1, 1L), byteArrayKeyRow(30, 1, 1L));
            assertThat(CompactionRunnerTestData.readDataFile(schema, rightJob.getOutputFile())).containsExactly(
                    byteArrayKeyRow(110, 1, 1L), byteArrayKeyRow(110, 1, 1L), byteArrayKeyRow(130, 1, 1L), byteArrayKeyRow(130, 1, 1L),
                    byteArrayKeyRow(200, 1, 1L), byteArrayKeyRow(200, 1, 1L), byteArrayKeyRow(250, 1, 1L), byteArrayKeyRow(250, 1, 1L));
        }

        private Schema byteArrayKeySchema() {
            return Schema.builder()
                    .rowKeyFields(new Field("key", new ByteArrayType()))
                    .valueFields(new Field("value", new LongType()))
                    .build();
        }

        private Row byteArrayKeyRow(int firstByte, int secondByte, long value) {
            return new Row(Map.of("key", new byte[]{(byte) firstByte, (byte) secondByte}, "value", value));
        }

        private void ingestRows(List<Row> rows) throws Exception {
            IngestFactory.builder()
                    .objectFactory(ObjectFactory.noUserJars())
                    .localDir(createTempDirectory(tempDir, null).toString())
                    .stateStoreProvider(FixedStateStoreProvider.singleTable(tableProperties, stateStore))
                    .instanceProperties(instanceProperties)
                    .build().ingestFromRowIterator(tableProperties, rows.iterator());
        }
    }

    @Test
    void shouldMergeFilesWithNullableValueField() throws Exception {
        // Given
        Schema schema = Schema.builder()
                .rowKeyFields(new Field("key", new StringType()))
                .valueFields(
                        new Field("value1", new StringType(), true),
                        new Field("value2", new ByteArrayType(), true),
                        new Field("value3", new IntType(), true),
                        new Field("value4", new LongType(), true),
                        new Field("value5", new ListType(new StringType()), true),
                        new Field("value6", new MapType(new StringType(), new LongType()), true))
                .build();
        tableProperties.setSchema(schema);
        update(stateStore).initialise(new PartitionsBuilder(schema).singlePartition("root").buildList());
        Row rowWithValue = new Row();
        rowWithValue.put("key", "a");
        rowWithValue.put("value1", "hello");
        rowWithValue.put("value2", new byte[]{1, 2, 3, 4});
        rowWithValue.put("value3", 100);
        rowWithValue.put("value4", 1000L);
        rowWithValue.put("value5", List.of("a", "b", "c"));
        rowWithValue.put("value6", Map.of("x", 1L));
        Row rowWithNulls = new Row();
        rowWithNulls.put("key", "b");
        rowWithNulls.put("value1", null);
        rowWithNulls.put("value2", null);
        rowWithNulls.put("value3", null);
        rowWithNulls.put("value4", null);
        rowWithNulls.put("value5", null);
        rowWithNulls.put("value6", null);
        Row rowWithSomeNulls = new Row();
        rowWithSomeNulls.put("key", "c");
        rowWithSomeNulls.put("value1", null);
        rowWithSomeNulls.put("value2", new byte[]{9, 8, 7, 6, 5});
        rowWithSomeNulls.put("value3", null);
        rowWithSomeNulls.put("value4", 1_000_000L);
        rowWithSomeNulls.put("value5", null);
        rowWithSomeNulls.put("value6", Map.of("y", 100L));
        FileReference file1 = ingestRowsGetFile(List.of(rowWithValue, rowWithSomeNulls));
        FileReference file2 = ingestRowsGetFile(List.of(rowWithNulls));
        CompactionJob compactionJob = compactionFactory().createCompactionJob(List.of(file1, file2), "root");
        assignJobIdToInputFiles(stateStore, compactionJob);

        // When
        runTask(compactionJob);

        // Then
        assertThat(getRowsProcessed(compactionJob)).isEqualTo(new RowsProcessed(3, 3));
        assertThat(CompactionRunnerTestData.readDataFile(schema, compactionJob.getOutputFile()))
                .containsExactly(rowWithValue, rowWithNulls, rowWithSomeNulls);
    }
}
