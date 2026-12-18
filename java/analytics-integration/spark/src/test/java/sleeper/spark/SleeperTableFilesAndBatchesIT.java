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
package sleeper.spark;

import org.apache.spark.sql.Dataset;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.model.IngestFileWritingStrategy;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.row.Row;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.ListType;
import sleeper.core.schema.type.LongType;
import sleeper.core.schema.type.StringType;
import sleeper.core.statestore.FileReference;
import sleeper.core.statestore.SplitFileReferences;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogs;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static java.nio.file.Files.createTempDirectory;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.sum;
import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.DATA_BUCKET;
import static sleeper.core.properties.instance.CommonProperty.FILE_SYSTEM;
import static sleeper.core.properties.instance.TableDefaultProperty.DEFAULT_INGEST_PARTITION_FILE_WRITER_TYPE;
import static sleeper.core.properties.table.TableProperty.INGEST_FILE_WRITING_STRATEGY;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;

public class SleeperTableFilesAndBatchesIT extends SleeperTableITBase {
    @Nested
    @DisplayName("Read more rows than fit in one Arrow record batch")
    class ReadMultipleRecordBatches {
        // DataFusion returns rows in Arrow record batches of up to 8192 rows, and each batch is passed to Spark as
        // one columnar batch. There are 15,000 rows in each leaf partition, so each one is read as at least 2 batches.
        private static final int ROWS_PER_PARTITION = 15_000;
        private static final int TOTAL_ROWS = 2 * ROWS_PER_PARTITION;
        private static final String VALUE = "value";
        private static final String LONG_LIST = "longList";
        private static final List<String> FIELDS = List.of(KEY, VALUE, LONG_LIST);

        private static final Schema BATCH_SCHEMA = Schema.builder()
                .rowKeyFields(new Field(KEY, new LongType()))
                .valueFields(
                        new Field(VALUE, new StringType()),
                        new Field(LONG_LIST, new ListType(new LongType())))
                .build();

        // The table is written once and shared by all the tests in this class.
        @TempDir
        private static Path sharedDir;
        private static InstanceProperties sharedInstanceProperties;
        private static TableProperties table;
        private static StateStore tableStateStore;
        private static List<Row> tableRows;

        @BeforeAll
        static void writeTable() throws Exception {
            sharedInstanceProperties = createTestInstanceProperties();
            sharedInstanceProperties.set(DEFAULT_INGEST_PARTITION_FILE_WRITER_TYPE, "direct");
            sharedInstanceProperties.set(FILE_SYSTEM, "file://");
            sharedInstanceProperties.set(DATA_BUCKET, createTempDirectory(sharedDir, null).toString());
            table = createTestTableProperties(sharedInstanceProperties, BATCH_SCHEMA);
            tableStateStore = InMemoryTransactionLogStateStore.create(table, new InMemoryTransactionLogs());
            tableRows = LongStream.range(0, TOTAL_ROWS)
                    .mapToObj(ReadMultipleRecordBatches::batchRow)
                    .toList();
            update(tableStateStore).initialise(new PartitionsBuilder(table)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", (long) ROWS_PER_PARTITION)
                    .buildList());
            // Two ingests: one with even keys and one with odd keys. Each leaf partition has two files and the rows
            // must be interleaved when they are merged
            ingest(sharedInstanceProperties, sharedDir, table, tableStateStore, tableRows.stream().filter(row -> longKey(row) % 2 == 0).toList());
            ingest(sharedInstanceProperties, sharedDir, table, tableStateStore, tableRows.stream().filter(row -> longKey(row) % 2 == 1).toList());
        }

        @Test
        void shouldReadAllRows() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(collectSortedByKey(df, FIELDS)).isEqualTo(expected(tableRows, row -> true, FIELDS));
        }

        @Test
        void shouldReadMoreThanOneBatchPerLeafPartition() {
            // Given
            Dataset<org.apache.spark.sql.Row> df = table();

            // When
            long rowsRead = df.collectAsList().size();

            // Then
            assertThat(rowsRead).isEqualTo(TOTAL_ROWS);
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
            assertThat(numInputBatches(df)).isGreaterThanOrEqualTo(4);
        }

        @Test
        void shouldReadRowsOfOneLeafPartitionInRowKeyOrder() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).lt((long) ROWS_PER_PARTITION));

            // Then
            assertThat(collect(df, FIELDS)).isEqualTo(expected(tableRows, row -> longKey(row) < ROWS_PER_PARTITION, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByRowKeyRangeLargerThanOneBatch() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(2_000L).and(col(KEY).lt(28_000L)));

            // Then
            assertThat(collectSortedByKey(df, FIELDS))
                    .isEqualTo(expected(tableRows, row -> longKey(row) >= 2_000L && longKey(row) < 28_000L, FIELDS));
        }

        @Test
        void shouldFilterByValueMatchingRowsInEveryBatch() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(VALUE).equalTo("value-42"));

            // Then
            assertThat(collectSortedByKey(df, FIELDS))
                    .isEqualTo(expected(tableRows, row -> longKey(row) % 100 == 42, FIELDS))
                    .hasSize(TOTAL_ROWS / 100);
        }

        @Test
        void shouldSelectListColumn() {
            // Given
            List<String> fields = List.of(KEY, LONG_LIST);

            // When
            Dataset<org.apache.spark.sql.Row> df = table().select(KEY, LONG_LIST);

            // Then
            assertThat(collectSortedByKey(df, fields)).isEqualTo(expected(tableRows, row -> true, fields));
        }

        @Test
        void shouldAggregateOverAllBatches() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().agg(count(col(KEY)).as("rows"), sum(col(KEY)).as("keySum"));

            // Then
            assertThat(collect(df, List.of("rows", "keySum")))
                    .containsExactly(List.of((long) TOTAL_ROWS, (long) TOTAL_ROWS * (TOTAL_ROWS - 1) / 2));
        }

        @Test
        void shouldLimitToFewerRowsThanOneBatch() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().limit(10);

            // Then
            assertThat(df.collectAsList()).hasSize(10);
        }

        @Test
        void shouldLimitToMoreRowsThanOneBatch() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().limit(10_000);

            // Then
            assertThat(collect(df, FIELDS)).hasSize(10_000).doesNotHaveDuplicates();
        }

        private Dataset<org.apache.spark.sql.Row> table() {
            return sleeperTable(sharedInstanceProperties, table, tableStateStore);
        }

        private List<List<Object>> collectSortedByKey(Dataset<org.apache.spark.sql.Row> df, List<String> fields) {
            return collect(df, fields).stream()
                    .sorted(Comparator.comparing(row -> (Long) row.get(fields.indexOf(KEY))))
                    .toList();
        }

        private static long longKey(Row row) {
            return (long) row.get(KEY);
        }

        private static Row batchRow(long key) {
            return new Row(Map.of(KEY, key, VALUE, "value-" + key % 100, LONG_LIST, List.of(key, key * 2)));
        }
    }

    @Nested
    @DisplayName("Read file references that have been split")
    class ReadFilesSharedBetweenPartitions {
        private static final String VALUE = "value";
        private static final List<String> FIELDS = List.of(KEY, VALUE);

        private final Schema schema = Schema.builder()
                .rowKeyFields(new Field(KEY, new LongType()))
                .valueFields(new Field(VALUE, new StringType()))
                .build();
        private final TableProperties table = createTestTableProperties(instanceProperties, schema);
        private final StateStore tableStateStore = InMemoryTransactionLogStateStore.create(table, new InMemoryTransactionLogs());
        private final PartitionsBuilder partitions = new PartitionsBuilder(table).rootFirst("root");
        private final List<Row> tableRows = LongStream.range(0, 100).mapToObj(ReadFilesSharedBetweenPartitions::sharedRow).toList();

        @BeforeEach
        void setUp() throws Exception {
            // All the rows are written to one file in the root partition; no splitting has happened yet
            update(tableStateStore).initialise(partitions.buildList());
            ingest(table, tableStateStore, tableRows);
        }

        @Test
        void shouldReadEachRowOnceWhenFileIsOnParentOfLeafPartitions() {
            // Given
            splitPartition("root", "left", "right", 50L);

            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(partitionsWithFileReferences()).containsExactly("root");
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldReadEachRowOnceWhenFileReferenceIsSplitBetweenLeafPartitions() {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitFileReferences();

            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(partitionsWithFileReferences()).containsExactly("left", "right");
            assertThat(filenames()).hasSize(1);
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldCountEachRowOnceWhenFileReferenceIsSplitBetweenLeafPartitions() {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitFileReferences();

            // When
            long rows = table().count();

            // Then
            assertThat(rows).isEqualTo(100);
        }

        @Test
        void shouldFilterByRowKeyRangeInOneLeafPartitionWhenFileIsOnParent() {
            // Given
            splitPartition("root", "left", "right", 50L);

            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(10L).and(col(KEY).lt(20L)));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> longKey(row) >= 10 && longKey(row) < 20, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByRowKeyRangeInOneLeafPartitionWhenFileReferenceIsSplit() {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitFileReferences();

            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(60L).and(col(KEY).lt(70L)));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> longKey(row) >= 60 && longKey(row) < 70, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByRowKeyRangeAcrossSplitPointWhenFileReferenceIsSplit() {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitFileReferences();

            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(45L).and(col(KEY).lt(55L)));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> longKey(row) >= 45 && longKey(row) < 55, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterByExactRowKeyAtSplitPointWhenFileReferenceIsSplit() {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitFileReferences();

            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).equalTo(50L));

            // Then
            assertThat(collect(df, FIELDS)).containsExactly(List.of(50L, "value-50"));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByValueWhenFileReferenceIsSplit() {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitFileReferences();

            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(VALUE).isin("value-49", "value-50"));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrder(List.of(49L, "value-49"), List.of(50L, "value-50"));
        }

        @Test
        void shouldReadSharedFileTogetherWithFilesWrittenAfterSplit() throws Exception {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitFileReferences();
            // Rows are written to a separate file for each leaf partition, with the same keys as in the shared file
            table.setEnum(INGEST_FILE_WRITING_STRATEGY, IngestFileWritingStrategy.ONE_FILE_PER_LEAF);
            List<Row> laterRows = LongStream.range(0, 100).mapToObj(i -> sharedRow(i, "later-" + i)).toList();
            ingest(table, tableStateStore, laterRows);

            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(filenames()).hasSize(3);
            List<List<Object>> expectedRows = new ArrayList<>(expected(tableRows, row -> true, FIELDS));
            expectedRows.addAll(expected(laterRows, row -> true, FIELDS));
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expectedRows);
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldReadEachRowOnceWhenFileIsOnGrandparentOfLeafPartitions() {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitPartition("left", "left-left", "left-right", 25L);

            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(partitionsWithFileReferences()).containsExactly("root");
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(3);
        }

        @Test
        void shouldReadEachRowOnceWhenFileReferenceIsOnBothLeafAndNonLeafPartitions() {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitFileReferences();
            splitPartition("left", "left-left", "left-right", 25L);

            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(partitionsWithFileReferences()).containsExactly("left", "right");
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(3);
        }

        @Test
        void shouldReadEachRowOnceWhenFileReferenceIsSplitTwice() {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitFileReferences();
            splitPartition("left", "left-left", "left-right", 25L);
            splitFileReferences();

            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(partitionsWithFileReferences()).containsExactly("left-left", "left-right", "right");
            assertThat(filenames()).hasSize(1);
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(3);
        }

        @Test
        void shouldFilterByRowKeyRangeInOneLeafPartitionWhenFileReferenceIsSplitTwice() {
            // Given
            splitPartition("root", "left", "right", 50L);
            splitFileReferences();
            splitPartition("left", "left-left", "left-right", 25L);
            splitFileReferences();

            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(25L).and(col(KEY).lt(50L)));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> longKey(row) >= 25 && longKey(row) < 50, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        private Dataset<org.apache.spark.sql.Row> table() {
            return sleeperTable(table, tableStateStore);
        }

        private void splitPartition(String partitionId, String leftId, String rightId, long splitPoint) {
            partitions.splitToNewChildren(partitionId, leftId, rightId, splitPoint);
            partitions.applySplit(tableStateStore, partitionId);
        }

        private void splitFileReferences() {
            SplitFileReferences.from(tableStateStore).splitAllToLeaves();
        }

        private List<String> partitionsWithFileReferences() {
            return tableStateStore.getFileReferences().stream().map(FileReference::getPartitionId).sorted().toList();
        }

        private List<String> filenames() {
            return tableStateStore.getFileReferences().stream().map(FileReference::getFilename).distinct().toList();
        }

        private long longKey(Row row) {
            return (long) row.get(KEY);
        }

        private static Row sharedRow(long key) {
            return sharedRow(key, "value-" + key);
        }

        private static Row sharedRow(long key, String value) {
            return new Row(Map.of(KEY, key, VALUE, value));
        }
    }
}
