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
package sleeper.query.datafusion;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.ParquetReader;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import sleeper.core.iterator.AgeOffIterator;
import sleeper.core.iterator.closeable.CloseableIterator;
import sleeper.core.iterator.testutil.LimitingConfigStringIterator;
import sleeper.core.partition.PartitionTree;
import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.model.DataEngine;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.range.Range;
import sleeper.core.range.Range.RangeFactory;
import sleeper.core.range.Region;
import sleeper.core.row.Row;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.ByteArrayType;
import sleeper.core.schema.type.LongType;
import sleeper.core.schema.type.StringType;
import sleeper.core.statestore.FileReference;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.testutils.FixedStateStoreProvider;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogs;
import sleeper.core.table.TableFilePaths;
import sleeper.core.tracker.job.run.RowsProcessed;
import sleeper.core.util.ObjectFactory;
import sleeper.example.iterator.SecurityFilteringIterator;
import sleeper.foreign.bridge.FFIContext;
import sleeper.foreign.datafusion.DataFusionAwsConfig;
import sleeper.ingest.runner.IngestFactory;
import sleeper.parquet.row.ParquetReaderIterator;
import sleeper.parquet.row.ParquetRowReaderFactory;
import sleeper.parquet.row.RowReadSupport;
import sleeper.query.core.model.LeafPartitionQuery;
import sleeper.query.core.model.Query;
import sleeper.query.core.model.QueryOrLeafPartitionQuery;
import sleeper.query.core.model.QueryProcessingConfig;
import sleeper.query.core.output.ResultsFileOutput;
import sleeper.query.core.output.ResultsOutputInfo;
import sleeper.query.core.output.ResultsOutputLocation;
import sleeper.query.core.rowretrieval.LeafPartitionQueryExecutor;
import sleeper.query.core.rowretrieval.LeafPartitionRowRetriever;
import sleeper.query.core.rowretrieval.LeafPartitionRowRetrieverProvider;
import sleeper.query.core.rowretrieval.QueryExecutor;
import sleeper.query.core.rowretrieval.QueryPlanner;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static java.nio.file.Files.createTempDirectory;
import static java.util.Collections.reverseOrder;
import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.DATA_BUCKET;
import static sleeper.core.properties.instance.CommonProperty.FILE_SYSTEM;
import static sleeper.core.properties.instance.TableDefaultProperty.DEFAULT_DATA_ENGINE;
import static sleeper.core.properties.instance.TableDefaultProperty.DEFAULT_INGEST_PARTITION_FILE_WRITER_TYPE;
import static sleeper.core.properties.table.TableProperty.AGGREGATION_CONFIG;
import static sleeper.core.properties.table.TableProperty.COMPRESSION_CODEC;
import static sleeper.core.properties.table.TableProperty.FILTERING_CONFIG;
import static sleeper.core.properties.table.TableProperty.ITERATOR_CLASS_NAME;
import static sleeper.core.properties.table.TableProperty.ITERATOR_CONFIG;
import static sleeper.core.properties.table.TableProperty.TABLE_ID;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTablePropertiesWithNoSchema;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;

public class DataFusionLeafPartitionRowRetrieverIT {
    private static final BufferAllocator ALLOCATOR = new RootAllocator();
    private static final FFIContext<DataFusionQueryFunctions> CONTEXT = FFIContext.getFFIContext(DataFusionQueryFunctions.class);

    @TempDir
    public Path tempDir;

    InstanceProperties instanceProperties = createTestInstanceProperties();
    TableProperties tableProperties = createTestTablePropertiesWithNoSchema(instanceProperties);
    StateStore stateStore = InMemoryTransactionLogStateStore.create(tableProperties, new InMemoryTransactionLogs());

    @BeforeEach
    void setUp() throws IOException {
        instanceProperties.set(DEFAULT_INGEST_PARTITION_FILE_WRITER_TYPE, "direct");
        instanceProperties.set(FILE_SYSTEM, "file://");
        instanceProperties.set(DATA_BUCKET, createTempDirectory(tempDir, null).toString());
        instanceProperties.setEnum(DEFAULT_DATA_ENGINE, DataEngine.DATAFUSION_EXPERIMENTAL);
    }

    @AfterAll
    static void afterAll() {
        // Closes resources
        try (ALLOCATOR; CONTEXT) {
        }
    }

    @Test
    void shouldSupportFiltersAndAggregations() {
        // Given
        LeafPartitionRowRetrieverProvider rowRetrieverProvider = new DataFusionLeafPartitionRowRetriever.Provider(
                // DataFusion spends time trying to auth with AWS unless you override it
                DataFusionAwsConfig.overrideEndpoint("dummy"), ALLOCATOR, CONTEXT);
        LeafPartitionRowRetriever rowRetriever = rowRetrieverProvider.getRowRetriever(tableProperties);
        // When
        boolean supportsFiltersAndAggregations = rowRetriever.supportsFiltersAndAggregations();

        // Then
        assertThat(supportsFiltersAndAggregations).isTrue();
    }

    @Test
    void shouldSupportSqlFiltering() {
        // Given
        LeafPartitionRowRetrieverProvider rowRetrieverProvider = new DataFusionLeafPartitionRowRetriever.Provider(
                // DataFusion spends time trying to auth with AWS unless you override it
                DataFusionAwsConfig.overrideEndpoint("dummy"), ALLOCATOR, CONTEXT);
        LeafPartitionRowRetriever rowRetriever = rowRetrieverProvider.getRowRetriever(tableProperties);
        // When
        boolean supportsFiltersAndAggregations = rowRetriever.supportsSqlFiltering();

        // Then
        assertThat(supportsFiltersAndAggregations).isTrue();
    }

    @Test
    void shouldSupportWritingResultsDirectlyToAFile() {
        // Given
        LeafPartitionRowRetriever rowRetriever = new DataFusionLeafPartitionRowRetriever.Provider(
                // DataFusion spends time trying to auth with AWS unless you override it
                DataFusionAwsConfig.overrideEndpoint("dummy"), ALLOCATOR, CONTEXT).getRowRetriever(tableProperties);

        // When / Then
        assertThat(rowRetriever.supportsDirectFileOutput()).isTrue();
    }

    @Nested
    @DisplayName("Multi-threading")
    class MultiThreadStressTest {
        List<Row> rows = makeRows();

        public static final int ROW_COUNT = 10_00;
        public static final int TASK_COUNT = 60;
        public static final int QUERY_COUNT = 50;

        private List<Row> makeRows() {
            List<Row> rows = new ArrayList<>();
            for (int i = 0; i < ROW_COUNT; i++) {
                rows.add(new Row(Map.of("key", (long) i, "value1", (long) i * 10L, "value2", (long) i * 100L)));
            }
            return rows;
        }

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
            ingestData(rows);
        }

        /** Tests that we can sucessfully execute tasks in parallel without segmentation faults. */
        @Test
        void shouldExecuteQueriesInParallel() throws Exception {
            //Given
            ExecutorService es = Executors.newFixedThreadPool(TASK_COUNT);
            Callable<Void> task = () -> {
                // Ensure resources are all local to thread
                try (BufferAllocator allocator = new RootAllocator();
                        FFIContext<DataFusionQueryFunctions> context = FFIContext.getFFIContext(DataFusionQueryFunctions.class)) {
                    LeafPartitionRowRetrieverProvider rowRetrieverProvider = new DataFusionLeafPartitionRowRetriever.Provider(
                            // DataFusion spends time trying to auth with AWS unless you override it
                            DataFusionAwsConfig.overrideEndpoint("dummy"), allocator, context);

                    Query query = queryWithRegionConfig(new Region(rangeFactory().createRange(
                            "key", 1L, true, 10L, true)),
                            QueryProcessingConfig.none());

                    LeafPartitionRowRetriever rowRetriever = rowRetrieverProvider.getRowRetriever(tableProperties);
                    QueryExecutor queryExec = QueryExecutor.makeSerialExecutor(
                            QueryPlanner.initialiseNow(tableProperties, stateStore),
                            new LeafPartitionQueryExecutor(ObjectFactory.noUserJars(), tableProperties, rowRetriever));

                    for (int i = 0; i < QUERY_COUNT; i++) {
                        CloseableIterator<Row> results = queryExec.execute(query);
                        results.forEachRemaining(row -> {
                        });
                    }
                }
                return null;
            };

            // When
            ArrayList<Future<Void>> results = new ArrayList<>();
            for (int i = 0; i < TASK_COUNT; i++) {
                results.add(es.submit(task));
            }

            es.shutdown();

            // Then - all tasks should complete normally
            assertThat(es.awaitTermination(2, TimeUnit.MINUTES)).isTrue();
            assertThat(results).extracting(Future::get).allMatch(e -> e == null);
        }
    }

    @Nested
    @DisplayName("Multi-threading via PerCallDataFusionRowRetrieverProvider")
    class PerCallProviderMultiThreadStressTest {
        public static final int QUERY_COUNT = 50;

        private PartitionTree buildPartitionTree(Schema schema) {
            PartitionsBuilder builder = new PartitionsBuilder(schema).rootFirst("root");
            builder.splitToNewChildren("root", "L", "R", 0L);
            builder.splitToNewChildren("L", "LL", "LR", -10L);
            builder.splitToNewChildren("R", "RL", "RR", 10L);
            builder.splitToNewChildren("LL", "LLL", "LLR", -20L);
            builder.splitToNewChildren("LR", "LRL", "LRR", -5L);
            builder.splitToNewChildren("RL", "RLL", "RLR", 5L);
            builder.splitToNewChildren("RR", "RRL", "RRR", 20L);
            return builder.buildTree();
        }

        private List<Row> makeRows() {
            List<Row> rows = new ArrayList<>();
            for (int i = -100; i < 100; i++) {
                rows.add(new Row(Map.of("key", (long) i, "value1", (long) i * 10L, "value2", (long) i * 100L)));
            }
            return rows;
        }

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(buildPartitionTree(tableProperties.getSchema()));
            ingestData(makeRows());
        }

        /**
         * Tests that we can sucessfully execute tasks in parallel without segmentation faults when using
         * the PerCallDataFusionRowRetrieverProvider.
         */
        @Test
        void shouldExecuteManyQueriesRunningInParallel() throws Exception {
            // Given
            List<Row> expected = makeRows();
            PerCallDataFusionRowRetrieverProvider rowRetrieverProvider = new PerCallDataFusionRowRetrieverProvider(
                    // DataFusion spends time trying to auth with AWS unless you override it
                    DataFusionAwsConfig.overrideEndpoint("dummy"));
            LeafPartitionRowRetriever rowRetriever = rowRetrieverProvider.getRowRetriever(tableProperties);
            ExecutorService executorService = Executors.newFixedThreadPool(5);
            try {
                QueryExecutor queryExec = QueryExecutor.makeParallelExecutor(
                        QueryPlanner.initialiseNow(tableProperties, stateStore),
                        new LeafPartitionQueryExecutor(ObjectFactory.noUserJars(), tableProperties, rowRetriever),
                        executorService);
                Query query = queryWithRegionConfig(new Region(rangeFactory().createRange(
                        "key", -1000L, true, 1000L, true)), QueryProcessingConfig.none());

                // When / Then - run many times, each fanning out to all the leaf partitions in parallel
                for (int i = 0; i < QUERY_COUNT; i++) {
                    List<Row> results = new ArrayList<>();
                    try (CloseableIterator<Row> rows = queryExec.execute(query)) {
                        rows.forEachRemaining(results::add);
                    }
                    assertThat(results).hasSameElementsAs(expected);
                }
            } finally {
                executorService.shutdown();
            }
        }
    }

    @Nested
    @DisplayName("Filtering and Aggregation")
    class FilteringAggregating {
        List<Row> rows = List.of(
                new Row(Map.of("key", 1L, "value1", 10L, "value2", 100L)),
                new Row(Map.of("key", 1L, "value1", 10L, "value2", 200L)),
                new Row(Map.of("key", 1L, "value1", 10L, "value2", 300L)),
                new Row(Map.of("key", 10L, "value1", 99999999999999L, "value2", 100L)),
                new Row(Map.of("key", 10L, "value1", 99999999999999L, "value2", 200L)),
                new Row(Map.of("key", 10L, "value1", 99999999999999L, "value2", 300L)));

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
            ingestData(rows);

        }

        @Test
        void shouldPushDownFilter() throws Exception {
            // Given
            tableProperties.set(FILTERING_CONFIG, "ageOff(value1,100)");
            List<Row> expected = List.of(
                    new Row(Map.of("key", 10L, "value1", 99999999999999L, "value2", 100L)),
                    new Row(Map.of("key", 10L, "value1", 99999999999999L, "value2", 200L)),
                    new Row(Map.of("key", 10L, "value1", 99999999999999L, "value2", 300L)));

            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 1L, true, 10L, true));

            // Then
            assertThat(results).containsExactlyElementsOf(expected);
        }

        @Test
        void shouldPushDownAggregation() throws Exception {
            // Given
            tableProperties.set(AGGREGATION_CONFIG, "min(value1),sum(value2)");
            List<Row> aggregatedRows = List.of(
                    new Row(Map.of("key", 1L, "value1", 10L, "value2", 600L)),
                    new Row(Map.of("key", 10L, "value1", 99999999999999L, "value2", 600L)));

            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 1L, true, 10L, true));

            // Then
            assertThat(results).containsExactlyElementsOf(aggregatedRows);
        }

        @Test
        void shouldRestrictValueColumnsOnFilterColumn() throws Exception {
            // Given
            tableProperties.set(FILTERING_CONFIG, "ageOff(value1,100)");
            QueryProcessingConfig config = QueryProcessingConfig.builder()
                    .requestedValueFields(List.of("value1")).build();
            List<Row> expected = List.of(
                    new Row(Map.of("key", 10L, "value1", 99999999999999L)),
                    new Row(Map.of("key", 10L, "value1", 99999999999999L)),
                    new Row(Map.of("key", 10L, "value1", 99999999999999L)));

            // When
            List<Row> results = executeQueryByRangeConfig(rangeFactory()
                    .createRange("key", 1L, true, 10L, true), config);

            // Then
            assertThat(results).containsExactlyElementsOf(expected);
        }

        @Test
        void shouldRestrictValueColumnsOnFilterOtherColumn() throws Exception {
            // Given
            tableProperties.set(FILTERING_CONFIG, "ageOff(value1,100)");
            QueryProcessingConfig config = QueryProcessingConfig.builder()
                    .requestedValueFields(List.of("value2")).build();
            List<Row> expected = List.of(
                    new Row(Map.of("key", 10L, "value2", 100L)),
                    new Row(Map.of("key", 10L, "value2", 200L)),
                    new Row(Map.of("key", 10L, "value2", 300L)));

            // When
            List<Row> results = executeQueryByRangeConfig(rangeFactory()
                    .createRange("key", 1L, true, 10L, true), config);

            // Then
            assertThat(results).containsExactlyElementsOf(expected);
        }

        @Test
        void shouldRestrictValueColumnsOnAggregation() throws Exception {
            // Given
            tableProperties.set(AGGREGATION_CONFIG, "min(value1),sum(value2)");
            QueryProcessingConfig config = QueryProcessingConfig.builder()
                    .requestedValueFields(List.of("value2")).build();
            List<Row> expected = List.of(
                    new Row(Map.of("key", 1L, "value2", 600L)),
                    new Row(Map.of("key", 10L, "value2", 600L)));

            // When
            List<Row> results = executeQueryByRangeConfig(rangeFactory()
                    .createRange("key", 1L, true, 10L, true), config);

            // Then
            assertThat(results).containsExactlyElementsOf(expected);
        }

        @Test
        void shouldCombineFilteringAggregationAndCustomIterator() throws Exception {
            // Given
            List<Row> extraRows = List.of(
                    new Row(Map.of("key", 20L, "value1", 99999999999999L, "value2", 400L)),
                    new Row(Map.of("key", 20L, "value1", 99999999999999L, "value2", 500L)),
                    new Row(Map.of("key", 20L, "value1", 99999999999999L, "value2", 600L)));
            ingestData(extraRows);
            tableProperties.set(FILTERING_CONFIG, "ageOff(value1,100)");
            tableProperties.set(AGGREGATION_CONFIG, "min(value1),sum(value2)");
            List<Row> expected = List.of(
                    new Row(Map.of("key", 10L, "value1", 99999999999999L, "value2", 600L)));

            QueryProcessingConfig config = QueryProcessingConfig.builder()
                    .queryTimeIteratorClassName(LimitingConfigStringIterator.class.getName())
                    .queryTimeIteratorConfig("1")
                    .build();

            // When
            List<Row> results = executeQueryByRangeConfig(rangeFactory()
                    .createRange("key", 1L, true, 20L, true), config);

            // Then
            assertThat(results).containsExactlyElementsOf(expected);
        }
    }

    // Note that this behaviour is mainly tested in QueryExecutorTest and against the iterator directly, as the iterator
    // is not pushed down to DataFusion and can therefore be tested in memory.
    @Nested
    @DisplayName("Apply a custom iterator")
    class CustomIterator {
        @Test
        void shouldApplyCustomIterator() throws Exception {
            // Given
            Row row1 = new Row(Map.of("id", "1", "timestamp", System.currentTimeMillis()));
            Row row2 = new Row(Map.of("id", "2", "timestamp", System.currentTimeMillis() - 1_000_000_000L));
            Row row3 = new Row(Map.of("id", "3", "timestamp", System.currentTimeMillis() - 2_000_000L));
            Row row4 = new Row(Map.of("id", "4", "timestamp", System.currentTimeMillis()));
            tableProperties.setSchema(Schema.builder()
                    .rowKeyFields(new Field("id", new StringType()))
                    .valueFields(new Field("timestamp", new LongType()))
                    .build());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
            ingestData(List.of(row1, row2, row3, row4));
            tableProperties.set(ITERATOR_CLASS_NAME, AgeOffIterator.class.getName());
            tableProperties.set(ITERATOR_CONFIG, "timestamp,1000000");

            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("id", "0", "5"));

            // Then
            assertThat(results).containsExactly(row1, row4);
        }
    }

    @Nested
    @DisplayName("No files")
    class NoFiles {

        @BeforeEach
        void setUp() {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
        }

        @Test
        void shouldQueryByExactRange() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 1L));

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldQueryByRange() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 1L, true, 10L, false));

            // Then
            assertThat(results).isEmpty();
        }
    }

    @Nested
    @DisplayName("One row, one file, one partition")
    class OneRow {

        Row row = new Row(Map.of(
                "key", 1L,
                "value1", 10L,
                "value2", 100L));

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
            ingestData(List.of(row));
        }

        @Test
        void shouldFindRowByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 1L));

            // Then
            assertThat(results).containsExactly(row);
        }

        @Test
        void shouldFindNothingByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 0L));

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldFindRowByRange() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", -10L, true, 1L, true));

            // Then
            assertThat(results).containsExactly(row);
        }

        @Test
        void shouldFindNothingByRange() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 10L, true, 100L, true));

            // Then
            assertThat(results).isEmpty();
        }
    }

    @Nested
    @DisplayName("Multiple identical rows, one file, one partition")
    class MultipleIdenticalRows {
        Row row = new Row(Map.of(
                "key", 1L,
                "value1", 10L,
                "value2", 100L));
        List<Row> rows = IntStream.range(0, 10).mapToObj(i -> row).toList();

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
            ingestData(rows);
        }

        @Test
        void shouldReturnAllRowsByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 1L));

            // Then
            assertThat(results).containsExactlyElementsOf(rows);
        }

        @Test
        void shouldReturnNoRowsByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 0L));

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldReturnAllRowsByRange() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 1L, true, 10L, true));

            // Then
            assertThat(results).containsExactlyElementsOf(rows);
        }
    }

    @Nested
    @DisplayName("Multiple identical files, one partition, one row each")
    class MultipleIdenticalSingleRowFiles {
        Row row = new Row(Map.of(
                "key", 1L,
                "value1", 10L,
                "value2", 100L));
        List<Row> rows = IntStream.range(0, 10).mapToObj(i -> row).toList();

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
            for (int i = 0; i < 10; i++) {
                ingestData(List.of(row));
            }
        }

        @Test
        void shouldReturnAllRowsByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 1L));

            // Then
            assertThat(results).containsExactlyElementsOf(rows);
        }

        @Test
        void shouldReturnNoRowsByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 0L));

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldReturnAllRowsByRange() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 1L, true, 10L, true));

            // Then
            assertThat(results).containsExactlyElementsOf(rows);
        }
    }

    @Nested
    @DisplayName("Multiple identical files, one partition, multiple rows each")
    class MultipleIdenticalMultiRowFiles {

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(tableProperties);
            for (int i = 0; i < 10; i++) {
                ingestData(getMultipleRows());
            }
        }

        @Test
        void shouldReturnFirstRowsByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 1L));

            // Then
            assertThat(results).hasSize(10)
                    .allSatisfy(row -> assertThat(row).isEqualTo(getMultipleRows().get(0)));
        }

        @Test
        void shouldReturnMiddleRowsByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 5L));

            // Then
            assertThat(results).hasSize(10)
                    .allSatisfy(row -> assertThat(row).isEqualTo(getMultipleRows().get(4)));
        }

        @Test
        void shouldReturnNoRowsByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 0L));

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldReturnAllRowsByExactRange() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 1L, true, 10L, true));

            // Then
            assertThat(results).hasSize(100)
                    .hasSameElementsAs(getMultipleRows());
        }

        @Test
        void shouldReturnAllRowsByRangeContainingRangeOfData() throws Exception {
            // When
            List<Row> results = executeQueryByRange(
                    rangeFactory().createRange("key", -100000L, true, 123456789L, true));

            // Then
            assertThat(results).hasSize(100)
                    .hasSameElementsAs(getMultipleRows());
        }

        @Test
        void shouldReturnSomeRowsByRangePartiallyCoveringData() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 5L, true, 123456789L, true));

            // Then
            assertThat(results).hasSize(60)
                    .hasSameElementsAs(getMultipleRows().stream()
                            .filter(r -> ((long) r.get("key")) >= 5L)
                            .collect(Collectors.toList()));
        }

        @Test
        void shouldExcludeLastValueWhenMaxIsNotInclusive() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 1L, true, 10L, false));

            // Then
            assertThat(results).hasSize(90)
                    .hasSameElementsAs(getMultipleRows().stream()
                            .filter(r -> ((long) r.get("key")) >= 1L && ((long) r.get("key")) < 10L)
                            .collect(Collectors.toList()));
        }

        @Test
        void shouldExcludeFirstValueWhenMinIsNotInclusive() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 1L, false, 10L, true));

            // Then
            assertThat(results).hasSize(90)
                    .hasSameElementsAs(getMultipleRows().stream()
                            .filter(r -> ((long) r.get("key")) > 1L && ((long) r.get("key")) <= 10L)
                            .collect(Collectors.toList()));
        }

        @Test
        void shouldExcludeFirstAndLastValueWhenMaxAndMinAreNotInclusive() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 1L, false, 10L, false));

            // Then
            assertThat(results).hasSize(80)
                    .hasSameElementsAs(getMultipleRows().stream()
                            .filter(r -> ((long) r.get("key")) > 1L && ((long) r.get("key")) < 10L)
                            .collect(Collectors.toList()));
        }
    }

    @Nested
    @DisplayName("Multiple partitions with identical data in multiple files")
    class MultiplePartitionsMultipleFiles {

        Schema schema = getLongKeySchema();
        PartitionTree tree = new PartitionsBuilder(schema)
                .rootFirst("root")
                .splitToNewChildren("root", "left", "right", 5L)
                .buildTree();

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(schema);
            update(stateStore).initialise(tree);
            for (int i = 0; i < 10; i++) {
                ingestData(getMultipleRows());
            }
        }

        @Test
        void shouldReturnFirstRowsByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 1L));

            // Then
            assertThat(results).hasSize(10)
                    .allSatisfy(row -> assertThat(row).isEqualTo(getMultipleRows().get(0)));
        }

        @Test
        void shouldReturnMiddleRowsByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 5L));

            // Then
            assertThat(results).hasSize(10)
                    .allSatisfy(row -> assertThat(row).isEqualTo(getMultipleRows().get(4)));
        }

        @Test
        void shouldReturnNoRowsByExactMatch() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 0L));

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldReturnAllRowsByRangeContainingRangeOfData() throws Exception {
            // When
            List<Row> results = executeQueryByRange(
                    rangeFactory().createRange("key", -100000L, true, 123456789L, true));

            // Then
            assertThat(results).hasSize(100)
                    .hasSameElementsAs(getMultipleRows());
        }

        @Test
        void shouldReturnSomeRowsByRangePartiallyCoveringData() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createRange("key", 5L, true, 123456789L, true));

            // Then
            assertThat(results).hasSize(60)
                    .hasSameElementsAs(getMultipleRows()
                            .stream().filter(r -> ((long) r.get("key")) >= 5L)
                            .collect(Collectors.toList()));
        }
    }

    @Nested
    @DisplayName("Multidimensional row key with one split point")
    class MultidimensionalRowKeyOneSplitPoint {

        Schema schema = Schema.builder()
                .rowKeyFields(new Field("key1", new LongType()), new Field("key2", new StringType()))
                .valueFields(new Field("value1", new LongType()), new Field("value2", new LongType()))
                .build();
        PartitionTree tree = new PartitionsBuilder(schema)
                .rootFirst("root")
                .splitToNewChildren("root", "left", "right", 5L)
                .buildTree();

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(schema);
            update(stateStore).initialise(tree);
            for (int i = 0; i < 10; i++) {
                ingestData(getMultipleRowsMultidimRowKey());
            }
        }

        private List<Row> getMultipleRowsMultidimRowKey() {
            List<Row> rows = new ArrayList<>();
            for (int i = 1; i <= 10; i++) {
                Row row = new Row();
                row.put("key1", (long) i);
                row.put("key2", String.valueOf(i));
                row.put("value1", i * 10L);
                row.put("value2", i * 100L);
                rows.add(row);
            }
            return rows;
        }

        @Test
        void shouldReturnFirstRowsByExactMatch() throws Exception {
            // Given
            Range range1 = rangeFactory().createExactRange("key1", 1L);
            Range range2 = rangeFactory().createExactRange("key2", "1");

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(10)
                    .allSatisfy(row -> assertThat(row).isEqualTo(getMultipleRowsMultidimRowKey().get(0)));
        }

        @Test
        void shouldReturnMiddleRowsByExactMatch() throws Exception {
            // Given
            Range range1 = rangeFactory().createExactRange("key1", 5L);
            Range range2 = rangeFactory().createExactRange("key2", "5");

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(10)
                    .allSatisfy(row -> assertThat(row).isEqualTo(getMultipleRowsMultidimRowKey().get(4)));
        }

        @Test
        void shouldReturnNoRowsByExactMatch() throws Exception {
            // Given
            Range range1 = rangeFactory().createExactRange("key1", 8L);
            Range range2 = rangeFactory().createExactRange("key2", "notthere");

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldReturnAllRowsByRangeContainingRangeOfData() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", -100000L, true, 123456789L, true);
            Range range2 = rangeFactory().createRange("key2", "0", true, "99999999999", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(100)
                    .hasSameElementsAs(getMultipleRowsMultidimRowKey());
        }

        @Test
        void shouldReturnSomeRowsByRangePartiallyCoveringData() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", 2L, true, 5L, true);
            Range range2 = rangeFactory().createRange("key2", "3", true, "6", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(30)
                    .hasSameElementsAs(getMultipleRowsMultidimRowKey().stream()
                            .filter(r -> ((long) r.get("key1")) >= 2L && ((long) r.get("key1")) <= 5L)
                            .filter(r -> ((String) r.get("key2")).compareTo("3") >= 0
                                    && ((String) r.get("key2")).compareTo("6") <= 0)
                            .collect(Collectors.toList()));
        }
    }

    @Nested
    @DisplayName("Data in multiple levels of multidimensional partition tree")
    class MultiplePartitionTreeLevelsAndDimensions {

        Schema schema = Schema.builder()
                .rowKeyFields(
                        new Field("key1", new StringType()),
                        new Field("key2", new StringType()))
                .valueFields(
                        new Field("value1", new LongType()),
                        new Field("value2", new LongType()))
                .build();
        //  Partitions:
        //  - Root partition covers the whole space
        //  - Root has 2 children: one is 1 and 3 below, the other is 2 and 4
        //  - There are 4 leaf partitions:
        // (Dimension 1, second splits)
        //      null +-----------+-----------+
        //           |     3     |    4      |
        //       "T" +-----------+-----------+
        //           |     1     |    2      |
        //        "" +-----------+-----------+
        //           ""         "I"          null      (Dimension 0, first split)
        // Add 4 rows - row i is in the center of partition i
        Row row1 = createRowMultidimensionalKey("D", "J", 10L, 100L);
        Row row2 = createRowMultidimensionalKey("K", "H", 1000L, 10000L);
        Row row3 = createRowMultidimensionalKey("C", "X", 100000L, 1000000L);
        Row row4 = createRowMultidimensionalKey("P", "Z", 10000000L, 100000000L);
        List<Row> rows = List.of(row1, row2, row3, row4);
        PartitionTree rootOnlyTree = new PartitionsBuilder(schema).singlePartition("root").buildTree();
        PartitionTree partialTree = new PartitionsBuilder(schema)
                .rootFirst("root")
                .splitToNewChildrenOnDimension("root", "left", "right", 0, "I")
                .buildTree();
        PartitionTree tree = new PartitionsBuilder(schema)
                .rootFirst("root")
                .splitToNewChildrenOnDimension("root", "left", "right", 0, "I")
                .splitToNewChildrenOnDimension("left", "P1", "P3", 1, "T")
                .splitToNewChildrenOnDimension("right", "P2", "P4", 1, "T")
                .buildTree();

        private static Row createRowMultidimensionalKey(String key1, String key2, long value1, long value2) {
            return new Row(Map.of("key1", key1, "key2", key2, "value1", value1, "value2", value2));
        }

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(schema);
            update(stateStore).initialise(rootOnlyTree);
            ingestData(rows);
            update(stateStore).atomicallyUpdatePartitionAndCreateNewOnes(partialTree.getPartition("root"),
                    partialTree.getPartition("left"), partialTree.getPartition("right"));
            ingestData(rows);
            update(stateStore).atomicallyUpdatePartitionAndCreateNewOnes(tree.getPartition("left"),
                    tree.getPartition("P1"), tree.getPartition("P3"));
            update(stateStore).atomicallyUpdatePartitionAndCreateNewOnes(tree.getPartition("right"),
                    tree.getPartition("P2"), tree.getPartition("P4"));
            ingestData(rows);
        }

        @Test
        void shouldReturnAllRowsByRange() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", "", true, null, false);
            Range range2 = rangeFactory().createRange("key2", "", true, null, false);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results)
                    // 12 because the same data was added 3 times at different levels of the tree
                    .hasSize(12)
                    .hasSameElementsAs(rows);
        }

        @Test
        void shouldFindFirstRowsByRange() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", "C", true, "E", true);
            Range range2 = rangeFactory().createRange("key2", "I", true, "K", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).containsExactly(row1, row1, row1);
        }

        @Test
        void shouldFindFirstRowsByExactMatchOnBothKeys() throws Exception {
            // Given
            Range range1 = rangeFactory().createExactRange("key1", "D");
            Range range2 = rangeFactory().createExactRange("key2", "J");

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).containsExactly(row1, row1, row1);
        }

        @Test
        void shouldExcludeFirstRowsByKey1MinNotInclusive() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", "D", false, "E", true);
            Range range2 = rangeFactory().createRange("key2", "I", true, "K", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldExcludeFirstRowsByKey1MaxNotInclusive() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", "C", true, "D", false);
            Range range2 = rangeFactory().createRange("key2", "I", true, "K", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldExcludeFirstRowsByKey2MinNotInclusive() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", "C", true, "E", true);
            Range range2 = rangeFactory().createRange("key2", "J", false, "K", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldExcludeFirstRowsByKey2MaxNotInclusive() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", "C", true, "E", true);
            Range range2 = rangeFactory().createRange("key2", "I", true, "J", false);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldQueryPartition1And2ByRange() throws Exception {

            // Given
            Range range1 = rangeFactory().createRange("key1", "", true, "Z", true);
            Range range2 = rangeFactory().createRange("key2", "", true, "S", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(6)
                    .hasSameElementsAs(Arrays.asList(row1, row2));
        }

        @Test
        void shouldFindNoRowsInRegionToRightOfAllData() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", "T", true, "Z", true);
            Range range2 = rangeFactory().createRange("key2", "", true, "Z", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldQueryByOneDimensionalRegion() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory()
                    .createRange("key1", "J", true, "Z", true));

            // Then
            assertThat(results).hasSize(6)
                    .hasSameElementsAs(List.of(row2, row4));
        }

        @Test
        void shouldQueryByRegionWithExactMatchOnFirstDimension() throws Exception {
            // Given
            Range range1 = rangeFactory().createExactRange("key1", "C");
            Range range2 = rangeFactory().createRange("key2", "", true, null, true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(3)
                    .hasSameElementsAs(List.of(row3));
        }

        @Test
        void shouldFindNoRowsInRegionWhereMaxEqualsRow1AndMaxIsNotInclusive() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", "", true, "D", false);
            Range range2 = rangeFactory().createRange("key2", "", true, "T", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldFindFirstRowsInRegionWhereMaxEqualsRow1AndMaxIsInclusive() throws Exception {
            // Given
            Range range1 = rangeFactory().createRange("key1", "", true, "D", true);
            Range range2 = rangeFactory().createRange("key2", "", true, "T", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(3)
                    .hasSameElementsAs(List.of(row1));
        }

        @Test
        void shouldExcludeLastRowsWhenRegionCoversAllRowsWithMaxEqualToLastRowAndNotInclusive() throws Exception {
            // Given
            // Row i is in range? 1 - yes; 2 - yes; 3 - yes; 4 - no
            Range range1 = rangeFactory().createRange("key1", "C", true, "P", false);
            Range range2 = rangeFactory().createRange("key2", "H", true, "Z", false);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(9)
                    .hasSameElementsAs(Arrays.asList(row1, row2, row3));
        }

        @Test
        void shouldReturnAllRowsWhenRegionCoversAllRowsWithMaxEqualToLastRowAndIsInclusive() throws Exception {
            // Given
            // Row i is in range? 1 - yes; 2 - yes; 3 - yes; 4 - yes
            Range range1 = rangeFactory().createRange("key1", "C", true, "P", true);
            Range range2 = rangeFactory().createRange("key2", "H", true, "Z", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(12)
                    .hasSameElementsAs(Arrays.asList(row1, row2, row3, row4));
        }

        // Row row1 = createRowMultidimensionalKey("D", "J", 10L, 100L);
        // Row row2 = createRowMultidimensionalKey("K", "H", 1000L, 10000L);
        // Row row3 = createRowMultidimensionalKey("C", "X", 100000L, 1000000L);
        // Row row4 = createRowMultidimensionalKey("P", "Z", 10000000L, 100000000L);
        @Test
        void shouldExcludeRowsAtEdgeOfRangesWhenRegionCoversAllRowsWithBoundsNotInclusive() throws Exception {
            // Given
            // Row i is in range? 1 - yes; 2 - excluded by key2 min; 3 - excluded by key1 min;
            // 4 - excluded by key1 max and key2 max
            Range range1 = rangeFactory().createRange("key1", "C", false, "P", false);
            Range range2 = rangeFactory().createRange("key2", "H", false, "Z", false);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(3)
                    .hasSameElementsAs(Collections.singletonList(row1));
        }

        @Test
        void shouldIncludeRowsAtMaxOfRangesWhenRegionCoversAllRowsWithMinExclusiveMaxInclusive() throws Exception {
            // Given
            // Row i is in range? 1 - yes; 2 - excluded by key2 min; 3 - excluded by key1 min; 4 - yes
            Range range1 = rangeFactory().createRange("key1", "C", false, "P", true);
            Range range2 = rangeFactory().createRange("key2", "H", false, "Z", true);

            // When
            List<Row> results = executeQueryByRanges(range1, range2);

            // Then
            assertThat(results).hasSize(6)
                    .hasSameElementsAs(Arrays.asList(row1, row4));
        }
    }

    @Nested
    @DisplayName("SQL query filtering")
    class SqlQueryFiltering {
        List<Row> rows = IntStream.rangeClosed(1, 10)
                .mapToObj(i -> new Row(Map.of("key", (long) i, "value1", (long) i * 10, "value2", (long) i * 100)))
                .toList();

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
            ingestData(rows);
        }

        @Test
        void shouldFilterResultsWithSqlWhereClause() throws Exception {
            // Given
            Query query = Query.builder()
                    .tableName("myTable")
                    .queryId("id")
                    .regions(List.of(new Region(rangeFactory().createRange("key", 1L, true, 10L, true))))
                    .processingConfig(QueryProcessingConfig.builder()
                            .sqlQuery("SELECT * FROM query_results WHERE key > 4 AND key < 9;")
                            .build())
                    .build();

            // When
            List<Row> results = execute(query);

            // Then
            assertThat(results).containsExactlyElementsOf(List.of(
                    new Row(Map.of("key", 5L, "value1", 50L, "value2", 500L)),
                    new Row(Map.of("key", 6L, "value1", 60L, "value2", 600L)),
                    new Row(Map.of("key", 7L, "value1", 70L, "value2", 700L)),
                    new Row(Map.of("key", 8L, "value1", 80L, "value2", 800L))));
        }

        @Test
        void shouldHoldFieldsInTheOrderTheSqlSelectsThem() throws Exception {
            // Given
            String sql = "SELECT value2, value1 + 1 AS plus_one, key, value1 FROM query_results WHERE key < 3;";

            // When
            List<Row> results = executeSql(sql);
            List<Row> resultsFromFile = executeSqlToFile(sql);

            // Then
            // - The fields are in the order of the SQL, whether read directly or from a results file
            List<String> expected = List.of(
                    "Row{values={value2=100, plus_one=11, key=1, value1=10}}",
                    "Row{values={value2=200, plus_one=21, key=2, value1=20}}");
            assertThat(results).extracting(Row::toString).isEqualTo(expected);
            assertThat(resultsFromFile).extracting(Row::toString).isEqualTo(expected);
        }

        @Test
        void shouldWriteResultsOfSqlDirectlyToFileWhenNothingIsAppliedInJava() throws Exception {
            // Given
            LeafPartitionQuery query = leafQueryWithSql("SELECT key, value1 * 2 AS doubled FROM query_results WHERE key > 8;");
            String outputFile = TableFilePaths.buildDataFilePathPrefix(instanceProperties, tableProperties)
                    .constructPartitionParquetFilePath("output", "direct.parquet");
            LeafPartitionQueryExecutor executor = leafQueryExecutor();

            // When
            boolean canWriteDirectToFile = executor.canWriteDirectToFile(query);
            ResultsOutputInfo outputInfo = executor.publishResults(query, new ResultsFile(outputFile));

            // Then
            assertThat(canWriteDirectToFile).isTrue();
            assertThat(outputInfo.getRowCount()).isEqualTo(2);
            List<Row> rowsInFile = new ArrayList<>();
            try (CloseableIterator<Row> iterator = ParquetRowReaderFactory.parquetGenericRowIterator(
                    new org.apache.hadoop.fs.Path(outputFile), new Configuration())) {
                iterator.forEachRemaining(rowsInFile::add);
            }
            assertThat(rowsInFile).containsExactly(
                    new Row(Map.of("key", 9L, "doubled", 180L)),
                    new Row(Map.of("key", 10L, "doubled", 200L)));
        }

        @Test
        void shouldApplySqlLimitClause() throws Exception {
            // Given
            Query query = Query.builder()
                    .tableName("myTable")
                    .queryId("id")
                    .regions(List.of(new Region(rangeFactory().createRange("key", 1L, true, 10L, true))))
                    .processingConfig(QueryProcessingConfig.builder()
                            .sqlQuery("SELECT * FROM query_results LIMIT 5;")
                            .build())
                    .build();

            // When / Then
            assertThat(execute(query)).hasSize(5);
        }

        @Test
        void shouldApplySqlOrderByDescClause() throws Exception {
            // Given
            Query query = Query.builder()
                    .tableName("myTable")
                    .queryId("id")
                    .regions(List.of(new Region(rangeFactory().createRange("key", 1L, true, 10L, true))))
                    .processingConfig(QueryProcessingConfig.builder()
                            .sqlQuery("SELECT * FROM query_results ORDER BY key DESC;")
                            .build())
                    .build();

            // When
            List<Row> results = execute(query);

            // Then
            List<Row> expected = IntStream.rangeClosed(1, 10).boxed()
                    .sorted(reverseOrder())
                    .map(i -> new Row(Map.of("key", (long) i, "value1", (long) i * 10, "value2", (long) i * 100)))
                    .toList();
            assertThat(results).containsExactlyElementsOf(expected);
        }

        @Test
        void shouldApplySqlOrderByDescWithLimit() throws Exception {
            // Given
            Query query = Query.builder()
                    .tableName("myTable")
                    .queryId("id")
                    .regions(List.of(new Region(rangeFactory().createRange("key", 1L, true, 10L, true))))
                    .processingConfig(QueryProcessingConfig.builder()
                            .sqlQuery("SELECT * FROM query_results ORDER BY key DESC LIMIT 3;")
                            .build())
                    .build();

            // When
            List<Row> results = execute(query);

            // Then
            assertThat(results).containsExactlyElementsOf(List.of(
                    new Row(Map.of("key", 10L, "value1", 100L, "value2", 1000L)),
                    new Row(Map.of("key", 9L, "value1", 90L, "value2", 900L)),
                    new Row(Map.of("key", 8L, "value1", 80L, "value2", 800L))));
        }

        @Test
        void shouldCombineSqlWhereAndPartitionRange() throws Exception {
            // Given
            Query query = Query.builder()
                    .tableName("myTable")
                    .queryId("id")
                    .regions(List.of(new Region(rangeFactory().createRange("key", 2L, true, 9L, true))))
                    .processingConfig(QueryProcessingConfig.builder()
                            .sqlQuery("SELECT * FROM query_results WHERE key > 3 AND key < 8;")
                            .build())
                    .build();

            // When
            List<Row> results = execute(query);

            // Then
            List<Row> expected = List.of(
                    new Row(Map.of("key", 4L, "value1", 40L, "value2", 400L)),
                    new Row(Map.of("key", 5L, "value1", 50L, "value2", 500L)),
                    new Row(Map.of("key", 6L, "value1", 60L, "value2", 600L)),
                    new Row(Map.of("key", 7L, "value1", 70L, "value2", 700L)));
            assertThat(results).containsExactlyElementsOf(expected);
        }

        @Test
        void shouldReturnEmptyResultsWhenSqlFilterMatchesNoRows() throws Exception {
            // Given
            Query query = Query.builder()
                    .tableName("myTable")
                    .queryId("id")
                    .regions(List.of(new Region(rangeFactory().createRange("key", 1L, true, 10L, true))))
                    .processingConfig(QueryProcessingConfig.builder()
                            .sqlQuery("SELECT * FROM query_results WHERE key > 100;")
                            .build())
                    .build();

            // When
            List<Row> results = execute(query);

            // Then
            assertThat(results).isEmpty();
        }
    }

    @Nested
    @DisplayName("SQL query returning types that are not in the table schema")
    class SqlQueryReturningOtherTypes {
        // Each test reads the results of the SQL in both of the ways they can be returned, which use different code to
        // convert values to Java: directly from DataFusion as Arrow, and from a results file written by DataFusion.

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
            ingestData(List.of(
                    new Row(Map.of("key", 1L, "value1", 10L, "value2", 100L)),
                    new Row(Map.of("key", 2L, "value1", 20L, "value2", 200L)),
                    new Row(Map.of("key", 3L, "value1", 30L, "value2", 300L))));
        }

        @Test
        void shouldReadAggregatesOverAllRows() throws Exception {
            // Given
            String sql = "SELECT count(*) AS count, avg(value1) AS average, max(value2) AS maximum FROM query_results;";

            // When
            List<Row> results = executeSql(sql);
            List<Row> resultsFromFile = executeSqlToFile(sql);

            // Then
            Row expected = new Row(Map.of(
                    "count", 3L,
                    "average", 20.0,
                    "maximum", 300L));
            assertThat(results).containsExactly(expected);
            assertThat(resultsFromFile).containsExactly(expected);
        }

        @Test
        void shouldReadBooleanDecimalFloatingPointAndUnsignedNumbers() throws Exception {
            // Given
            String sql = "SELECT key > 1 AS is_over_one, " +
                    "CAST(value1 AS DECIMAL(10, 2)) AS decimal, " +
                    "CAST(key AS DOUBLE) / 4 AS quarter, " +
                    "CAST(key AS BIGINT UNSIGNED) AS unsigned " +
                    "FROM query_results WHERE key = 3;";

            // When
            List<Row> results = executeSql(sql);
            List<Row> resultsFromFile = executeSqlToFile(sql);

            // Then
            Row expected = new Row(Map.of(
                    "is_over_one", true,
                    "decimal", new BigDecimal("30.00"),
                    "quarter", 0.75,
                    "unsigned", BigInteger.valueOf(3)));
            assertThat(results).containsExactly(expected);
            assertThat(resultsFromFile).containsExactly(expected);
        }

        @Test
        void shouldReadDatesAndTimes() throws Exception {
            // Given
            String sql = "SELECT DATE '2026-12-11' AS date, " +
                    "TIME '10:11:12.123' AS time, " +
                    "TIMESTAMP '2026-12-11 10:11:12.123456' AS timestamp, " +
                    "TIMESTAMP '2026-12-11 10:11:12' AT TIME ZONE 'UTC' AS timestamp_with_zone " +
                    "FROM query_results WHERE key = 3;";

            // When
            List<Row> results = executeSql(sql);
            List<Row> resultsFromFile = executeSqlToFile(sql);

            // Then
            Row expected = new Row(Map.of(
                    "date", LocalDate.parse("2026-12-11"),
                    "time", LocalTime.parse("10:11:12.123"),
                    "timestamp", LocalDateTime.parse("2026-12-11T10:11:12.123456"),
                    "timestamp_with_zone", Instant.parse("2026-12-11T10:11:12Z")));
            assertThat(results).containsExactly(expected);
            assertThat(resultsFromFile).containsExactly(expected);
        }

        @Test
        void shouldReadListStructAndMap() throws Exception {
            // Given
            String sql = "SELECT make_array(key, value1) AS list, " +
                    "named_struct('id', key, 'label', concat('k', key)) AS struct, " +
                    "map(make_array('a', 'b'), make_array(key, value1)) AS map " +
                    "FROM query_results WHERE key = 3;";

            // When
            List<Row> results = executeSql(sql);
            List<Row> resultsFromFile = executeSqlToFile(sql);

            // Then
            Row expected = new Row(Map.of(
                    "list", List.of(3L, 30L),
                    "struct", Map.of("id", 3L, "label", "k3"),
                    "map", Map.of("a", 3L, "b", 30L)));
            assertThat(results).containsExactly(expected);
            assertThat(resultsFromFile).containsExactly(expected);
        }

        @Test
        void shouldReadDictionaryEncodedString() throws Exception {
            // Given
            String sql = "SELECT arrow_cast(concat('k', key % 2), 'Dictionary(Int32, Utf8)') AS encoded " +
                    "FROM query_results;";

            // When
            List<Row> results = executeSql(sql);
            List<Row> resultsFromFile = executeSqlToFile(sql);

            // Then
            List<Row> expected = List.of(
                    new Row(Map.of("encoded", "k1")),
                    new Row(Map.of("encoded", "k0")),
                    new Row(Map.of("encoded", "k1")));
            assertThat(results).isEqualTo(expected);
            assertThat(resultsFromFile).isEqualTo(expected);
        }

        @Test
        void shouldReadNullComputedBySql() throws Exception {
            // Given
            String sql = "SELECT key, CASE WHEN key > 2 THEN concat('k', key) END AS label " +
                    "FROM query_results WHERE key > 1;";

            // When
            List<Row> results = executeSql(sql);
            List<Row> resultsFromFile = executeSqlToFile(sql);

            // Then
            Row rowWithNull = new Row();
            rowWithNull.put("key", 2L);
            rowWithNull.put("label", null);
            List<Row> expected = List.of(
                    rowWithNull,
                    new Row(Map.of("key", 3L, "label", "k3")));
            assertThat(results).isEqualTo(expected);
            assertThat(resultsFromFile).isEqualTo(expected);
        }
    }

    @Nested
    @DisplayName("SQL query with aggregation")
    class SqlQueryWithAggregation {

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            tableProperties.set(AGGREGATION_CONFIG, "sum(value1),sum(value2)");
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
            List<Row> aggregationRows = List.of(
                    new Row(Map.of("key", 1L, "value1", 10L, "value2", 100L)),
                    new Row(Map.of("key", 1L, "value1", 20L, "value2", 200L)),
                    new Row(Map.of("key", 1L, "value1", 30L, "value2", 300L)),
                    new Row(Map.of("key", 5L, "value1", 50L, "value2", 500L)),
                    new Row(Map.of("key", 5L, "value1", 60L, "value2", 600L)),
                    new Row(Map.of("key", 10L, "value1", 100L, "value2", 1000L)),
                    new Row(Map.of("key", 10L, "value1", 100L, "value2", 1000L)));
            ingestData(aggregationRows);
        }

        @Test
        void shouldApplySqlFilterAfterAggregation() throws Exception {
            // Given
            Query query = Query.builder()
                    .tableName("myTable")
                    .queryId("id")
                    .regions(List.of(new Region(rangeFactory().createRange("key", 1L, true, 10L, true))))
                    .processingConfig(QueryProcessingConfig.builder()
                            .sqlQuery("SELECT * FROM query_results WHERE key > 1;")
                            .build())
                    .build();

            // When
            List<Row> results = execute(query);

            // Then
            List<Row> expected = List.of(
                    new Row(Map.of("key", 5L, "value1", 110L, "value2", 1100L)),
                    new Row(Map.of("key", 10L, "value1", 200L, "value2", 2000L)));
            assertThat(results).containsExactlyElementsOf(expected);
        }

        @Test
        void shouldApplySqlLimitAfterAggregation() throws Exception {
            // Given
            Query query = Query.builder()
                    .tableName("myTable")
                    .queryId("id")
                    .regions(List.of(new Region(rangeFactory().createRange("key", 1L, true, 10L, true))))
                    .processingConfig(QueryProcessingConfig.builder()
                            .sqlQuery("SELECT * FROM query_results LIMIT 2;")
                            .build())
                    .build();

            // When
            List<Row> results = execute(query);

            // Then
            assertThat(results).hasSize(2);
        }
    }

    @Nested
    @DisplayName("Byte array row key with a range bound that is a prefix of a stored key")
    class ByteArrayRowKeyWithBoundAsPrefixOfKey {
        // The keys are 2 bytes long, and the bounds of the ranges are 1 byte long. A key sorts after its own first
        // byte, e.g. [30] < [30, 1] < [31].
        private final Row row10 = byteArrayRow(10, 1);
        private final Row row30 = byteArrayRow(30, 1);
        private final Row row110 = byteArrayRow(110, 1);

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(Schema.builder()
                    .rowKeyFields(new Field("key", new ByteArrayType()))
                    .valueFields(new Field("value", new LongType()))
                    .build());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", new byte[]{60})
                    .buildList());
            ingestData(List.of(row10, row30, row110));
        }

        @Test
        void shouldExcludeLongerKeyWithInclusiveMaxAsPrefix() throws Exception {
            // Given
            Range range = rangeFactory().createRange("key", new byte[]{100}, true, new byte[]{110}, true);

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).isEmpty();
        }

        @Test
        void shouldIncludeLongerKeyWithExclusiveMaxAsPrefixOfLaterKey() throws Exception {
            // Given
            Range range = rangeFactory().createRange("key", new byte[]{100}, true, new byte[]{111}, false);

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).containsExactly(row110);
        }

        @Test
        void shouldIncludeLongerKeyWithExclusiveMinAsPrefix() throws Exception {
            // Given
            Range range = rangeFactory().createRange("key", new byte[]{30}, false, new byte[]{40}, false);

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).containsExactly(row30);
        }

        @Test
        void shouldIncludeLongerKeyWithInclusiveMinAsPrefix() throws Exception {
            // Given
            Range range = rangeFactory().createRange("key", new byte[]{30}, true, new byte[]{40}, false);

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).containsExactly(row30);
        }

        @Test
        void shouldFindKeyBetweenExclusiveMinAndInclusiveMaxThatAreBothPrefixesOfKeys() throws Exception {
            // Given
            Range range = rangeFactory().createRange("key", new byte[]{10}, false, new byte[]{110}, true);

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).containsExactly(row10, row30);
        }

        private Row byteArrayRow(int firstByte, int secondByte) {
            return new Row(Map.of("key", new byte[]{(byte) firstByte, (byte) secondByte}, "value", (long) firstByte));
        }
    }

    @Nested
    @DisplayName("Byte array row key with bytes of 128 or more")
    class ByteArrayRowKeyWithBytesOf128OrMore {
        // Bytes are ordered as unsigned, so keys starting with a byte of 128 or more are after all other keys
        private final Row row10 = byteArrayRow(10, 1);
        private final Row row30 = byteArrayRow(30, 1);
        private final Row row110 = byteArrayRow(110, 1);
        private final Row row130 = byteArrayRow(130, 1);
        private final Row row200 = byteArrayRow(200, 1);
        private final Row row250 = byteArrayRow(250, 1);

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(Schema.builder()
                    .rowKeyFields(new Field("key", new ByteArrayType()))
                    .valueFields(new Field("value", new LongType()))
                    .build());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", new byte[]{60})
                    .buildList());
            ingestData(List.of(row10, row30, row110, row130, row200, row250));
        }

        @Test
        void shouldFindAllRows() throws Exception {
            // Given
            Range range = rangeFactory().createRangeCoveringAllValues(tableProperties.getSchema().getField("key").orElseThrow());

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).containsExactlyInAnyOrder(row10, row30, row110, row130, row200, row250);
        }

        @Test
        void shouldFindRowByExactKey() throws Exception {
            // Given
            Range range = rangeFactory().createExactRange("key", new byte[]{(byte) 200, 1});

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).containsExactly(row200);
        }

        @Test
        void shouldFindRowsInRangeBetweenBytesOf128OrMore() throws Exception {
            // Given
            Range range = rangeFactory().createRange("key", new byte[]{(byte) 190}, true, new byte[]{(byte) 210}, false);

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).containsExactly(row200);
        }

        @Test
        void shouldFindRowsInRangeFromByteBelow128ToByteOf128OrMore() throws Exception {
            // Given
            Range range = rangeFactory().createRange("key", new byte[]{120}, true, new byte[]{(byte) 210}, false);

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).containsExactlyInAnyOrder(row130, row200);
        }

        @Test
        void shouldFindRowsFromByteOf128OrMoreUpwards() throws Exception {
            // Given
            Range range = rangeFactory().createRange("key", new byte[]{(byte) 190}, true, null, false);

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).containsExactlyInAnyOrder(row200, row250);
        }

        @Test
        void shouldNotFindRowsWithByteOf128OrMoreInRangeBelowSplitPoint() throws Exception {
            // Given
            Range range = rangeFactory().createRange("key", new byte[]{5}, true, new byte[]{50}, false);

            // When
            List<Row> results = executeQueryByRange(range);

            // Then
            assertThat(results).containsExactlyInAnyOrder(row10, row30);
        }

        private Row byteArrayRow(int firstByte, int secondByte) {
            return new Row(Map.of("key", new byte[]{(byte) firstByte, (byte) secondByte}, "value", (long) firstByte));
        }
    }

    @Nested
    @DisplayName("Return sorted data")
    class ReturnSortedData {

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(Schema.builder()
                    .rowKeyFields(new Field("key", new LongType()))
                    .sortKeyFields(new Field("value1", new LongType()))
                    .valueFields(new Field("value2", new LongType()))
                    .build());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", 5L)
                    .buildList());
            ingestData(getMultipleRowsForTestingSorting());
        }

        private List<Row> getMultipleRowsForTestingSorting() {
            return LongStream.rangeClosed(1, 10)
                    .mapToObj(i -> LongStream.rangeClosed(0, 100)
                            .map(n -> 1000 - n)
                            .mapToObj(j -> rowForTestingSorting(i, j)))
                    .flatMap(stream -> stream)
                    .toList();
        }

        private List<Row> getSortedRowsForTestingSortingWithKey(long i) {
            return LongStream.rangeClosed(900, 1000)
                    .mapToObj(j -> rowForTestingSorting(i, j))
                    .toList();
        }

        private Row rowForTestingSorting(long i, long j) {
            return new Row(Map.of(
                    "key", i,
                    "value1", j,
                    "value2", i * 100));
        }

        @Test
        void shouldReturnSortedDataByFirstKeyValue() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 1L));

            // Then
            assertThat(results).containsExactlyElementsOf(getSortedRowsForTestingSortingWithKey(1));
        }

        @Test
        void shouldReturnSortedDataByMidKeyValue() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 5L));

            // Then
            assertThat(results).containsExactlyElementsOf(getSortedRowsForTestingSortingWithKey(5));
        }

        @Test
        void shouldReturnNoDataByKeyWithNoData() throws Exception {
            // When
            List<Row> results = executeQueryByRange(rangeFactory().createExactRange("key", 0L));

            // Then
            assertThat(results).isEmpty();
        }
    }

    // Note that this behaviour is mainly tested in QueryExecutorTest and against the iterator directly, as the iterator
    // is not pushed down to DataFusion and can therefore be tested in memory.
    @Test
    public void shouldApplyQueryTimeIterator() throws Exception {
        // Given
        tableProperties.setSchema(getSecurityLabelSchema());
        update(stateStore).initialise(new PartitionsBuilder(tableProperties)
                .rootFirst("root")
                .splitToNewChildren("root", "left", "right", 5L)
                .buildList());
        for (int i = 0; i < 10; i++) {
            ingestData(getRowsForQueryTimeIteratorTest(i % 2 == 0 ? "notsecret" : "secret"));
        }
        Query query = Query.builder()
                .tableName("myTable")
                .queryId("id")
                .regions(List.of(new Region(rangeFactory()
                        .createExactRange("key", 1L))))
                .processingConfig(QueryProcessingConfig.builder()
                        .queryTimeIteratorClassName(SecurityFilteringIterator.class.getName())
                        .queryTimeIteratorConfig("securityLabel,notsecret")
                        .build())
                .build();

        // When / Then
        Row expected = getRowsForQueryTimeIteratorTest("notsecret").get(0);
        assertThat(execute(query)).hasSize(5)
                .allSatisfy(result -> assertThat(result).isEqualTo(expected));
    }

    @Test
    public void shouldReturnOnlyRequestedValuesWhenSpecified() throws Exception {
        // Given
        tableProperties.setSchema(getLongKeySchema());
        update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
        ingestData(List.of(new Row(Map.of(
                "key", 1L,
                "value1", 10L,
                "value2", 100L))));
        Query query = Query.builder()
                .tableName("unused")
                .queryId("abc")
                .regions(List.of(new Region(rangeFactory()
                        .createExactRange("key", 1L))))
                .processingConfig(QueryProcessingConfig.builder()
                        .requestedValueFields(List.of("value2"))
                        .build())
                .build();

        // When / Then
        assertThat(execute(query))
                .containsExactly(new Row(Map.of("key", 1L, "value2", 100L)));
    }

    // Note that this behaviour is mainly tested in QueryExecutorTest and against the iterator directly, as the iterator
    // is not pushed down to DataFusion and can therefore be tested in memory.
    @Test
    public void shouldReadFieldRequiredByIteratorEvenWhenUserRequestedDifferentFields() throws Exception {
        // Given
        tableProperties.setSchema(getSecurityLabelSchema());
        update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
        ingestData(getRowsForQueryTimeIteratorTest("secret"));
        Query query = Query.builder()
                .tableName("unused")
                .queryId("abc")
                .regions(List.of(new Region(rangeFactory()
                        .createExactRange("key", 1L))))
                .processingConfig(QueryProcessingConfig.builder()
                        .queryTimeIteratorClassName(SecurityFilteringIterator.class.getName())
                        .queryTimeIteratorConfig("securityLabel,secret")
                        .requestedValueFields(List.of("value"))
                        .build())
                .build();

        // When / Then
        assertThat(execute(query))
                .containsExactly(new Row(Map.of("key", 1L, "securityLabel", "secret", "value", 10L)));
    }

    @Nested
    @DisplayName("Query to file")
    class QueryToFile {

        @BeforeEach
        void setUp() throws Exception {
            tableProperties.setSchema(getLongKeySchema());
            update(stateStore).initialise(new PartitionsBuilder(tableProperties).singlePartition("root").buildList());
        }

        @Test
        void shouldWriteRowsToFile() throws Exception {
            // Given
            Row row1 = new Row(Map.of("key", 1L, "value1", 10L, "value2", 100L));
            Row row2 = new Row(Map.of("key", 2L, "value1", 20L, "value2", 200L));
            ingestData(List.of(row1, row2));
            List<String> files = filesForPartition("root");
            String outputFile = outputFilePath();

            // When
            RowsProcessed result = queryToFile("root", files, outputFile);

            // Then
            assertThat(result).isEqualTo(new RowsProcessed(2, 2));
            assertThat(readOutputFile(outputFile)).containsExactly(row1, row2);
        }

        @Test
        void shouldWriteRowsFromMultipleInputFilesToFile() throws Exception {
            // Given
            Row row1 = new Row(Map.of("key", 1L, "value1", 10L, "value2", 100L));
            Row row2 = new Row(Map.of("key", 2L, "value1", 20L, "value2", 200L));
            ingestData(List.of(row1));
            ingestData(List.of(row2));
            List<String> files = filesForPartition("root");
            String outputFile = outputFilePath();

            // When
            RowsProcessed result = queryToFile("root", files, outputFile);

            // Then
            assertThat(result).isEqualTo(new RowsProcessed(2, 2));
            assertThat(readOutputFile(outputFile)).containsExactly(row1, row2);
        }

        @Test
        void shouldFilterRowsByPartitionRegion() throws Exception {
            // Given
            tableProperties.setSchema(getLongKeySchema());
            PartitionTree tree = new PartitionsBuilder(tableProperties)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", 5L)
                    .buildTree();
            update(stateStore).initialise(tree);
            List<Row> rows = List.of(
                    new Row(Map.of("key", 1L, "value1", 10L, "value2", 100L)),
                    new Row(Map.of("key", 3L, "value1", 30L, "value2", 300L)),
                    new Row(Map.of("key", 7L, "value1", 70L, "value2", 700L)),
                    new Row(Map.of("key", 9L, "value1", 90L, "value2", 900L)));
            ingestData(rows);
            List<String> leftFiles = filesForPartition("left");
            String outputFile = outputFilePath();

            // When
            RowsProcessed result = queryToFile("left", leftFiles, outputFile);

            // Then
            assertThat(result).isEqualTo(new RowsProcessed(2, 2));
            assertThat(readOutputFile(outputFile)).containsExactly(
                    new Row(Map.of("key", 1L, "value1", 10L, "value2", 100L)),
                    new Row(Map.of("key", 3L, "value1", 30L, "value2", 300L)));
        }

        private RowsProcessed queryToFile(String partitionId, List<String> files, String outputFile) throws Exception {
            Schema schema = tableProperties.getSchema();
            Region partitionRegion = stateStore.getAllPartitions().stream()
                    .filter(p -> p.getId().equals(partitionId))
                    .findFirst().orElseThrow()
                    .getRegion();
            LeafPartitionQuery query = LeafPartitionQuery.builder()
                    .tableId(tableProperties.get(sleeper.core.properties.table.TableProperty.TABLE_ID))
                    .queryId("test-query")
                    .subQueryId("test-sub-query")
                    .leafPartitionId(partitionId)
                    .partitionRegion(partitionRegion)
                    .regions(List.of(partitionRegion))
                    .files(files)
                    .processingConfig(QueryProcessingConfig.none())
                    .build();
            DataFusionLeafPartitionRowRetriever dataFusion = (DataFusionLeafPartitionRowRetriever) new DataFusionLeafPartitionRowRetriever.Provider(
                    DataFusionAwsConfig.overrideEndpoint("dummy"), ALLOCATOR, CONTEXT).getRowRetriever(tableProperties);
            return dataFusion.queryToFile(query, outputFile, schema, tableProperties);
        }

        private List<String> filesForPartition(String partitionId) throws Exception {
            return stateStore.getFileReferences().stream()
                    .filter(f -> f.getPartitionId().equals(partitionId))
                    .map(FileReference::getFilename)
                    .toList();
        }

        private String outputFilePath() throws Exception {
            return TableFilePaths.buildDataFilePathPrefix(instanceProperties, tableProperties)
                    .constructPartitionParquetFilePath("output", "result.parquet");
        }

        private List<Row> readOutputFile(String filename) throws Exception {
            List<Row> rows = new ArrayList<>();
            try (ParquetReaderIterator reader = new ParquetReaderIterator(
                    ParquetReader.builder(new RowReadSupport(tableProperties.getSchema()),
                            new org.apache.hadoop.fs.Path(filename)).build())) {
                while (reader.hasNext()) {
                    rows.add(new Row(reader.next()));
                }
            }
            return rows;
        }
    }

    private List<Row> executeSql(String sql) throws Exception {
        return execute(Query.builder()
                .tableName("myTable")
                .queryId("id")
                .regions(List.of(sqlQueryRegion()))
                .processingConfig(QueryProcessingConfig.builder().sqlQuery(sql).build())
                .build());
    }

    // Uses DataFusion to write the results of the SQL directly to a file (as the query lambda would) then reads the
    // file without knowing its schema.
    private List<Row> executeSqlToFile(String sql) throws Exception {
        String outputFile = TableFilePaths.buildDataFilePathPrefix(instanceProperties, tableProperties)
                .constructPartitionParquetFilePath("output", "result.parquet");
        leafQueryExecutor().publishResults(leafQueryWithSql(sql), new ResultsFile(outputFile));
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = ParquetRowReaderFactory.parquetGenericRowIterator(
                new org.apache.hadoop.fs.Path(outputFile), new Configuration())) {
            iterator.forEachRemaining(rows::add);
        }
        return rows;
    }

    /**
     * A results output that has DataFusion write to one file. Fails if rows are returned to Java to be published.
     */
    private class ResultsFile implements ResultsFileOutput {
        private final String outputFile;

        ResultsFile(String outputFile) {
            this.outputFile = outputFile;
        }

        @Override
        public ResultsOutputLocation newResultsFile(QueryOrLeafPartitionQuery query) {
            return new ResultsOutputLocation("file", outputFile);
        }

        @Override
        public TableProperties getResultsFileProperties() {
            return tableProperties;
        }

        @Override
        public ResultsOutputInfo publish(QueryOrLeafPartitionQuery query, CloseableIterator<Row> results) {
            throw new IllegalStateException("Expected results to be written directly to a file");
        }
    }

    private LeafPartitionQuery leafQueryWithSql(String sql) throws Exception {
        return LeafPartitionQuery.builder()
                .tableId(tableProperties.get(TABLE_ID))
                .queryId("id")
                .subQueryId("sub-id")
                .leafPartitionId("root")
                .partitionRegion(stateStore.getAllPartitions().get(0).getRegion())
                .regions(List.of(sqlQueryRegion()))
                .files(stateStore.getFileReferences().stream().map(FileReference::getFilename).toList())
                .processingConfig(QueryProcessingConfig.builder().sqlQuery(sql).build())
                .build();
    }

    private LeafPartitionQueryExecutor leafQueryExecutor() {
        LeafPartitionRowRetriever rowRetriever = new DataFusionLeafPartitionRowRetriever.Provider(
                // DataFusion spends time trying to auth with AWS unless you override it
                DataFusionAwsConfig.overrideEndpoint("dummy"), ALLOCATOR, CONTEXT).getRowRetriever(tableProperties);
        return new LeafPartitionQueryExecutor(ObjectFactory.noUserJars(), tableProperties, rowRetriever);
    }

    private Region sqlQueryRegion() {
        return new Region(rangeFactory().createRange("key", 1L, true, 10L, true));
    }

    private RangeFactory rangeFactory() {
        return new RangeFactory(tableProperties.getSchema());
    }

    private List<Row> executeQueryByRange(Range range) throws Exception {
        return executeQueryByRangeConfig(range, QueryProcessingConfig.none());
    }

    private List<Row> executeQueryByRangeConfig(Range range, QueryProcessingConfig config) throws Exception {
        return execute(queryWithRegionConfig(new Region(range), config));
    }

    private List<Row> executeQueryByRanges(Range... ranges) throws Exception {
        return execute(queryWithRegionConfig(new Region(List.of(ranges)), QueryProcessingConfig.none()));
    }

    private List<Row> execute(Query query) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> results = initQueryExecutor().execute(query)) {
            results.forEachRemaining(rows::add);
        }
        return rows;
    }

    private QueryExecutor initQueryExecutor() {
        LeafPartitionRowRetrieverProvider rowRetrieverProvider = new DataFusionLeafPartitionRowRetriever.Provider(
                // DataFusion spends time trying to auth with AWS unless you override it
                DataFusionAwsConfig.overrideEndpoint("dummy"), ALLOCATOR, CONTEXT);
        LeafPartitionRowRetriever rowRetriever = rowRetrieverProvider.getRowRetriever(tableProperties);
        return QueryExecutor.makeSerialExecutor(
                QueryPlanner.initialiseNow(tableProperties, stateStore),
                new LeafPartitionQueryExecutor(ObjectFactory.noUserJars(), tableProperties, rowRetriever));
    }

    private Query queryWithRegionConfig(Region region, QueryProcessingConfig config) {
        return Query.builder()
                .tableName("myTable")
                .queryId("id")
                .regions(List.of(region))
                .processingConfig(config)
                .build();
    }

    private Schema getLongKeySchema() {
        return Schema.builder()
                .rowKeyFields(new Field("key", new LongType()))
                .valueFields(new Field("value1", new LongType()), new Field("value2", new LongType()))
                .build();
    }

    private Schema getSecurityLabelSchema() {
        return Schema.builder()
                .rowKeyFields(new Field("key", new LongType()))
                .valueFields(new Field("value", new LongType()), new Field("securityLabel", new StringType()))
                .build();
    }

    private void ingestData(List<Row> rows) throws Exception {
        tableProperties.set(COMPRESSION_CODEC, "snappy");
        IngestFactory factory = IngestFactory.builder()
                .objectFactory(ObjectFactory.noUserJars())
                .localDir(createTempDirectory(tempDir, null).toString())
                .instanceProperties(instanceProperties)
                .stateStoreProvider(FixedStateStoreProvider.singleTable(tableProperties, stateStore))
                .hadoopConfiguration(new Configuration())
                .build();
        factory.ingestFromRowIterator(tableProperties, rows.iterator());
    }

    private List<Row> getMultipleRows() {
        List<Row> rows = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            Row row = new Row();
            row.put("key", (long) i);
            row.put("value1", i * 10L);
            row.put("value2", i * 100L);
            rows.add(row);
        }
        return rows;
    }

    private List<Row> getRowsForQueryTimeIteratorTest(String securityLabel) {
        List<Row> rows = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            Row row = new Row();
            row.put("key", (long) i);
            row.put("value", i * 10L);
            row.put("securityLabel", securityLabel);
            rows.add(row);
        }
        return rows;
    }
}
