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
package sleeper.query.lambda;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import sleeper.core.iterator.closeable.CloseableIterator;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.model.DataEngine;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.properties.testutils.FixedTablePropertiesProvider;
import sleeper.core.range.Range.RangeFactory;
import sleeper.core.range.Region;
import sleeper.core.row.Row;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.LongType;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.testutils.FixedStateStoreProvider;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogs;
import sleeper.core.util.ObjectFactory;
import sleeper.foreign.bridge.FFIContext;
import sleeper.foreign.datafusion.DataFusionAwsConfig;
import sleeper.ingest.runner.IngestFactory;
import sleeper.parquet.row.ParquetRowReaderFactory;
import sleeper.parquet.utils.TableHadoopConfigurationProvider;
import sleeper.query.core.model.LeafPartitionQuery;
import sleeper.query.core.model.Query;
import sleeper.query.core.model.QueryProcessingConfig;
import sleeper.query.core.output.ResultsOutput;
import sleeper.query.core.rowretrieval.LeafPartitionRowRetrieverProvider;
import sleeper.query.core.rowretrieval.QueryPlanner;
import sleeper.query.core.tracker.InMemoryQueryTracker;
import sleeper.query.core.tracker.QueryState;
import sleeper.query.core.tracker.TrackedQuery;
import sleeper.query.datafusion.DataFusionLeafPartitionRowRetriever;
import sleeper.query.datafusion.DataFusionQueryFunctions;
import sleeper.query.runner.output.S3ResultsOutput;
import sleeper.query.runner.rowretrieval.LeafPartitionRowRetrieverImpl;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static java.nio.file.Files.createTempDirectory;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.DATA_BUCKET;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.QUERY_RESULTS_BUCKET;
import static sleeper.core.properties.instance.CommonProperty.FILE_SYSTEM;
import static sleeper.core.properties.instance.TableDefaultProperty.DEFAULT_DATA_ENGINE;
import static sleeper.core.properties.instance.TableDefaultProperty.DEFAULT_INGEST_PARTITION_FILE_WRITER_TYPE;
import static sleeper.core.properties.table.TableProperty.COMPRESSION_CODEC;
import static sleeper.core.properties.table.TableProperty.TABLE_NAME;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;

/**
 * Tests processing leaf partition queries with DataFusion and the results outputs used in the query lambda, against
 * the local file system.
 */
public class SqsLeafPartitionQueryProcessorDataFusionIT {
    private static final BufferAllocator ALLOCATOR = new RootAllocator();
    private static final FFIContext<DataFusionQueryFunctions> CONTEXT = FFIContext.getFFIContext(DataFusionQueryFunctions.class);

    @TempDir
    public Path tempDir;
    @AutoClose("shutdown")
    private final ExecutorService queryThreads = Executors.newSingleThreadExecutor();

    private final InstanceProperties instanceProperties = createTestInstanceProperties();
    private final Schema schema = Schema.builder()
            .rowKeyFields(new Field("key", new LongType()))
            .valueFields(new Field("value1", new LongType()), new Field("value2", new LongType()))
            .build();
    private TableProperties tableProperties;
    private StateStore stateStore;
    private Path resultsDir;
    private final InMemoryQueryTracker queryTracker = new InMemoryQueryTracker(instanceProperties, Instant::now);

    @BeforeEach
    void setUp() throws Exception {
        resultsDir = createTempDirectory(tempDir, null);
        instanceProperties.set(DEFAULT_INGEST_PARTITION_FILE_WRITER_TYPE, "direct");
        instanceProperties.set(FILE_SYSTEM, "file://");
        instanceProperties.set(DATA_BUCKET, createTempDirectory(tempDir, null).toString());
        instanceProperties.set(QUERY_RESULTS_BUCKET, resultsDir.toString());
        instanceProperties.setEnum(DEFAULT_DATA_ENGINE, DataEngine.DATAFUSION_EXPERIMENTAL);
        tableProperties = createTestTableProperties(instanceProperties, schema);
        stateStore = InMemoryTransactionLogStateStore.createAndInitialise(tableProperties, new InMemoryTransactionLogs());
        ingest(LongStream.rangeClosed(1, 10)
                .mapToObj(i -> new Row(Map.of("key", i, "value1", i * 10, "value2", i * 100)))
                .toList());
    }

    @AfterAll
    static void afterAll() {
        try {
            CONTEXT.close();
        } finally {
            ALLOCATOR.close();
        }
    }

    @Test
    void shouldWriteResultsOfSqlThatReturnsFieldsNotInTheTable() throws Exception {
        // Given
        Query query = queryWithConfig(QueryProcessingConfig.builder()
                .sqlQuery("SELECT count(*) AS total, avg(value1) AS average FROM query_results")
                .build());

        // When
        processQuery(query);

        // Then
        assertThat(queryTracker.getAllUpdates())
                .extracting(TrackedQuery::getLastKnownState, TrackedQuery::getRowCount, TrackedQuery::getErrorMessage)
                .containsExactly(
                        tuple(QueryState.IN_PROGRESS, 0L, null),
                        tuple(QueryState.COMPLETED, 1L, null));
        assertThat(readResults(query)).containsExactly(
                new Row(Map.of("total", 10L, "average", 55.0)));
    }

    @Test
    void shouldWriteResultsOfSqlWhenS3OutputIsRequested() throws Exception {
        // Given
        Query query = queryWithConfig(QueryProcessingConfig.builder()
                .sqlQuery("SELECT key, value1 + value2 AS added FROM query_results WHERE key > 8")
                .resultsPublisherConfig(Map.of(ResultsOutput.DESTINATION, S3ResultsOutput.S3))
                .build());

        // When
        processQuery(query);

        // Then
        assertThat(queryTracker.getAllUpdates())
                .extracting(TrackedQuery::getLastKnownState, TrackedQuery::getRowCount, TrackedQuery::getErrorMessage)
                .containsExactly(
                        tuple(QueryState.IN_PROGRESS, 0L, null),
                        tuple(QueryState.COMPLETED, 2L, null));
        assertThat(readResults(query)).containsExactly(
                new Row(Map.of("key", 9L, "added", 990L)),
                new Row(Map.of("key", 10L, "added", 1100L)));
    }

    @Test
    void shouldWriteResultsOfQueryWithNoSql() throws Exception {
        // Given
        Query query = queryWithConfig(QueryProcessingConfig.none());

        // When
        processQuery(query);

        // Then
        assertThat(queryTracker.getAllUpdates())
                .extracting(TrackedQuery::getLastKnownState, TrackedQuery::getRowCount, TrackedQuery::getErrorMessage)
                .containsExactly(
                        tuple(QueryState.IN_PROGRESS, 0L, null),
                        tuple(QueryState.COMPLETED, 10L, null));
        assertThat(readResults(query)).hasSize(10)
                .startsWith(new Row(Map.of("key", 1L, "value1", 10L, "value2", 100L)));
    }

    @Test
    void shouldWriteSameResultsOfQueryWithNoSqlAsWhenRowsArePublishedFromJava() throws Exception {
        // Given
        Query query = queryWithConfig(QueryProcessingConfig.none());
        Query javaQuery = Query.builder()
                .queryId("java-query")
                .tableName(tableProperties.get(TABLE_NAME))
                .regions(query.getRegions())
                .build();

        // When
        processQuery(query);
        processQuery(javaQuery, new LeafPartitionRowRetrieverImpl.Provider(queryThreads, TableHadoopConfigurationProvider.fixed(new Configuration())));

        // Then
        assertThat(readResults(query)).hasSize(10).isEqualTo(readResults(javaQuery));
        assertThat(readResultsWithTableSchema(query)).isEqualTo(readResultsWithTableSchema(javaQuery));
    }

    @Test
    void shouldWriteOnlyRequestedValueFieldsOfQueryWithNoSql() throws Exception {
        // Given
        Query query = Query.builder()
                .queryId("test-query")
                .tableName(tableProperties.get(TABLE_NAME))
                .regions(List.of(new Region(new RangeFactory(schema).createRange("key", 9L, 100L))))
                .processingConfig(QueryProcessingConfig.builder().requestedValueFields(List.of("value2")).build())
                .build();

        // When
        processQuery(query);

        // Then
        assertThat(readResults(query)).containsExactly(
                new Row(Map.of("key", 9L, "value2", 900L)),
                new Row(Map.of("key", 10L, "value2", 1000L)));
    }

    @Test
    void shouldWriteFileWithNoRowsWhenQueryHasNoResults() throws Exception {
        // Given
        Query query = Query.builder()
                .queryId("test-query")
                .tableName(tableProperties.get(TABLE_NAME))
                .regions(List.of(new Region(new RangeFactory(schema).createRange("key", 1000L, 2000L))))
                .build();

        // When
        processQuery(query);

        // Then
        assertThat(queryTracker.getAllUpdates())
                .extracting(TrackedQuery::getLastKnownState, TrackedQuery::getRowCount, TrackedQuery::getErrorMessage)
                .containsExactly(
                        tuple(QueryState.IN_PROGRESS, 0L, null),
                        tuple(QueryState.COMPLETED, 0L, null));
        assertThat(resultsFiles(query)).hasSize(1);
        assertThat(readResults(query)).isEmpty();
    }

    @Test
    void shouldWriteFileWithCompressionCodecSetInResultsPublisherConfig() throws Exception {
        // Given
        tableProperties.set(COMPRESSION_CODEC, "zstd");
        Query query = queryWithConfig(QueryProcessingConfig.builder()
                .resultsPublisherConfig(Map.of(
                        ResultsOutput.DESTINATION, S3ResultsOutput.S3,
                        S3ResultsOutput.COMPRESSION_CODEC, "gzip"))
                .build());

        // When
        processQuery(query);

        // Then
        assertThat(resultsFiles(query)).singleElement().satisfies(file -> assertThat(compressionCodec(file)).isEqualTo(CompressionCodecName.GZIP));
        assertThat(readResults(query)).hasSize(10);
    }

    @Test
    void shouldWriteFileWithCompressionCodecOfTableByDefault() throws Exception {
        // Given
        tableProperties.set(COMPRESSION_CODEC, "snappy");
        Query query = queryWithConfig(QueryProcessingConfig.none());

        // When
        processQuery(query);

        // Then
        assertThat(resultsFiles(query)).singleElement().satisfies(file -> assertThat(compressionCodec(file)).isEqualTo(CompressionCodecName.SNAPPY));
    }

    private Query queryWithConfig(QueryProcessingConfig config) {
        return Query.builder()
                .queryId("test-query")
                .tableName(tableProperties.get(TABLE_NAME))
                .regions(List.of(new Region(new RangeFactory(schema).createRangeCoveringAllValues("key"))))
                .processingConfig(config)
                .build();
    }

    private void processQuery(Query query) throws Exception {
        // DataFusion spends time trying to auth with AWS unless you override it
        processQuery(query, new DataFusionLeafPartitionRowRetriever.Provider(DataFusionAwsConfig.overrideEndpoint("dummy"), ALLOCATOR, CONTEXT));
    }

    private void processQuery(Query query, LeafPartitionRowRetrieverProvider rowRetrieverProvider) throws Exception {
        QueryPlanner planner = new QueryPlanner(tableProperties, stateStore, Instant.now());
        planner.init();
        SqsLeafPartitionQueryProcessor processor = new SqsLeafPartitionQueryProcessor(
                new FixedTablePropertiesProvider(tableProperties), rowRetrieverProvider,
                new AwsResultsOutputProvider(instanceProperties, TableHadoopConfigurationProvider.fixed(new Configuration()), null),
                ObjectFactory.noUserJars(), queryTracker);
        for (LeafPartitionQuery leafQuery : planner.splitIntoLeafPartitionQueries(query)) {
            processor.processQuery(leafQuery);
        }
    }

    private List<Path> resultsFiles(Query query) throws IOException {
        try (Stream<Path> stream = Files.list(resultsDir.resolve("query-" + query.getQueryId()))) {
            return stream.filter(file -> file.toString().endsWith(".parquet")).toList();
        }
    }

    private CompressionCodecName compressionCodec(Path file) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(
                HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(file.toString()), new Configuration()))) {
            return reader.getFooter().getBlocks().get(0).getColumns().get(0).getCodec();
        }
    }

    private List<Row> readResultsWithTableSchema(Query query) throws IOException {
        List<Row> rows = new ArrayList<>();
        for (Path file : resultsFiles(query)) {
            try (ParquetReader<Row> reader = ParquetRowReaderFactory.parquetRowReaderBuilder(
                    new org.apache.hadoop.fs.Path(file.toString()), schema).build()) {
                for (Row row = reader.read(); row != null; row = reader.read()) {
                    rows.add(new Row(row));
                }
            }
        }
        return rows;
    }

    // Reads the results from files under the prefix for a query, using the generic reader as the results may not match
    // the table schema.
    private List<Row> readResults(Query query) throws IOException {
        List<Row> rows = new ArrayList<>();
        for (Path file : resultsFiles(query)) {
            try (CloseableIterator<Row> iterator = ParquetRowReaderFactory.parquetGenericRowIterator(
                    new org.apache.hadoop.fs.Path(file.toString()), new Configuration())) {
                iterator.forEachRemaining(rows::add);
            }
        }
        return rows;
    }

    private void ingest(List<Row> rows) throws Exception {
        IngestFactory.builder()
                .objectFactory(ObjectFactory.noUserJars())
                .localDir(createTempDirectory(tempDir, null).toString())
                .instanceProperties(instanceProperties)
                .stateStoreProvider(FixedStateStoreProvider.singleTable(tableProperties, stateStore))
                .hadoopConfiguration(new Configuration())
                .build()
                .ingestFromRowIterator(tableProperties, rows.iterator());
    }
}
