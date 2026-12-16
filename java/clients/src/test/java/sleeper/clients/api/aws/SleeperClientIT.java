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
package sleeper.clients.api.aws;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetWriter;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import sleeper.clients.api.SleeperClient;
import sleeper.clients.util.ShutdownWrapper;
import sleeper.configuration.properties.S3InstanceProperties;
import sleeper.configuration.table.index.DynamoDBTableIndexCreator;
import sleeper.core.iterator.closeable.CloseableIterator;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.model.DataEngine;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.range.Range.RangeFactory;
import sleeper.core.range.Region;
import sleeper.core.row.Row;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.LongType;
import sleeper.core.schema.type.StringType;
import sleeper.core.util.ObjectFactory;
import sleeper.core.util.PollWithRetries;
import sleeper.core.util.ThreadSleepTestHelper;
import sleeper.foreign.bridge.FFIContext;
import sleeper.foreign.datafusion.DataFusionAwsConfig;
import sleeper.ingest.runner.IngestFactory;
import sleeper.local.aws.test.LocalAwsTestBase;
import sleeper.parquet.row.ParquetRowWriterFactory;
import sleeper.query.core.model.LeafPartitionQuery;
import sleeper.query.core.model.Query;
import sleeper.query.core.model.QueryOrLeafPartitionQuery;
import sleeper.query.core.model.QueryProcessingConfig;
import sleeper.query.core.output.ResultsOutputInfo;
import sleeper.query.core.rowretrieval.LeafPartitionQueryExecutor;
import sleeper.query.core.rowretrieval.QueryEngineSelector;
import sleeper.query.core.rowretrieval.QueryExecutor;
import sleeper.query.core.rowretrieval.QueryPlanner;
import sleeper.query.datafusion.DataFusionLeafPartitionRowRetriever;
import sleeper.query.datafusion.DataFusionQueryFunctions;
import sleeper.query.datafusion.PerCallDataFusionRowRetrieverProvider;
import sleeper.query.runner.output.S3ResultsOutput;
import sleeper.query.runner.results.QueryResultsNotFoundException;
import sleeper.query.runner.rowretrieval.LeafPartitionRowRetrieverImpl;
import sleeper.query.runner.tracker.DynamoDBQueryTracker;
import sleeper.query.runner.tracker.DynamoDBQueryTrackerCreator;
import sleeper.statestore.StateStoreFactory;
import sleeper.statestore.transactionlog.TransactionLogStateStoreCreator;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static java.nio.file.Files.createTempDirectory;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThatCode;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.ACCOUNT;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.CONFIG_BUCKET;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.DATA_BUCKET;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.QUERY_QUEUE_URL;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.QUERY_RESULTS_BUCKET;
import static sleeper.core.properties.instance.CommonProperty.ID;
import static sleeper.core.properties.table.TableProperty.DATA_ENGINE;
import static sleeper.core.properties.table.TableProperty.TABLE_NAME;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.schema.SchemaTestHelper.createSchemaWithKey;

public class SleeperClientIT extends LocalAwsTestBase {

    Schema schema = createSchemaWithKey("key", new StringType());
    InstanceProperties instanceProperties = createTestInstanceProperties();
    @AutoClose
    SleeperClient sleeperClient;
    @AutoClose("shutdown")
    ExecutorService queryThreads = Executors.newFixedThreadPool(2);
    @TempDir
    java.nio.file.Path tempDir;

    @BeforeEach
    void setUp() {
        createBucket(instanceProperties.get(CONFIG_BUCKET));
        instanceProperties.set(QUERY_QUEUE_URL, createSqsQueueGetUrl());
        S3InstanceProperties.saveToS3(s3Client, instanceProperties);
        DynamoDBTableIndexCreator.create(dynamoClient, instanceProperties);
        new TransactionLogStateStoreCreator(instanceProperties, dynamoClient).create();
        sleeperClient = createClient();
    }

    @Test
    void shouldCreateATable() {
        // Given
        String tableName = "table-name";
        TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);
        tableProperties.set(TABLE_NAME, tableName);

        // When
        sleeperClient.addTable(tableProperties, List.of());

        // Then
        assertThat(sleeperClient.doesTableExist(tableName)).isTrue();
    }

    @Test
    void shouldReadQueryResultsFromS3() throws Exception {
        // Given
        String tableName = "query-table";
        TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);
        tableProperties.set(TABLE_NAME, tableName);
        sleeperClient.addTable(tableProperties, List.of());
        createBucket(instanceProperties.get(QUERY_RESULTS_BUCKET));
        Query query = Query.builder()
                .tableName(tableName)
                .queryId("test-query")
                .regions(List.of(new Region(new RangeFactory(schema).createExactRange("key", "A"))))
                .build();
        writeQueryResults(query, "file-1.parquet", List.of(
                new Row(Map.of("key", "A")),
                new Row(Map.of("key", "B"))));
        writeQueryResults(query, "file-2.parquet", List.of(
                new Row(Map.of("key", "C"))));

        // When
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = sleeperClient.getQueryResults(query)) {
            iterator.forEachRemaining(rows::add);
        }

        // Then
        assertThat(rows).containsExactlyInAnyOrder(
                new Row(Map.of("key", "A")),
                new Row(Map.of("key", "B")),
                new Row(Map.of("key", "C")));
    }

    @Test
    void shouldReadQueryResultsWhenSubsetOfValueFieldsRequested() throws Exception {
        // Given
        Schema tableSchema = Schema.builder()
                .rowKeyFields(new Field("key", new StringType()))
                .valueFields(
                        new Field("value1", new StringType()),
                        new Field("value2", new LongType()))
                .build();
        String tableName = "requested-value-fields-table";
        TableProperties tableProperties = createTestTableProperties(instanceProperties, tableSchema);
        tableProperties.set(TABLE_NAME, tableName);
        sleeperClient.addTable(tableProperties, List.of());
        createBucket(instanceProperties.get(QUERY_RESULTS_BUCKET));
        Query query = Query.builder()
                .tableName(tableName)
                .queryId("test-query")
                .regions(List.of(new Region(new RangeFactory(tableSchema).createRange("key", "A", "C"))))
                .processingConfig(QueryProcessingConfig.none().withRequestedValueFields(List.of("value2")))
                .build();
        Schema resultsSchema = query.getProcessingConfig().narrowToRequestedValueFields(tableSchema);
        writeQueryResults(query, "file-1.parquet", resultsSchema, List.of(
                new Row(Map.of("key", "A", "value2", 1L))));
        writeQueryResults(query, "file-2.parquet", resultsSchema, List.of(
                new Row(Map.of("key", "B", "value2", 2L))));

        // When
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = sleeperClient.getQueryResults(query)) {
            iterator.forEachRemaining(rows::add);
        }

        // Then
        assertThat(rows).containsExactly(
                new Row(Map.of("key", "A", "value2", 1L)),
                new Row(Map.of("key", "B", "value2", 2L)));
    }

    @Nested
    @DisplayName("Query with SQL on a table that uses DataFusion")
    class SqlQueryWithDataFusion {
        Schema tableSchema = Schema.builder()
                .rowKeyFields(new Field("key", new StringType()))
                .valueFields(new Field("value", new LongType()))
                .build();
        String tableName = "sql-table";
        // The SQL returns fields that are not in the table, in a different order to the table
        Query query = Query.builder()
                .tableName(tableName)
                .queryId("sql-query")
                .regions(List.of(new Region(new RangeFactory(tableSchema).createRange("key", "A", "C"))))
                .processingConfig(QueryProcessingConfig.builder()
                        .sqlQuery("SELECT count(*) AS total, avg(value) AS average, key FROM query_results GROUP BY key")
                        .build())
                .build();

        @BeforeEach
        void setUp() throws Exception {
            // The native library is only built with the Rust code, so skip these tests in a build without it
            assumeThatCode(() -> FFIContext.getFFIContext(DataFusionQueryFunctions.class).close())
                    .as("DataFusion native library can be loaded")
                    .doesNotThrowAnyException();
            createBucket(instanceProperties.get(DATA_BUCKET));
            createBucket(instanceProperties.get(QUERY_RESULTS_BUCKET));
            TableProperties tableProperties = createTestTableProperties(instanceProperties, tableSchema);
            tableProperties.set(TABLE_NAME, tableName);
            tableProperties.setEnum(DATA_ENGINE, DataEngine.DATAFUSION);
            sleeperClient.addTable(tableProperties, List.of());
            ingest(tableName, List.of(
                    new Row(Map.of("key", "A", "value", 1L)),
                    new Row(Map.of("key", "A", "value", 4L)),
                    new Row(Map.of("key", "B", "value", 10L)),
                    new Row(Map.of("key", "D", "value", 100L))));
        }

        @Test
        void shouldReadResultsOfSqlFromFileWrittenByDataFusion() throws Exception {
            // Given
            // - The query was run and its results were written to the results bucket, as the query lambda does
            writeQueryResultsWithDataFusion(query);

            // When
            List<String> printedRows = new ArrayList<>();
            try (CloseableIterator<Row> iterator = sleeperClient.getQueryResults(query)) {
                iterator.forEachRemaining(row -> printedRows.add(row.toString()));
            }

            // Then
            // - The rows have the fields the SQL selected, in that order
            assertThat(printedRows).containsExactlyInAnyOrder(
                    "Row{values={total=2, average=2.5, key=A}}",
                    "Row{values={total=1, average=10.0, key=B}}");
        }

        @Test
        void shouldReadResultsOfSqlReturnedDirectlyByDataFusion() throws Exception {
            // Given
            QueryExecutor queryExecutor = sleeperClient.getQueryExecutor(tableName);

            // When
            List<String> printedRows = new ArrayList<>();
            try (CloseableIterator<Row> iterator = queryExecutor.execute(query)) {
                iterator.forEachRemaining(row -> printedRows.add(row.toString()));
            }

            // Then the rows have the fields the SQL selected, in that order
            assertThat(printedRows).containsExactlyInAnyOrder(
                    "Row{values={total=2, average=2.5, key=A}}",
                    "Row{values={total=1, average=10.0, key=B}}");
        }
    }

    @Test
    void shouldReadQueryResultsFromS3InParallel() throws Exception {
        // Given a client configured to read results files in parallel, and a query with multiple results files
        String tableName = "parallel-query-table";
        TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);
        tableProperties.set(TABLE_NAME, tableName);
        sleeperClient.addTable(tableProperties, List.of());
        createBucket(instanceProperties.get(QUERY_RESULTS_BUCKET));
        Query query = Query.builder()
                .tableName(tableName)
                .queryId("parallel-query")
                .regions(List.of(new Region(new RangeFactory(schema).createExactRange("key", "A"))))
                .build();
        writeQueryResults(query, "file-1.parquet", List.of(
                new Row(Map.of("key", "A")),
                new Row(Map.of("key", "B"))));
        writeQueryResults(query, "file-2.parquet", List.of(
                new Row(Map.of("key", "C"))));
        writeQueryResults(query, "file-3.parquet", List.of(
                new Row(Map.of("key", "D"))));

        // When
        List<Row> rows = new ArrayList<>();
        try (SleeperClient client = createClientBuilder().queryResultsFileReadThreads(2).build();
                CloseableIterator<Row> iterator = client.getQueryResults(query)) {
            iterator.forEachRemaining(rows::add);
        }

        // Then
        assertThat(rows).containsExactlyInAnyOrder(
                new Row(Map.of("key", "A")),
                new Row(Map.of("key", "B")),
                new Row(Map.of("key", "C")),
                new Row(Map.of("key", "D")));
    }

    @Test
    void shouldReadEmptyQueryResultsWhenQueryMatchedNoRows() throws Exception {
        // Given
        String tableName = "empty-query-table";
        TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);
        tableProperties.set(TABLE_NAME, tableName);
        sleeperClient.addTable(tableProperties, List.of());
        createBucket(instanceProperties.get(QUERY_RESULTS_BUCKET));
        Query query = Query.builder()
                .tableName(tableName)
                .queryId("empty-query")
                .regions(List.of(new Region(new RangeFactory(schema).createExactRange("key", "A"))))
                .build();
        writeQueryResults(query, "file-1.parquet", List.of());

        // When
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = sleeperClient.getQueryResults(tableName, "empty-query")) {
            iterator.forEachRemaining(rows::add);
        }

        // Then
        assertThat(rows).isEmpty();
    }

    @Test
    void shouldFailReadingQueryResultsWhenNoneWerePublished() {
        // Given
        String tableName = "untracked-query-table";
        TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);
        tableProperties.set(TABLE_NAME, tableName);
        sleeperClient.addTable(tableProperties, List.of());
        createBucket(instanceProperties.get(QUERY_RESULTS_BUCKET));
        Query query = Query.builder()
                .tableName(tableName)
                .queryId("untracked-query")
                .regions(List.of(new Region(new RangeFactory(schema).createExactRange("key", "A"))))
                .build();

        // When / Then
        assertThatThrownBy(() -> sleeperClient.getQueryResults(query))
                .isInstanceOf(QueryResultsNotFoundException.class)
                .hasMessageContaining("untracked-query");
    }

    @Test
    void shouldStreamQueryResultsFromS3AsSubQueriesFinish() throws Exception {
        // Given a table and a query in progress that has published the results of one subquery
        String tableName = "streaming-query-table";
        TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);
        tableProperties.set(TABLE_NAME, tableName);
        sleeperClient.addTable(tableProperties, List.of());
        createBucket(instanceProperties.get(QUERY_RESULTS_BUCKET));
        new DynamoDBQueryTrackerCreator(instanceProperties, dynamoClient).create();
        DynamoDBQueryTracker queryTracker = new DynamoDBQueryTracker(instanceProperties, dynamoClient);
        Query query = Query.builder()
                .tableName(tableName)
                .queryId("streaming-query")
                .regions(List.of(new Region(new RangeFactory(schema).createExactRange("key", "A"))))
                .build();
        queryTracker.queryInProgress(query);
        writeQueryResults(query, "file-1.parquet", List.of(new Row(Map.of("key", "A"))));

        // When the results are streamed, and a second subquery publishes its results and the query completes
        // during the first wait for more results
        List<Row> rows = new ArrayList<>();
        List<Integer> rowsReadBeforeEachWait = new ArrayList<>();
        PollWithRetries poll = PollWithRetries.builder()
                .pollIntervalMillis(10).maxRetries(10)
                .sleepInInterval(ThreadSleepTestHelper.withActionAfterWait(
                        millis -> rowsReadBeforeEachWait.add(rows.size()),
                        () -> {
                            writeQueryResults(query, "file-2.parquet", List.of(new Row(Map.of("key", "B"))));
                            queryTracker.queryCompleted(query, new ResultsOutputInfo(2L, List.of()));
                        }))
                .build();
        try (CloseableIterator<Row> iterator = sleeperClient.submitQueryAndStreamResults(query, poll)) {
            iterator.forEachRemaining(rows::add);
        }

        // Then the first file was read before the query finished
        assertThat(rows).containsExactly(
                new Row(Map.of("key", "A")),
                new Row(Map.of("key", "B")));
        assertThat(rowsReadBeforeEachWait).containsExactly(1);
    }

    @Test
    void shouldStreamQueryResultsFromS3InParallelAsSubQueriesFinish() throws Exception {
        // Given a client configured to read results files in parallel, a table, and a query in progress that has
        // published the results of one subquery
        String tableName = "parallel-streaming-query-table";
        TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);
        tableProperties.set(TABLE_NAME, tableName);
        sleeperClient.addTable(tableProperties, List.of());
        createBucket(instanceProperties.get(QUERY_RESULTS_BUCKET));
        new DynamoDBQueryTrackerCreator(instanceProperties, dynamoClient).create();
        DynamoDBQueryTracker queryTracker = new DynamoDBQueryTracker(instanceProperties, dynamoClient);
        Query query = Query.builder()
                .tableName(tableName)
                .queryId("parallel-streaming-query")
                .regions(List.of(new Region(new RangeFactory(schema).createExactRange("key", "A"))))
                .build();
        queryTracker.queryInProgress(query);
        writeQueryResults(query, "file-1.parquet", List.of(new Row(Map.of("key", "A"))));

        // When the results are streamed, and two more subqueries publish their results and the query completes
        // during the first wait for more results
        List<Row> rows = new ArrayList<>();
        List<Integer> rowsReadBeforeEachWait = new ArrayList<>();
        PollWithRetries poll = PollWithRetries.builder()
                .pollIntervalMillis(10).maxRetries(10)
                .sleepInInterval(ThreadSleepTestHelper.withActionAfterWait(
                        millis -> rowsReadBeforeEachWait.add(rows.size()),
                        () -> {
                            writeQueryResults(query, "file-2.parquet", List.of(new Row(Map.of("key", "B"))));
                            writeQueryResults(query, "file-3.parquet", List.of(new Row(Map.of("key", "C"))));
                            queryTracker.queryCompleted(query, new ResultsOutputInfo(3L, List.of()));
                        }))
                .build();
        try (SleeperClient client = createClientBuilder().queryResultsFileReadThreads(2).build();
                CloseableIterator<Row> iterator = client.submitQueryAndStreamResults(query, poll)) {
            iterator.forEachRemaining(rows::add);
        }

        // Then the first file was read before the query finished, and the remaining files were read in parallel
        assertThat(rows).hasSize(3);
        assertThat(rows.get(0)).isEqualTo(new Row(Map.of("key", "A")));
        assertThat(rows.subList(1, 3)).containsExactlyInAnyOrder(
                new Row(Map.of("key", "B")),
                new Row(Map.of("key", "C")));
        assertThat(rowsReadBeforeEachWait).containsExactly(1);
    }

    private void writeQueryResults(Query query, String filename, List<Row> rows) throws IOException {
        writeQueryResults(query, filename, schema, rows);
    }

    private void writeQueryResults(Query query, String filename, Schema schema, List<Row> rows) throws IOException {
        Path path = new Path("s3a://" + instanceProperties.get(QUERY_RESULTS_BUCKET)
                + "/query-" + query.getQueryId() + "/" + filename);
        try (ParquetWriter<Row> writer = ParquetRowWriterFactory.createParquetRowWriter(path, schema, hadoopConf)) {
            for (Row row : rows) {
                writer.write(row);
            }
        }
    }

    private void ingest(String tableName, List<Row> rows) throws Exception {
        IngestFactory.builder()
                .objectFactory(ObjectFactory.noUserJars())
                .localDir(createTempDirectory(tempDir, null).toString())
                .stateStoreProvider(StateStoreFactory.createProvider(instanceProperties, s3Client, dynamoClient))
                .s3AsyncClient(s3AsyncClient)
                .instanceProperties(instanceProperties)
                .hadoopConfiguration(hadoopConf)
                .build()
                .ingestFromRowIterator(sleeperClient.getTableProperties(tableName), rows.iterator());
    }

    // Runs each subquery with DataFusion, writing the results to a file.
    private void writeQueryResultsWithDataFusion(Query query) throws Exception {
        TableProperties tableProperties = sleeperClient.getTableProperties(query.getTableName());
        S3ResultsOutput resultsOutput = new S3ResultsOutput(instanceProperties, tableProperties, hadoopConf, Map.of());
        try (BufferAllocator allocator = new RootAllocator();
                FFIContext<DataFusionQueryFunctions> context = FFIContext.getFFIContext(DataFusionQueryFunctions.class)) {
            LeafPartitionQueryExecutor executor = new LeafPartitionQueryExecutor(ObjectFactory.noUserJars(), tableProperties,
                    new DataFusionLeafPartitionRowRetriever(dataFusionAwsConfig(), allocator, context));
            QueryPlanner planner = QueryPlanner.initialiseNow(tableProperties, sleeperClient.getStateStore(query.getTableName()));
            for (LeafPartitionQuery leafQuery : planner.splitIntoLeafPartitionQueries(query)) {
                assertThat(executor.canWriteDirectToFile(leafQuery)).isTrue();
                String file = resultsOutput.newResultsFile(new QueryOrLeafPartitionQuery(leafQuery)).getLocation();
                executor.writeRowsToFile(leafQuery, file);
            }
        }
    }

    private DataFusionAwsConfig dataFusionAwsConfig() {
        return DataFusionAwsConfig.overrideEndpoint(localAwsContainer.getEndpoint());
    }

    private SleeperClient createClient() {
        return createClientBuilder().build();
    }

    private AwsSleeperClientBuilder createClientBuilder() {
        return SleeperClient.builder()
                .instanceId(instanceProperties.get(ID))
                .awsClients(clients -> clients
                        .accountName(instanceProperties.get(ACCOUNT))
                        .s3Client(s3Client)
                        .dynamoClient(dynamoClient)
                        .sqsClient(sqsClient)
                        .stsClient(stsClient)
                        .awsCredentialsProvider(credentialsProvider))
                .hadoopConf(hadoopConf)
                .queryProvider(hadoopProvider -> ShutdownWrapper.noShutdown(QueryEngineSelector.javaAndDataFusion(
                        new LeafPartitionRowRetrieverImpl.Provider(queryThreads, hadoopProvider),
                        new PerCallDataFusionRowRetrieverProvider(dataFusionAwsConfig()))));
    }
}
