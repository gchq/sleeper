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

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.core.iterator.closeable.CloseableIterator;
import sleeper.core.iterator.closeable.WrappedIterator;
import sleeper.core.iterator.testutil.LimitingConfigStringIterator;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.properties.testutils.FixedTablePropertiesProvider;
import sleeper.core.range.Range.RangeFactory;
import sleeper.core.range.Region;
import sleeper.core.row.Row;
import sleeper.core.row.testutils.InMemoryRowStore;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.StringType;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogs;
import sleeper.core.tracker.job.run.RowsProcessed;
import sleeper.core.util.ObjectFactory;
import sleeper.ingest.runner.testutils.InMemoryIngest;
import sleeper.query.core.model.LeafPartitionQuery;
import sleeper.query.core.model.Query;
import sleeper.query.core.model.QueryOrLeafPartitionQuery;
import sleeper.query.core.model.QueryProcessingConfig;
import sleeper.query.core.output.ResultsFileOutput;
import sleeper.query.core.output.ResultsOutput;
import sleeper.query.core.output.ResultsOutputInfo;
import sleeper.query.core.output.ResultsOutputLocation;
import sleeper.query.core.output.ResultsOutputProvider;
import sleeper.query.core.rowretrieval.InMemoryLeafPartitionRowRetriever;
import sleeper.query.core.rowretrieval.InMemoryResultsOutput;
import sleeper.query.core.rowretrieval.LeafPartitionRowRetriever;
import sleeper.query.core.rowretrieval.LeafPartitionRowRetrieverProvider;
import sleeper.query.core.rowretrieval.QueryPlanner;
import sleeper.query.core.rowretrieval.RowRetrievalException;
import sleeper.query.core.rowretrieval.TrackingIteratorFactory;
import sleeper.query.core.tracker.InMemoryQueryTracker;
import sleeper.query.core.tracker.QueryState;
import sleeper.query.core.tracker.TrackedQuery;
import sleeper.sketches.testutils.InMemorySketchesStore;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.table.TableProperty.TABLE_NAME;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.schema.SchemaTestHelper.createSchemaWithKey;
import static sleeper.core.testutils.SupplierTestHelper.numberedUUID;
import static sleeper.core.testutils.SupplierTestHelper.supplyNumberedUuidsWithPrefix;
import static sleeper.core.testutils.SupplierTestHelper.timePassesAMinuteAtATimeFrom;

public class SqsLeafPartitionQueryProcessorTest {

    private final InstanceProperties instanceProperties = createTestInstanceProperties();
    private final TableProperties tableProperties = createTestTableProperties(instanceProperties, createSchemaWithKey("key", new StringType()));
    private final InMemoryRowStore rowStore = new InMemoryRowStore();
    private final StateStore stateStore = InMemoryTransactionLogStateStore.createAndInitialise(tableProperties, new InMemoryTransactionLogs());
    private final InMemoryIngest ingest = new InMemoryIngest(instanceProperties, tableProperties, stateStore, rowStore, new InMemorySketchesStore());
    private final TrackingIteratorFactory iteratorTracker = new TrackingIteratorFactory();
    private final InMemoryLeafPartitionRowRetriever rowRetriever = new InMemoryLeafPartitionRowRetriever(rowStore, iteratorTracker);
    private final InMemoryResultsOutput resultsOutput = new InMemoryResultsOutput();
    private final Instant startTime = Instant.parse("2026-09-23T11:30:00Z");
    private final Supplier<Instant> timeSupplier = timePassesAMinuteAtATimeFrom(startTime);
    private final InMemoryQueryTracker queryTracker = new InMemoryQueryTracker(instanceProperties, timeSupplier);
    private final Supplier<String> queryIdSupplier = supplyNumberedUuidsWithPrefix("query");

    @Test
    void shouldRetrieveSingleRow() {
        // Given
        Row row = new Row(Map.of("key", "test"));
        ingest.write(List.of(row));

        // When
        executeQuery(queryBuilderForTable()
                .regions(regionsCoveringAllValues("key"))
                .build());

        // Then the row is sent to the results output
        assertThat(resultsOutput.streamPublishedResults()).containsExactly(row);
        // And the row iterator is closed
        assertThat(iteratorTracker.getIteratorsOpened()).isEqualTo(1);
        assertThat(iteratorTracker.getIteratorsClosed()).isEqualTo(1);
        // And the leaf query completion is tracked
        assertThat(queryTracker.getAllUpdates()).containsExactly(
                trackedQueryBuilder(1, 1)
                        .lastKnownState(QueryState.IN_PROGRESS)
                        .build(),
                trackedQueryBuilder(1, 2)
                        .lastKnownState(QueryState.COMPLETED)
                        .rowCount(1L)
                        .build());
    }

    @Test
    void shouldTrackWhenIteratorFailsToClose() {
        // Given
        Row row = new Row(Map.of("key", "test"));
        ingest.write(List.of(row));
        iteratorTracker.setOnClose(() -> {
            throw new RuntimeException("Iterator failed to close");
        });

        // When
        executeQuery(queryBuilderForTable()
                .regions(regionsCoveringAllValues("key"))
                .build());

        // Then
        assertThat(resultsOutput.streamPublishedResults()).containsExactly(row);
        assertThat(queryTracker.getAllUpdates()).containsExactly(
                trackedQueryBuilder(1, 1)
                        .lastKnownState(QueryState.IN_PROGRESS)
                        .build(),
                trackedQueryBuilder(1, 2)
                        .lastKnownState(QueryState.COMPLETED)
                        .rowCount(1L)
                        .errorMessage("Iterator failed to close")
                        .build());
    }

    @Test
    void shouldTrackWhenResultsPublisherConfigIsUnknown() {
        // Given
        ingest.write(List.of(new Row(Map.of("key", "test"))));
        Query query = queryBuilderForTable()
                .regions(regionsCoveringAllValues("key"))
                .processingConfig(QueryProcessingConfig.builder()
                        .resultsPublisherConfig(Map.of(ResultsOutput.DESTINATION, "unknown-destination"))
                        .build())
                .build();

        // When
        executeQuery(query);

        // Then
        assertThat(resultsOutput.streamPublishedResults()).isEmpty();
        assertThat(queryTracker.getAllUpdates()).containsExactly(
                trackedQueryBuilder(1, 1)
                        .lastKnownState(QueryState.IN_PROGRESS)
                        .build(),
                trackedQueryBuilder(1, 2)
                        .lastKnownState(QueryState.FAILED)
                        .errorMessage("Unknown results publisher for destination: unknown-destination")
                        .build());
    }

    @Nested
    @DisplayName("Query with SQL")
    class QueryWithSql {
        private final SqlRowRetriever sqlRetriever = new SqlRowRetriever();
        private final FileResultsOutput fileOutput = new FileResultsOutput();

        @Test
        void shouldHaveRowRetrieverWriteResultsFileWhenOutputHoldsResultsInFiles() {
            // Given
            ingest.write(List.of(new Row(Map.of("key", "test"))));
            sqlRetriever.rowsProcessedWritingFile = new RowsProcessed(10, 3);

            // When
            executeQuery(sqlQuery("SELECT count(*) AS total FROM query_results"), sqlRetriever, fileOutput);

            // Then
            // - The row retriever wrote to the file chosen by the output
            assertThat(sqlRetriever.filesWritten).containsExactly("results/" + numberedUUID("query", 1) + "/file-1.parquet");
            // - No rows were returned to be published
            assertThat(sqlRetriever.timesRowsRetrieved).isZero();
            assertThat(fileOutput.published).isEmpty();
            // - The leaf query completion is tracked with the number of rows written
            assertThat(queryTracker.getAllUpdates()).containsExactly(
                    trackedQueryBuilder(1, 1)
                            .lastKnownState(QueryState.IN_PROGRESS)
                            .build(),
                    trackedQueryBuilder(1, 2)
                            .lastKnownState(QueryState.COMPLETED)
                            .rowCount(3L)
                            .build());
        }

        @Test
        void shouldPublishRowsWhenOutputDoesNotHoldResultsInFiles() {
            // Given
            ingest.write(List.of(new Row(Map.of("key", "test"))));
            sqlRetriever.rowsToReturn = List.of(new Row(Map.of("total", 1L)));

            // When
            executeQuery(sqlQuery("SELECT count(*) AS total FROM query_results"), sqlRetriever, resultsOutput);

            // Then
            assertThat(sqlRetriever.filesWritten).isEmpty();
            assertThat(resultsOutput.streamPublishedResults()).containsExactly(new Row(Map.of("total", 1L)));
            assertThat(queryTracker.getAllUpdates()).containsExactly(
                    trackedQueryBuilder(1, 1)
                            .lastKnownState(QueryState.IN_PROGRESS)
                            .build(),
                    trackedQueryBuilder(1, 2)
                            .lastKnownState(QueryState.COMPLETED)
                            .rowCount(1L)
                            .build());
        }

        @Test
        void shouldPublishRowsWhenRowRetrieverCannotWriteResultsFile() {
            // Given
            ingest.write(List.of(new Row(Map.of("key", "test"))));
            sqlRetriever.supportsDirectFileOutput = false;
            sqlRetriever.rowsToReturn = List.of(new Row(Map.of("total", 1L)));

            // When
            executeQuery(sqlQuery("SELECT count(*) AS total FROM query_results"), sqlRetriever, fileOutput);

            // Then
            assertThat(sqlRetriever.filesWritten).isEmpty();
            assertThat(fileOutput.locationsChosen).isZero();
            assertThat(fileOutput.published).containsExactly(new Row(Map.of("total", 1L)));
        }

        @Test
        void shouldPublishRowsWhenQueryHasAnIteratorToApplyInJava() {
            // Given
            // - A query time iterator that keeps the first row
            ingest.write(List.of(new Row(Map.of("key", "test"))));
            sqlRetriever.rowsToReturn = List.of(new Row(Map.of("key", "a")), new Row(Map.of("key", "b")));
            Query query = queryBuilderForTable()
                    .regions(regionsCoveringAllValues("key"))
                    .processingConfig(QueryProcessingConfig.builder()
                            .sqlQuery("SELECT key FROM query_results")
                            .queryTimeIteratorClassName(LimitingConfigStringIterator.class.getName())
                            .queryTimeIteratorConfig("1")
                            .build())
                    .build();

            // When
            executeQuery(query, sqlRetriever, fileOutput);

            // Then
            // - The iterator was applied to the rows before they were published
            assertThat(sqlRetriever.filesWritten).isEmpty();
            assertThat(fileOutput.locationsChosen).isZero();
            assertThat(fileOutput.published).containsExactly(new Row(Map.of("key", "a")));
        }

        @Test
        void shouldTrackFailureWhenRowRetrieverFailsToWriteResultsFile() {
            // Given
            ingest.write(List.of(new Row(Map.of("key", "test"))));
            sqlRetriever.failureWritingFile = new RowRetrievalException("Failed writing file");

            // When
            executeQuery(sqlQuery("SELECT count(*) AS total FROM query_results"), sqlRetriever, fileOutput);

            // Then
            assertThat(fileOutput.published).isEmpty();
            assertThat(queryTracker.getAllUpdates()).containsExactly(
                    trackedQueryBuilder(1, 1)
                            .lastKnownState(QueryState.IN_PROGRESS)
                            .build(),
                    trackedQueryBuilder(1, 2)
                            .lastKnownState(QueryState.FAILED)
                            .errorMessage("QueryException writing rows to file for LeafPartitionQuery")
                            .build());
        }

        private Query sqlQuery(String sql) {
            return queryBuilderForTable()
                    .regions(regionsCoveringAllValues("key"))
                    .processingConfig(QueryProcessingConfig.builder().sqlQuery(sql).build())
                    .build();
        }
    }

    @Test
    void shouldPublishRowsOfQueryWithNoSqlWhenRowRetrieverCanWriteResultsFile() {
        // Given
        Row row = new Row(Map.of("key", "test"));
        ingest.write(List.of(row));
        SqlRowRetriever sqlRetriever = new SqlRowRetriever();
        sqlRetriever.rowsToReturn = List.of(row);
        FileResultsOutput fileOutput = new FileResultsOutput();

        // When
        executeQuery(queryBuilderForTable()
                .regions(regionsCoveringAllValues("key"))
                .build(), sqlRetriever, fileOutput);

        // Then
        assertThat(sqlRetriever.filesWritten).isEmpty();
        assertThat(fileOutput.locationsChosen).isZero();
        assertThat(fileOutput.published).containsExactly(row);
    }

    private void executeQuery(Query query) {
        executeQuery(query, rowRetriever, resultsOutput);
    }

    private void executeQuery(Query query, LeafPartitionRowRetrieverProvider rowRetrieverProvider, ResultsOutputProvider resultsOutputProvider) {
        QueryPlanner planner = new QueryPlanner(tableProperties, stateStore, timeSupplier.get());
        planner.init();
        List<LeafPartitionQuery> subQueries = planner.splitIntoLeafPartitionQueries(query);
        SqsLeafPartitionQueryProcessor processor = new SqsLeafPartitionQueryProcessor(
                new FixedTablePropertiesProvider(tableProperties),
                rowRetrieverProvider, resultsOutputProvider, ObjectFactory.noUserJars(), queryTracker);
        for (LeafPartitionQuery subQuery : subQueries) {
            processor.processQuery(subQuery);
        }
    }

    private Query.Builder queryBuilderForTable() {
        return Query.builder()
                .queryId(queryIdSupplier.get())
                .tableName(tableProperties.get(TABLE_NAME));
    }

    private List<Region> regionsCoveringAllValues(String fieldName) {
        return List.of(new Region(rangeFactory().createRangeCoveringAllValues(fieldName)));
    }

    private RangeFactory rangeFactory() {
        return new RangeFactory(tableProperties.getSchema());
    }

    private TrackedQuery.Builder trackedQueryBuilder(int queryNumber, int updateNumber) {
        Duration timeOffset = Duration.ofMinutes(queryNumber + updateNumber - 1);
        return TrackedQuery.builder()
                .queryId(numberedUUID("query", queryNumber))
                .subQueryId("root")
                .lastUpdateTime(startTime.plus(timeOffset))
                .expiryDate(startTime.plus(timeOffset).plus(Duration.ofDays(1)));
    }

    /**
     * A fake row retriever that accepts SQL, as the DataFusion row retriever does. Returns fixed rows, and records
     * the results files it is asked to write.
     */
    private static class SqlRowRetriever implements LeafPartitionRowRetriever, LeafPartitionRowRetrieverProvider {
        private final List<String> filesWritten = new ArrayList<>();
        private List<Row> rowsToReturn = List.of();
        private RowsProcessed rowsProcessedWritingFile = new RowsProcessed(0, 0);
        private RowRetrievalException failureWritingFile;
        private boolean supportsDirectFileOutput = true;
        private int timesRowsRetrieved = 0;

        @Override
        public CloseableIterator<Row> getRows(LeafPartitionQuery leafPartitionQuery, Schema dataReadSchema, TableProperties tableProperties) {
            timesRowsRetrieved++;
            return new WrappedIterator<>(rowsToReturn.iterator());
        }

        @Override
        public RowsProcessed writeRowsToFile(
                LeafPartitionQuery leafPartitionQuery, String outputFile, Schema dataReadSchema, TableProperties tableProperties) throws RowRetrievalException {
            if (failureWritingFile != null) {
                throw failureWritingFile;
            }
            filesWritten.add(outputFile);
            return rowsProcessedWritingFile;
        }

        @Override
        public boolean supportsDirectFileOutput() {
            return supportsDirectFileOutput;
        }

        @Override
        public boolean supportsFiltersAndAggregations() {
            return true;
        }

        @Override
        public boolean supportsSqlFiltering() {
            return true;
        }

        @Override
        public LeafPartitionRowRetriever getRowRetriever(TableProperties tableProperties) {
            return this;
        }
    }

    /**
     * A fake results output that holds results in files. Records the rows published to it, and how many times it was
     * asked for a file to be written directly.
     */
    private static class FileResultsOutput implements ResultsFileOutput, ResultsOutputProvider {
        private final List<Row> published = new ArrayList<>();
        private int locationsChosen = 0;

        @Override
        public ResultsOutputInfo publish(QueryOrLeafPartitionQuery query, CloseableIterator<Row> results) {
            results.forEachRemaining(published::add);
            return new ResultsOutputInfo(published.size(), List.of(new ResultsOutputLocation("file", "published")));
        }

        @Override
        public ResultsOutputLocation newResultsFile(QueryOrLeafPartitionQuery query) {
            locationsChosen++;
            return new ResultsOutputLocation("file", "results/" + query.getQueryId() + "/file-" + locationsChosen + ".parquet");
        }

        @Override
        public ResultsOutput getResultsOutput(TableProperties tableProperties, LeafPartitionQuery query) {
            return this;
        }
    }

}
