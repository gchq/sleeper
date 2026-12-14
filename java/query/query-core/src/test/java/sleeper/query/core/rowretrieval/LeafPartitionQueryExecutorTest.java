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
package sleeper.query.core.rowretrieval;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.core.iterator.closeable.CloseableIterator;
import sleeper.core.partition.PartitionTree;
import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.row.Row;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.LongType;
import sleeper.core.tracker.job.run.RowsProcessed;
import sleeper.core.util.ObjectFactory;
import sleeper.example.iterator.AdditionIterator;
import sleeper.query.core.model.LeafPartitionQuery;
import sleeper.query.core.model.QueryException;
import sleeper.query.core.model.QueryProcessingConfig;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static sleeper.core.properties.table.TableProperty.AGGREGATION_CONFIG;
import static sleeper.core.properties.table.TableProperty.FILTERING_CONFIG;
import static sleeper.core.properties.table.TableProperty.ITERATOR_CLASS_NAME;
import static sleeper.core.properties.table.TableProperty.TABLE_ID;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;

class LeafPartitionQueryExecutorTest {
    private static final String SQL = "SELECT count(*) AS count FROM query_results";
    private static final String OUTPUT_FILE = "s3a://results-bucket/query-test-query/results.parquet";

    private final Schema schema = Schema.builder()
            .rowKeyFields(new Field("key", new LongType()))
            .valueFields(new Field("value1", new LongType()), new Field("value2", new LongType()))
            .build();
    private final InstanceProperties instanceProperties = createTestInstanceProperties();
    private final TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);
    private final PartitionTree partitions = new PartitionsBuilder(schema).singlePartition("root").buildTree();
    private final FileWritingRowRetriever retriever = new FileWritingRowRetriever();

    @Nested
    @DisplayName("Decide whether results can be written directly to a file")
    class CanWriteDirectToFile {

        @Test
        void shouldWriteDirectToFileWhenQueryHasSql() {
            // Given
            LeafPartitionQuery query = queryWithSql();

            // When
            boolean canWriteDirectToFile = executor().canWriteDirectToFile(query);

            // Then
            assertThat(canWriteDirectToFile).isTrue();
        }

        @Test
        void shouldNotWriteDirectToFileWhenQueryHasNoSql() {
            // Given
            LeafPartitionQuery query = query(QueryProcessingConfig.none());

            // When
            boolean canWriteDirectToFile = executor().canWriteDirectToFile(query);

            // Then
            assertThat(canWriteDirectToFile).isFalse();
        }

        @Test
        void shouldNotWriteDirectToFileWhenRowRetrieverDoesNotSupportIt() {
            // Given
            retriever.supportsDirectFileOutput = false;

            // When / Then
            assertThat(executor().canWriteDirectToFile(queryWithSql())).isFalse();
        }

        @Test
        void shouldNotWriteDirectToFileWhenQueryHasIteratorThatWouldNotBeApplied() {
            // Given
            LeafPartitionQuery query = query(QueryProcessingConfig.builder()
                    .sqlQuery(SQL)
                    .queryTimeIteratorClassName(AdditionIterator.class.getName())
                    .build());

            // When / Then
            assertThat(executor().canWriteDirectToFile(query)).isFalse();
        }

        @Test
        void shouldNotWriteDirectToFileWhenTableHasIteratorThatWouldNotBeApplied() {
            // Given
            tableProperties.set(ITERATOR_CLASS_NAME, AdditionIterator.class.getName());

            // When / Then
            assertThat(executor().canWriteDirectToFile(queryWithSql())).isFalse();
        }

        @Test
        void shouldWriteDirectToFileWhenRowRetrieverAppliesFilterAndAggregationOfTable() {
            // Given
            tableProperties.set(FILTERING_CONFIG, "ageOff(value1, 1000)");
            tableProperties.set(AGGREGATION_CONFIG, "sum(value1),sum(value2)");
            retriever.supportsFiltersAndAggregations = true;

            // When / Then
            assertThat(executor().canWriteDirectToFile(queryWithSql())).isTrue();
        }

        @Test
        void shouldNotWriteDirectToFileWhenFilterOfTableWouldNotBeApplied() {
            // Given
            tableProperties.set(FILTERING_CONFIG, "ageOff(value1, 1000)");
            retriever.supportsFiltersAndAggregations = false;

            // When / Then
            assertThat(executor().canWriteDirectToFile(queryWithSql())).isFalse();
        }

        @Test
        void shouldNotWriteDirectToFileWhenAggregationOfTableWouldNotBeApplied() {
            // Given
            tableProperties.set(AGGREGATION_CONFIG, "sum(value1),sum(value2)");
            retriever.supportsFiltersAndAggregations = false;

            // When / Then
            assertThat(executor().canWriteDirectToFile(queryWithSql())).isFalse();
        }
    }

    @Nested
    @DisplayName("Write results directly to a file")
    class WriteRowsToFile {

        @Test
        void shouldWriteResultsToFileWithRowRetriever() throws Exception {
            // Given
            LeafPartitionQuery query = queryWithSql();
            retriever.rowsProcessed = new RowsProcessed(10, 1);

            // When
            RowsProcessed rowsProcessed = executor().writeRowsToFile(query, OUTPUT_FILE);

            // Then
            assertThat(rowsProcessed).isEqualTo(new RowsProcessed(10, 1));
            assertThat(retriever.calls).containsExactly(
                    new FileWrite(query, OUTPUT_FILE, schema, tableProperties));
        }

        @Test
        void shouldReadOnlyValueFieldsRequestedByQuery() throws Exception {
            // Given
            LeafPartitionQuery query = query(QueryProcessingConfig.builder()
                    .sqlQuery(SQL)
                    .requestedValueFields(List.of("value2"))
                    .build());

            // When
            executor().writeRowsToFile(query, OUTPUT_FILE);

            // Then
            assertThat(retriever.calls).extracting(FileWrite::dataReadSchema).containsExactly(
                    Schema.builder()
                            .rowKeyFields(new Field("key", new LongType()))
                            .valueFields(new Field("value2", new LongType()))
                            .build());
        }

        @Test
        void shouldRefuseToWriteFileWhenResultsCannotBeWrittenDirectly() {
            // Given
            LeafPartitionQuery query = query(QueryProcessingConfig.none());

            // When / Then
            assertThatThrownBy(() -> executor().writeRowsToFile(query, OUTPUT_FILE))
                    .isInstanceOf(QueryException.class)
                    .hasMessageContaining("cannot be written directly to a file");
            assertThat(retriever.calls).isEmpty();
        }

        @Test
        void shouldReportFailureOfRowRetriever() {
            // Given
            RowRetrievalException failure = new RowRetrievalException("Failed writing file");
            retriever.failure = failure;

            // When / Then
            assertThatThrownBy(() -> executor().writeRowsToFile(queryWithSql(), OUTPUT_FILE))
                    .isInstanceOf(QueryException.class)
                    .hasCause(failure);
        }
    }

    @Test
    void shouldRefuseToWriteFileByDefaultInRowRetriever() {
        // Given
        // - A row retriever that only implements reading rows
        LeafPartitionRowRetriever readOnlyRetriever = (query, dataReadSchema, properties) -> null;

        // When / Then
        assertThat(readOnlyRetriever.supportsDirectFileOutput()).isFalse();
        assertThatThrownBy(() -> readOnlyRetriever.writeRowsToFile(queryWithSql(), OUTPUT_FILE, schema, tableProperties))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    private LeafPartitionQueryExecutor executor() {
        return new LeafPartitionQueryExecutor(ObjectFactory.noUserJars(), tableProperties, retriever);
    }

    private LeafPartitionQuery queryWithSql() {
        return query(QueryProcessingConfig.builder().sqlQuery(SQL).build());
    }

    private LeafPartitionQuery query(QueryProcessingConfig processingConfig) {
        return LeafPartitionQuery.builder()
                .tableId(tableProperties.get(TABLE_ID))
                .queryId("test-query")
                .subQueryId("test-sub-query")
                .regions(List.of(partitions.getRootPartition().getRegion()))
                .leafPartitionId("root")
                .partitionRegion(partitions.getRootPartition().getRegion())
                .files(List.of("test.parquet"))
                .processingConfig(processingConfig)
                .build();
    }

    private record FileWrite(LeafPartitionQuery query, String outputFile, Schema dataReadSchema, TableProperties tableProperties) {
    }

    /**
     * A row retriever that records requests to write results to a file.
     */
    private static class FileWritingRowRetriever implements LeafPartitionRowRetriever {
        private final List<FileWrite> calls = new ArrayList<>();
        private boolean supportsDirectFileOutput = true;
        private boolean supportsFiltersAndAggregations = true;
        private RowsProcessed rowsProcessed = new RowsProcessed(0, 0);
        private RowRetrievalException failure;

        @Override
        public CloseableIterator<Row> getRows(LeafPartitionQuery leafPartitionQuery, Schema dataReadSchema, TableProperties tableProperties) {
            throw new UnsupportedOperationException("Not expecting rows to be returned to Java");
        }

        @Override
        public RowsProcessed writeRowsToFile(
                LeafPartitionQuery leafPartitionQuery, String outputFile, Schema dataReadSchema, TableProperties tableProperties) throws RowRetrievalException {
            if (failure != null) {
                throw failure;
            }
            calls.add(new FileWrite(leafPartitionQuery, outputFile, dataReadSchema, tableProperties));
            return rowsProcessed;
        }

        @Override
        public boolean supportsDirectFileOutput() {
            return supportsDirectFileOutput;
        }

        @Override
        public boolean supportsFiltersAndAggregations() {
            return supportsFiltersAndAggregations;
        }

        @Override
        public boolean supportsSqlFiltering() {
            return true;
        }
    }
}
