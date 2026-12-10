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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.row.Row;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.IntType;
import sleeper.core.schema.type.LongType;
import sleeper.core.schema.type.StringType;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogs;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.table.TableProperty.AGGREGATION_CONFIG;
import static sleeper.core.properties.table.TableProperty.FILTERING_CONFIG;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;

public class SleeperTablePropertiesIT extends SleeperTableITBase {
    @Nested
    @DisplayName("Read table with aggregation configured")
    class ReadTableWithAggregation {
        private static final String SUM_VALUE = "sumValue";
        private static final String MIN_VALUE = "minValue";
        private static final String MAX_VALUE = "maxValue";
        private static final List<String> AGGREGATION_FIELDS = List.of(KEY, SORT, SUM_VALUE, MIN_VALUE, MAX_VALUE);

        private final Schema aggregationSchema = Schema.builder()
                .rowKeyFields(new Field(KEY, new StringType()))
                .sortKeyFields(new Field(SORT, new LongType()))
                .valueFields(
                        new Field(SUM_VALUE, new LongType()),
                        new Field(MIN_VALUE, new LongType()),
                        new Field(MAX_VALUE, new IntType()))
                .build();
        private final TableProperties aggregationTable = createTestTableProperties(instanceProperties, aggregationSchema);
        private final StateStore aggregationStateStore = InMemoryTransactionLogStateStore.create(aggregationTable, new InMemoryTransactionLogs());

        @BeforeEach
        void setUp() throws Exception {
            aggregationTable.set(AGGREGATION_CONFIG, "sum(" + SUM_VALUE + "),min(" + MIN_VALUE + "),max(" + MAX_VALUE + ")");
            update(aggregationStateStore).initialise(new PartitionsBuilder(aggregationTable)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", key(50))
                    .buildList());
            // Each ingest writes separate files, so rows with the same row key and sort key can be found in different
            // files and must be aggregated before reaching Spark
            ingest(aggregationTable, aggregationStateStore, List.of(
                    aggregationRow(10, 1L, 3L, 30L, 300),
                    aggregationRow(10, 2L, 1L, 10L, 100),
                    aggregationRow(20, 1L, 5L, 50L, 500),
                    aggregationRow(60, 1L, 7L, 70L, 700)));
            ingest(aggregationTable, aggregationStateStore, List.of(
                    aggregationRow(10, 1L, 4L, 20L, 400),
                    aggregationRow(60, 1L, 8L, 90L, 600)));
            ingest(aggregationTable, aggregationStateStore, List.of(
                    aggregationRow(10, 1L, 5L, 40L, 200)));
        }

        @Test
        void shouldReadAggregatedRows() {
            // When
            Dataset<org.apache.spark.sql.Row> df = aggregationTable();

            // Then
            assertThat(collect(df, AGGREGATION_FIELDS)).containsExactlyInAnyOrder(
                    List.of(key(10), 1L, 12L, 20L, 400),
                    List.of(key(10), 2L, 1L, 10L, 100),
                    List.of(key(20), 1L, 5L, 50L, 500),
                    List.of(key(60), 1L, 15L, 70L, 700));
        }

        @Test
        void shouldCountAggregatedRows() {
            // When / Then
            assertThat(aggregationTable().count()).isEqualTo(4);
        }

        @Test
        void shouldReadAggregatedRowsMatchingRowKeyFilter() {
            // When
            Dataset<org.apache.spark.sql.Row> df = aggregationTable().filter(col(KEY).equalTo(key(10)));

            // Then
            assertThat(collect(df, AGGREGATION_FIELDS)).containsExactlyInAnyOrder(
                    List.of(key(10), 1L, 12L, 20L, 400),
                    List.of(key(10), 2L, 1L, 10L, 100));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldApplyValueFilterToAggregatedValues() {
            // When
            // - No single row has a sum value over 10, so this only matches if the filter is applied after aggregation
            Dataset<org.apache.spark.sql.Row> df = aggregationTable().filter(col(SUM_VALUE).gt(10L));

            // Then
            assertThat(collect(df, AGGREGATION_FIELDS)).containsExactlyInAnyOrder(
                    List.of(key(10), 1L, 12L, 20L, 400),
                    List.of(key(60), 1L, 15L, 70L, 700));
        }

        @Test
        void shouldNotMatchValueFilterOnValuesBeforeAggregation() {
            // When
            // - A row with this value was ingested, but it is not the value after aggregation
            Dataset<org.apache.spark.sql.Row> df = aggregationTable().filter(col(SUM_VALUE).equalTo(3L));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldSelectSubsetOfAggregatedColumns() {
            // When
            Dataset<org.apache.spark.sql.Row> df = aggregationTable().select(MAX_VALUE, KEY);

            // Then
            assertThat(collect(df, List.of(MAX_VALUE, KEY))).containsExactlyInAnyOrder(
                    List.of(400, key(10)),
                    List.of(100, key(10)),
                    List.of(500, key(20)),
                    List.of(700, key(60)));
        }

        @Test
        void shouldAggregateInSparkOverAggregatedRows() {
            // When
            org.apache.spark.sql.Row result = aggregationTable()
                    .selectExpr("sum(" + SUM_VALUE + ")", "min(" + MIN_VALUE + ")", "max(" + MAX_VALUE + ")")
                    .collectAsList().get(0);

            // Then
            assertThat(List.of(result.get(0), result.get(1), result.get(2))).containsExactly(33L, 10L, 700);
        }

        private Dataset<org.apache.spark.sql.Row> aggregationTable() {
            return sleeperTable(aggregationTable, aggregationStateStore);
        }

        private Row aggregationRow(int key, long sort, long sumValue, long minValue, int maxValue) {
            Row row = new Row();
            row.put(KEY, key(key));
            row.put(SORT, sort);
            row.put(SUM_VALUE, sumValue);
            row.put(MIN_VALUE, minValue);
            row.put(MAX_VALUE, maxValue);
            return row;
        }
    }

    @Nested
    @DisplayName("Read table with filter configured")
    class ReadTableWithFilter {
        private static final String TIMESTAMP = "timestamp";
        private static final String COUNT = "count";
        private static final List<String> FILTER_FIELDS = List.of(KEY, TIMESTAMP, COUNT);
        private static final long MAX_AGE_MILLIS = Duration.ofHours(1).toMillis();

        private final long recentTime = Instant.now().minus(Duration.ofMinutes(1)).toEpochMilli();
        private final long otherRecentTime = Instant.now().minus(Duration.ofMinutes(2)).toEpochMilli();
        private final long oldTime = Instant.now().minus(Duration.ofHours(2)).toEpochMilli();
        private final Schema filterSchema = Schema.builder()
                .rowKeyFields(new Field(KEY, new StringType()))
                .sortKeyFields(new Field(TIMESTAMP, new LongType()))
                .valueFields(new Field(COUNT, new LongType()))
                .build();
        private final TableProperties filterTable = createTestTableProperties(instanceProperties, filterSchema);
        private final StateStore filterStateStore = InMemoryTransactionLogStateStore.create(filterTable, new InMemoryTransactionLogs());

        @BeforeEach
        void setUp() throws Exception {
            filterTable.set(FILTERING_CONFIG, "ageOff(" + TIMESTAMP + "," + MAX_AGE_MILLIS + ")");
            update(filterStateStore).initialise(new PartitionsBuilder(filterTable)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", key(50))
                    .buildList());
            ingest(filterTable, filterStateStore, List.of(
                    filterRow(10, recentTime, 1L),
                    filterRow(10, oldTime, 2L),
                    filterRow(20, oldTime, 3L),
                    filterRow(60, recentTime, 4L),
                    filterRow(70, oldTime, 5L)));
            ingest(filterTable, filterStateStore, List.of(
                    filterRow(10, oldTime, 10L),
                    filterRow(60, otherRecentTime, 20L),
                    filterRow(60, recentTime, 30L)));
        }

        @Test
        void shouldNotReadRowsRemovedByFilter() {
            // When
            Dataset<org.apache.spark.sql.Row> df = filterTable();

            // Then
            assertThat(collect(df, FILTER_FIELDS)).containsExactlyInAnyOrder(
                    List.of(key(10), recentTime, 1L),
                    List.of(key(60), recentTime, 4L),
                    List.of(key(60), otherRecentTime, 20L),
                    List.of(key(60), recentTime, 30L));
        }

        @Test
        void shouldNotCountRowsRemovedByFilter() {
            // When / Then
            assertThat(filterTable().count()).isEqualTo(4);
        }

        @Test
        void shouldReadNoRowsWhenAllRowsForRowKeyAreRemovedByFilter() {
            // When
            Dataset<org.apache.spark.sql.Row> df = filterTable().filter(col(KEY).equalTo(key(20)));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldNotReadRowsRemovedByFilterWhenFilteringOnRowKey() {
            // When
            Dataset<org.apache.spark.sql.Row> df = filterTable().filter(col(KEY).equalTo(key(10)));

            // Then
            assertThat(collect(df, FILTER_FIELDS)).containsExactly(
                    List.of(key(10), recentTime, 1L));
        }

        @Test
        void shouldNotReadRowsRemovedByFilterWhenTheyMatchSparkFilter() {
            // When
            // - Rows with these counts were ingested, but with an old timestamp
            Dataset<org.apache.spark.sql.Row> df = filterTable().filter(col(COUNT).isin(2L, 3L, 5L, 10L));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldNotReadRowsRemovedByFilterWhenTimestampIsNotSelected() {
            // When
            Dataset<org.apache.spark.sql.Row> df = filterTable().select(KEY, COUNT);

            // Then
            assertThat(collect(df, List.of(KEY, COUNT))).containsExactlyInAnyOrder(
                    List.of(key(10), 1L),
                    List.of(key(60), 4L),
                    List.of(key(60), 20L),
                    List.of(key(60), 30L));
        }

        @Test
        void shouldNotIncludeRowsRemovedByFilterInSparkAggregate() {
            // When
            org.apache.spark.sql.Row result = filterTable().selectExpr("sum(" + COUNT + ")").collectAsList().get(0);

            // Then
            assertThat(result.getLong(0)).isEqualTo(55L);
        }

        @Test
        void shouldReadAggregatedRowsNotRemovedByFilter() {
            // Given
            filterTable.set(AGGREGATION_CONFIG, "sum(" + COUNT + ")");

            // When
            Dataset<org.apache.spark.sql.Row> df = filterTable();

            // Then
            // - Key 60 has two rows with the same recent timestamp, which are aggregated together
            // - Key 10 has two rows with the same old timestamp, which are removed by the filter
            assertThat(collect(df, FILTER_FIELDS)).containsExactlyInAnyOrder(
                    List.of(key(10), recentTime, 1L),
                    List.of(key(60), otherRecentTime, 20L),
                    List.of(key(60), recentTime, 34L));
        }

        private Dataset<org.apache.spark.sql.Row> filterTable() {
            return sleeperTable(filterTable, filterStateStore);
        }

        private Row filterRow(int key, long timestamp, long count) {
            Row row = new Row();
            row.put(KEY, key(key));
            row.put(TIMESTAMP, timestamp);
            row.put(COUNT, count);
            return row;
        }
    }
}
