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
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.row.Row;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.ByteArrayType;
import sleeper.core.schema.type.IntType;
import sleeper.core.schema.type.LongType;
import sleeper.core.schema.type.StringType;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogs;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.not;
import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;

public class SleeperTableIT extends SleeperTableITBase {
    private static final int NUM_ROWS = 100;
    private static final List<String> ALL_FIELDS = List.of(KEY, SORT, INT_VALUE, LONG_VALUE, STRING_VALUE, BYTES_VALUE);
    private static final Schema SCHEMA = Schema.builder()
            .rowKeyFields(new Field(KEY, new StringType()))
            .sortKeyFields(new Field(SORT, new LongType()))
            .valueFields(
                    new Field(INT_VALUE, new IntType()),
                    new Field(LONG_VALUE, new LongType()),
                    new Field(STRING_VALUE, new StringType()),
                    new Field(BYTES_VALUE, new ByteArrayType()))
            .build();

    private final TableProperties tableProperties = createTestTableProperties(instanceProperties, SCHEMA);
    private final StateStore stateStore = InMemoryTransactionLogStateStore.create(tableProperties, new InMemoryTransactionLogs());
    private final List<Row> rows = createRows();

    @BeforeEach
    void setUp() throws Exception {
        update(stateStore).initialise(new PartitionsBuilder(tableProperties)
                .rootFirst("root")
                .splitToNewChildren("root", "left", "right", key(50))
                .buildList());
        ingest(rows);
    }

    @Nested
    @DisplayName("Read without filters")
    class ReadWithoutFilters {

        @Test
        void shouldReadAllRows() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable();

            // Then
            assertThat(collect(df, ALL_FIELDS)).containsExactlyInAnyOrderElementsOf(expected(row -> true, ALL_FIELDS));
        }

        @Test
        void shouldReportSparkSchemaMatchingSleeperSchema() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable();

            // Then
            assertThat(df.schema()).isEqualTo(DataTypes.createStructType(List.of(
                    DataTypes.createStructField(KEY, DataTypes.StringType, false),
                    DataTypes.createStructField(SORT, DataTypes.LongType, false),
                    DataTypes.createStructField(INT_VALUE, DataTypes.IntegerType, false),
                    DataTypes.createStructField(LONG_VALUE, DataTypes.LongType, false),
                    DataTypes.createStructField(STRING_VALUE, DataTypes.StringType, false),
                    DataTypes.createStructField(BYTES_VALUE, DataTypes.BinaryType, false))));
        }

        @Test
        void shouldReadOneSparkPartitionPerLeafPartition() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable();

            // Then
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldCountAllRows() {
            // When / Then
            assertThat(sleeperTable().count()).isEqualTo(NUM_ROWS);
        }

        @Test
        void shouldReadEmptyTable() throws Exception {
            // Given
            StateStore emptyStateStore = InMemoryTransactionLogStateStore.createAndInitialise(tableProperties, new InMemoryTransactionLogs());

            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable(tableProperties, emptyStateStore);

            // Then
            assertThat(df.count()).isZero();
        }
    }

    @Nested
    @DisplayName("Filter on row key")
    class FilterOnRowKey {

        @Test
        void shouldFilterByExactRowKey() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).equalTo(key(17)));

            // Then
            assertThat(collect(df, ALL_FIELDS)).containsExactlyInAnyOrderElementsOf(expected(row -> index(row) == 17, ALL_FIELDS));
        }

        @Test
        void shouldOnlyReadLeafPartitionContainingExactRowKey() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).equalTo(key(17)));

            // Then
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByRowKeyRangeWithinOnePartition() {
            // When
            // - Range of 10 (inclusive) to 20 (exclusive) is contained within the left leaf partition
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).geq(key(10)).and(col(KEY).lt(key(20))));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> index(row) >= 10 && index(row) < 20, ALL_FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByRowKeyRangeOverlappingBothPartitions() {
            // When
            // - Range of 45 to 55 overlaps both partitions
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).gt(key(45)).and(col(KEY).leq(key(55))));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> index(row) > 45 && index(row) <= 55, ALL_FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterByRowKeyAtPartitionBoundary() {
            // When
            // - Range of 49 (inclusive) to 50 (inclusive) overlaps both partitions because the right partition includes 50
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).geq(key(49)).and(col(KEY).leq(key(50))));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> index(row) == 49 || index(row) == 50, ALL_FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterByRowKeyInList() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).isin(key(3), key(60), key(99), "not-a-key"));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> List.of(3, 60, 99).contains(index(row)), ALL_FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterByOrOfRowKeyRanges() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).lt(key(5)).or(col(KEY).geq(key(95))));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> index(row) < 5 || index(row) >= 95, ALL_FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyNotPresent() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).equalTo("not-a-key"));

            // Then
            assertThat(df.count()).isZero();
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyFiltersDoNotOverlap() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).lt(key(10)).and(col(KEY).gt(key(20))));

            // Then
            assertThat(df.count()).isZero();
            assertThat(df.rdd().getNumPartitions()).isEqualTo(0);
        }
    }

    @Nested
    @DisplayName("Filter on row key with null values")
    class FilterOnRowKeyWithNulls {
        // In SQL a comparison with null is neither true nor false, it evaluates to null (unknown). This applies to
        // =, !=, <, <=, > and >=, so null is not treated as smaller or larger than any value. A filter only keeps
        // rows where the condition is true, so a comparison of the row key with null matches no rows.
        // The exceptions are IS NULL, IS NOT NULL and null-safe equality (<=>), which always give true or false.

        @Test
        void shouldReturnNoRowsWhenRowKeyEqualToNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).equalTo(nullString()));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyNotEqualToNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).notEqual(nullString()));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyGreaterThanNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).gt(nullString()));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyLessThanOrEqualToNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).leq(nullString()));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyRangeHasNullMaximum() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).geq(key(10)).and(col(KEY).lt(nullString())));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyNullSafeEqualToNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).eqNullSafe(nullString()));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldFilterByRowKeyNullSafeEqualToValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).eqNullSafe(key(17)));

            // Then
            assertThat(collect(df, ALL_FIELDS)).containsExactlyInAnyOrderElementsOf(expected(row -> index(row) == 17, ALL_FIELDS));
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyIsNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).isNull());

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldReadAllRowsWhenRowKeyIsNotNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).isNotNull());

            // Then
            assertThat(collect(df, ALL_FIELDS)).containsExactlyInAnyOrderElementsOf(expected(row -> true, ALL_FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldIgnoreNullWhenRowKeyInListContainingNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).isin(key(3), null, key(60)));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> List.of(3, 60).contains(index(row)), ALL_FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyInListContainingOnlyNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).isin((Object) null));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyNotInListContainingNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(not(col(KEY).isin(key(3), null)));

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldFilterByRowKeyEqualToNullOrEqualToValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).equalTo(nullString()).or(col(KEY).equalTo(key(17))));

            // Then
            assertThat(collect(df, ALL_FIELDS)).containsExactlyInAnyOrderElementsOf(expected(row -> index(row) == 17, ALL_FIELDS));
        }

        @Test
        void shouldFilterByRowKeyRangeOrGreaterThanNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).lt(key(5)).or(col(KEY).gt(nullString())));

            // Then
            assertThat(collect(df, ALL_FIELDS)).containsExactlyInAnyOrderElementsOf(expected(row -> index(row) < 5, ALL_FIELDS));
        }

        @Test
        void shouldReturnNoRowsWhenRowKeyEqualToNullInSql() {
            // Given
            sleeperTable().createOrReplaceTempView("null_key_filter");

            // When
            Dataset<org.apache.spark.sql.Row> df = spark.sql("SELECT * FROM null_key_filter WHERE key = NULL");

            // Then
            assertThat(df.count()).isZero();
        }

        @Test
        void shouldIgnoreNullWhenRowKeyInListContainingNullInSql() {
            // Given
            sleeperTable().createOrReplaceTempView("null_key_filter");

            // When
            Dataset<org.apache.spark.sql.Row> df = spark.sql("SELECT * FROM null_key_filter WHERE key IN ('" + key(3) + "', NULL)");

            // Then
            assertThat(collect(df, ALL_FIELDS)).containsExactlyInAnyOrderElementsOf(expected(row -> index(row) == 3, ALL_FIELDS));
        }

        private org.apache.spark.sql.Column nullString() {
            return lit(null).cast(DataTypes.StringType);
        }
    }

    @Nested
    @DisplayName("Filter on sort key and value fields")
    class FilterOnNonRowKeyFields {

        @Test
        void shouldFilterBySortKey() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(SORT).lt(5L));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> (long) row.get(SORT) < 5L, ALL_FIELDS));
        }

        @Test
        void shouldFilterByIntValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(INT_VALUE).equalTo(7));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> (int) row.get(INT_VALUE) == 7, ALL_FIELDS));
        }

        @Test
        void shouldFilterByLongValueRange() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(LONG_VALUE).gt(20_000L).and(col(LONG_VALUE).leq(30_000L)));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> (long) row.get(LONG_VALUE) > 20_000L && (long) row.get(LONG_VALUE) <= 30_000L, ALL_FIELDS));
        }

        @Test
        void shouldFilterByStringValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(STRING_VALUE).equalTo("string-03"));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> row.get(STRING_VALUE).equals("string-03"), ALL_FIELDS));
        }

        @Test
        void shouldFilterByStringValuePrefix() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(STRING_VALUE).startsWith("string-1"));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> ((String) row.get(STRING_VALUE)).startsWith("string-1"), ALL_FIELDS));
        }

        @Test
        void shouldFilterByBytesValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(BYTES_VALUE).equalTo(bytes(42)));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> index(row) == 42, ALL_FIELDS));
        }

        @Test
        void shouldFilterByNegatedValueFilter() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(INT_VALUE).notEqual(0));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> (int) row.get(INT_VALUE) != 0, ALL_FIELDS));
        }

        @Test
        void shouldReadAllPartitionsWhenFilteringOnlyOnValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(INT_VALUE).equalTo(7));

            // Then
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }
    }

    @Nested
    @DisplayName("Filter on row key and value fields together")
    class FilterOnRowKeyAndValue {

        @Test
        void shouldFilterByRowKeyAndValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).lt(key(30)).and(col(INT_VALUE).equalTo(7)));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> index(row) < 30 && (int) row.get(INT_VALUE) == 7, ALL_FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByRowKeyOrValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).equalTo(key(12)).or(col(INT_VALUE).equalTo(7)));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> index(row) == 12 || (int) row.get(INT_VALUE) == 7, ALL_FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterByRowKeyRangeAndOrOfValues() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).geq(key(40)).and(col(KEY).lt(key(70))))
                    .filter(col(INT_VALUE).equalTo(1).or(col(STRING_VALUE).equalTo("string-03")));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(
                            row -> index(row) >= 40 && index(row) < 70
                                    && ((int) row.get(INT_VALUE) == 1 || row.get(STRING_VALUE).equals("string-03")),
                            ALL_FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }
    }

    @Nested
    @DisplayName("Select columns")
    class SelectColumns {

        @Test
        void shouldSelectSubsetOfColumns() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().select(KEY, LONG_VALUE);

            // Then
            assertThat(collect(df, List.of(KEY, LONG_VALUE)))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> true, List.of(KEY, LONG_VALUE)));
        }

        @Test
        void shouldSelectColumnsInDifferentOrderToSchema() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().select(STRING_VALUE, INT_VALUE, KEY);

            // Then
            assertThat(collect(df, List.of(STRING_VALUE, INT_VALUE, KEY)))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> true, List.of(STRING_VALUE, INT_VALUE, KEY)));
        }

        @Test
        void shouldSelectOnlyValueColumn() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().select(STRING_VALUE);

            // Then
            assertThat(collect(df, List.of(STRING_VALUE)))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> true, List.of(STRING_VALUE)));
        }

        @Test
        void shouldFilterOnValueColumnThatIsNotSelected() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(INT_VALUE).equalTo(7))
                    .select(KEY, STRING_VALUE);

            // Then
            assertThat(collect(df, List.of(KEY, STRING_VALUE)))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> (int) row.get(INT_VALUE) == 7, List.of(KEY, STRING_VALUE)));
        }

        @Test
        void shouldFilterOnRowKeyThatIsNotSelected() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable()
                    .filter(col(KEY).lt(key(10)))
                    .select(LONG_VALUE);

            // Then
            assertThat(collect(df, List.of(LONG_VALUE)))
                    .containsExactlyInAnyOrderElementsOf(expected(row -> index(row) < 10, List.of(LONG_VALUE)));
        }
    }

    @Nested
    @DisplayName("Aggregate and limit")
    class AggregateAndLimit {

        @Test
        void shouldCountRowsMatchingFilter() {
            // When
            long count = sleeperTable()
                    .filter(col(KEY).geq(key(25)).and(col(INT_VALUE).lt(5)))
                    .count();

            // Then
            assertThat(count).isEqualTo(expected(row -> index(row) >= 25 && (int) row.get(INT_VALUE) < 5, ALL_FIELDS).size());
        }

        @Test
        void shouldSumValuesGroupedByValueField() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().groupBy(INT_VALUE).sum(LONG_VALUE);

            // Then
            Map<Integer, Long> expectedSums = new HashMap<>();
            rows.forEach(row -> expectedSums.merge((int) row.get(INT_VALUE), (long) row.get(LONG_VALUE), Long::sum));
            Map<Integer, Long> sums = new HashMap<>();
            df.collectAsList().forEach(row -> sums.put(row.getInt(0), row.getLong(1)));
            assertThat(sums).isEqualTo(expectedSums);
        }

        @Test
        void shouldFindMinAndMaxOfRowKey() {
            // When
            org.apache.spark.sql.Row result = sleeperTable()
                    .selectExpr("min(" + KEY + ")", "max(" + KEY + ")")
                    .collectAsList().get(0);

            // Then
            assertThat(List.of(result.getString(0), result.getString(1))).containsExactly(key(0), key(NUM_ROWS - 1));
        }

        @Test
        void shouldLimitRows() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().limit(10);

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .hasSize(10)
                    .isSubsetOf(expected(row -> true, ALL_FIELDS));
        }

        @Test
        void shouldLimitRowsMatchingFilter() {
            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(INT_VALUE).equalTo(7)).limit(3);

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .hasSize(3)
                    .isSubsetOf(expected(row -> (int) row.get(INT_VALUE) == 7, ALL_FIELDS));
        }
    }

    @Nested
    @DisplayName("Read data from more than one file")
    class ReadMultipleFiles {

        @Test
        void shouldReadRowsFromAllFilesInPartition() throws Exception {
            // Given
            Row extraRow = createRow(17);
            extraRow.put(SORT, 1_000L);
            extraRow.put(STRING_VALUE, "second file");
            ingest(List.of(extraRow));

            // When
            Dataset<org.apache.spark.sql.Row> df = sleeperTable().filter(col(KEY).equalTo(key(17)));

            // Then
            assertThat(collect(df, ALL_FIELDS))
                    .containsExactlyInAnyOrder(comparable(createRow(17), ALL_FIELDS), comparable(extraRow, ALL_FIELDS));
        }
    }

    private Dataset<org.apache.spark.sql.Row> sleeperTable() {
        return sleeperTable(tableProperties, stateStore);
    }

    private void ingest(List<Row> rows) throws Exception {
        ingest(tableProperties, stateStore, rows);
    }

    private static List<Row> createRows() {
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < NUM_ROWS; i++) {
            rows.add(createRow(i));
        }
        return rows;
    }

    private static Row createRow(int i) {
        Row row = new Row();
        row.put(KEY, key(i));
        row.put(SORT, (long) (i % 7));
        row.put(INT_VALUE, i % 10);
        row.put(LONG_VALUE, i * 1_000L);
        row.put(STRING_VALUE, stringValue(i));
        row.put(BYTES_VALUE, bytes(i));
        return row;
    }

    private List<List<Object>> expected(Predicate<Row> filter, List<String> fields) {
        return expected(rows, filter, fields);
    }
}
