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
import sleeper.core.schema.type.ByteArray;
import sleeper.core.schema.type.ByteArrayType;
import sleeper.core.schema.type.IntType;
import sleeper.core.schema.type.ListType;
import sleeper.core.schema.type.LongType;
import sleeper.core.schema.type.MapType;
import sleeper.core.schema.type.StringType;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogs;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.apache.spark.sql.functions.array_contains;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.explode;
import static org.apache.spark.sql.functions.size;
import static org.apache.spark.sql.functions.sum;
import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;

public class SleeperTableValueTypesIT extends SleeperTableITBase {
    @Nested
    @DisplayName("Read table with list and map values")
    class ReadTableWithListAndMapValues {
        private static final String STRING_LIST = "stringList";
        private static final String LONG_LIST = "longList";
        private static final String BYTES_LIST = "bytesList";
        private static final String STRING_TO_LONG_MAP = "stringToLongMap";
        private static final String INT_TO_STRING_MAP = "intToStringMap";
        private static final String STRING_TO_BYTES_MAP = "stringToBytesMap";
        private static final List<String> FIELDS = List.of(KEY, STRING_LIST, LONG_LIST, BYTES_LIST,
                STRING_TO_LONG_MAP, INT_TO_STRING_MAP, STRING_TO_BYTES_MAP);

        private final Schema schema = Schema.builder()
                .rowKeyFields(new Field(KEY, new StringType()))
                .valueFields(
                        new Field(STRING_LIST, new ListType(new StringType())),
                        new Field(LONG_LIST, new ListType(new LongType())),
                        new Field(BYTES_LIST, new ListType(new ByteArrayType())),
                        new Field(STRING_TO_LONG_MAP, new MapType(new StringType(), new LongType())),
                        new Field(INT_TO_STRING_MAP, new MapType(new IntType(), new StringType())),
                        new Field(STRING_TO_BYTES_MAP, new MapType(new StringType(), new ByteArrayType())))
                .build();
        private final TableProperties table = createTestTableProperties(instanceProperties, schema);
        private final StateStore tableStateStore = InMemoryTransactionLogStateStore.create(table, new InMemoryTransactionLogs());
        // Row i has lists and maps with i % 4 entries, so every fourth row has empty lists and maps
        private final List<Row> tableRows = IntStream.range(0, 20)
                .mapToObj(ReadTableWithListAndMapValues::collectionsRow)
                .toList();

        @BeforeEach
        void setUp() throws Exception {
            update(tableStateStore).initialise(new PartitionsBuilder(table)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", key(10))
                    .buildList());
            ingest(table, tableStateStore, tableRows);
        }

        @Test
        void shouldReadAllRows() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, FIELDS));
        }

        @Test
        void shouldReportSparkSchemaMatchingSleeperSchema() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(df.schema()).isEqualTo(DataTypes.createStructType(List.of(
                    DataTypes.createStructField(KEY, DataTypes.StringType, false),
                    DataTypes.createStructField(STRING_LIST, DataTypes.createArrayType(DataTypes.StringType), false),
                    DataTypes.createStructField(LONG_LIST, DataTypes.createArrayType(DataTypes.LongType), false),
                    DataTypes.createStructField(BYTES_LIST, DataTypes.createArrayType(DataTypes.BinaryType), false),
                    DataTypes.createStructField(STRING_TO_LONG_MAP, DataTypes.createMapType(DataTypes.StringType, DataTypes.LongType), false),
                    DataTypes.createStructField(INT_TO_STRING_MAP, DataTypes.createMapType(DataTypes.IntegerType, DataTypes.StringType), false),
                    DataTypes.createStructField(STRING_TO_BYTES_MAP, DataTypes.createMapType(DataTypes.StringType, DataTypes.BinaryType), false))));
        }

        @Test
        void shouldReadRowWithEmptyListsAndMaps() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).equalTo(key(4)));

            // Then
            assertThat(collect(df, FIELDS)).containsExactly(
                    List.of(key(4), List.of(), List.of(), List.of(), Map.of(), Map.of(), Map.of()));
        }

        @Test
        void shouldReadRowWithPopulatedListsAndMaps() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).equalTo(key(2)));

            // Then
            assertThat(collect(df, FIELDS)).containsExactly(List.of(key(2),
                    List.of("string-2", "string-3"),
                    List.of(2000L, 3000L),
                    List.of(ByteArray.wrap(bytes(2)), ByteArray.wrap(bytes(3))),
                    Map.of("string-2", 2000L, "string-3", 3000L),
                    Map.of(2, "string-2", 3, "string-3"),
                    Map.of("string-2", ByteArray.wrap(bytes(2)), "string-3", ByteArray.wrap(bytes(3)))));
        }

        @Test
        void shouldFilterByRowKeyRange() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(key(8)).and(col(KEY).lt(key(13))));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> index(row) >= 8 && index(row) < 13, FIELDS));
        }

        @Test
        void shouldSelectOnlyListColumn() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().select(STRING_LIST);

            // Then
            assertThat(collect(df, List.of(STRING_LIST)))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, List.of(STRING_LIST)));
        }

        @Test
        void shouldSelectOnlyMapColumn() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().select(STRING_TO_BYTES_MAP);

            // Then
            assertThat(collect(df, List.of(STRING_TO_BYTES_MAP)))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, List.of(STRING_TO_BYTES_MAP)));
        }

        @Test
        void shouldSelectRowKeyAndListAndMapColumnsInDifferentOrder() {
            // Given
            List<String> fields = List.of(INT_TO_STRING_MAP, LONG_LIST, KEY);

            // When
            Dataset<org.apache.spark.sql.Row> df = table().select(INT_TO_STRING_MAP, LONG_LIST, KEY);

            // Then
            assertThat(collect(df, fields)).containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, fields));
        }

        @Test
        void shouldFilterByListContainingValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(array_contains(col(STRING_LIST), "string-7"));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> List.of(6, 7).contains(index(row)), FIELDS));
        }

        @Test
        void shouldFilterBySizeOfList() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(size(col(LONG_LIST)).equalTo(3));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> index(row) % 4 == 3, FIELDS));
        }

        @Test
        void shouldFilterByElementOfList() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(LONG_LIST).getItem(1).gt(15_000L));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> index(row) > 14 && index(row) % 4 >= 2, FIELDS));
        }

        @Test
        void shouldFilterByValueInMap() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(STRING_TO_LONG_MAP).getItem("string-7").equalTo(7000L));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> List.of(6, 7).contains(index(row)), FIELDS));
        }

        @Test
        void shouldFilterByValueInMapWithIntKey() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(INT_TO_STRING_MAP).getItem(18).equalTo("string-18"));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> index(row) == 18, FIELDS));
        }

        @Test
        void shouldFilterByRowKeyAndListContainingValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table()
                    .filter(col(KEY).geq(key(7)).and(array_contains(col(STRING_LIST), "string-7")));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> index(row) == 7, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldExplodeList() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table()
                    .filter(col(KEY).lt(key(4)))
                    .select(col(KEY), explode(col(STRING_LIST)).as("element"));

            // Then
            assertThat(collect(df, List.of(KEY, "element"))).containsExactlyInAnyOrder(
                    List.of(key(1), "string-1"),
                    List.of(key(2), "string-2"),
                    List.of(key(2), "string-3"),
                    List.of(key(3), "string-3"),
                    List.of(key(3), "string-4"),
                    List.of(key(3), "string-5"));
        }

        private Dataset<org.apache.spark.sql.Row> table() {
            return sleeperTable(table, tableStateStore);
        }

        private static Row collectionsRow(int i) {
            List<String> stringList = new ArrayList<>();
            List<Long> longList = new ArrayList<>();
            List<byte[]> bytesList = new ArrayList<>();
            Map<String, Long> stringToLongMap = new HashMap<>();
            Map<Integer, String> intToStringMap = new HashMap<>();
            Map<String, byte[]> stringToBytesMap = new HashMap<>();
            for (int element = i; element < i + i % 4; element++) {
                stringList.add("string-" + element);
                longList.add(element * 1_000L);
                bytesList.add(bytes(element));
                stringToLongMap.put("string-" + element, element * 1_000L);
                intToStringMap.put(element, "string-" + element);
                stringToBytesMap.put("string-" + element, bytes(element));
            }
            Row row = new Row();
            row.put(KEY, key(i));
            row.put(STRING_LIST, stringList);
            row.put(LONG_LIST, longList);
            row.put(BYTES_LIST, bytesList);
            row.put(STRING_TO_LONG_MAP, stringToLongMap);
            row.put(INT_TO_STRING_MAP, intToStringMap);
            row.put(STRING_TO_BYTES_MAP, stringToBytesMap);
            return row;
        }
    }

    @Nested
    @DisplayName("Read table with nullable value fields")
    class ReadTableWithNullableValues {
        private static final String STRING_LIST = "stringList";
        private static final String STRING_TO_LONG_MAP = "stringToLongMap";
        private static final List<String> FIELDS = List.of(KEY, INT_VALUE, LONG_VALUE, STRING_VALUE, BYTES_VALUE, STRING_LIST, STRING_TO_LONG_MAP);

        private final Schema schema = Schema.builder()
                .rowKeyFields(new Field(KEY, new StringType()))
                .valueFields(
                        new Field(INT_VALUE, new IntType(), true),
                        new Field(LONG_VALUE, new LongType(), true),
                        new Field(STRING_VALUE, new StringType(), true),
                        new Field(BYTES_VALUE, new ByteArrayType(), true),
                        new Field(STRING_LIST, new ListType(new StringType()), true),
                        new Field(STRING_TO_LONG_MAP, new MapType(new StringType(), new LongType()), true))
                .build();
        private final TableProperties table = createTestTableProperties(instanceProperties, schema);
        private final StateStore tableStateStore = InMemoryTransactionLogStateStore.create(table, new InMemoryTransactionLogs());
        // Rows are numbered 0 to 19, and each value field is null in the rows whose number is a multiple of:
        // - 2 for the int
        // - 3 for the long
        // - 4 for the string
        // - 5 for the byte array
        // - 6 for the list
        // - 7 for the map
        // So row 0 has a null in every value field, and row 1 has no nulls.
        private final List<Row> tableRows = IntStream.range(0, 20)
                .mapToObj(ReadTableWithNullableValues::nullableRow)
                .toList();

        @BeforeEach
        void setUp() throws Exception {
            update(tableStateStore).initialise(new PartitionsBuilder(table)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", key(10))
                    .buildList());
            ingest(table, tableStateStore, tableRows);
        }

        @Test
        void shouldReadAllRows() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, FIELDS));
        }

        @Test
        void shouldReportNullableFieldsInSparkSchema() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(df.schema()).isEqualTo(DataTypes.createStructType(List.of(
                    DataTypes.createStructField(KEY, DataTypes.StringType, false),
                    DataTypes.createStructField(INT_VALUE, DataTypes.IntegerType, true),
                    DataTypes.createStructField(LONG_VALUE, DataTypes.LongType, true),
                    DataTypes.createStructField(STRING_VALUE, DataTypes.StringType, true),
                    DataTypes.createStructField(BYTES_VALUE, DataTypes.BinaryType, true),
                    DataTypes.createStructField(STRING_LIST, DataTypes.createArrayType(DataTypes.StringType), true),
                    DataTypes.createStructField(STRING_TO_LONG_MAP, DataTypes.createMapType(DataTypes.StringType, DataTypes.LongType), true))));
        }

        @Test
        void shouldReadRowWithNullInEveryValueField() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).equalTo(key(0)));

            // Then
            assertThat(collect(df, FIELDS)).containsExactly(Arrays.asList(key(0), null, null, null, null, null, null));
        }

        @Test
        void shouldReadRowWithNoNulls() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).equalTo(key(1)));

            // Then
            assertThat(collect(df, FIELDS)).containsExactly(List.of(key(1),
                    1, 1000L, "string-01", ByteArray.wrap(bytes(1)), List.of("string-01"), Map.of("string-01", 1000L)));
        }

        @Test
        void shouldFilterByStringValueIsNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(STRING_VALUE).isNull());

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> row.get(STRING_VALUE) == null, FIELDS));
        }

        @Test
        void shouldFilterByStringValueIsNotNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(STRING_VALUE).isNotNull());

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> row.get(STRING_VALUE) != null, FIELDS));
        }

        @Test
        void shouldFilterByIntValueIsNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(INT_VALUE).isNull());

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> row.get(INT_VALUE) == null, FIELDS));
        }

        @Test
        void shouldFilterByBytesValueIsNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(BYTES_VALUE).isNull());

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> row.get(BYTES_VALUE) == null, FIELDS));
        }

        @Test
        void shouldFilterByListIsNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(STRING_LIST).isNull());

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> row.get(STRING_LIST) == null, FIELDS));
        }

        @Test
        void shouldFilterByMapIsNotNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(STRING_TO_LONG_MAP).isNotNull());

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> row.get(STRING_TO_LONG_MAP) != null, FIELDS));
        }

        @Test
        void shouldExcludeNullsWhenFilteringByLongValueRange() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(LONG_VALUE).lt(10_000L));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(
                    expected(tableRows, row -> row.get(LONG_VALUE) != null && (long) row.get(LONG_VALUE) < 10_000L, FIELDS));
        }

        @Test
        void shouldExcludeNullsWhenFilteringByStringValueNotEqual() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(STRING_VALUE).notEqual("string-01"));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(
                    expected(tableRows, row -> row.get(STRING_VALUE) != null && !"string-01".equals(row.get(STRING_VALUE)), FIELDS));
        }

        @Test
        void shouldFilterByNullSafeEqualityWithNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(LONG_VALUE).eqNullSafe(null));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> row.get(LONG_VALUE) == null, FIELDS));
        }

        @Test
        void shouldFilterByIsNullOnTwoFields() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(INT_VALUE).isNull().and(col(LONG_VALUE).isNotNull()));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(
                    expected(tableRows, row -> row.get(INT_VALUE) == null && row.get(LONG_VALUE) != null, FIELDS));
        }

        @Test
        void shouldFilterByRowKeyAndValueIsNull() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(key(10)).and(col(STRING_VALUE).isNull()));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(
                    expected(tableRows, row -> index(row) >= 10 && row.get(STRING_VALUE) == null, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldSelectOnlyNullableColumn() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().select(BYTES_VALUE);

            // Then
            assertThat(collect(df, List.of(BYTES_VALUE)))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, List.of(BYTES_VALUE)));
        }

        @Test
        void shouldSelectColumnWhenFilteringByNullInAnotherColumn() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(INT_VALUE).isNull()).select(KEY, STRING_VALUE);

            // Then
            assertThat(collect(df, List.of(KEY, STRING_VALUE))).containsExactlyInAnyOrderElementsOf(
                    expected(tableRows, row -> row.get(INT_VALUE) == null, List.of(KEY, STRING_VALUE)));
        }

        @Test
        void shouldIgnoreNullsWhenAggregating() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().agg(
                    count(col(KEY)).as("rows"),
                    count(col(INT_VALUE)).as("ints"),
                    sum(col(INT_VALUE)).as("intSum"),
                    count(col(STRING_VALUE)).as("strings"));

            // Then
            // The int is set for the 10 odd rows, with a sum of 1 + 3 + ... + 19, and the string is null for 5 rows
            assertThat(collect(df, List.of("rows", "ints", "intSum", "strings")))
                    .containsExactly(List.of(20L, 10L, 100L, 15L));
        }

        @Test
        void shouldGroupNullsTogether() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).lt(key(8))).groupBy(STRING_VALUE).count();

            // Then
            assertThat(collect(df, List.of(STRING_VALUE, "count"))).containsExactlyInAnyOrder(
                    Arrays.asList(null, 2L),
                    List.of("string-01", 1L),
                    List.of("string-02", 1L),
                    List.of("string-03", 1L),
                    List.of("string-05", 1L),
                    List.of("string-06", 1L),
                    List.of("string-07", 1L));
        }

        private Dataset<org.apache.spark.sql.Row> table() {
            return sleeperTable(table, tableStateStore);
        }

        private static Row nullableRow(int i) {
            Row row = new Row();
            row.put(KEY, key(i));
            row.put(INT_VALUE, i % 2 == 0 ? null : i);
            row.put(LONG_VALUE, i % 3 == 0 ? null : i * 1_000L);
            row.put(STRING_VALUE, i % 4 == 0 ? null : stringValue(i));
            row.put(BYTES_VALUE, i % 5 == 0 ? null : bytes(i));
            row.put(STRING_LIST, i % 6 == 0 ? null : List.of(stringValue(i)));
            row.put(STRING_TO_LONG_MAP, i % 7 == 0 ? null : Map.of(stringValue(i), i * 1_000L));
            return row;
        }
    }
}
