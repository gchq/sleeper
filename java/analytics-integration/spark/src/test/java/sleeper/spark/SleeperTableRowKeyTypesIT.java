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
import org.junit.jupiter.api.Disabled;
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
import sleeper.core.schema.type.LongType;
import sleeper.core.schema.type.StringType;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogs;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.apache.spark.sql.functions.col;
import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;

public class SleeperTableRowKeyTypesIT extends SleeperTableITBase {
    @Nested
    @DisplayName("Read table with long row key")
    class ReadTableWithLongRowKey {
        private static final String VALUE = "value";
        private static final List<String> FIELDS = List.of(KEY, VALUE);

        private final Schema schema = Schema.builder()
                .rowKeyFields(new Field(KEY, new LongType()))
                .valueFields(new Field(VALUE, new StringType()))
                .build();
        private final TableProperties table = createTestTableProperties(instanceProperties, schema);
        private final StateStore tableStateStore = InMemoryTransactionLogStateStore.create(table, new InMemoryTransactionLogs());
        // Keys from -50 to 49, with negative keys in the left partition and the rest in the right
        private final List<Row> tableRows = LongStream.range(-50, 50)
                .mapToObj(key -> new Row(Map.of(KEY, key, VALUE, "value-" + key)))
                .toList();

        @BeforeEach
        void setUp() throws Exception {
            update(tableStateStore).initialise(new PartitionsBuilder(table)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", 0L)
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
        void shouldFilterByExactRowKey() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).equalTo(-17L));

            // Then
            assertThat(collect(df, FIELDS)).containsExactly(List.of(-17L, "value--17"));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByRowKeyRangeFromNegativeToPositive() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).gt(-5L).and(col(KEY).leq(5L)));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> longKey(row) > -5L && longKey(row) <= 5L, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterByRowKeyLessThanSplitPoint() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).lt(0L));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> longKey(row) < 0L, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByRowKeyInList() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).isin(-50L, -1L, 0L, 49L, 1000L));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> List.of(-50L, -1L, 0L, 49L).contains(longKey(row)), FIELDS));
        }

        @Test
        void shouldFilterByRowKeyComparedWithIntLiteral() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(45));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> longKey(row) >= 45L, FIELDS));
        }

        private Dataset<org.apache.spark.sql.Row> table() {
            return sleeperTable(table, tableStateStore);
        }

        private long longKey(Row row) {
            return (long) row.get(KEY);
        }
    }

    @Nested
    @DisplayName("Read table with int row key")
    class ReadTableWithIntRowKey {
        private static final String VALUE = "value";
        private static final List<String> FIELDS = List.of(KEY, VALUE);

        private final Schema schema = Schema.builder()
                .rowKeyFields(new Field(KEY, new IntType()))
                .valueFields(new Field(VALUE, new LongType()))
                .build();
        private final TableProperties table = createTestTableProperties(instanceProperties, schema);
        private final StateStore tableStateStore = InMemoryTransactionLogStateStore.create(table, new InMemoryTransactionLogs());
        // Keys from -50 to 49, with negative keys in the left partition and the rest in the right
        private final List<Row> tableRows = IntStream.range(-50, 50)
                .mapToObj(key -> new Row(Map.of(KEY, key, VALUE, key * 10L)))
                .toList();

        @BeforeEach
        void setUp() throws Exception {
            update(tableStateStore).initialise(new PartitionsBuilder(table)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", 0)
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
        void shouldFilterByExactRowKey() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).equalTo(23));

            // Then
            assertThat(collect(df, FIELDS)).containsExactly(List.of(23, 230L));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByRowKeyRangeFromNegativeToPositive() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(-3).and(col(KEY).lt(3)));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> intKey(row) >= -3 && intKey(row) < 3, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterByRowKeyInList() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).isin(-50, 0, 49, 1000));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> List.of(-50, 0, 49).contains(intKey(row)), FIELDS));
        }

        private Dataset<org.apache.spark.sql.Row> table() {
            return sleeperTable(table, tableStateStore);
        }

        private int intKey(Row row) {
            return (int) row.get(KEY);
        }
    }

    @Nested
    @DisplayName("Read table with byte array row key")
    class ReadTableWithByteArrayRowKey {
        private static final String VALUE = "value";
        private static final List<String> FIELDS = List.of(KEY, VALUE);

        private final Schema schema = Schema.builder()
                .rowKeyFields(new Field(KEY, new ByteArrayType()))
                .valueFields(new Field(VALUE, new IntType()))
                .build();
        private final TableProperties table = createTestTableProperties(instanceProperties, schema);
        private final StateStore tableStateStore = InMemoryTransactionLogStateStore.create(table, new InMemoryTransactionLogs());
        // Two byte keys, where the first byte takes values 0, 5, 10, up to 125, and the second byte is always 1.
        // Keys with a first byte less than 60 are in the left partition and the rest are in the right.
        private final List<Row> tableRows = IntStream.rangeClosed(0, 25)
                .mapToObj(i -> byteKeyRow(i * 5))
                .toList();

        @BeforeEach
        void setUp() throws Exception {
            update(tableStateStore).initialise(new PartitionsBuilder(table)
                    .rootFirst("root")
                    .splitToNewChildren("root", "left", "right", bytesKey(60))
                    .buildList());
            ingest(table, tableStateStore, tableRows);
        }

        @Test
        void shouldReadAllRows() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterByExactRowKey() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).equalTo(bytesKey(100, 1)));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyElementsOf(expectedFirstBytes(100));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        @Disabled("Fails with IllegalArgumentException: Could not read minimum value for field key. "
                + "RangeIntersector cannot intersect two ranges on a byte array row key")
        void shouldFilterByRowKeyRangeWithinOnePartition() {
            // This test will be enabled after https://github.com/gchq/sleeper/pull/8839 is merged
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).gt(bytesKey(30, 1)).and(col(KEY).lt(bytesKey(50, 1))));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expectedFirstBytes(35, 40, 45));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        @Disabled("Fails with IllegalArgumentException: Could not read minimum value for field key. "
                + "RangeIntersector cannot intersect two ranges on a byte array row key")
        void shouldFilterByRowKeyRangeOverlappingBothPartitions() {
            // This test will be enabled after https://github.com/gchq/sleeper/pull/8839 is merged
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(bytesKey(50, 1)).and(col(KEY).leq(bytesKey(70, 1))));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expectedFirstBytes(50, 55, 60, 65, 70));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        @Disabled("Fails with IllegalArgumentException: Could not read minimum value for field key. "
                + "RangeIntersector cannot intersect two ranges on a byte array row key")
        void shouldFilterByRowKeyInList() {
            // This test will be enabled after https://github.com/gchq/sleeper/pull/8839 is merged
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).isin(bytesKey(0, 1), bytesKey(65, 1), bytesKey(125, 1), bytesKey(5, 5)));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expectedFirstBytes(0, 65, 125));
        }

        @Test
        @Disabled("Fails as the row with key [110, 1] is returned. The range is converted to have an exclusive maximum of "
                + "[110, -128], which is the next value when bytes are compared as signed, but DataFusion compares bytes as unsigned. "
                + "Currently fails earlier with an IllegalArgumentException, as RangeIntersector cannot intersect byte array ranges")
        void shouldFilterByRowKeyUpToInclusiveMaximumThatIsPrefixOfStoredKey() {
            // Disabled pending investigation of a possible bug with querying via DataFusion with byte array row keys
            // When
            // - The key [110, 1] is greater than [110], so is outside of the range
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).geq(bytesKey(100)).and(col(KEY).leq(bytesKey(110))));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expectedFirstBytes(100, 105));
        }

        @Test
        @Disabled("Fails as the row with key [30, 1] is not returned. The range is converted to have an inclusive minimum of "
                + "[30, -128], which is the next value when bytes are compared as signed, but DataFusion compares bytes as unsigned. "
                + "Currently fails earlier with an IllegalArgumentException, as RangeIntersector cannot intersect byte array ranges")
        void shouldFilterByRowKeyFromExclusiveMinimumThatIsPrefixOfStoredKey() {
            // Disabled pending investigation of a possible bug with querying via DataFusion with byte array row keys
            // When
            // - The key [30, 1] is greater than [30], so is inside the range
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY).gt(bytesKey(30)).and(col(KEY).lt(bytesKey(40))));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expectedFirstBytes(30, 35));
        }

        @Test
        @Disabled("Fails as no rows are returned. Sleeper compares bytes as signed when assigning rows to partitions, so these "
                + "keys are held in the left partition, but DataFusion compares bytes as unsigned when applying the partition region")
        void shouldReadRowsWithRowKeyBytesOf128OrMore() throws Exception {
            // Disabled pending investigation of a possible bug with querying via DataFusion with byte array row keys
            // Given
            ingest(table, tableStateStore, List.of(byteKeyRow(130), byteKeyRow(200), byteKeyRow(250)));

            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(VALUE).geq(130));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(List.of(
                    List.of(ByteArray.wrap(bytesKey(130, 1)), 130),
                    List.of(ByteArray.wrap(bytesKey(200, 1)), 200),
                    List.of(ByteArray.wrap(bytesKey(250, 1)), 250)));
        }

        private Dataset<org.apache.spark.sql.Row> table() {
            return sleeperTable(table, tableStateStore);
        }

        private List<List<Object>> expectedFirstBytes(Integer... firstBytes) {
            return expected(tableRows, row -> List.of(firstBytes).contains((int) row.get(VALUE)), FIELDS);
        }

        private static Row byteKeyRow(int firstByte) {
            return new Row(Map.of(KEY, bytesKey(firstByte, 1), VALUE, firstByte));
        }

        private static byte[] bytesKey(int... unsignedBytes) {
            byte[] bytes = new byte[unsignedBytes.length];
            for (int i = 0; i < unsignedBytes.length; i++) {
                bytes[i] = (byte) unsignedBytes[i];
            }
            return bytes;
        }
    }

    @Nested
    @DisplayName("Read table with two row key fields")
    class ReadTableWithTwoRowKeyFields {
        private static final String KEY_1 = "key1";
        private static final String KEY_2 = "key2";
        private static final String VALUE = "value";
        private static final List<String> FIELDS = List.of(KEY_1, KEY_2, VALUE);

        private final Schema schema = Schema.builder()
                .rowKeyFields(new Field(KEY_1, new StringType()), new Field(KEY_2, new LongType()))
                .valueFields(new Field(VALUE, new IntType()))
                .build();
        private final TableProperties table = createTestTableProperties(instanceProperties, schema);
        private final StateStore tableStateStore = InMemoryTransactionLogStateStore.create(table, new InMemoryTransactionLogs());
        // Every combination of 10 values of the first key and 10 values of the second key
        private final List<Row> tableRows = IntStream.range(0, 100)
                .mapToObj(i -> new Row(Map.of(KEY_1, key(i / 10), KEY_2, (long) (i % 10), VALUE, i)))
                .toList();

        @BeforeEach
        void setUp() throws Exception {
            // Three leaf partitions:
            // - "left low" has key1 less than key-005 and key2 less than 5
            // - "left high" has key1 less than key-005 and key2 of 5 or more
            // - "right" has key1 of key-005 or more, and any key2
            update(tableStateStore).initialise(new PartitionsBuilder(table)
                    .rootFirst("root")
                    .splitToNewChildrenOnDimension("root", "left", "right", 0, key(5))
                    .splitToNewChildrenOnDimension("left", "left low", "left high", 1, 5L)
                    .buildList());
            ingest(table, tableStateStore, tableRows);
        }

        @Test
        void shouldReadAllRows() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table();

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> true, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(3);
        }

        @Test
        void shouldFilterByExactValueOfBothRowKeys() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY_1).equalTo(key(3)).and(col(KEY_2).equalTo(7L)));

            // Then
            assertThat(collect(df, FIELDS)).containsExactly(List.of(key(3), 7L, 37));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByFirstRowKeyOnly() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY_1).equalTo(key(3)));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> key1(row).equals(key(3)), FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterBySecondRowKeyOnly() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY_2).equalTo(7L));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> key2(row) == 7L, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterByRangeOfSecondRowKeyOnly() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY_2).geq(3L).and(col(KEY_2).lt(6L)));

            // Then
            assertThat(collect(df, FIELDS))
                    .containsExactlyInAnyOrderElementsOf(expected(tableRows, row -> key2(row) >= 3L && key2(row) < 6L, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(3);
        }

        @Test
        void shouldFilterByRangesOfBothRowKeys() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table()
                    .filter(col(KEY_1).gt(key(2)).and(col(KEY_1).leq(key(7))))
                    .filter(col(KEY_2).geq(4L).and(col(KEY_2).lt(8L)));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows,
                    row -> key1(row).compareTo(key(2)) > 0 && key1(row).compareTo(key(7)) <= 0 && key2(row) >= 4L && key2(row) < 8L,
                    FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(3);
        }

        @Test
        void shouldFilterByRangesOfBothRowKeysWithinOnePartition() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY_1).lt(key(4)).and(col(KEY_2).geq(6L)));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows,
                    row -> key1(row).compareTo(key(4)) < 0 && key2(row) >= 6L, FIELDS));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldFilterByOrOfDifferentRowKeys() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY_1).equalTo(key(8)).or(col(KEY_2).equalTo(2L)));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrderElementsOf(expected(tableRows,
                    row -> key1(row).equals(key(8)) || key2(row) == 2L, FIELDS));
        }

        @Test
        void shouldFilterByOrOfRegionsOverBothRowKeys() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(
                    col(KEY_1).equalTo(key(1)).and(col(KEY_2).lt(2L))
                            .or(col(KEY_1).equalTo(key(9)).and(col(KEY_2).geq(8L))));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrder(
                    List.of(key(1), 0L, 10),
                    List.of(key(1), 1L, 11),
                    List.of(key(9), 8L, 98),
                    List.of(key(9), 9L, 99));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(2);
        }

        @Test
        void shouldFilterByInListOnEachRowKey() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY_1).isin(key(0), key(6))).filter(col(KEY_2).isin(1L, 9L));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrder(
                    List.of(key(0), 1L, 1),
                    List.of(key(0), 9L, 9),
                    List.of(key(6), 1L, 61),
                    List.of(key(6), 9L, 69));
        }

        @Test
        void shouldFilterByRowKeysAndValue() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table()
                    .filter(col(KEY_1).geq(key(5)))
                    .filter(col(KEY_2).equalTo(0L))
                    .filter(col(VALUE).gt(60));

            // Then
            assertThat(collect(df, FIELDS)).containsExactlyInAnyOrder(
                    List.of(key(7), 0L, 70),
                    List.of(key(8), 0L, 80),
                    List.of(key(9), 0L, 90));
            assertThat(df.rdd().getNumPartitions()).isEqualTo(1);
        }

        @Test
        void shouldReturnNoRowsWhenFiltersOnOneRowKeyDoNotOverlap() {
            // When
            Dataset<org.apache.spark.sql.Row> df = table().filter(col(KEY_1).equalTo(key(3))).filter(col(KEY_2).lt(2L).and(col(KEY_2).gt(7L)));

            // Then
            assertThat(df.count()).isZero();
        }

        private Dataset<org.apache.spark.sql.Row> table() {
            return sleeperTable(table, tableStateStore);
        }

        private String key1(Row row) {
            return (String) row.get(KEY_1);
        }

        private long key2(Row row) {
            return (long) row.get(KEY_2);
        }
    }
}
