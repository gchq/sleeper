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
package sleeper.arrow;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryEncoder;
import org.apache.arrow.vector.dictionary.DictionaryProvider.MapDictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Text;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import sleeper.core.row.Row;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RowIteratorFromArrowReaderTest {

    private static final Schema SCHEMA = new Schema(List.of(
            new Field("key", FieldType.nullable(new ArrowType.Int(64, true)), null),
            new Field("value", FieldType.nullable(new ArrowType.Utf8()), null)));

    private final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);

    @AfterEach
    void tearDown() {
        allocator.close();
    }

    @Test
    void shouldReadRowsFromOneBatch() throws Exception {
        // Given
        ArrowStreamReader reader = readerOfBatches(List.of(
                List.of(row(1L, "a"), row(2L, "b"))));

        // When / Then
        assertThat(readRows(reader)).containsExactly(row(1L, "a"), row(2L, "b"));
    }

    @Test
    void shouldReadRowsFromSeveralBatches() throws Exception {
        // Given
        ArrowStreamReader reader = readerOfBatches(List.of(
                List.of(row(1L, "a"), row(2L, "b")),
                List.of(row(3L, "c")),
                List.of(row(4L, "d"), row(5L, "e"))));

        // When / Then
        assertThat(readRows(reader)).containsExactly(
                row(1L, "a"), row(2L, "b"), row(3L, "c"), row(4L, "d"), row(5L, "e"));
    }

    @Test
    void shouldReadRowsAfterABatchWithNoRows() throws Exception {
        // Given
        ArrowStreamReader reader = readerOfBatches(List.of(
                List.of(row(1L, "a")),
                List.of(),
                List.of(),
                List.of(row(2L, "b"))));

        // When / Then
        assertThat(readRows(reader)).containsExactly(row(1L, "a"), row(2L, "b"));
    }

    @Test
    void shouldReadRowsWhenFirstBatchHasNoRows() throws Exception {
        // Given
        ArrowStreamReader reader = readerOfBatches(List.of(
                List.of(),
                List.of(row(1L, "a"))));

        // When / Then
        assertThat(readRows(reader)).containsExactly(row(1L, "a"));
    }

    @Test
    void shouldReadNoRowsWhenEveryBatchHasNoRows() throws Exception {
        // Given
        ArrowStreamReader reader = readerOfBatches(List.of(List.of(), List.of()));

        // When / Then
        assertThat(readRows(reader)).isEmpty();
    }

    @Test
    void shouldReadNoRowsWhenThereAreNoBatches() throws Exception {
        // Given
        ArrowStreamReader reader = readerOfBatches(List.of());

        // When / Then
        assertThat(readRows(reader)).isEmpty();
    }

    @Test
    void shouldReadNullValues() throws Exception {
        // Given
        Row rowWithNullValue = new Row();
        rowWithNullValue.put("key", 1L);
        rowWithNullValue.put("value", null);
        ArrowStreamReader reader = readerOfBatches(List.of(
                List.of(rowWithNullValue, row(2L, "b"))));

        // When / Then
        assertThat(readRows(reader)).containsExactly(rowWithNullValue, row(2L, "b"));
    }

    @Test
    void shouldFailReadingPastTheLastRow() throws Exception {
        // Given
        ArrowStreamReader reader = readerOfBatches(List.of(
                List.of(row(1L, "a"))));

        // When / Then
        try (RowIteratorFromArrowReader iterator = new RowIteratorFromArrowReader(reader)) {
            iterator.next();
            assertThat(iterator.hasNext()).isFalse();
            assertThatThrownBy(iterator::next).isInstanceOf(NoSuchElementException.class);
        }
    }

    @Test
    void shouldGiveSameAnswerWhenAskedRepeatedlyWhetherThereIsANextRow() throws Exception {
        // Given
        ArrowStreamReader reader = readerOfBatches(List.of(
                List.of(row(1L, "a")),
                List.of(row(2L, "b"))));

        // When / Then
        try (RowIteratorFromArrowReader iterator = new RowIteratorFromArrowReader(reader)) {
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.next()).isEqualTo(row(1L, "a"));
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.next()).isEqualTo(row(2L, "b"));
            assertThat(iterator.hasNext()).isFalse();
            assertThat(iterator.hasNext()).isFalse();
        }
    }

    @Test
    void shouldHoldFieldsInTheOrderOfTheStreamWhenRowsAreOrdered() throws Exception {
        // Given
        ArrowStreamReader reader = readerOfBatches(List.of(
                List.of(row(1L, "a")),
                List.of(row(2L, "b"))));

        // When
        List<String> rows = new ArrayList<>();
        try (RowIteratorFromArrowReader iterator = RowIteratorFromArrowReader.withOrderedRows(reader)) {
            iterator.forEachRemaining(row -> rows.add(row.toString()));
        }

        // Then
        assertThat(rows).containsExactly(
                "Row{values={key=1, value=a}}",
                "Row{values={key=2, value=b}}");
    }

    @Test
    void shouldReadDictionaryEncodedFieldFromStream() throws Exception {
        // Given a stream where the value field is dictionary encoded
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (VarCharVector dictionaryVector = new VarCharVector("dictionary", allocator);
                VarCharVector values = new VarCharVector("value", allocator)) {
            dictionaryVector.setSafe(0, new Text("apple"));
            dictionaryVector.setSafe(1, new Text("banana"));
            dictionaryVector.setValueCount(2);
            Dictionary dictionary = new Dictionary(dictionaryVector, new DictionaryEncoding(1L, false, null));
            values.setSafe(0, new Text("banana"));
            values.setSafe(1, new Text("apple"));
            values.setSafe(2, new Text("banana"));
            values.setValueCount(3);
            try (FieldVector encoded = (FieldVector) DictionaryEncoder.encode(values, dictionary);
                    VectorSchemaRoot root = new VectorSchemaRoot(List.of(encoded));
                    ArrowStreamWriter writer = new ArrowStreamWriter(root, new MapDictionaryProvider(dictionary), bytes)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
        }
        ArrowStreamReader reader = new ArrowStreamReader(new ByteArrayInputStream(bytes.toByteArray()), allocator);

        // When / Then
        assertThat(readRows(reader)).containsExactly(
                new Row(Map.of("value", "banana")),
                new Row(Map.of("value", "apple")),
                new Row(Map.of("value", "banana")));
    }

    private static Row row(long key, String value) {
        return new Row(Map.of("key", key, "value", value));
    }

    private List<Row> readRows(ArrowStreamReader reader) throws IOException {
        List<Row> rows = new ArrayList<>();
        try (RowIteratorFromArrowReader iterator = new RowIteratorFromArrowReader(reader)) {
            iterator.forEachRemaining(rows::add);
        }
        return rows;
    }

    // Writes the batches as an Arrow stream held in memory, and returns a reader over it
    private ArrowStreamReader readerOfBatches(List<List<Row>> batches) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, allocator);
                ArrowStreamWriter writer = new ArrowStreamWriter(root, null, bytes)) {
            BigIntVector keys = (BigIntVector) root.getVector("key");
            VarCharVector values = (VarCharVector) root.getVector("value");
            writer.start();
            for (List<Row> batch : batches) {
                root.clear();
                for (int i = 0; i < batch.size(); i++) {
                    Row row = batch.get(i);
                    keys.setSafe(i, (Long) row.get("key"));
                    if (row.get("value") == null) {
                        values.setNull(i);
                    } else {
                        values.setSafe(i, new Text((String) row.get("value")));
                    }
                }
                root.setRowCount(batch.size());
                writer.writeBatch();
            }
            writer.end();
        }
        return new ArrowStreamReader(new ByteArrayInputStream(bytes.toByteArray()), allocator);
    }
}
