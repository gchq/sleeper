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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RowIteratorFromArrowReaderTest {

    private final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);

    @AfterEach
    void tearDown() {
        allocator.close();
    }

    @Test
    void shouldReadRowsFromOneBatch() throws Exception {
        // Given
        ArrowStreamReader reader = arrowStream(
                fields(longField("id"), stringField("name")),
                batch(values(1L, "a"), values(2L, "b")));

        // When / Then
        assertThat(readRows(reader)).containsExactly(
                new Row(Map.of("id", 1L, "name", "a")),
                new Row(Map.of("id", 2L, "name", "b")));
    }

    @Test
    void shouldReadRowsFromSeveralBatches() throws Exception {
        // Given
        ArrowStreamReader reader = arrowStream(
                fields(longField("id")),
                batch(values(1L), values(2L)),
                batch(values(3L)),
                batch(values(4L), values(5L)));

        // When / Then
        assertThat(readRows(reader)).containsExactly(
                idRow(1L), idRow(2L), idRow(3L), idRow(4L), idRow(5L));
    }

    @Test
    void shouldReadRowsAfterABatchWithNoRows() throws Exception {
        // Given
        ArrowStreamReader reader = arrowStream(
                fields(longField("id")),
                batch(values(1L)),
                batch(),
                batch(),
                batch(values(2L)));

        // When / Then
        assertThat(readRows(reader)).containsExactly(idRow(1L), idRow(2L));
    }

    @Test
    void shouldReadRowsWhenFirstBatchHasNoRows() throws Exception {
        // Given
        ArrowStreamReader reader = arrowStream(
                fields(longField("id")),
                batch(),
                batch(values(1L)));

        // When / Then
        assertThat(readRows(reader)).containsExactly(idRow(1L));
    }

    @Test
    void shouldReadNoRowsWhenEveryBatchHasNoRows() throws Exception {
        // Given
        ArrowStreamReader reader = arrowStream(
                fields(longField("id")),
                batch(),
                batch());

        // When / Then
        assertThat(readRows(reader)).isEmpty();
    }

    @Test
    void shouldReadNoRowsWhenThereAreNoBatches() throws Exception {
        // Given
        ArrowStreamReader reader = arrowStream(fields(longField("id")));

        // When / Then
        assertThat(readRows(reader)).isEmpty();
    }

    @Test
    void shouldReadNullValues() throws Exception {
        // Given
        ArrowStreamReader reader = arrowStream(
                fields(longField("id"), stringField("name")),
                batch(values(1L, null), values(null, "b")));

        // When / Then
        Row rowWithNullName = new Row();
        rowWithNullName.put("id", 1L);
        rowWithNullName.put("name", null);
        Row rowWithNullId = new Row();
        rowWithNullId.put("id", null);
        rowWithNullId.put("name", "b");
        assertThat(readRows(reader)).containsExactly(rowWithNullName, rowWithNullId);
    }

    @Test
    void shouldFailReadingPastTheLastRow() throws Exception {
        // Given
        ArrowStreamReader reader = arrowStream(
                fields(longField("id")),
                batch(values(1L)));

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
        ArrowStreamReader reader = arrowStream(
                fields(longField("id")),
                batch(values(1L)),
                batch(values(2L)));

        // When / Then
        try (RowIteratorFromArrowReader iterator = new RowIteratorFromArrowReader(reader)) {
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.next()).isEqualTo(idRow(1L));
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.next()).isEqualTo(idRow(2L));
            assertThat(iterator.hasNext()).isFalse();
            assertThat(iterator.hasNext()).isFalse();
        }
    }

    @Test
    void shouldHoldFieldsInTheOrderOfTheStreamWhenRowsAreOrdered() throws Exception {
        // Given fields that are not declared in alphabetical order
        ArrowStreamReader reader = arrowStream(
                fields(longField("z"), stringField("m"), longField("a")),
                batch(values(1L, "x", 10L)),
                batch(values(2L, "y", 20L)));

        // When
        List<String> rows = new ArrayList<>();
        try (RowIteratorFromArrowReader iterator = RowIteratorFromArrowReader.withOrderedRows(reader)) {
            iterator.forEachRemaining(row -> rows.add(row.toString()));
        }

        // Then
        assertThat(rows).containsExactly(
                "Row{values={z=1, m=x, a=10}}",
                "Row{values={z=2, m=y, a=20}}");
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

    private static Row idRow(long id) {
        return new Row(Map.of("id", id));
    }

    private List<Row> readRows(ArrowStreamReader reader) throws IOException {
        List<Row> rows = new ArrayList<>();
        try (RowIteratorFromArrowReader iterator = new RowIteratorFromArrowReader(reader)) {
            iterator.forEachRemaining(rows::add);
        }
        return rows;
    }

    private static Schema fields(Field... fields) {
        return new Schema(List.of(fields));
    }

    private static Field longField(String name) {
        return new Field(name, FieldType.nullable(new ArrowType.Int(64, true)), null);
    }

    private static Field stringField(String name) {
        return new Field(name, FieldType.nullable(new ArrowType.Utf8()), null);
    }

    // The values of one row in an Arrow batch, in the order of the fields
    private static List<Object> values(Object... values) {
        return Arrays.asList(values);
    }

    @SafeVarargs
    private static List<List<Object>> batch(List<Object>... rows) {
        return List.of(rows);
    }

    // Writes the batches as an Arrow stream held in memory, and returns a reader over it
    @SafeVarargs
    private ArrowStreamReader arrowStream(Schema schema, List<List<Object>>... batches) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
                ArrowStreamWriter writer = new ArrowStreamWriter(root, null, bytes)) {
            List<FieldVector> vectors = root.getFieldVectors();
            writer.start();
            for (List<List<Object>> batch : batches) {
                root.clear();
                for (int rowNo = 0; rowNo < batch.size(); rowNo++) {
                    List<Object> values = batch.get(rowNo);
                    if (values.size() != vectors.size()) {
                        throw new IllegalArgumentException("Expected " + vectors.size() + " values in row, found " + values.size());
                    }
                    for (int i = 0; i < vectors.size(); i++) {
                        setValue(vectors.get(i), rowNo, values.get(i));
                    }
                }
                root.setRowCount(batch.size());
                writer.writeBatch();
            }
            writer.end();
        }
        return new ArrowStreamReader(new ByteArrayInputStream(bytes.toByteArray()), allocator);
    }

    // Only supports the types of field used in these tests
    private static void setValue(FieldVector vector, int rowNo, Object value) {
        if (vector instanceof BigIntVector longs) {
            if (value == null) {
                longs.setNull(rowNo);
            } else {
                longs.setSafe(rowNo, (Long) value);
            }
        } else if (vector instanceof VarCharVector strings) {
            if (value == null) {
                strings.setNull(rowNo);
            } else {
                strings.setSafe(rowNo, new Text((String) value));
            }
        } else {
            throw new IllegalArgumentException("Unsupported vector type: " + vector.getClass().getSimpleName());
        }
    }
}
