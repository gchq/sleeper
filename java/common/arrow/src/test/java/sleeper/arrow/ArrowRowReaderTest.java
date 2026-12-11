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
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TimeStampMilliTZVector;
import org.apache.arrow.vector.TimeStampNanoTZVector;
import org.apache.arrow.vector.TimeStampSecTZVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt2Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.LargeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.complex.impl.UnionListWriter;
import org.apache.arrow.vector.complex.impl.UnionMapWriter;
import org.apache.arrow.vector.complex.writer.BaseWriter.ListWriter;
import org.apache.arrow.vector.complex.writer.BaseWriter.MapWriter;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider.MapDictionaryProvider;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.util.Text;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.core.row.Row;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArrowRowReaderTest {

    private final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
    // The vectors that make up the batch to read, one for each column
    private final List<FieldVector> columns = new ArrayList<>();
    // Dictionaries are held outside the batch. The reader finds them in the provider.
    private final MapDictionaryProvider dictionaryProvider = new MapDictionaryProvider();
    private final List<FieldVector> dictionaryValues = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        // Every close is attempted, even if an earlier one throws an exception.
        // The vectors are closed before the allocator, because closing the allocator throws an exception if
        // any of the memory it allocated has not been released.
        List<AutoCloseable> closeables = new ArrayList<>(columns);
        closeables.addAll(dictionaryValues);
        closeables.add(allocator);
        AutoCloseables.close(closeables);
    }

    @Nested
    @DisplayName("Read numbers")
    class ReadNumbers {

        @Test
        void shouldReadSignedIntegers() {
            // Given
            TinyIntVector tinyInt = addColumn(new TinyIntVector("tinyint", allocator));
            tinyInt.setSafe(0, -12);
            SmallIntVector smallInt = addColumn(new SmallIntVector("smallint", allocator));
            smallInt.setSafe(0, -1234);
            IntVector integer = addColumn(new IntVector("int", allocator));
            integer.setSafe(0, -123456);
            BigIntVector bigInt = addColumn(new BigIntVector("bigint", allocator));
            bigInt.setSafe(0, -123456789012L);

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of(
                    "tinyint", -12,
                    "smallint", -1234,
                    "int", -123456,
                    "bigint", -123456789012L)));
        }

        @Test
        void shouldReadUnsignedIntegersAboveTheSignedRange() {
            // Given
            UInt1Vector uint1 = addColumn(new UInt1Vector("uint1", allocator));
            uint1.setSafe(0, (byte) 0xFF);
            UInt2Vector uint2 = addColumn(new UInt2Vector("uint2", allocator));
            uint2.setSafe(0, (char) 0xFFFF);
            UInt4Vector uint4 = addColumn(new UInt4Vector("uint4", allocator));
            uint4.setSafe(0, -1);
            UInt8Vector uint8 = addColumn(new UInt8Vector("uint8", allocator));
            uint8.setSafe(0, -1L);

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of(
                    "uint1", 255,
                    "uint2", 65535,
                    "uint4", 4294967295L,
                    "uint8", new BigInteger("18446744073709551615"))));
        }

        @Test
        void shouldReadFloatingPointBooleanAndDecimal() {
            // Given
            Float4Vector float4 = addColumn(new Float4Vector("float", allocator));
            float4.setSafe(0, 1.5f);
            Float8Vector float8 = addColumn(new Float8Vector("double", allocator));
            float8.setSafe(0, 2.25);
            BitVector bit = addColumn(new BitVector("boolean", allocator));
            bit.setSafe(0, 1);
            DecimalVector decimal = addColumn(new DecimalVector("decimal", allocator, 10, 2));
            decimal.setSafe(0, new BigDecimal("123.45"));

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of(
                    "float", 1.5f,
                    "double", 2.25,
                    "boolean", true,
                    "decimal", new BigDecimal("123.45"))));
        }
    }

    @Nested
    @DisplayName("Read strings and bytes")
    class ReadStringsAndBytes {

        @Test
        void shouldReadStrings() {
            // Given
            VarCharVector varChar = addColumn(new VarCharVector("string", allocator));
            varChar.setSafe(0, new Text("abc"));
            LargeVarCharVector largeVarChar = addColumn(new LargeVarCharVector("large", allocator));
            largeVarChar.setSafe(0, new Text("def"));

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of(
                    "string", "abc",
                    "large", "def")));
        }

        @Test
        void shouldReadBytes() {
            // Given
            VarBinaryVector varBinary = addColumn(new VarBinaryVector("bytes", allocator));
            varBinary.setSafe(0, new byte[]{1, 2, 3});

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of(
                    "bytes", new byte[]{1, 2, 3})));
        }
    }

    @Nested
    @DisplayName("Read dates and times")
    class ReadDatesAndTimes {

        @Test
        void shouldReadDates() {
            // Given
            DateDayVector dateDay = addColumn(new DateDayVector("days", allocator));
            dateDay.setSafe(0, (int) LocalDate.parse("2026-11-25").toEpochDay());
            DateMilliVector dateMilli = addColumn(new DateMilliVector("millis", allocator));
            dateMilli.setSafe(0, Instant.parse("2026-11-25T00:00:00Z").toEpochMilli());
            DateMilliVector beforeEpoch = addColumn(new DateMilliVector("beforeEpoch", allocator));
            beforeEpoch.setSafe(0, Instant.parse("1969-12-31T00:00:00Z").toEpochMilli());

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of(
                    "days", LocalDate.parse("2026-11-25"),
                    "millis", LocalDate.parse("2026-11-25"),
                    "beforeEpoch", LocalDate.parse("1969-12-31"))));
        }

        @Test
        void shouldReadTimestampsWithTimeZoneAsInstants() {
            // Given
            TimeStampSecTZVector seconds = addColumn(new TimeStampSecTZVector("seconds", allocator, "UTC"));
            seconds.setSafe(0, Instant.parse("2026-11-25T12:34:56Z").getEpochSecond());
            TimeStampMilliTZVector millis = addColumn(new TimeStampMilliTZVector("millis", allocator, "UTC"));
            millis.setSafe(0, Instant.parse("2026-11-25T12:34:56.789Z").toEpochMilli());
            TimeStampMicroTZVector micros = addColumn(new TimeStampMicroTZVector("micros", allocator, "UTC"));
            micros.setSafe(0, Instant.parse("2026-11-25T12:34:56Z").getEpochSecond() * 1_000_000 + 789_012);
            TimeStampNanoTZVector nanos = addColumn(new TimeStampNanoTZVector("nanos", allocator, "UTC"));
            nanos.setSafe(0, Instant.parse("2026-11-25T12:34:56Z").getEpochSecond() * 1_000_000_000 + 789_012_345);

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of(
                    "seconds", Instant.parse("2026-11-25T12:34:56Z"),
                    "millis", Instant.parse("2026-11-25T12:34:56.789Z"),
                    "micros", Instant.parse("2026-11-25T12:34:56.789012Z"),
                    "nanos", Instant.parse("2026-11-25T12:34:56.789012345Z"))));
        }

        @Test
        void shouldReadTimestampWithNonUtcTimeZoneAsSameInstant() {
            // Given a timestamp declared with a time zone, which Arrow still holds as time since the epoch in UTC
            TimeStampMicroTZVector micros = addColumn(new TimeStampMicroTZVector("timestamp", allocator, "+05:00"));
            micros.setSafe(0, Instant.parse("2026-11-25T12:34:56Z").getEpochSecond() * 1_000_000);

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of(
                    "timestamp", Instant.parse("2026-11-25T12:34:56Z"))));
        }

        @Test
        void shouldReadTimestampWithoutTimeZoneAsLocalDateTime() {
            // Given
            TimeStampMicroVector micros = addColumn(new TimeStampMicroVector("timestamp", allocator));
            micros.setSafe(0, Instant.parse("2026-11-25T12:34:56Z").getEpochSecond() * 1_000_000 + 789_012);
            TimeStampMicroVector beforeEpoch = addColumn(new TimeStampMicroVector("beforeEpoch", allocator));
            beforeEpoch.setSafe(0, -1);

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of(
                    "timestamp", LocalDateTime.parse("2026-11-25T12:34:56.789012"),
                    "beforeEpoch", LocalDateTime.parse("1969-12-31T23:59:59.999999"))));
        }

        @Test
        void shouldReadTimesOfDay() {
            // Given
            TimeSecVector seconds = addColumn(new TimeSecVector("seconds", allocator));
            seconds.setSafe(0, LocalTime.parse("12:34:56").toSecondOfDay());
            TimeMilliVector millis = addColumn(new TimeMilliVector("millis", allocator));
            millis.setSafe(0, (int) (LocalTime.parse("12:34:56.789").toNanoOfDay() / 1_000_000));
            TimeMicroVector micros = addColumn(new TimeMicroVector("micros", allocator));
            micros.setSafe(0, LocalTime.parse("12:34:56.789012").toNanoOfDay() / 1_000);
            TimeNanoVector nanos = addColumn(new TimeNanoVector("nanos", allocator));
            nanos.setSafe(0, LocalTime.parse("12:34:56.789012345").toNanoOfDay());

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of(
                    "seconds", LocalTime.parse("12:34:56"),
                    "millis", LocalTime.parse("12:34:56.789"),
                    "micros", LocalTime.parse("12:34:56.789012"),
                    "nanos", LocalTime.parse("12:34:56.789012345"))));
        }
    }

    @Nested
    @DisplayName("Read nested types")
    class ReadNestedTypes {

        @Test
        void shouldReadStructWithConvertedFields() {
            // Given
            StructVector struct = addColumn(StructVector.empty("struct", allocator));
            VarCharVector name = struct.addOrGet("name", FieldType.nullable(new ArrowType.Utf8()), VarCharVector.class);
            DateDayVector date = struct.addOrGet("date", FieldType.nullable(new ArrowType.Date(org.apache.arrow.vector.types.DateUnit.DAY)), DateDayVector.class);
            IntVector missing = struct.addOrGet("missing", FieldType.nullable(new ArrowType.Int(32, true)), IntVector.class);
            name.setSafe(0, new Text("abc"));
            date.setSafe(0, (int) LocalDate.parse("2026-11-25").toEpochDay());
            missing.setNull(0);
            struct.setIndexDefined(0);
            struct.setNull(1);

            // When
            List<Row> rows = readRows(2);

            // Then
            Map<String, Object> expected = new LinkedHashMap<>();
            expected.put("name", "abc");
            expected.put("date", LocalDate.parse("2026-11-25"));
            expected.put("missing", null);
            Row nullRow = new Row();
            nullRow.put("struct", null);
            assertThat(rows).containsExactly(new Row(Map.of("struct", expected)), nullRow);
            // And the fields of the struct are held in the order they were declared
            assertThat(rows.get(0).get("struct").toString()).isEqualTo("{name=abc, date=2026-11-25, missing=null}");
        }

        @Test
        void shouldReadMapWhoseEntryFieldsAreNotNamedKeyAndValue() {
            // Given
            Field field = new Field("map", FieldType.nullable(new ArrowType.Map(false)), List.of(
                    new Field("entries", FieldType.notNullable(new ArrowType.Struct()), List.of(
                            new Field("keys", FieldType.notNullable(new ArrowType.Utf8()), null),
                            new Field("values", FieldType.nullable(new ArrowType.Int(64, true)), null)))));
            MapVector map = addColumn((MapVector) field.createVector(allocator));
            StructVector entries = (StructVector) map.getDataVector();
            VarCharVector keys = (VarCharVector) entries.getChild("keys");
            BigIntVector values = (BigIntVector) entries.getChild("values");
            map.startNewValue(0);
            keys.setSafe(0, new Text("a"));
            values.setSafe(0, 1L);
            entries.setIndexDefined(0);
            keys.setSafe(1, new Text("b"));
            values.setNull(1);
            entries.setIndexDefined(1);
            map.endValue(0, 2);
            map.startNewValue(1);
            keys.setSafe(2, new Text("c"));
            values.setSafe(2, 3L);
            entries.setIndexDefined(2);
            map.endValue(1, 1);
            entries.setValueCount(3);

            // When
            List<Row> rows = readRows(2);

            // Then
            Map<String, Object> expected = new LinkedHashMap<>();
            expected.put("a", 1L);
            expected.put("b", null);
            assertThat(rows).containsExactly(
                    new Row(Map.of("map", expected)),
                    new Row(Map.of("map", Map.of("c", 3L))));
        }

        @Test
        void shouldReadListOfStructsThatIsNotAMap() {
            // Given a list of structs with two fields, which are not named as Sleeper names the entries of a map
            Field field = new Field("list", FieldType.nullable(new ArrowType.List()), List.of(
                    new Field("item", FieldType.nullable(new ArrowType.Struct()), List.of(
                            new Field("name", FieldType.nullable(new ArrowType.Utf8()), null),
                            new Field("count", FieldType.nullable(new ArrowType.Int(32, true)), null)))));
            ListVector list = addColumn((ListVector) field.createVector(allocator));
            StructVector items = (StructVector) list.getDataVector();
            VarCharVector names = (VarCharVector) items.getChild("name");
            IntVector counts = (IntVector) items.getChild("count");
            list.startNewValue(0);
            names.setSafe(0, new Text("a"));
            counts.setSafe(0, 1);
            items.setIndexDefined(0);
            names.setSafe(1, new Text("b"));
            counts.setSafe(1, 2);
            items.setIndexDefined(1);
            list.endValue(0, 2);
            items.setValueCount(2);

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of("list", List.of(
                    Map.of("name", "a", "count", 1),
                    Map.of("name", "b", "count", 2)))));
        }

        @Test
        void shouldReadMapWrittenBySleeperAsListOfKeyAndValueStructs() {
            // Given
            Field field = new Field("map", FieldType.nullable(new ArrowType.List()), List.of(
                    new Field("map-key-value-struct", FieldType.notNullable(new ArrowType.Struct()), List.of(
                            new Field(ArrowRowReader.MAP_KEY_FIELD_NAME, FieldType.notNullable(new ArrowType.Utf8()), null),
                            new Field(ArrowRowReader.MAP_VALUE_FIELD_NAME, FieldType.notNullable(new ArrowType.Int(64, true)), null)))));
            ListVector map = addColumn((ListVector) field.createVector(allocator));
            StructVector entries = (StructVector) map.getDataVector();
            VarCharVector keys = (VarCharVector) entries.getChild(ArrowRowReader.MAP_KEY_FIELD_NAME);
            BigIntVector values = (BigIntVector) entries.getChild(ArrowRowReader.MAP_VALUE_FIELD_NAME);
            map.startNewValue(0);
            keys.setSafe(0, new Text("a"));
            values.setSafe(0, 1L);
            entries.setIndexDefined(0);
            keys.setSafe(1, new Text("b"));
            values.setSafe(1, 2L);
            entries.setIndexDefined(1);
            map.endValue(0, 2);
            entries.setValueCount(2);

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of("map", Map.of("a", 1L, "b", 2L))));
        }

        @Test
        void shouldReadListInMap() {
            // Given
            MapVector map = addColumn(MapVector.empty("map", allocator, false));
            UnionMapWriter mapWriter = map.getWriter();
            mapWriter.setPosition(0);
            mapWriter.startMap();
            mapWriter.startEntry();
            mapWriter.key().integer().writeInt(1);
            ListWriter listWriter = mapWriter.value().list();
            listWriter.startList();
            listWriter.integer().writeInt(2);
            listWriter.integer().writeInt(3);
            listWriter.endList();
            mapWriter.endEntry();
            mapWriter.startEntry();
            mapWriter.key().integer().writeInt(4);
            listWriter = mapWriter.value().list();
            listWriter.startList();
            listWriter.integer().writeInt(5);
            listWriter.integer().writeInt(6);
            listWriter.endList();
            mapWriter.endEntry();
            mapWriter.endMap();

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of("map", Map.of(
                    1, List.of(2, 3),
                    4, List.of(5, 6)))));
        }

        @Test
        void shouldReadListInList() {
            // Given
            ListVector list = addColumn(ListVector.empty("list", allocator));
            UnionListWriter listWriter = list.getWriter();
            listWriter.setPosition(0);
            listWriter.startList();
            listWriter.list().startList();
            listWriter.list().integer().writeInt(1);
            listWriter.list().integer().writeInt(2);
            listWriter.list().endList();
            listWriter.list().startList();
            listWriter.list().integer().writeInt(3);
            listWriter.list().integer().writeInt(4);
            listWriter.list().endList();
            listWriter.endList();

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of("list", List.of(
                    List.of(1, 2),
                    List.of(3, 4)))));
        }

        @Test
        void shouldReadMapInMap() {
            // Given
            MapVector map = addColumn(MapVector.empty("map", allocator, false));
            UnionMapWriter mapWriter = map.getWriter();
            mapWriter.setPosition(0);
            mapWriter.startMap();
            mapWriter.startEntry();
            mapWriter.key().integer().writeInt(1);
            MapWriter innerWriter = mapWriter.value().map(false);
            innerWriter.startMap();
            innerWriter.startEntry();
            innerWriter.key().integer().writeInt(2);
            innerWriter.value().integer().writeInt(3);
            innerWriter.endEntry();
            innerWriter.endMap();
            mapWriter.endEntry();
            mapWriter.startEntry();
            mapWriter.key().integer().writeInt(4);
            innerWriter = mapWriter.value().map(false);
            innerWriter.startMap();
            innerWriter.startEntry();
            innerWriter.key().integer().writeInt(5);
            innerWriter.value().integer().writeInt(6);
            innerWriter.endEntry();
            innerWriter.endMap();
            mapWriter.endEntry();
            mapWriter.endMap();

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of("map", Map.of(
                    1, Map.of(2, 3),
                    4, Map.of(5, 6)))));
        }

        @Test
        void shouldReadMapInList() {
            // Given
            ListVector list = addColumn(ListVector.empty("list", allocator));
            UnionListWriter listWriter = list.getWriter();
            listWriter.setPosition(0);
            listWriter.startList();
            MapWriter mapWriter = listWriter.map(false);
            mapWriter.startMap();
            mapWriter.startEntry();
            mapWriter.key().integer().writeInt(1);
            mapWriter.value().integer().writeInt(2);
            mapWriter.endEntry();
            mapWriter.endMap();
            mapWriter = listWriter.map(false);
            mapWriter.startMap();
            mapWriter.startEntry();
            mapWriter.key().integer().writeInt(3);
            mapWriter.value().integer().writeInt(4);
            mapWriter.endEntry();
            mapWriter.endMap();
            listWriter.endList();

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of("list", List.of(
                    Map.of(1, 2),
                    Map.of(3, 4)))));
        }

        @Test
        void shouldReadNullListAndNullMap() {
            // Given a list and a map that were created without declaring the types they hold
            ListVector list = addColumn(ListVector.empty("list", allocator));
            list.setNull(0);
            MapVector map = addColumn(MapVector.empty("map", allocator, false));
            map.setNull(0);

            // When / Then
            Row expected = new Row();
            expected.put("list", null);
            expected.put("map", null);
            assertThat(readRows(1)).containsExactly(expected);
        }

        @Test
        void shouldReadListsFromDifferentRows() {
            // Given
            ListVector list = addColumn(ListVector.empty("list", allocator));
            list.addOrGetVector(FieldType.nullable(new ArrowType.Utf8()));
            VarCharVector elements = (VarCharVector) list.getDataVector();
            list.startNewValue(0);
            elements.setSafe(0, new Text("a"));
            elements.setNull(1);
            list.endValue(0, 2);
            list.startNewValue(1);
            list.endValue(1, 0);
            list.startNewValue(2);
            elements.setSafe(2, new Text("c"));
            list.endValue(2, 1);
            elements.setValueCount(3);

            // When / Then
            assertThat(readRows(3)).containsExactly(
                    new Row(Map.of("list", Arrays.asList("a", null))),
                    new Row(Map.of("list", List.of())),
                    new Row(Map.of("list", List.of("c"))));
        }

        @Test
        void shouldReadFixedSizeList() {
            // Given
            FixedSizeListVector list = addColumn(FixedSizeListVector.empty("list", 2, allocator));
            list.addOrGetVector(FieldType.nullable(new ArrowType.Int(32, true)));
            IntVector elements = (IntVector) list.getDataVector();
            elements.setSafe(0, 1);
            elements.setSafe(1, 2);
            elements.setSafe(2, 3);
            elements.setSafe(3, 4);
            elements.setValueCount(4);
            list.setNotNull(0);
            list.setNotNull(1);

            // When / Then
            assertThat(readRows(2)).containsExactly(
                    new Row(Map.of("list", List.of(1, 2))),
                    new Row(Map.of("list", List.of(3, 4))));
        }

        @Test
        void shouldReadLargeList() {
            // Given
            LargeListVector list = addColumn(LargeListVector.empty("list", allocator));
            list.addOrGetVector(FieldType.nullable(new ArrowType.Utf8()));
            VarCharVector elements = (VarCharVector) list.getDataVector();
            list.startNewValue(0);
            elements.setSafe(0, new Text("a"));
            elements.setSafe(1, new Text("b"));
            list.endValue(0, 2);
            elements.setValueCount(2);

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of("list", List.of("a", "b"))));
        }
    }

    @Nested
    @DisplayName("Read dictionary encoded fields")
    class ReadDictionaryEncoded {

        @Test
        void shouldReadDictionaryEncodedStrings() {
            // Given
            Dictionary dictionary = addStringDictionary(1L, "apple", "banana");
            addPositionsColumn("string", dictionary.getEncoding(), 1, 0, null, 1);

            // When
            List<Row> rows = readRows(4);

            // Then
            Row nullRow = new Row();
            nullRow.put("string", null);
            assertThat(rows).containsExactly(
                    new Row(Map.of("string", "banana")),
                    new Row(Map.of("string", "apple")),
                    nullRow,
                    new Row(Map.of("string", "banana")));
        }

        @Test
        void shouldConvertValuesOfDictionary() {
            // Given a dictionary of dates, which are held in Arrow as a number of days
            DateDayVector dates = new DateDayVector("dictionary", allocator);
            dates.setSafe(0, (int) LocalDate.parse("2026-12-04").toEpochDay());
            dates.setSafe(1, (int) LocalDate.parse("2026-12-05").toEpochDay());
            dates.setValueCount(2);
            Dictionary dictionary = addDictionary(2L, dates);
            addPositionsColumn("date", dictionary.getEncoding(), 1, 0);

            // When / Then
            assertThat(readRows(2)).containsExactly(
                    new Row(Map.of("date", LocalDate.parse("2026-12-05"))),
                    new Row(Map.of("date", LocalDate.parse("2026-12-04"))));
        }

        @Test
        void shouldReadDictionaryEncodedElementsOfList() {
            // Given a list whose elements are positions in a dictionary
            Dictionary dictionary = addStringDictionary(3L, "apple", "banana");
            ListVector list = addColumn(ListVector.empty("list", allocator));
            list.addOrGetVector(positionsType(dictionary.getEncoding()));
            IntVector positions = (IntVector) list.getDataVector();
            list.startNewValue(0);
            positions.setSafe(0, 1);
            positions.setSafe(1, 1);
            positions.setSafe(2, 0);
            list.endValue(0, 3);
            positions.setValueCount(3);

            // When / Then
            assertThat(readRows(1)).containsExactly(
                    new Row(Map.of("list", List.of("banana", "banana", "apple"))));
        }

        @Test
        void shouldReadDictionaryOfStructsWithADictionaryEncodedField() {
            // Given a dictionary of structs, where one field of the struct is itself dictionary encoded
            Dictionary names = addStringDictionary(5L, "apple", "banana");
            StructVector structs = StructVector.empty("dictionary", allocator);
            IntVector namePositions = structs.addOrGet("name", positionsType(names.getEncoding()), IntVector.class);
            BigIntVector counts = structs.addOrGet("count", FieldType.nullable(new ArrowType.Int(64, true)), BigIntVector.class);
            namePositions.setSafe(0, 1);
            counts.setSafe(0, 10L);
            structs.setIndexDefined(0);
            namePositions.setSafe(1, 0);
            counts.setSafe(1, 20L);
            structs.setIndexDefined(1);
            structs.setValueCount(2);
            Dictionary structDictionary = addDictionary(6L, structs);
            addPositionsColumn("struct", structDictionary.getEncoding(), 1, 0, 1);

            // When / Then
            assertThat(readRows(3)).containsExactly(
                    new Row(Map.of("struct", Map.of("name", "apple", "count", 20L))),
                    new Row(Map.of("struct", Map.of("name", "banana", "count", 10L))),
                    new Row(Map.of("struct", Map.of("name", "apple", "count", 20L))));
        }

        @Test
        void shouldReadDictionaryWhoseValuesAreDeclaredAsEncodedWithTheSameDictionary() {
            // Given a dictionary where the vector that holds the values is itself declared as encoded with that dictionary
            DictionaryEncoding encoding = new DictionaryEncoding(7L, false, null);
            VarCharVector values = (VarCharVector) new Field("dictionary",
                    new FieldType(true, new ArrowType.Utf8(), encoding), null)
                    .createVector(allocator);
            values.setSafe(0, new Text("apple"));
            values.setSafe(1, new Text("banana"));
            values.setValueCount(2);
            addDictionary(7L, values);
            addPositionsColumn("string", encoding, 1, 0);

            // When / Then
            assertThat(readRows(2)).containsExactly(
                    new Row(Map.of("string", "banana")),
                    new Row(Map.of("string", "apple")));
        }

        @Test
        void shouldRefuseDictionaryEncodedFieldWhenDictionaryIsNotFound() {
            // Given a column encoded with a dictionary that is not held in the dictionary provider
            addPositionsColumn("string", new DictionaryEncoding(4L, false, null), 0);
            VectorSchemaRoot batch = new VectorSchemaRoot(columns);

            // When / Then
            assertThatThrownBy(() -> ArrowRowReader.forBatch(batch, dictionaryProvider))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Field string is dictionary encoded, but dictionary 4 was not found");
        }

        @Test
        void shouldRefuseDictionaryEncodedFieldWhenNoDictionariesAreGiven() {
            // Given
            Dictionary dictionary = addStringDictionary(4L, "apple");
            addPositionsColumn("string", dictionary.getEncoding(), 0);
            VectorSchemaRoot batch = new VectorSchemaRoot(columns);

            // When / Then
            assertThatThrownBy(() -> ArrowRowReader.forBatch(batch))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Field string is dictionary encoded, but dictionary 4 was not found");
        }

        @Test
        void shouldRefuseDictionaryEncodedFieldThatDoesNotHoldPositions() {
            // Given a column declared as dictionary encoded, whose vector holds strings and not positions
            Dictionary dictionary = addStringDictionary(10L, "apple");
            VarCharVector strings = addColumn((VarCharVector) new Field("string",
                    new FieldType(true, new ArrowType.Utf8(), dictionary.getEncoding()), null)
                    .createVector(allocator));
            strings.setSafe(0, new Text("apple"));
            strings.setValueCount(1);
            VectorSchemaRoot batch = new VectorSchemaRoot(columns);

            // When / Then
            assertThatThrownBy(() -> ArrowRowReader.forBatch(batch, dictionaryProvider))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Field string is dictionary encoded, but holds VARCHAR and not integer positions");
        }

        // Adds a column to the batch that holds positions in a dictionary, where a null position is a null value
        private void addPositionsColumn(String name, DictionaryEncoding encoding, Integer... positions) {
            IntVector column = addColumn((IntVector) new Field(name, positionsType(encoding), null).createVector(allocator));
            for (int i = 0; i < positions.length; i++) {
                if (positions[i] == null) {
                    column.setNull(i);
                } else {
                    column.setSafe(i, positions[i]);
                }
            }
            column.setValueCount(positions.length);
        }

        private FieldType positionsType(DictionaryEncoding encoding) {
            return new FieldType(true, new ArrowType.Int(32, true), encoding);
        }

        private Dictionary addStringDictionary(long id, String... values) {
            VarCharVector vector = new VarCharVector("dictionary", allocator);
            for (int i = 0; i < values.length; i++) {
                vector.setSafe(i, new Text(values[i]));
            }
            vector.setValueCount(values.length);
            return addDictionary(id, vector);
        }

        // Adds a dictionary that columns can be encoded with. This is held outside the batch.
        private Dictionary addDictionary(long id, FieldVector values) {
            Dictionary dictionary = new Dictionary(values, new DictionaryEncoding(id, false, null));
            dictionaryValues.add(values);
            dictionaryProvider.put(dictionary);
            return dictionary;
        }
    }

    @Nested
    @DisplayName("Read rows from a batch")
    class ReadRows {

        @Test
        void shouldReadFieldNameComputedBySql() {
            // Given
            BigIntVector count = addColumn(new BigIntVector("count(*)", allocator));
            count.setSafe(0, 3L);

            // When / Then
            assertThat(readRows(1)).containsExactly(new Row(Map.of("count(*)", 3L)));
        }

        @Test
        void shouldHoldFieldsInTheOrderOfTheBatchWhenRowsAreOrdered() {
            // Given
            BigIntVector z = addColumn(new BigIntVector("z", allocator));
            z.setSafe(0, 1L);
            BigIntVector m = addColumn(new BigIntVector("m", allocator));
            m.setNull(0);
            BigIntVector a = addColumn(new BigIntVector("a", allocator));
            a.setSafe(0, 2L);

            columns.forEach(vector -> vector.setValueCount(1));

            // When
            ArrowRowReader reader = ArrowRowReader.forBatch(new VectorSchemaRoot(columns)).withOrderedRows();

            // Then
            assertThat(reader.readRow(0).toString()).isEqualTo("Row{values={z=1, m=null, a=2}}");
        }

        @Test
        void shouldReadNullsBetweenValues() {
            // Given
            VarCharVector string = addColumn(new VarCharVector("string", allocator));
            string.setSafe(0, "a".getBytes(StandardCharsets.UTF_8));
            string.setNull(1);
            string.setSafe(2, "c".getBytes(StandardCharsets.UTF_8));

            // When
            List<Row> rows = readRows(3);

            // Then
            Row nullRow = new Row();
            nullRow.put("string", null);
            assertThat(rows).containsExactly(
                    new Row(Map.of("string", "a")),
                    nullRow,
                    new Row(Map.of("string", "c")));
        }

        @Test
        void shouldReadNullIntLongStringAndBytes() {
            // Given
            IntVector integer = addColumn(new IntVector("int", allocator));
            integer.setNull(0);
            BigIntVector bigInt = addColumn(new BigIntVector("long", allocator));
            bigInt.setNull(0);
            VarCharVector string = addColumn(new VarCharVector("string", allocator));
            string.setNull(0);
            VarBinaryVector bytes = addColumn(new VarBinaryVector("bytes", allocator));
            bytes.setNull(0);

            // When / Then
            Row expected = new Row();
            expected.put("int", null);
            expected.put("long", null);
            expected.put("string", null);
            expected.put("bytes", null);
            assertThat(readRows(1)).containsExactly(expected);
        }

        @Test
        void shouldRefuseReadingRowOutsideBatch() {
            // Given
            IntVector integer = addColumn(new IntVector("int", allocator));
            integer.setSafe(0, 1);
            columns.forEach(vector -> vector.setValueCount(1));
            ArrowRowReader reader = ArrowRowReader.forBatch(new VectorSchemaRoot(columns));

            // When / Then
            assertThatThrownBy(() -> reader.readRow(1))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> reader.readRow(-1))
                    .isInstanceOf(IndexOutOfBoundsException.class);
        }
    }

    private <T extends FieldVector> T addColumn(T vector) {
        columns.add(vector);
        return vector;
    }

    private List<Row> readRows(int rowCount) {
        columns.forEach(vector -> vector.setValueCount(rowCount));
        ArrowRowReader reader = ArrowRowReader.forBatch(new VectorSchemaRoot(columns), dictionaryProvider);
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < reader.getRowCount(); i++) {
            rows.add(reader.readRow(i));
        }
        return rows;
    }
}
