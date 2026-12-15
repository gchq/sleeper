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

import org.apache.arrow.vector.BaseIntVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt2Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.BaseListVector;
import org.apache.arrow.vector.complex.LargeListVector;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;

import sleeper.core.row.Row;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;


/**
 * Reads Sleeper rows from a batch of Arrow data. This works out how to read each column once, from the Arrow type of
 * its vector, and then applies that to each row. The types do not need to be types that can be held in a Sleeper
 * table, so this can read the results of an SQL query that runs on top of a Sleeper query.
 * <p>
 * Values are converted to these Java types:
 * <ul>
 * <li>Signed integers of 8, 16 or 32 bits are read as an {@link Integer}, and of 64 bits as a {@link Long}</li>
 * <li>Unsigned integers of 8 or 16 bits are read as an {@link Integer}, of 32 bits as a {@link Long}, and of 64 bits
 * as a {@link java.math.BigInteger}</li>
 * <li>Floating point numbers and booleans are read as a {@link Float}, {@link Double} or {@link Boolean}</li>
 * <li>Decimals are read as a {@link java.math.BigDecimal}</li>
 * <li>Strings are read as a {@link String}</li>
 * <li>Binary values are read as a byte array</li>
 * <li>Dates are read as a {@link LocalDate}</li>
 * <li>Timestamps with a time zone are read as an {@link Instant}, and without as a {@link LocalDateTime}</li>
 * <li>Times of day are read as a {@link LocalTime}</li>
 * <li>Lists are read as a {@link List} of converted elements</li>
 * <li>Maps are read as a {@link Map}, with any type of key. A list of structs with two fields named key and value is
 * also read as a map, as that is how Sleeper writes a map to Arrow</li>
 * <li>Structs are read as a {@link Map} from field name to converted value, in the order of the fields</li>
 * </ul>
 * <p>
 * Any other type is read as the object Arrow returns for it.
 */
public class ArrowRowReader {
    /**
     * A map is written to Arrow as a list of key-value structs; this field is the name of the key field.
     */
    public static final String MAP_KEY_FIELD_NAME = "key";
    /**
     * A map is written to Arrow as a list of key-value structs; this field is the name of the value field.
     */
    public static final String MAP_VALUE_FIELD_NAME = "value";
    private static final long MILLIS_PER_DAY = 86_400_000L;
    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    private final int rowCount;
    private final List<String> fieldNames;
    private final List<IntFunction<Object>> columnReaders;
    private final boolean orderedRows;

    private ArrowRowReader(ArrowRowReader reader, boolean orderedRows) {
        this.rowCount = reader.rowCount;
        this.fieldNames = reader.fieldNames;
        this.columnReaders = reader.columnReaders;
        this.orderedRows = orderedRows;
    }

    private ArrowRowReader(VectorSchemaRoot batch, DictionaryProvider dictionaries) {
        orderedRows = false;
        rowCount = batch.getRowCount();
        List<FieldVector> vectors = batch.getFieldVectors();
        fieldNames = new ArrayList<>(vectors.size());
        columnReaders = new ArrayList<>(vectors.size());
        for (FieldVector vector : vectors) {
            fieldNames.add(vector.getName());
            columnReaders.add(readerFor(vector, dictionaries));
        }
    }

    /**
     * Creates a reader for a batch of Arrow data that has no dictionary encoded fields. The reader must not be used
     * after the batch is closed, or after another batch is loaded into the same vectors.
     *
     * @param  batch                    the Arrow batch to read rows from
     * @return                          the reader
     * @throws IllegalArgumentException if a field in the batch is dictionary encoded
     */
    public static ArrowRowReader forBatch(VectorSchemaRoot batch) {
        return new ArrowRowReader(batch, null);
    }

    /**
     * Creates a reader for a batch of Arrow data, where some fields may be dictionary encoded. The reader must not be
     * used after the batch or the dictionaries are closed, or after another batch is loaded into the same vectors.
     *
     * @param  batch                    the Arrow batch to read rows from
     * @param  dictionaries             where to find the dictionaries for any dictionary encoded fields
     * @return                          the reader
     * @throws IllegalArgumentException if a field is encoded with a dictionary that is not found
     */
    public static ArrowRowReader forBatch(VectorSchemaRoot batch, DictionaryProvider dictionaries) {
        return new ArrowRowReader(batch, dictionaries);
    }

    /**
     * Creates a copy of this reader whose rows hold their fields in the order they appear in the batch. This is used
     * when the fields are not the same as the fields in the schema of the table, e.g. when an SQL query on top of a
     * query returns different fields. This allows the rows to be printed in the order the fields were returned in the
     * batch. This consumes marginally more CPU and memory than the default implementation.
     *
     * @return the reader
     */
    public ArrowRowReader withOrderedRows() {
        return new ArrowRowReader(this, true);
    }

    /**
     * Reads a row from the batch.
     *
     * @param  rowNo                     the index to read from each vector
     * @return                           a new row object holding those values
     * @throws IndexOutOfBoundsException if rowNo is out of bounds of the batch
     */
    public Row readRow(int rowNo) {
        if (rowNo < 0 || rowNo >= rowCount) {
            throw new IndexOutOfBoundsException("Row number greater than number of rows " + rowNo + ">=" + rowCount);
        }
        Row row = orderedRows ? Row.ordered() : new Row();
        for (int i = 0; i < columnReaders.size(); i++) {
            row.put(fieldNames.get(i), columnReaders.get(i).apply(rowNo));
        }
        return row;
    }

    public int getRowCount() {
        return rowCount;
    }

    // Wraps the reader for a type, so that the reader only sees positions that hold a value
    private static IntFunction<Object> readerFor(FieldVector vector, DictionaryProvider dictionaries) {
        IntFunction<Object> reader = nonNullReaderFor(vector, dictionaries);
        return index -> vector.isNull(index) ? null : reader.apply(index);
    }

    private static IntFunction<Object> nonNullReaderFor(FieldVector vector, DictionaryProvider dictionaries) {
        DictionaryEncoding encoding = vector.getField().getDictionary();
        if (encoding != null) {
            return dictionaryReader(vector, encoding, dictionaries);
        }
        return valueReaderFor(vector, dictionaries);
    }

    private static IntFunction<Object> valueReaderFor(FieldVector vector, DictionaryProvider dictionaries) {
        switch (vector.getMinorType()) {
            case VARCHAR:
            case LARGEVARCHAR:
                // Arrow reads these as its own Text type
                return index -> vector.getObject(index).toString();
            case TINYINT:
                return index -> (int) ((TinyIntVector) vector).get(index);
            case SMALLINT:
                return index -> (int) ((SmallIntVector) vector).get(index);
            case UINT1:
                return index -> (int) ((UInt1Vector) vector).getValueAsLong(index);
            case UINT2:
                return index -> (int) ((UInt2Vector) vector).getValueAsLong(index);
            case UINT4:
                return index -> ((UInt4Vector) vector).getValueAsLong(index);
            case UINT8:
                return index -> ((UInt8Vector) vector).getObjectNoOverflow(index);
            case DATEDAY:
                return index -> LocalDate.ofEpochDay(((DateDayVector) vector).get(index));
            case DATEMILLI:
                return index -> LocalDate.ofEpochDay(Math.floorDiv(((DateMilliVector) vector).get(index), MILLIS_PER_DAY));
            case TIMESEC:
                return index -> LocalTime.ofSecondOfDay(((TimeSecVector) vector).get(index));
            case TIMEMILLI:
                return index -> LocalTime.ofNanoOfDay(((TimeMilliVector) vector).get(index) * 1_000_000L);
            case TIMEMICRO:
                return index -> LocalTime.ofNanoOfDay(((TimeMicroVector) vector).get(index) * 1_000L);
            case TIMENANO:
                return index -> LocalTime.ofNanoOfDay(((TimeNanoVector) vector).get(index));
            case TIMESTAMPSEC:
            case TIMESTAMPMILLI:
            case TIMESTAMPMICRO:
            case TIMESTAMPNANO:
                return timestampReader(vector, false);
            case TIMESTAMPSECTZ:
            case TIMESTAMPMILLITZ:
            case TIMESTAMPMICROTZ:
            case TIMESTAMPNANOTZ:
                return timestampReader(vector, true);
            case LIST:
                if (isMapWrittenAsList(vector)) {
                    return mapReader(vector, dictionaries);
                } else {
                    return listReader(vector, dictionaries);
                }
            case FIXED_SIZE_LIST:
                return listReader(vector, dictionaries);
            case LARGELIST:
                return largeListReader((LargeListVector) vector, dictionaries);
            case MAP:
                return mapReader(vector, dictionaries);
            case STRUCT:
                return structReader(vector, dictionaries);
            default:
                return vector::getObject;
        }
    }

    private static IntFunction<Object> dictionaryReader(FieldVector vector, DictionaryEncoding encoding, DictionaryProvider dictionaries) {
        Dictionary dictionary = dictionaries == null ? null : dictionaries.lookup(encoding.getId());
        if (dictionary == null) {
            throw new IllegalArgumentException("Field " + vector.getName() + " is dictionary encoded, but dictionary "
                    + encoding.getId() + " was not found");
        }
        if (!(vector instanceof BaseIntVector)) {
            throw new IllegalArgumentException("Field " + vector.getName() + " is dictionary encoded, but holds "
                    + vector.getMinorType() + " and not integer positions");
        }
        BaseIntVector positions = (BaseIntVector) vector;
        FieldVector values = dictionary.getVector();
        IntFunction<Object> valueReader = valueReaderFor(values, dictionaries);
        return index -> {
            int position = Math.toIntExact(positions.getValueAsLong(index));
            return values.isNull(position) ? null : valueReader.apply(position);
        };
    }

    private static IntFunction<Object> timestampReader(FieldVector vector, boolean hasTimeZone) {
        TimeStampVector timestamps = (TimeStampVector) vector;
        long unitsPerSecond = unitsPerSecond(((ArrowType.Timestamp) vector.getField().getType()).getUnit());
        long nanosPerUnit = NANOS_PER_SECOND / unitsPerSecond;
        IntFunction<Instant> instantReader = index -> {
            long value = timestamps.get(index);
            return Instant.ofEpochSecond(
                    Math.floorDiv(value, unitsPerSecond),
                    Math.floorMod(value, unitsPerSecond) * nanosPerUnit);
        };
        if (hasTimeZone) {
            // A timestamp with a time zone is held in UTC, whichever time zone it was declared with
            return instantReader::apply;
        } else {
            return index -> LocalDateTime.ofInstant(instantReader.apply(index), ZoneOffset.UTC);
        }
    }

    private static long unitsPerSecond(TimeUnit unit) {
        switch (unit) {
            case SECOND:
                return 1L;
            case MILLISECOND:
                return 1_000L;
            case MICROSECOND:
                return 1_000_000L;
            case NANOSECOND:
                return NANOS_PER_SECOND;
            default:
                throw new IllegalArgumentException("Unrecognised time unit: " + unit);
        }
    }

    private static IntFunction<Object> listReader(FieldVector vector, DictionaryProvider dictionaries) {
        BaseListVector lists = (BaseListVector) vector;
        IntFunction<Object> elementReader = readerFor(vector.getChildrenFromFields().get(0), dictionaries);
        return index -> {
            int start = lists.getElementStartIndex(index);
            int end = lists.getElementEndIndex(index);
            List<Object> list = new ArrayList<>(end - start);
            for (int i = start; i < end; i++) {
                list.add(elementReader.apply(i));
            }
            return list;
        };
    }

    private static IntFunction<Object> largeListReader(LargeListVector lists, DictionaryProvider dictionaries) {
        IntFunction<Object> elementReader = readerFor(lists.getDataVector(), dictionaries);
        return index -> {
            int start = Math.toIntExact(lists.getElementStartIndex(index));
            int end = Math.toIntExact(lists.getElementEndIndex(index));
            List<Object> list = new ArrayList<>(end - start);
            for (int i = start; i < end; i++) {
                list.add(elementReader.apply(i));
            }
            return list;
        };
    }

    // Sleeper writes a map to Arrow as a list of structs, each with a key and a value field
    private static boolean isMapWrittenAsList(FieldVector vector) {
        FieldVector element = vector.getChildrenFromFields().get(0);
        if (element.getMinorType() != MinorType.STRUCT) {
            return false;
        }
        List<FieldVector> fields = element.getChildrenFromFields();
        return fields.size() == 2
                && MAP_KEY_FIELD_NAME.equals(fields.get(0).getName())
                && MAP_VALUE_FIELD_NAME.equals(fields.get(1).getName());
    }

    // The key and value are found by their position in an entry, as their names are not fixed for an Arrow map
    private static IntFunction<Object> mapReader(FieldVector vector, DictionaryProvider dictionaries) {
        BaseListVector maps = (BaseListVector) vector;
        List<FieldVector> entryFields = vector.getChildrenFromFields().get(0).getChildrenFromFields();
        if (entryFields.size() < 2) {
            // The vector was created without declaring its key and value types, so it cannot hold any entries
            return index -> new HashMap<>();
        }
        IntFunction<Object> keyReader = readerFor(entryFields.get(0), dictionaries);
        IntFunction<Object> valueReader = readerFor(entryFields.get(1), dictionaries);
        return index -> {
            int start = maps.getElementStartIndex(index);
            int end = maps.getElementEndIndex(index);
            Map<Object, Object> map = new HashMap<>();
            for (int i = start; i < end; i++) {
                map.put(keyReader.apply(i), valueReader.apply(i));
            }
            return map;
        };
    }

    private static IntFunction<Object> structReader(FieldVector vector, DictionaryProvider dictionaries) {
        List<FieldVector> fields = vector.getChildrenFromFields();
        List<IntFunction<Object>> fieldReaders = fields.stream().map(field -> readerFor(field, dictionaries)).toList();
        return index -> {
            Map<String, Object> struct = new LinkedHashMap<>();
            for (int i = 0; i < fields.size(); i++) {
                struct.put(fields.get(i).getName(), fieldReaders.get(i).apply(index));
            }
            return struct;
        };
    }
}
