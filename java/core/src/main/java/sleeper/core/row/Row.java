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
package sleeper.core.row;

import sleeper.core.key.Key;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.ByteArray;
import sleeper.core.schema.type.ByteArrayType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The fundamental data item. A {@link Row} consists of a {@link Map} from
 * {@link String} to {@link Object} where the object will be one of the supported
 * types.
 * <p>
 * By default the fields of a row are not held in any order. A row created with {@link #ordered()} stores its fields
 * in the order they were first set. That order is used when the row is printed without a schema, and has no effect on
 * whether two rows are equal. There is a small cost in CPU an memory when the ordered form is used.
 */
public class Row {
    private final Map<String, Object> values;

    public Row() {
        this(false);
    }

    public Row(Map<String, Object> map) {
        this();
        this.values.putAll(map);
    }

    public Row(Row row) {
        this(row.isOrdered());
        this.values.putAll(row.values);
    }

    private Row(boolean ordered) {
        values = ordered ? new LinkedHashMap<>() : new HashMap<>();
    }

    /**
     * Creates an empty row that holds its fields in the order they are first set.
     *
     * @return the row
     */
    public static Row ordered() {
        return new Row(true);
    }

    private boolean isOrdered() {
        return values instanceof LinkedHashMap;
    }

    /**
     * Gets the value of a field.
     *
     * @param  fieldName the name of the field
     * @return           the value of the field
     */
    public Object get(String fieldName) {
        return values.get(fieldName);
    }

    /**
     * Gets a key containing the values of all row keys.
     *
     * @param  schema the schema for this row
     * @return        a {@link Key} containing all row key values
     */
    public Key getRowKeys(Schema schema) {
        return Key.create(getValues(schema.getRowKeyFieldNames()));
    }

    /**
     * Removes the value of a field.
     *
     * @param fieldName the name of the field
     */
    public void remove(String fieldName) {
        this.values.remove(fieldName);
    }

    /**
     * Sets a value for a field.
     *
     * @param fieldName the name of the field
     * @param value     the value to set
     */
    public void put(String fieldName, Object value) {
        values.put(fieldName, value);
    }

    /**
     * Gets the values for all provided field names.
     *
     * @param  fieldNames the names of fields
     * @return            a list of values
     */
    public List<Object> getValues(List<String> fieldNames) {
        List<Object> valuesList = new ArrayList<>();
        for (String fieldName : fieldNames) {
            valuesList.add(values.get(fieldName));
        }
        return valuesList;
    }

    @Override
    public int hashCode() {
        Map<String, Object> cloneWithWrappedByteArray = new HashMap<>();
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            if (entry.getValue() instanceof byte[]) {
                cloneWithWrappedByteArray.put(entry.getKey(), ByteArray.wrap((byte[]) entry.getValue()));
            } else {
                cloneWithWrappedByteArray.put(entry.getKey(), entry.getValue());
            }
        }
        int hash = 7;
        hash = 17 * hash + Objects.hashCode(cloneWithWrappedByteArray);
        return hash;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null) {
            return false;
        }
        if (getClass() != obj.getClass()) {
            return false;
        }
        final Row other = (Row) obj;

        Map<String, Object> cloneWithWrappedByteArray = new HashMap<>();
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            if (entry.getValue() instanceof byte[]) {
                cloneWithWrappedByteArray.put(entry.getKey(), ByteArray.wrap((byte[]) entry.getValue()));
            } else {
                cloneWithWrappedByteArray.put(entry.getKey(), entry.getValue());
            }
        }
        Map<String, Object> otherClonedWithWrappedByteArray = new HashMap<>();
        for (Map.Entry<String, Object> entry : other.values.entrySet()) {
            if (entry.getValue() instanceof byte[]) {
                otherClonedWithWrappedByteArray.put(entry.getKey(), ByteArray.wrap((byte[]) entry.getValue()));
            } else {
                otherClonedWithWrappedByteArray.put(entry.getKey(), entry.getValue());
            }
        }
        return Objects.equals(cloneWithWrappedByteArray, otherClonedWithWrappedByteArray);
    }

    /**
     * Returns a string representation of this row. This shows all the fields. If the row was created with
     * {@link #ordered()} they are shown in the order they were first set, otherwise in no particular order.
     *
     * @return a string representation of this row
     */
    @Override
    public String toString() {
        Map<String, Object> cloneWithWrappedByteArray = isOrdered() ? new LinkedHashMap<>() : new HashMap<>();
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            if (entry.getValue() instanceof byte[]) {
                cloneWithWrappedByteArray.put(entry.getKey(), ByteArray.wrap((byte[]) entry.getValue()));
            } else {
                cloneWithWrappedByteArray.put(entry.getKey(), entry.getValue());
            }
        }
        return "Row{" + "values=" + cloneWithWrappedByteArray + '}';
    }

    /**
     * Returns a string representation of this row. The only fields that are shown are those present in the schema.
     *
     * @param  schema the schema to filter fields by
     * @return        a string representation of this row
     */
    public String toString(Schema schema) {
        StringBuilder stringBuilder = new StringBuilder();
        List<String> terms = new ArrayList<>();
        stringBuilder.append("Row{");
        append(schema.getRowKeyFields(), terms);
        append(schema.getSortKeyFields(), terms);
        append(schema.getValueFields(), terms);
        stringBuilder.append(String.join(", ", terms));
        stringBuilder.append("}");
        return stringBuilder.toString();
    }

    private void append(List<Field> fields, List<String> terms) {
        for (Field field : fields) {
            String term = field.getName() + "=";
            if (field.getType() instanceof ByteArrayType) {
                term += ByteArray.wrap((byte[]) values.get(field.getName()));
            } else {
                term += values.get(field.getName());
            }
            terms.add(term);
        }
    }
}
