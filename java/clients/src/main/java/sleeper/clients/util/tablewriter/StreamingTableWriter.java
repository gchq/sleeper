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
package sleeper.clients.util.tablewriter;

import java.io.PrintStream;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Writes a table to an output, writing each row as soon as it is given. This avoids holding all the rows in memory.
 * The width of each field is set before any rows are written. Each field is as wide as the larger of its header and
 * its configured width. If a value is longer than the width of its field, the value is written in full, and the
 * alignment of that row will not match the rest of the table.
 * <p>
 * The top border and header are written when the table is built. The bottom border is written when the table is
 * closed.
 */
public class StreamingTableWriter implements ReportTableRowWriter, AutoCloseable {

    private final TableStructure structure;
    private final TableFieldIndex fieldIndex;
    private final int fieldCount;
    private final List<TableFieldSummary> fieldSummaries;
    private final int rowLength;
    private final PrintStream out;
    private boolean closed = false;

    private StreamingTableWriter(Builder builder, PrintStream out) {
        this.structure = builder.structure;
        this.fieldIndex = builder.fieldIndex;
        this.fieldCount = builder.fields.size();
        this.fieldSummaries = builder.fields.stream()
                .map(builder::fieldSummary)
                .toList();
        this.rowLength = structure.rowLength(fieldSummaries);
        this.out = out;
    }

    /**
     * Writes a row to the output immediately.
     *
     * @param  config a function to set the values in the row
     * @return        this table writer
     */
    @Override
    public StreamingTableWriter row(Consumer<TableRow.Builder> config) {
        if (closed) {
            throw new IllegalStateException("Table has already been closed");
        }
        TableRow.Builder rowBuilder = new TableRow.Builder(fieldCount, fieldIndex);
        config.accept(rowBuilder);
        out.println(structure.row(rowBuilder.build(), fieldSummaries));
        return this;
    }

    /**
     * Finishes the table by writing the bottom border. Does nothing if the table has already been closed.
     */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (structure.hasHorizontalBorder()) {
            out.println(structure.horizontalBorder(rowLength));
        }
    }

    private void writeHeader(List<TableField> fields) {
        if (structure.hasHorizontalBorder()) {
            out.println(structure.horizontalBorder(rowLength));
        }
        out.println(structure.headerRow(fields, fieldSummaries));
    }

    /**
     * A builder to set the width and visibility of fields before writing a table.
     */
    public static final class Builder {
        private final TableStructure structure;
        private final List<TableField> fields;
        private final TableFieldIndex fieldIndex;
        private final Map<Integer, Integer> widthByFieldIndex = new HashMap<>();
        private final Set<Integer> hideFieldIndexes = new HashSet<>();

        Builder(TableStructure structure, List<TableField> fields) {
            this.structure = structure;
            this.fields = fields;
            this.fieldIndex = new TableFieldIndex(fields);
        }

        /**
         * Sets the width of a field. If this is shorter than the field's header, the header's length will be used
         * instead. If this is not set, the header's length will be used.
         *
         * @param  fieldReference the field
         * @param  width          the width
         * @return                this builder
         */
        public Builder fieldWidth(TableFieldReference fieldReference, int width) {
            widthByFieldIndex.put(fieldIndex.getField(fieldReference).getIndex(), width);
            return this;
        }

        /**
         * Sets whether a field should be shown in the table.
         *
         * @param  showField      true if the field should be shown, false if it should be hidden
         * @param  fieldReference the field
         * @return                this builder
         */
        public Builder showField(boolean showField, TableFieldReference fieldReference) {
            int index = fieldIndex.getField(fieldReference).getIndex();
            if (showField) {
                hideFieldIndexes.remove(index);
            } else {
                hideFieldIndexes.add(index);
            }
            return this;
        }

        /**
         * Sets whether some fields should be shown in the table.
         *
         * @param  showFields true if the fields should be shown, false if they should be hidden
         * @param  fields     the fields
         * @return            this builder
         */
        public Builder showFields(boolean showFields, List<? extends TableFieldReference> fields) {
            for (TableFieldReference field : fields) {
                showField(showFields, field);
            }
            return this;
        }

        /**
         * Sets whether some fields should be shown in the table.
         *
         * @param  showFields true if the fields should be shown, false if they should be hidden
         * @param  fields     the fields
         * @return            this builder
         */
        public Builder showFields(boolean showFields, TableFieldReference... fields) {
            return showFields(showFields, Arrays.asList(fields));
        }

        /**
         * Creates the table writer, and writes the top border and header to the output.
         *
         * @param  out the output
         * @return     the table writer
         */
        public StreamingTableWriter build(PrintStream out) {
            StreamingTableWriter writer = new StreamingTableWriter(this, out);
            writer.writeHeader(fields);
            return writer;
        }

        private TableFieldSummary fieldSummary(TableField field) {
            if (hideFieldIndexes.contains(field.getIndex())) {
                return TableFieldSummary.hidden(field);
            }
            int headerLength = field.getHeader().length();
            int width = widthByFieldIndex.getOrDefault(field.getIndex(), 0);
            return TableFieldSummary.visibleWithMaxValueLength(field, Math.max(headerLength, width));
        }
    }
}
