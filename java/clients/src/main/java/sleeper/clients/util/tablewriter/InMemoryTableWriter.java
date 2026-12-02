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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Writes a table to an output, holding all the rows in memory until the table is written. This allows the width of
 * each field to fit the longest value in that field. For large tables, see {@link StreamingTableWriter}.
 */
public class InMemoryTableWriter {

    private final TableStructure structure;
    private final List<TableField> fields;
    private final List<TableRow> rows;
    private final HiddenTableFields hiddenFields;

    private InMemoryTableWriter(Builder builder) {
        this.structure = builder.structure;
        this.fields = builder.fields;
        this.rows = builder.rows;
        this.hiddenFields = builder.hiddenFields;
    }

    public void write(PrintStream out) {
        List<TableFieldSummary> fieldSummaries = fieldSummaries();
        int maxRowLength = structure.rowLength(fieldSummaries);
        if (structure.hasHorizontalBorder()) {
            out.println(structure.horizontalBorder(maxRowLength));
        }
        out.println(structure.headerRow(fields, fieldSummaries));
        for (TableRow row : rows) {
            out.println(structure.row(row, fieldSummaries));
        }
        if (structure.hasHorizontalBorder()) {
            out.println(structure.horizontalBorder(maxRowLength));
        }
    }

    private List<TableFieldSummary> fieldSummaries() {
        return IntStream.range(0, fields.size())
                .mapToObj(this::fieldSummaryAtIndex)
                .collect(Collectors.toList());
    }

    private TableFieldSummary fieldSummaryAtIndex(int index) {
        TableField field = fields.get(index);
        if (hiddenFields.isHidden(field)) {
            return TableFieldSummary.hidden(field);
        }
        int headerLength = field.getHeader().length();
        int maxValueLength = Math.max(headerLength, rows.stream()
                .mapToInt(row -> row.getValueLength(index))
                .max().orElse(0));
        return TableFieldSummary.visibleWithMaxValueLength(field, maxValueLength);
    }

    public static final class Builder implements ReportTableRowWriter {
        private final TableStructure structure;
        private final List<TableField> fields;
        private final TableFieldIndex fieldIndex;
        private final List<TableRow> rows = new ArrayList<>();
        private final HiddenTableFields hiddenFields;

        Builder(TableStructure structure, List<TableField> fields) {
            this.structure = structure;
            this.fields = fields;
            this.fieldIndex = new TableFieldIndex(fields);
            this.hiddenFields = new HiddenTableFields(fieldIndex);
        }

        public <T> Builder itemsAndWriter(List<T> items, BiConsumer<T, TableRow.Builder> writer) {
            items.forEach(item -> itemAndWriter(item, writer));
            return this;
        }

        @Override
        public <T> Builder itemAndWriter(T item, BiConsumer<T, TableRow.Builder> converter) {
            return row(builder -> converter.accept(item, builder));
        }

        public <T> Builder itemsAndSplittingWriter(List<T> items, BiConsumer<T, Builder> writer) {
            items.forEach(item -> writer.accept(item, this));
            return this;
        }

        @Override
        public Builder row(Consumer<TableRow.Builder> config) {
            TableRow.Builder rowBuilder = new TableRow.Builder(fields.size(), fieldIndex);
            config.accept(rowBuilder);
            rows.add(rowBuilder.build());
            return this;
        }

        public Builder showField(boolean showField, TableFieldReference fieldReference) {
            hiddenFields.showField(showField, fieldReference);
            return this;
        }

        public Builder showFields(boolean showFields, List<? extends TableFieldReference> fields) {
            hiddenFields.showFields(showFields, fields);
            return this;
        }

        public Builder showFields(boolean showFields, TableFieldReference... fields) {
            return showFields(showFields, Arrays.asList(fields));
        }

        public InMemoryTableWriter build() {
            return new InMemoryTableWriter(this);
        }
    }
}
