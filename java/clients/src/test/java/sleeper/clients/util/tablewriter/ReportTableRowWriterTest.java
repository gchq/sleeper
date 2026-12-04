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

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.clients.testutil.ToStringConsoleOutput;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.clients.testutil.ClientTestUtils.example;

class ReportTableRowWriterTest {

    TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
    TableField field = factoryBuilder.addField("Field");
    TableWriterFactory factory = factoryBuilder.build();
    ToStringConsoleOutput output = new ToStringConsoleOutput();

    @Nested
    class WriteInMemoryTable {

        @Test
        void shouldWriteRowsThroughInterface() throws Exception {
            // When
            InMemoryTableWriter.Builder builder = factory.inMemoryTableBuilder();
            writeRows(builder);
            builder.build().write(output.getPrintStream());

            // Then
            assertThat(output).hasToString(example("reports/table/twoRows.txt"));
        }

        @Test
        void shouldWriteMultipleRowsPerItemWithSplittingWriter() throws Exception {
            // When
            factory.inMemoryTableBuilder()
                    .itemsAndSplittingWriter(List.of(itemWithRows("Tiny", "Very very long")), ReportTableRowWriterTest.this::writeRowPerValue)
                    .build().write(output.getPrintStream());

            // Then
            assertThat(output).hasToString(example("reports/table/twoRows.txt"));
        }
    }

    @Nested
    class WriteStreamingTable {

        @Test
        void shouldWriteRowsThroughInterface() throws Exception {
            // When
            try (StreamingTableWriter table = factory.streamingTableBuilder()
                    .fieldWidth(field, 14)
                    .build(output.getPrintStream())) {
                writeRows(table);
            }

            // Then
            assertThat(output).hasToString(example("reports/table/twoRows.txt"));
        }

        @Test
        void shouldWriteMultipleRowsPerItem() throws Exception {
            // When
            try (StreamingTableWriter table = factory.streamingTableBuilder()
                    .fieldWidth(field, 14)
                    .build(output.getPrintStream())) {
                writeRowPerValue(itemWithRows("Tiny", "Very very long"), table);
            }

            // Then
            assertThat(output).hasToString(example("reports/table/twoRows.txt"));
        }
    }

    private void writeRows(ReportTableRowWriter writer) {
        writer.row(row -> row.value(field, "Tiny"))
                .itemAndWriter("Very very long", (value, row) -> row.value(field, value));
    }

    private void writeRowPerValue(ItemWithRows item, ReportTableRowWriter writer) {
        for (String value : item.rowValues()) {
            writer.row(row -> row.value(field, value));
        }
    }

    private static ItemWithRows itemWithRows(String... rowValues) {
        return new ItemWithRows(List.of(rowValues));
    }

    /**
     * An item that is written to the table as multiple rows, one for each value.
     *
     * @param rowValues the value to write in each row
     */
    private record ItemWithRows(List<String> rowValues) {
    }
}
