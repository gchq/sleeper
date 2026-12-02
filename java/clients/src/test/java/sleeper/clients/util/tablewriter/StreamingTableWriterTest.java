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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static sleeper.clients.testutil.ClientTestUtils.example;

class StreamingTableWriterTest {

    TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
    ToStringConsoleOutput output = new ToStringConsoleOutput();

    @Test
    void shouldOutputSingleField() throws Exception {
        // Given
        TableField field = factoryBuilder.addField("Field");

        // When
        try (StreamingTableWriter table = tableBuilder()
                .fieldWidth(field, 5)
                .build(output.getPrintStream())) {
            table.row(row -> row.value(field, "Value"));
        }

        // Then
        assertThat(output).hasToString(example("reports/table/singleField.txt"));
    }

    @Test
    void shouldOutputEmptyField() throws Exception {
        // Given
        factoryBuilder.addField("Field");

        // When
        try (StreamingTableWriter table = tableBuilder()
                .build(output.getPrintStream())) {
            table.row(row -> {
            });
        }

        // Then
        assertThat(output).hasToString(example("reports/table/emptyField.txt"));
    }

    @Test
    void shouldOutputTwoRowsWithDifferentLengths() throws Exception {
        // Given
        TableField field = factoryBuilder.addField("Field");

        // When
        try (StreamingTableWriter table = tableBuilder()
                .fieldWidth(field, 14)
                .build(output.getPrintStream())) {
            table.row(row -> row.value(field, "Tiny"));
            table.row(row -> row.value(field, "Very very long"));
        }

        // Then
        assertThat(output).hasToString(example("reports/table/twoRows.txt"));
    }

    @Test
    void shouldOutputTwoFieldsWithDifferentLengthsAndNoRows() throws Exception {
        // Given
        factoryBuilder.addField("Tiny");
        factoryBuilder.addField("Very very long");

        // When
        try (StreamingTableWriter table = tableBuilder()
                .build(output.getPrintStream())) {
            // No rows
        }

        // Then
        assertThat(output).hasToString(example("reports/table/twoFields.txt"));
    }

    @Test
    void shouldUseCustomStructureDefinitionToOutputTable() throws Exception {
        // Given
        factoryBuilder.structure(TableStructure.builder()
                .paddingBeforeRow("<Start>")
                .paddingAfterRow("<End>")
                .paddingBetweenColumns(" |-*-| ")
                .horizontalBorderCharacter('#')
                .hasHorizontalBorder(true)
                .separatorRowCharacter('@')
                .hasSeparatorBelowHeader(true)
                .build());
        TableField field1 = factoryBuilder.addField("First Column");
        TableField field2 = factoryBuilder.addField("Second Column");

        // When
        try (StreamingTableWriter table = tableBuilder()
                .build(output.getPrintStream())) {
            table.row(row -> {
                row.value(field1, "Data here");
                row.value(field2, "Value here");
            });
        }

        // Then
        assertThat(output).hasToString(example("reports/table/structure.txt"));
    }

    @Test
    void shouldUseMarkdownFormatToGenerateAndOutputTable() throws Exception {
        // Given
        factoryBuilder.structure(TableStructure.MARKDOWN_FORMAT);
        TableField field1 = factoryBuilder.addField("Column 1");
        TableField field2 = factoryBuilder.addField("Column 2");
        TableField field3 = factoryBuilder.addField("Column 3");

        // When
        try (StreamingTableWriter table = tableBuilder()
                .fieldWidth(field2, 10)
                .build(output.getPrintStream())) {
            table.row(row -> {
                row.value(field1, "0.11.0");
                row.value(field2, "13/06/2022");
                row.value(field3, "366,000");
            });
            table.row(row -> {
                row.value(field1, "0.12.0");
                row.value(field2, "18/10/2022");
                row.value(field3, "378,000");
            });
            table.row(row -> {
                row.value(field1, "0.13.0");
                row.value(field2, "06/01/2023");
                row.value(field3, "326,000");
            });
        }

        // Then
        assertThat(output).hasToString(example("reports/table/markdown.txt"));
    }

    @Test
    void shouldWriteRowsBeforeTableIsClosed() throws Exception {
        // Given
        TableField field = factoryBuilder.addField("Field");

        // When / Then
        try (StreamingTableWriter table = tableBuilder()
                .build(output.getPrintStream())) {
            assertThat(output).hasToString("" +
                    "---------\n" +
                    "| Field |\n");

            table.row(row -> row.value(field, "Value"));
            assertThat(output).hasToString("" +
                    "---------\n" +
                    "| Field |\n" +
                    "| Value |\n");
        }
        assertThat(output).hasToString(example("reports/table/singleField.txt"));
    }

    @Nested
    class CloseTable {

        @Test
        void shouldWriteBottomBorderWhenWritingRowFails() throws Exception {
            // Given
            TableField field = factoryBuilder.addField("Field");
            IllegalStateException failure = new IllegalStateException("Failed writing row");

            // When
            assertThatThrownBy(() -> {
                try (StreamingTableWriter table = tableBuilder()
                        .build(output.getPrintStream())) {
                    table.row(row -> row.value(field, "Value"));
                    table.row(row -> {
                        throw failure;
                    });
                }
            }).isSameAs(failure);

            // Then
            assertThat(output).hasToString(example("reports/table/singleField.txt"));
        }

        @Test
        void shouldFailToWriteRowAfterTableIsClosed() throws Exception {
            // Given
            TableField field = factoryBuilder.addField("Field");
            StreamingTableWriter table = tableBuilder()
                    .build(output.getPrintStream());
            table.row(row -> row.value(field, "Value"));
            table.close();

            // When / Then
            assertThatThrownBy(() -> table.row(row -> row.value(field, "Other")))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Table has already been closed");
            assertThat(output).hasToString(example("reports/table/singleField.txt"));
        }

        @Test
        void shouldWriteBottomBorderOnceWhenClosedTwice() throws Exception {
            // Given
            TableField field = factoryBuilder.addField("Field");
            StreamingTableWriter table = tableBuilder()
                    .build(output.getPrintStream());
            table.row(row -> row.value(field, "Value"));

            // When
            table.close();
            table.close();

            // Then
            assertThat(output).hasToString(example("reports/table/singleField.txt"));
        }
    }

    private StreamingTableWriter.Builder tableBuilder() {
        return factoryBuilder.build().streamingTableBuilder();
    }
}
