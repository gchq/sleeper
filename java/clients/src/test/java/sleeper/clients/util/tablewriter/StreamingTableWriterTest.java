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

import org.junit.jupiter.api.Test;

import sleeper.clients.testutil.ToStringConsoleOutput;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.clients.testutil.ClientTestUtils.example;

class StreamingTableWriterTest {

    @Test
    void shouldOutputSingleField() throws Exception {
        // Given
        TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
        TableField field = factoryBuilder.addField("Field");
        TableWriterFactory factory = factoryBuilder.build();
        ToStringConsoleOutput output = new ToStringConsoleOutput();

        // When
        try (StreamingTableWriter table = factory.streamingTableBuilder()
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
        TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
        factoryBuilder.addField("Field");
        TableWriterFactory factory = factoryBuilder.build();
        ToStringConsoleOutput output = new ToStringConsoleOutput();

        // When
        try (StreamingTableWriter table = factory.streamingTableBuilder()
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
        TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
        TableField field = factoryBuilder.addField("Field");
        TableWriterFactory factory = factoryBuilder.build();
        ToStringConsoleOutput output = new ToStringConsoleOutput();

        // When
        try (StreamingTableWriter table = factory.streamingTableBuilder()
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
        TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
        factoryBuilder.addField("Tiny");
        factoryBuilder.addField("Very very long");
        TableWriterFactory factory = factoryBuilder.build();
        ToStringConsoleOutput output = new ToStringConsoleOutput();

        // When
        try (StreamingTableWriter table = factory.streamingTableBuilder()
                .build(output.getPrintStream())) {
            // No rows
        }

        // Then
        assertThat(output).hasToString(example("reports/table/twoFields.txt"));
    }

    @Test
    void shouldUseCustomStructureDefinitionToOutputTable() throws Exception {
        // Given
        TableStructure structure = TableStructure.builder()
                .paddingBeforeRow("<Start>")
                .paddingAfterRow("<End>")
                .paddingBetweenColumns(" |-*-| ")
                .horizontalBorderCharacter('#')
                .hasHorizontalBorder(true)
                .separatorRowCharacter('@')
                .hasSeparatorBelowHeader(true)
                .build();
        TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder().structure(structure);
        TableField field1 = factoryBuilder.addField("First Column");
        TableField field2 = factoryBuilder.addField("Second Column");
        TableWriterFactory factory = factoryBuilder.build();
        ToStringConsoleOutput output = new ToStringConsoleOutput();

        // When
        try (StreamingTableWriter table = factory.streamingTableBuilder()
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
        TableStructure structure = TableStructure.MARKDOWN_FORMAT;
        TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder().structure(structure);
        TableField field1 = factoryBuilder.addField("Column 1");
        TableField field2 = factoryBuilder.addField("Column 2");
        TableField field3 = factoryBuilder.addField("Column 3");
        TableWriterFactory factory = factoryBuilder.build();
        ToStringConsoleOutput output = new ToStringConsoleOutput();

        // When
        try (StreamingTableWriter table = factory.streamingTableBuilder()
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
        TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
        TableField field = factoryBuilder.addField("Field");
        TableWriterFactory factory = factoryBuilder.build();
        ToStringConsoleOutput output = new ToStringConsoleOutput();

        // When / Then
        try (StreamingTableWriter table = factory.streamingTableBuilder()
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
}
