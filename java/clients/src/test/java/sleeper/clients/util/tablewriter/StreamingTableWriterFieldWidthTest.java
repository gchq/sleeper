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
import static sleeper.clients.testutil.ClientTestUtils.example;

class StreamingTableWriterFieldWidthTest {

    @Nested
    class SetWidth {

        @Test
        void shouldPadValueShorterThanWidth() throws Exception {
            // Given
            TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
            TableField field = factoryBuilder.addField("Field");
            TableWriterFactory factory = factoryBuilder.build();
            ToStringConsoleOutput output = new ToStringConsoleOutput();

            // When
            try (StreamingTableWriter table = factory.streamingTableBuilder()
                    .fieldWidth(field, 10)
                    .build(output.getPrintStream())) {
                table.row(row -> row.value(field, "Value"));
            }

            // Then
            assertThat(output).hasToString(example("reports/table/streaming/paddedToWidth.txt"));
        }

        @Test
        void shouldUseHeaderLengthWhenWidthIsShorterThanHeader() throws Exception {
            // Given
            TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
            TableField field = factoryBuilder.addField("Field");
            TableWriterFactory factory = factoryBuilder.build();
            ToStringConsoleOutput output = new ToStringConsoleOutput();

            // When
            try (StreamingTableWriter table = factory.streamingTableBuilder()
                    .fieldWidth(field, 2)
                    .build(output.getPrintStream())) {
                table.row(row -> row.value(field, "Value"));
            }

            // Then
            assertThat(output).hasToString(example("reports/table/singleField.txt"));
        }

        @Test
        void shouldUseHeaderLengthWhenNoWidthIsSet() throws Exception {
            // Given
            TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
            TableField field = factoryBuilder.addField("Field");
            TableWriterFactory factory = factoryBuilder.build();
            ToStringConsoleOutput output = new ToStringConsoleOutput();

            // When
            try (StreamingTableWriter table = factory.streamingTableBuilder()
                    .build(output.getPrintStream())) {
                table.row(row -> row.value(field, "Value"));
            }

            // Then
            assertThat(output).hasToString(example("reports/table/singleField.txt"));
        }

        @Test
        void shouldSetWidthByFieldDefinition() throws Exception {
            // Given
            TableFieldDefinition definition = TableFieldDefinition.field("Field");
            TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
            factoryBuilder.addField(definition);
            TableWriterFactory factory = factoryBuilder.build();
            ToStringConsoleOutput output = new ToStringConsoleOutput();

            // When
            try (StreamingTableWriter table = factory.streamingTableBuilder()
                    .fieldWidth(definition, 10)
                    .build(output.getPrintStream())) {
                table.row(row -> row.value(definition, "Value"));
            }

            // Then
            assertThat(output).hasToString(example("reports/table/streaming/paddedToWidth.txt"));
        }
    }

    @Nested
    class ValueLongerThanWidth {

        @Test
        void shouldOutputFullValueAlignedLeft() throws Exception {
            // Given
            TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
            TableField field = factoryBuilder.addField("Field");
            TableWriterFactory factory = factoryBuilder.build();
            ToStringConsoleOutput output = new ToStringConsoleOutput();

            // When
            try (StreamingTableWriter table = factory.streamingTableBuilder()
                    .fieldWidth(field, 5)
                    .build(output.getPrintStream())) {
                table.row(row -> row.value(field, "Tiny"));
                table.row(row -> row.value(field, "Very very long"));
                table.row(row -> row.value(field, "Short"));
            }

            // Then
            assertThat(output).hasToString(example("reports/table/streaming/overflowAlignedLeft.txt"));
        }

        @Test
        void shouldOutputFullValueAlignedRight() throws Exception {
            // Given
            TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
            TableField field = factoryBuilder.addNumericField("Field");
            TableWriterFactory factory = factoryBuilder.build();
            ToStringConsoleOutput output = new ToStringConsoleOutput();

            // When
            try (StreamingTableWriter table = factory.streamingTableBuilder()
                    .fieldWidth(field, 5)
                    .build(output.getPrintStream())) {
                table.row(row -> row.value(field, "1.0"));
                table.row(row -> row.value(field, "1234567.0"));
                table.row(row -> row.value(field, "2.0"));
            }

            // Then
            assertThat(output).hasToString(example("reports/table/streaming/overflowAlignedRight.txt"));
        }

        @Test
        void shouldShiftFollowingFieldsInSameRow() throws Exception {
            // Given
            TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
            TableField field1 = factoryBuilder.addField("First");
            TableField field2 = factoryBuilder.addField("Second");
            TableWriterFactory factory = factoryBuilder.build();
            ToStringConsoleOutput output = new ToStringConsoleOutput();

            // When
            try (StreamingTableWriter table = factory.streamingTableBuilder()
                    .build(output.getPrintStream())) {
                table.row(row -> row
                        .value(field1, "A")
                        .value(field2, "B"));
                table.row(row -> row
                        .value(field1, "Overflowing")
                        .value(field2, "C"));
                table.row(row -> row
                        .value(field1, "D")
                        .value(field2, "E"));
            }

            // Then
            assertThat(output).hasToString(example("reports/table/streaming/overflowFirstOfTwoFields.txt"));
        }
    }
}
