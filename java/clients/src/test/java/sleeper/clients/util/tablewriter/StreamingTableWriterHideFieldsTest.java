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

class StreamingTableWriterHideFieldsTest {

    TableWriterFactory.Builder factoryBuilder = TableWriterFactory.builder();
    ToStringConsoleOutput output = new ToStringConsoleOutput();

    @Test
    void shouldHideFirstField() throws Exception {
        // Given
        TableField field1 = factoryBuilder.addField("First");
        TableField field2 = factoryBuilder.addField("Field");

        // When
        try (StreamingTableWriter table = tableBuilder()
                .showField(false, field1)
                .build(output.getPrintStream())) {
            table.row(row -> row
                    .value(field1, "First")
                    .value(field2, "Value"));
        }

        // Then
        assertThat(output).hasToString(example("reports/table/singleField.txt"));
    }

    @Test
    void shouldHideSecondField() throws Exception {
        // Given
        TableField field1 = factoryBuilder.addField("Field");
        TableField field2 = factoryBuilder.addField("Other");

        // When
        try (StreamingTableWriter table = tableBuilder()
                .showField(false, field2)
                .build(output.getPrintStream())) {
            table.row(row -> row
                    .value(field1, "Value")
                    .value(field2, "Other"));
        }

        // Then
        assertThat(output).hasToString(example("reports/table/singleField.txt"));
    }

    @Test
    void shouldIgnoreWidthOfHiddenField() throws Exception {
        // Given
        TableField field1 = factoryBuilder.addField("Field");
        TableField field2 = factoryBuilder.addField("Other");

        // When
        try (StreamingTableWriter table = tableBuilder()
                .fieldWidth(field2, 20)
                .showField(false, field2)
                .build(output.getPrintStream())) {
            table.row(row -> row
                    .value(field1, "Value")
                    .value(field2, "Other"));
        }

        // Then
        assertThat(output).hasToString(example("reports/table/singleField.txt"));
    }

    private StreamingTableWriter.Builder tableBuilder() {
        return factoryBuilder.build().streamingTableBuilder();
    }
}
