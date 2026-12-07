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

import java.util.function.Consumer;

/**
 * Adds rows to a table. This allows code that creates rows to be used either with a table that holds all its rows in
 * memory before writing them, or with a table that writes each row as soon as it is given.
 */
public interface ReportTableRowWriter {

    /**
     * Adds a row to the table.
     *
     * @param  config a function to set the values in the row
     * @return        this row writer
     */
    ReportTableRowWriter row(Consumer<TableRow.Builder> config);
}
