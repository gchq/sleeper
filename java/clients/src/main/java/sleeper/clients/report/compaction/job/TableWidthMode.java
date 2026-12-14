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

package sleeper.clients.report.compaction.job;

/**
 * How to set the width of each field when writing a table of compaction jobs in a standard report.
 */
public enum TableWidthMode {

    /**
     * Reads all jobs into memory before writing the table, so that each field is as wide as its longest value.
     */
    AUTO,

    /**
     * Writes each job as soon as it is read, with a preset width for each field. This avoids holding all jobs in
     * memory. A value that is longer than its field is written in full, and the rest of that row will be out of line
     * with the table.
     */
    FIXED
}
