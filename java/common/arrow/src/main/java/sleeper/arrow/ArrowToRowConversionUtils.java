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
package sleeper.arrow;

import org.apache.arrow.vector.VectorSchemaRoot;

import sleeper.core.row.Row;

/**
 * Utility functions to convert an Arrow batch of records into Sleeper rows.
 */
public class ArrowToRowConversionUtils {
    public static final String MAP_KEY_FIELD_NAME = "key";
    public static final String MAP_VALUE_FIELD_NAME = "value";

    private ArrowToRowConversionUtils() {
        throw new AssertionError();
    }

    /**
     * Constructs a Sleeper row from a single Arrow row. To read many rows from the same batch, use
     * {@link ArrowRowReader}, which only works out how to read each column once.
     *
     * @param  vectorSchemaRoot          the container for all of the vectors which hold the values to use
     * @param  rowNo                     the index to read from each vector
     * @return                           a new row object holding those values
     * @throws IndexOutOfBoundsException if rowNo is out of bounds of the given vector
     */
    public static Row convertVectorSchemaRootToRow(VectorSchemaRoot vectorSchemaRoot, int rowNo) {
        return ArrowRowReader.forBatch(vectorSchemaRoot).readRow(rowNo);
    }
}
