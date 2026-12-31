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
package sleeper.query.core.rowretrieval;

import sleeper.core.iterator.closeable.CloseableIterator;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.row.Row;
import sleeper.core.schema.Schema;
import sleeper.core.tracker.job.run.RowsProcessed;
import sleeper.query.core.model.LeafPartitionQuery;

/**
 * Retrieves rows in the regions and files specified by a sub query.
 */
@FunctionalInterface
public interface LeafPartitionRowRetriever {

    /**
     * Retrieves all rows in the regions and files specified by a sub query.
     *
     * @param  leafPartitionQuery    the sub query
     * @param  dataReadSchema        a schema containing all key fields for the table, and all value fields required
     *                               for the query
     * @param  tableProperties       the properties for the table being queried
     * @return                       An iterator over all rows in the specified files that are in the specified
     *                               partition, and are in one of the specified regions. Only values specified in the
     *                               data read schema will be returned. Other processing specified in the query will
     *                               be applied by the caller.
     * @throws RowRetrievalException if the first row of any file could not be read
     */
    CloseableIterator<Row> getRows(LeafPartitionQuery leafPartitionQuery, Schema dataReadSchema, TableProperties tableProperties) throws RowRetrievalException;

    /**
     * Indicates if this implementation can apply row filters and aggregations.
     * <p>
     * Some implementations support row filters (e.g. age off) and aggregations (e.g. sum) internally. This
     * method will return true for those implementations. For implementations that do not, then appropriate iterators
     * must be applied to the results of the
     * {@link LeafPartitionRowRetriever#getRows(LeafPartitionQuery, Schema, TableProperties)}
     * method.
     *
     * @return true if filters and aggregations are supported
     */
    default boolean supportsFiltersAndAggregations() {
        return false;
    }

    /**
     * Indicates if this implementation can apply SQL filtering to query results.
     * <p>
     * Some implementations support filtering the Sleeper query results through a user provided SQL query.
     *
     * @return true if SQL filtering is supported
     */
    default boolean supportsSqlFiltering() {
        return false;
    }

    /**
     * Indicates if this implementation can write the results of a subquery directly to a file, without returning
     * the rows to the caller. An implementation that supports this must apply the filters and aggregations of the
     * Sleeper table itself when it writes the file, as the rows are not returned to Java.
     *
     * @return true if {@link #writeRowsToFile(LeafPartitionQuery, String, Schema, TableProperties)} is supported
     */
    default boolean supportsDirectFileOutput() {
        return false;
    }

    /**
     * Retrieves all rows for the subquery and writes them to a Parquet file.
     *
     * @param  leafPartitionQuery            the subquery
     * @param  outputFile                    the path of the file to write the results to
     * @param  dataReadSchema                a schema containing all key fields for the table, and all value fields
     *                                       required for the query
     * @param  tableProperties               the properties for the table being queried
     * @return                               the number of rows read and written
     * @throws RowRetrievalException         if the rows could not be read or the file could not be written
     * @throws UnsupportedOperationException if this implementation does not support writing directly to a file
     */
    default RowsProcessed writeRowsToFile(
            LeafPartitionQuery leafPartitionQuery, String outputFile, Schema dataReadSchema, TableProperties tableProperties) throws RowRetrievalException {
        throw new UnsupportedOperationException("Writing query results directly to a file is not supported by " + getClass().getName());
    }
}
