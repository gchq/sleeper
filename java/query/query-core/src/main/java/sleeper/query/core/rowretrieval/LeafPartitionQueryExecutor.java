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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.core.iterator.IteratorConfig;
import sleeper.core.iterator.IteratorCreationException;
import sleeper.core.iterator.IteratorFactory;
import sleeper.core.iterator.SortedRowIterator;
import sleeper.core.iterator.closeable.CloseableIterator;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.row.Row;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.tracker.job.run.RowsProcessed;
import sleeper.core.util.ObjectFactory;
import sleeper.query.core.model.LeafPartitionQuery;
import sleeper.query.core.model.QueryException;
import sleeper.query.core.model.QueryOrLeafPartitionQuery;
import sleeper.query.core.output.ResultsFileOutput;
import sleeper.query.core.output.ResultsOutput;
import sleeper.query.core.output.ResultsOutputInfo;
import sleeper.query.core.output.ResultsOutputLocation;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Executes a sub-query for a leaf partition, retrieving and processing rows.
 * This class orchestrates the retrieval of rows from a leaf partition
 * and applies compaction-time and query-time iterators.
 *
 */
public class LeafPartitionQueryExecutor {
    private static final Logger LOGGER = LoggerFactory.getLogger(LeafPartitionQueryExecutor.class);

    private final ObjectFactory objectFactory;
    private final TableProperties tableProperties;
    private final LeafPartitionRowRetriever retriever;

    public LeafPartitionQueryExecutor(
            ObjectFactory objectFactory,
            TableProperties tableProperties,
            LeafPartitionRowRetriever retriever) {
        this.objectFactory = objectFactory;
        this.tableProperties = tableProperties;
        this.retriever = retriever;
    }

    /**
     * Retrieves the rows from a given LeafPartitionQuery.
     * This method initialises and applies both compaction-time and query-time iterators
     * to the retrieved rows before returning them.
     *
     * @param  leafPartitionQuery the Sleeper leaf partition query
     * @return                    the rows extracted by the query
     * @throws QueryException     if an exception occurred retrieving the rows from the query
     */
    public CloseableIterator<Row> getRows(LeafPartitionQuery leafPartitionQuery) throws QueryException {
        LOGGER.info("Retrieving rows for LeafPartitionQuery {}", leafPartitionQuery);
        if (leafPartitionQuery.getSqlQuery() != null && !retriever.supportsSqlFiltering()) {
            throw new QueryException("Query contains SQL query filter which is not supported by query results retriever: " + retriever.getClass().getName() +
                    ". You may need to select a different query engine in the table properties for this table.");
        }

        Schema tableSchema = tableProperties.getSchema();
        SortedRowIterator compactionIterator;
        SortedRowIterator queryIterator;
        boolean needFiltersAndAggregations = !retriever.supportsFiltersAndAggregations();
        try {
            compactionIterator = createIterator(tableSchema, objectFactory, IteratorConfig.from(tableProperties), needFiltersAndAggregations);
            queryIterator = createIterator(tableSchema, objectFactory, IteratorConfig.builder()
                    .iteratorClassName(leafPartitionQuery.getQueryTimeIteratorClassName())
                    .iteratorConfigString(leafPartitionQuery.getQueryTimeIteratorConfig())
                    .build(), false);
        } catch (IteratorCreationException e) {
            throw new QueryException("Failed to initialise iterators", e);
        }

        Schema dataReadSchema = createSchemaForDataRead(leafPartitionQuery, tableSchema, compactionIterator, queryIterator);

        try {
            CloseableIterator<Row> iterator = retriever.getRows(leafPartitionQuery, dataReadSchema, tableProperties);
            // Apply compaction time iterator
            iterator = compactionIterator.applyTransform(iterator);
            // Apply query time iterator
            iterator = queryIterator.applyTransform(iterator);

            return iterator;
        } catch (RowRetrievalException e) {
            throw new QueryException("QueryException retrieving rows for LeafPartitionQuery", e);
        }
    }

    /**
     * Runs a subquery and sends the results to an output. If the output holds results in files and the row retriever
     * can write the results file itself, the rows are written directly without being returned to Java. Otherwise the
     * rows are retrieved and published to the output.
     *
     * @param  leafPartitionQuery the subquery
     * @param  resultsOutput      the output to send the results to
     * @return                    a report of the results that were output
     * @throws QueryException     if an exception occurred retrieving the rows or writing them to a file
     * @throws IOException        if the rows could not be closed after publishing them failed
     */
    public ResultsOutputInfo publishResults(LeafPartitionQuery leafPartitionQuery, ResultsOutput resultsOutput) throws QueryException, IOException {
        QueryOrLeafPartitionQuery query = new QueryOrLeafPartitionQuery(leafPartitionQuery);
        if (resultsOutput instanceof ResultsFileOutput fileOutput && canWriteDirectToFile(leafPartitionQuery)) {
            // The row retriever writes the results directly to file
            ResultsOutputLocation location = fileOutput.newResultsFile(query);
            RowsProcessed rowsProcessed = writeRowsToFile(leafPartitionQuery, location.getLocation());
            return new ResultsOutputInfo(rowsProcessed.getRowsWritten(), List.of(location));
        }
        ResultsOutputInfo outputInfo = null;
        try (CloseableIterator<Row> results = getRows(leafPartitionQuery)) {
            outputInfo = resultsOutput.publish(query, results);
        } catch (IOException | RuntimeException e) {
            if (outputInfo == null) {
                throw e;
            }
            // The results were published, but the rows failed to close afterwards
            return outputInfo.withError(e);
        }
        return outputInfo;
    }

    /**
     * Checks whether the results of a subquery can be written directly to a file by the row retriever.
     *
     * @param  leafPartitionQuery the subquery
     * @return                    true if the results can be written directly to a file
     */
    public boolean canWriteDirectToFile(LeafPartitionQuery leafPartitionQuery) {
        IteratorConfig tableConfig = IteratorConfig.from(tableProperties);
        boolean hasSql = leafPartitionQuery.getSqlQuery() != null;
        boolean hasJavaIterator = leafPartitionQuery.getQueryTimeIteratorClassName() != null
                || tableConfig.getIteratorClassName() != null;
        boolean hasFiltersOrAggregations = !tableConfig.getFilters().isEmpty() || !tableConfig.getAggregations().isEmpty();
        // Filters and aggregations are applied in Java unless the row retriever applies them itself
        boolean filtersOrAggregationsAppliedInJava = hasFiltersOrAggregations && !retriever.supportsFiltersAndAggregations();

        return hasSql
                && retriever.supportsDirectFileOutput()
                && !hasJavaIterator
                && !filtersOrAggregationsAppliedInJava;
    }

    /**
     * Retrieves the rows from a subquery and writes them directly to a Parquet file, without returning them to
     * Java. Any SQL in the query is applied before the rows are written.
     *
     * @param  leafPartitionQuery the subquery
     * @param  outputFile         the path of the file to write the results to
     * @return                    the number of rows read and written
     * @throws QueryException     if the results of this query cannot be written directly to a file, or if that failed
     */
    public RowsProcessed writeRowsToFile(LeafPartitionQuery leafPartitionQuery, String outputFile) throws QueryException {
        LOGGER.info("Writing rows to file {} for LeafPartitionQuery {}", outputFile, leafPartitionQuery);
        if (!canWriteDirectToFile(leafPartitionQuery)) {
            throw new QueryException("Results of this query cannot be written directly to a file by query results retriever: " + retriever.getClass().getName());
        }
        Schema dataReadSchema = createSchemaForDataRead(leafPartitionQuery, tableProperties.getSchema(), null, null);
        try {
            return retriever.writeRowsToFile(leafPartitionQuery, outputFile, dataReadSchema, tableProperties);
        } catch (RowRetrievalException e) {
            throw new QueryException("QueryException writing rows to file for LeafPartitionQuery", e);
        }
    }

    private Schema createSchemaForDataRead(LeafPartitionQuery query, Schema schema, SortedRowIterator compactionIterator, SortedRowIterator queryIterator) {
        List<String> requestedValueFields = query.getRequestedValueFields();
        if (requestedValueFields == null) {
            return schema;
        }

        Map<String, Field> fields = new HashMap<>();
        schema.getValueFields().forEach(field -> fields.put(field.getName(), field));

        Set<String> requiredFields = new HashSet<>(requestedValueFields);

        if (compactionIterator != null) {
            requiredFields.addAll(compactionIterator.getRequiredValueFields());
        }
        if (queryIterator != null) {
            requiredFields.addAll(queryIterator.getRequiredValueFields());
        }

        return Schema.builder()
                .rowKeyFields(schema.getRowKeyFields())
                .sortKeyFields(schema.getSortKeyFields())
                .valueFields(requiredFields.stream()
                        .map(fields::get)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList()))
                .build();
    }

    private SortedRowIterator createIterator(
            Schema schema,
            ObjectFactory objectFactory,
            IteratorConfig iteratorConfig, boolean applyFilterAggregations) throws IteratorCreationException {
        return new IteratorFactory(objectFactory)
                .getIterator(iteratorConfig, schema, applyFilterAggregations);
    }
}
