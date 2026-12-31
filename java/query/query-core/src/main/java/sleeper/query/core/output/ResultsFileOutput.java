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
package sleeper.query.core.output;

import sleeper.core.properties.table.TableProperties;
import sleeper.query.core.model.QueryOrLeafPartitionQuery;

/**
 * A results output that writes the results of a query to files.
 */
public interface ResultsFileOutput extends ResultsOutput {

    /**
     * Creates a ResultsOutputLocation for a new file for results of a query to be written to.
     *
     * @param  query the query definition
     * @return       the location of the file to write
     */
    ResultsOutputLocation newResultsFile(QueryOrLeafPartitionQuery query);

    /**
     * Retrieves the properties to write a results file with. These are the properties of the Sleeper table, with any
     * changes to the Parquet settings that this output makes for results files.
     *
     * @return the table properties to write a results file with
     */
    TableProperties getResultsFileProperties();
}
