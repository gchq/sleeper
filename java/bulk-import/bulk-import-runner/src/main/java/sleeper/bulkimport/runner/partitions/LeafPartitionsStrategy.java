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
package sleeper.bulkimport.runner.partitions;

import sleeper.bulkimport.core.job.BulkImportJob;
import sleeper.bulkimport.runner.BulkImportContext;
import sleeper.core.partition.PartitionTree;
import sleeper.core.properties.table.TableProperties;

/**
 * Writes a file in each leaf partition of the Sleeper table.
 *
 * @param <C> the type of the context of the bulk import job
 */
public class LeafPartitionsStrategy<C extends BulkImportContext<C>> implements BulkImportPartitionsStrategy<C> {

    @Override
    public PartitionTree partitionsForImport(BulkImportJob job, TableProperties tableProperties, PartitionTree tree, C context) {
        return tree;
    }

}
