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
 * Chooses which partitions a bulk import job will write files to. The partitions are given as a partition tree, where
 * the job will write a file in each leaf of that tree that it has data for. This may be the partition tree of the
 * Sleeper table, or a reduced tree where some partitions are treated as leaves when they have been split in the table.
 *
 * @param <C> the type of the context of the bulk import job
 */
@FunctionalInterface
public interface BulkImportPartitionsStrategy<C extends BulkImportContext<C>> {

    /**
     * Chooses the partition tree to use for a bulk import job. Every partition in the returned tree must have the same
     * ID and cover the same region as a partition in the Sleeper table.
     * <p>
     * A strategy may use information from the job to make this choice, for example by sampling its input files.
     *
     * @param  job             the bulk import job
     * @param  tableProperties the properties of the Sleeper table
     * @param  tree            the partition tree of the Sleeper table
     * @param  context         the context of the bulk import job
     * @return                 the partition tree to use for the bulk import job
     */
    PartitionTree partitionsForImport(BulkImportJob job, TableProperties tableProperties, PartitionTree tree, C context);

}
