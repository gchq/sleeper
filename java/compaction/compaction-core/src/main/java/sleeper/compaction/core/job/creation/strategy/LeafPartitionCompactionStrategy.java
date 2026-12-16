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
package sleeper.compaction.core.job.creation.strategy;

import sleeper.compaction.core.job.CompactionJob;
import sleeper.compaction.core.job.CompactionJobFactory;
import sleeper.compaction.core.job.creation.strategy.CompactionStrategyIndex.FilesInPartition;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TableProperties;

import java.util.List;

/**
 * Creates compaction jobs for the files in one partition. Despite the name, the partition may not be a leaf: a
 * partition that is not a leaf is included if it holds file references that have not been split down to the leaves,
 * see `sleeper.table.compaction.file.reference.split.min.rows`. The names are kept for compatibility with existing
 * compaction strategies.
 */
public interface LeafPartitionCompactionStrategy {

    /**
     * Initialises the strategy for a Sleeper table.
     *
     * @param instanceProperties the instance properties
     * @param tableProperties    the table properties
     * @param factory            the factory to create compaction jobs
     */
    void init(InstanceProperties instanceProperties, TableProperties tableProperties, CompactionJobFactory factory);

    /**
     * Creates compaction jobs for the files in one partition. The partition may not be a leaf.
     *
     * @param  filesInPartition the files in the partition
     * @return                  the compaction jobs
     */
    List<CompactionJob> createJobsForLeafPartition(FilesInPartition filesInPartition);
}
