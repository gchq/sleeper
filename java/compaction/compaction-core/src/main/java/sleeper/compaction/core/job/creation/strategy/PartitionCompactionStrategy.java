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
 * Creates compaction jobs for the files in one partition.
 */
public interface PartitionCompactionStrategy {

    /**
     * Initialises the strategy for a Sleeper table.
     *
     * @param instanceProperties the instance properties
     * @param tableProperties    the table properties
     * @param factory            the factory to create compaction jobs
     */
    void init(InstanceProperties instanceProperties, TableProperties tableProperties, CompactionJobFactory factory);

    /**
     * Creates compaction jobs for the files in one partition.
     *
     * @param  filesInPartition the files in the partition
     * @return                  the compaction jobs
     */
    List<CompactionJob> createJobsForPartition(FilesInPartition filesInPartition);
}
