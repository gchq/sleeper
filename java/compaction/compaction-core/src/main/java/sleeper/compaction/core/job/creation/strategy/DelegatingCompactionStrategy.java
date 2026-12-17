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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.compaction.core.job.CompactionJob;
import sleeper.compaction.core.job.CompactionJobFactory;
import sleeper.compaction.core.job.creation.strategy.CompactionStrategyIndex.FilesInPartition;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TableProperties;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * A wrapper containing behaviour common to compaction strategies. Delegates to {@link PartitionCompactionStrategy}
 * and {@link ShouldCreateJobsStrategy}.
 */
public class DelegatingCompactionStrategy implements CompactionStrategy {
    private static final Logger LOGGER = LoggerFactory.getLogger(DelegatingCompactionStrategy.class);

    private final PartitionCompactionStrategy partitionStrategy;
    private final ShouldCreateJobsStrategy shouldCreateJobsStrategy;

    public DelegatingCompactionStrategy(PartitionCompactionStrategy partitionStrategy) {
        this.partitionStrategy = partitionStrategy;
        this.shouldCreateJobsStrategy = ShouldCreateJobsStrategy.yes();
    }

    public DelegatingCompactionStrategy(
            PartitionCompactionStrategy partitionStrategy, ShouldCreateJobsStrategy shouldCreateJobsStrategy) {
        this.partitionStrategy = partitionStrategy;
        this.shouldCreateJobsStrategy = shouldCreateJobsStrategy;
    }

    public List<CompactionJob> createCompactionJobs(InstanceProperties instanceProperties, TableProperties tableProperties,
            CompactionJobFactory factory, CompactionStrategyIndex index) {
        partitionStrategy.init(instanceProperties, tableProperties, factory);
        shouldCreateJobsStrategy.init(instanceProperties, tableProperties);

        List<CompactionJob> compactionJobs = new ArrayList<>();
        for (FilesInPartition filesInPartition : index.getFilesInPartitions()) {
            compactionJobs.addAll(createJobsForPartition(filesInPartition));
        }
        return compactionJobs;
    }

    private List<CompactionJob> createJobsForPartition(FilesInPartition filesInPartition) {
        long maxNumberOfJobsToCreate = shouldCreateJobsStrategy.maxCompactionJobsToCreate(filesInPartition);
        if (maxNumberOfJobsToCreate < 1) {
            return Collections.emptyList();
        }
        LOGGER.debug("Max jobs to create = {}", maxNumberOfJobsToCreate);
        List<CompactionJob> jobs = partitionStrategy.createJobsForPartition(filesInPartition);
        LOGGER.debug("Defined {} compaction job{} for partition {}, table {}",
                jobs.size(), 1 == jobs.size() ? "" : "s", filesInPartition.getPartitionId(), filesInPartition.getTableStatus());
        while (jobs.size() > maxNumberOfJobsToCreate) {
            jobs.remove(jobs.size() - 1);
        }
        LOGGER.debug("Created {} compaction job{} for partition {}, table {}",
                jobs.size(), 1 == jobs.size() ? "" : "s", filesInPartition.getPartitionId(), filesInPartition.getTableStatus());
        return jobs;
    }
}
