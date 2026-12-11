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
import sleeper.core.partition.Partition;
import sleeper.core.partition.PartitionTree;
import sleeper.core.properties.table.TableProperties;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static sleeper.core.properties.table.TableProperty.BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET;

/**
 * Identifies partitions to use for importing by traversing down the tree from the root expanding one level at a time
 * until a target number of partitions has been exceeded.
 * <p>
 * The number of partitions is a target, not a limit. Each level of the tree is expanded in full, so if the target
 * is passed part way through a level, the job will write to more partitions than the target.
 *
 * @param <C> the type of the context of the bulk import job
 */
public class LevelByLevelPartitionsStrategy<C extends BulkImportContext<C>> implements BulkImportPartitionsStrategy<C> {

    @Override
    public PartitionTree partitionsForImport(BulkImportJob job, TableProperties tableProperties, PartitionTree tree, C context) {
        int target = tableProperties.getInt(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET);
        Map<String, Partition> idToPartition = new LinkedHashMap<>();
        List<Partition> level = List.of(tree.getRootPartition());
        while (level.size() < target && hasNonLeafPartition(level)) {
            List<Partition> nextLevel = new ArrayList<>();
            for (Partition partition : level) {
                if (partition.isLeafPartition()) {
                    nextLevel.add(partition);
                } else {
                    idToPartition.put(partition.getId(), partition);
                    partition.getChildPartitionIds().forEach(childId -> nextLevel.add(tree.getPartition(childId)));
                }
            }
            level = nextLevel;
        }
        if (!hasNonLeafPartition(level)) {
            return tree;
        }
        level.forEach(partition -> idToPartition.put(partition.getId(), asLeafPartition(partition)));
        return new PartitionTree(idToPartition.values());
    }

    private static boolean hasNonLeafPartition(List<Partition> partitions) {
        return partitions.stream().anyMatch(partition -> !partition.isLeafPartition());
    }

    private static Partition asLeafPartition(Partition partition) {
        if (partition.isLeafPartition()) {
            return partition;
        }
        return partition.toBuilder()
                .leafPartition(true)
                .childPartitionIds(List.of())
                .dimension(-1)
                .build();
    }

}
