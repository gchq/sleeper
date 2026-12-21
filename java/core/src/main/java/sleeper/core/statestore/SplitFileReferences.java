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

package sleeper.core.statestore;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.core.partition.Partition;
import sleeper.core.partition.PartitionTree;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.statestore.transactionlog.transaction.impl.SplitFileReferencesTransaction;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static java.util.function.Predicate.not;
import static sleeper.core.properties.table.TableProperty.COMPACTION_FILE_REFERENCE_MAX_AGE_MINUTES;
import static sleeper.core.properties.table.TableProperty.COMPACTION_FILE_REFERENCE_SPLIT_MIN_ROWS;

/**
 * Updates the state store to push references to all files down the partition tree to the leaf partitions.
 */
public class SplitFileReferences {
    private static final Logger LOGGER = LoggerFactory.getLogger(SplitFileReferences.class);
    private final StateStore stateStore;

    public SplitFileReferences(StateStore stateStore) {
        this.stateStore = stateStore;
    }

    /**
     * Creates an instance of this class to update the given state store.
     *
     * @param  store the state store
     * @return       the new instance
     */
    public static SplitFileReferences from(StateStore store) {
        return new SplitFileReferences(store);
    }

    /**
     * Performs splits on all file references on partitions that are not leaves. Updates the state store, and replaces
     * each file reference on a partition that is not a leaf with references on all the leaf partitions below it.
     * <p>
     * The number of rows in each new reference is estimated by assuming the data is split evenly at each level of the
     * partition tree. A leaf partition that is k levels below the original partition gets 1/2^k of the rows.
     *
     * @throws StateStoreException thrown if the state store fails to update
     */
    public void splitAllToLeaves() throws StateStoreException {
        split(0, Duration.ZERO, Instant.now());
    }

    /**
     * Performs splits on file references on partitions that are not leaves, if they meet the criteria configured for
     * the Sleeper table. Updates the state store, and replaces each such file reference on a partition that is not a
     * leaf with references on all the leaf partitions below it.
     * <p>
     * The number of rows in each new reference is estimated by assuming the data is split evenly at each level of the
     * partition tree. A leaf partition that is k levels below the original partition gets 1/2^k of the rows.
     *
     * @param  tableProperties     the table properties
     * @param  now                 the time now
     * @throws StateStoreException thrown if the state store fails to update
     */
    public void split(TableProperties tableProperties, Instant now) throws StateStoreException {
        split(tableProperties.getLong(COMPACTION_FILE_REFERENCE_SPLIT_MIN_ROWS),
                Duration.ofMinutes(tableProperties.getInt(COMPACTION_FILE_REFERENCE_MAX_AGE_MINUTES)),
                now);
    }

    private void split(long minRows, Duration maxAge, Instant now) throws StateStoreException {
        Instant splitIfUpdatedBefore = now.minus(maxAge);
        Map<String, List<FileReference>> fileReferencesByPartitionId = stateStore.getFileReferencesWithNoJobId().stream()
                .filter(fileReference -> shouldSplit(fileReference, minRows, splitIfUpdatedBefore))
                .collect(Collectors.groupingBy(FileReference::getPartitionId));
        PartitionTree tree = new PartitionTree(stateStore.getAllPartitions());
        List<SplitFileReferenceRequest> splitRequests = new ArrayList<>();
        tree.streamPartitions()
                .filter(not(Partition::isLeafPartition))
                .forEach(partition -> {
                    List<FileReference> fileReferences = fileReferencesByPartitionId.getOrDefault(partition.getId(), List.of());
                    if (fileReferences.isEmpty()) {
                        return;
                    }
                    List<LeafBelow> leaves = leavesBelow(tree, partition, 0, new ArrayList<>());
                    fileReferences.forEach(fileReference -> splitRequests.add(splitFileToLeaves(fileReference, leaves)));
                });
        LOGGER.info("Found {} files in non-leaf partitions that need splitting", splitRequests.size());
        if (!splitRequests.isEmpty()) {
            new SplitFileReferencesTransaction(splitRequests).synchronousCommit(stateStore);
        }
    }

    private static boolean shouldSplit(FileReference fileReference, long minRows, Instant splitIfUpdatedBefore) {
        if (fileReference.getNumberOfRows() >= minRows) {
            return true;
        }
        Instant lastUpdate = fileReference.getLastStateStoreUpdateTime();
        return lastUpdate == null || lastUpdate.isBefore(splitIfUpdatedBefore);
    }

    private static List<LeafBelow> leavesBelow(PartitionTree tree, Partition partition, int levelsDown, List<LeafBelow> leaves) {
        if (partition.isLeafPartition()) {
            leaves.add(new LeafBelow(partition.getId(), levelsDown));
        } else {
            for (String childId : partition.getChildPartitionIds()) {
                leavesBelow(tree, tree.getPartition(childId), levelsDown + 1, leaves);
            }
        }
        return leaves;
    }

    private static SplitFileReferenceRequest splitFileToLeaves(FileReference file, List<LeafBelow> leaves) {
        return new SplitFileReferenceRequest(file, leaves.stream()
                .map(leaf -> SplitFileReference.referenceForChildPartition(file, leaf.partitionId(),
                        estimateRows(file.getNumberOfRows(), leaf.levelsDown())))
                .toList());
    }

    /**
     * Estimates the number of rows of a file in a leaf partition below the partition the file is referenced on. This
     * assumes each split results in half the rows going to each side. This gives the same result as splitting one level
     * at a time, rounding down each time.
     *
     * @param  rows       the number of rows in the file reference being split
     * @param  levelsDown the number of levels the leaf partition is below the partition being split
     * @return            the estimated number of rows in the leaf partition
     */
    private static long estimateRows(long rows, int levelsDown) {
        // Java only uses the lowest 6 bits of the shift distance for a long, so a shift of 64 would be a shift of 0.
        // The row count is never negative, so any shift of 63 or more gives 0.
        if (levelsDown >= Long.SIZE - 1) {
            return 0;
        }
        // Shifting right by n divides by 2^n, rounding down. Dividing by 2 n times, rounding down each time, gives
        // the same result.
        return rows >> levelsDown;
    }

    /**
     * A leaf partition below a partition whose file references are being split.
     *
     * @param partitionId the ID of the leaf partition
     * @param levelsDown  the number of levels the leaf partition is below the partition being split
     */
    private record LeafBelow(String partitionId, int levelsDown) {
    }
}
