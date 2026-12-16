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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.LongType;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogs;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.schema.SchemaTestHelper.createSchemaWithKey;
import static sleeper.core.statestore.AssignJobIdRequest.assignJobOnPartitionToFiles;
import static sleeper.core.statestore.SplitFileReference.referenceForChildPartition;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;

public class SplitFileReferencesTest {
    private static final Instant DEFAULT_UPDATE_TIME = Instant.parse("2023-10-04T14:08:00Z");
    private final Schema schema = createSchemaWithKey("key", new LongType());
    private final PartitionsBuilder partitions = new PartitionsBuilder(schema).rootFirst("root")
            .splitToNewChildren("root", "L", "R", 5L);
    private final FileReferenceFactory factory = FileReferenceFactory.fromUpdatedAt(partitions.buildTree(), DEFAULT_UPDATE_TIME);
    private final InstanceProperties instanceProperties = createTestInstanceProperties();
    private final TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);
    private final StateStore store = InMemoryTransactionLogStateStore
            .createAndInitialiseWithPartitions(partitions.buildList(), tableProperties, new InMemoryTransactionLogs());

    @BeforeEach
    void setUp() {
        store.fixFileUpdateTime(DEFAULT_UPDATE_TIME);
    }

    @Test
    void shouldFindFileInNonLeafPartitionToSplit() throws Exception {
        // Given
        FileReference file = factory.rootFile("file1", 100L);
        update(store).addFile(file);

        // When
        SplitFileReferences.from(store).split();

        // Then
        assertThat(store.getFileReferences()).containsExactly(
                splitFile(file, "L"),
                splitFile(file, "R"));
    }

    @Test
    void shouldIgnoreFileInLeafPartition() throws Exception {
        // Given
        FileReference file = factory.partitionFile("L", "file1", 100L);
        update(store).addFile(file);

        // When
        SplitFileReferences.from(store).split();

        // Then
        assertThat(store.getFileReferences()).containsExactly(file);
    }

    @Test
    void shouldIgnoreFileWithJobIdAssigned() throws Exception {
        // Given
        FileReference file = factory.rootFile("file1", 100L);
        update(store).addFile(file);
        update(store).assignJobIds(List.of(
                assignJobOnPartitionToFiles("job1", "root", List.of("file1"))));

        // When
        SplitFileReferences.from(store).split();

        // Then
        assertThat(store.getFileReferences()).containsExactly(withJobId("job1", file));
    }

    @Test
    void shouldSplitFileStraightToLeavesSeveralLevelsDown() throws Exception {
        // Given
        PartitionsBuilder deeperPartitions = new PartitionsBuilder(schema).rootFirst("root")
                .splitToNewChildren("root", "L", "R", 50L)
                .splitToNewChildren("L", "LL", "LR", 25L)
                .splitToNewChildren("LL", "LLL", "LLR", 10L);
        StateStore deeperStore = storeWithPartitions(deeperPartitions);
        FileReference file = FileReferenceFactory.fromUpdatedAt(deeperPartitions.buildTree(), DEFAULT_UPDATE_TIME)
                .rootFile("file1", 100L);
        update(deeperStore).addFile(file);

        // When
        SplitFileReferences.from(deeperStore).split();

        // Then
        assertThat(deeperStore.getFileReferences()).containsExactlyInAnyOrder(
                splitFile(file, "LLL", 12L),
                splitFile(file, "LLR", 12L),
                splitFile(file, "LR", 25L),
                splitFile(file, "R", 50L));
    }

    @Test
    void shouldSplitFileFromPartitionPartWayDownTreeToLeavesBelowIt() throws Exception {
        // Given
        PartitionsBuilder deeperPartitions = new PartitionsBuilder(schema).rootFirst("root")
                .splitToNewChildren("root", "L", "R", 50L)
                .splitToNewChildren("L", "LL", "LR", 25L)
                .splitToNewChildren("R", "RL", "RR", 75L);
        StateStore deeperStore = storeWithPartitions(deeperPartitions);
        FileReference file = FileReferenceFactory.fromUpdatedAt(deeperPartitions.buildTree(), DEFAULT_UPDATE_TIME)
                .partitionFile("L", "file1", 100L);
        update(deeperStore).addFile(file);

        // When
        SplitFileReferences.from(deeperStore).split();

        // Then
        assertThat(deeperStore.getFileReferences()).containsExactlyInAnyOrder(
                splitFile(file, "LL", 50L),
                splitFile(file, "LR", 50L));
    }

    @Test
    void shouldEstimateSameRowsAsSplittingOneLevelAtATime() throws Exception {
        // Given
        PartitionsBuilder deeperPartitions = new PartitionsBuilder(schema).rootFirst("root")
                .splitToNewChildren("root", "L", "R", 50L)
                .splitToNewChildren("L", "LL", "LR", 25L)
                .splitToNewChildren("R", "RL", "RR", 75L);
        StateStore deeperStore = storeWithPartitions(deeperPartitions);
        FileReference file = FileReferenceFactory.fromUpdatedAt(deeperPartitions.buildTree(), DEFAULT_UPDATE_TIME)
                .rootFile("file1", 103L);
        update(deeperStore).addFile(file);

        // When
        SplitFileReferences.from(deeperStore).split();

        // Then the references are the same as splitting one level at a time, with 103 / 2 = 51, then 51 / 2 = 25
        assertThat(deeperStore.getFileReferences()).containsExactlyInAnyOrder(
                splitFile(splitFile(file, "L"), "LL"),
                splitFile(splitFile(file, "L"), "LR"),
                splitFile(splitFile(file, "R"), "RL"),
                splitFile(splitFile(file, "R"), "RR"))
                .extracting(FileReference::getNumberOfRows)
                .containsOnly(25L);
    }

    @Test
    void shouldSplitFilesOnPartitionAndItsDescendantToSameLeavesInOneRun() throws Exception {
        // Given
        PartitionsBuilder deeperPartitions = new PartitionsBuilder(schema).rootFirst("root")
                .splitToNewChildren("root", "L", "R", 50L)
                .splitToNewChildren("L", "LL", "LR", 25L);
        StateStore deeperStore = storeWithPartitions(deeperPartitions);
        FileReferenceFactory deeperFactory = FileReferenceFactory.fromUpdatedAt(deeperPartitions.buildTree(), DEFAULT_UPDATE_TIME);
        FileReference rootFile = deeperFactory.rootFile("file1", 100L);
        FileReference leftFile = deeperFactory.partitionFile("L", "file2", 100L);
        update(deeperStore).addFiles(List.of(rootFile, leftFile));

        // When
        SplitFileReferences.from(deeperStore).split();

        // Then
        assertThat(deeperStore.getFileReferences()).containsExactlyInAnyOrder(
                splitFile(rootFile, "LL", 25L),
                splitFile(rootFile, "LR", 25L),
                splitFile(rootFile, "R", 50L),
                splitFile(leftFile, "LL", 50L),
                splitFile(leftFile, "LR", 50L));
    }

    @Test
    void shouldEstimateZeroRowsForLeaf64OrMoreLevelsDown() throws Exception {
        // Given a chain of 64 splits down the left side of the tree
        PartitionsBuilder deepPartitions = new PartitionsBuilder(schema).rootFirst("P0");
        for (int level = 0; level < 64; level++) {
            deepPartitions.splitToNewChildren("P" + level, "P" + (level + 1), "R" + (level + 1), 64L - level);
        }
        StateStore deepStore = storeWithPartitions(deepPartitions);
        // Having a file in the root partition with the largest possible number of rows means that the estimate is
        // different and non-zero for every leaf down to 62 levels. This checks the number of levels is counted
        // correctly for every leaf.
        FileReference file = FileReferenceFactory.fromUpdatedAt(deepPartitions.buildTree(), DEFAULT_UPDATE_TIME)
                .rootFile("file1", Long.MAX_VALUE);
        update(deepStore).addFile(file);

        // When
        SplitFileReferences.from(deepStore).split();

        // Then the references are the same as splitting one level at a time down the left side.
        // The two leaves 64 levels down, R64 and P64, get 0 rows. Java would treat a shift of 64 on a long as a shift
        // of 0, so they would get all the rows if this was not handled.
        List<FileReference> expected = new ArrayList<>();
        FileReference onLeftSide = file;
        for (int level = 1; level <= 64; level++) {
            expected.add(splitFile(onLeftSide, "R" + level));
            onLeftSide = splitFile(onLeftSide, "P" + level);
        }
        expected.add(onLeftSide);
        assertThat(deepStore.getFileReferences()).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(expected)
                .filteredOn(reference -> List.of("R64", "P64").contains(reference.getPartitionId()))
                .extracting(FileReference::getNumberOfRows)
                .containsExactly(0L, 0L);
    }

    @Test
    void shouldEstimateZeroRowsWhenFileHasFewerRowsThanLeaves() throws Exception {
        // Given
        PartitionsBuilder deeperPartitions = new PartitionsBuilder(schema).rootFirst("root")
                .splitToNewChildren("root", "L", "R", 50L)
                .splitToNewChildren("L", "LL", "LR", 25L)
                .splitToNewChildren("R", "RL", "RR", 75L);
        StateStore deeperStore = storeWithPartitions(deeperPartitions);
        FileReference file = FileReferenceFactory.fromUpdatedAt(deeperPartitions.buildTree(), DEFAULT_UPDATE_TIME)
                .rootFile("file1", 3L);
        update(deeperStore).addFile(file);

        // When
        SplitFileReferences.from(deeperStore).split();

        // Then each leaf gets 0 rows, the same as splitting one level at a time, with 3 / 2 = 1, then 1 / 2 = 0
        assertThat(deeperStore.getFileReferences()).containsExactlyInAnyOrder(
                splitFile(file, "LL", 0L),
                splitFile(file, "LR", 0L),
                splitFile(file, "RL", 0L),
                splitFile(file, "RR", 0L));
    }

    private StateStore storeWithPartitions(PartitionsBuilder partitionsBuilder) {
        StateStore stateStore = InMemoryTransactionLogStateStore
                .createAndInitialiseWithPartitions(partitionsBuilder.buildList(), tableProperties, new InMemoryTransactionLogs());
        stateStore.fixFileUpdateTime(DEFAULT_UPDATE_TIME);
        return stateStore;
    }

    private FileReference splitFile(FileReference file, String partitionId, long rows) {
        return referenceForChildPartition(file, partitionId, rows).toBuilder()
                .lastStateStoreUpdateTime(DEFAULT_UPDATE_TIME).build();
    }

    private FileReference splitFile(FileReference file, String partitionId) {
        return referenceForChildPartition(file, partitionId).toBuilder()
                .lastStateStoreUpdateTime(DEFAULT_UPDATE_TIME).build();
    }

    private static FileReference withJobId(String jobId, FileReference file) {
        return file.toBuilder().jobId(jobId).build();
    }
}
