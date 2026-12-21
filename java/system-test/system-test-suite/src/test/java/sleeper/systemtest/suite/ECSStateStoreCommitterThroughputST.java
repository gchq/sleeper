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
package sleeper.systemtest.suite;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import sleeper.core.partition.PartitionTree;
import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.statestore.FileReferenceFactory;
import sleeper.systemtest.dsl.SleeperDsl;
import sleeper.systemtest.dsl.statestore.StateStoreCommitMessage;
import sleeper.systemtest.suite.testutil.SystemTest;
import sleeper.systemtest.suite.testutil.parallel.Slow2;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static java.util.stream.Collectors.toUnmodifiableList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;
import static sleeper.core.statestore.AssignJobIdRequest.assignJobOnPartitionToFiles;
import static sleeper.core.statestore.FileReferenceTestData.withJobId;
import static sleeper.core.statestore.FilesReportTestHelper.referencedAndUnreferencedFiles;
import static sleeper.core.statestore.FilesReportTestHelper.referencedFiles;
import static sleeper.core.statestore.ReplaceFileReferencesRequest.replaceJobFileReferences;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;
import static sleeper.core.testutils.printers.FileReferencePrinter.printFiles;
import static sleeper.core.tracker.job.run.JobRunSummaryTestHelper.summary;
import static sleeper.systemtest.dsl.util.SystemTestSchema.DEFAULT_SCHEMA;
import static sleeper.systemtest.suite.fixtures.SystemTestInstance.ECS_STATESTORE;

@SystemTest
@Slow2
@Execution(SAME_THREAD)
public class ECSStateStoreCommitterThroughputST {

    @Test
    void shouldMeetExpectedThroughputWhenCommittingFilesWithNoJobOnOneTable(SleeperDsl sleeper) throws Exception {

        // Given an offline table with a single root partition
        sleeper.connectToInstanceAddOfflineTable(ECS_STATESTORE);
        PartitionTree partitions = new PartitionsBuilder(DEFAULT_SCHEMA).singlePartition("root").buildTree();
        sleeper.partitioning().setPartitions(partitions);

        // When fake commits are sent to the state store
        FileReferenceFactory fileFactory = FileReferenceFactory.from(partitions);
        sleeper.stateStore().fakeCommits()
                .sendBatched(IntStream.rangeClosed(1, 1000)
                        .mapToObj(i -> fileFactory.rootFile(filename(i), i))
                        .map(StateStoreCommitMessage::addFile))
                .waitForCommitLogs();

        // Then commit throughput is not reduced below the expected threshold
        assertThat(sleeper.tableFiles().references()).hasSize(1000);
        assertThat(sleeper.stateStore().commitsPerSecondForTable())
                .satisfies(expectedCommitsPerSecondForTransactionLogOnly());
    }

    @Test
    void shouldMeetExpectedThroughputWhenCommittingFilesWithIngestJobOnOneTable(SleeperDsl sleeper) throws Exception {

        // Given an offline table with a single root partition
        sleeper.connectToInstanceAddOfflineTable(ECS_STATESTORE);
        PartitionTree partitions = new PartitionsBuilder(DEFAULT_SCHEMA).singlePartition("root").buildTree();
        sleeper.partitioning().setPartitions(partitions);

        // When committing files that will trigger ingest job tracker updates
        FileReferenceFactory fileFactory = FileReferenceFactory.from(partitions);
        sleeper.stateStore().fakeCommits()
                .sendBatched(IntStream.rangeClosed(1, 1000)
                        .mapToObj(i -> fileFactory.rootFile(filename(i), i))
                        .map(StateStoreCommitMessage::addFileWithJob))
                .waitForCommitLogs();

        // Then all files were committed
        // And the job tracker being updated doesn't impact the throughput of the committer
        assertThat(sleeper.tableFiles().references()).hasSize(1000);
        assertThat(sleeper.stateStore().commitsPerSecondForTable())
                .satisfies(expectedCommitsPerSecondForTransactionLogAndTracker());
    }

    @Test
    void shouldMeetExpectedThroughputWhenCommittingLargeRequestsOnOneTable(SleeperDsl sleeper) throws Exception {

        // Given an offline table with a single root partition
        sleeper.connectToInstanceAddOfflineTable(ECS_STATESTORE);
        PartitionTree partitions = new PartitionsBuilder(DEFAULT_SCHEMA).singlePartition(UUID.randomUUID().toString()).buildTree();
        sleeper.partitioning().setPartitions(partitions);

        // When large commit requests are sent to the state store
        FileReferenceFactory fileFactory = FileReferenceFactory.from(sleeper.instanceProperties(), sleeper.tableProperties(), partitions);
        sleeper.stateStore().fakeCommits()
                .sendBatched(IntStream.rangeClosed(1, 100)
                        .mapToObj(i -> IntStream.rangeClosed(1, 10_000)
                                .mapToObj(j -> fileFactory.rootFile(UUID.randomUUID().toString(), 123_456))
                                .toList())
                        .map(StateStoreCommitMessage::addFiles))
                .waitForCommitLogs();

        // Then all files were committed
        // And the commit throughput meets the expected commits per second
        assertThat(sleeper.tableFiles().references()).hasSize(1_000_000);
        assertThat(sleeper.stateStore().commitsPerSecondForTable())
                .satisfies(expectedCommitsPerSecondForTransactionLogWith10kFilesPerCommit());
    }

    @Test
    void shouldMeetExpectedThroughputWhenCommittingFilesWithNoJobOnMultipleTables(SleeperDsl sleeper) throws Exception {

        // Given multiple tables with a single root partition per table
        sleeper.connectToInstanceNoTables(ECS_STATESTORE);
        sleeper.tables().createMany(10, DEFAULT_SCHEMA);
        PartitionTree partitions = new PartitionsBuilder(DEFAULT_SCHEMA).singlePartition("root").buildTree();
        sleeper.tables().forEach(() -> sleeper.partitioning().setPartitions(partitions));

        // When fake commits are sent to the state store
        FileReferenceFactory fileFactory = FileReferenceFactory.from(partitions);
        sleeper.stateStore().fakeCommits()
                .sendBatchedForEachTable(IntStream.rangeClosed(1, 1000)
                        .mapToObj(i -> fileFactory.rootFile(filename(i), i))
                        .map(StateStoreCommitMessage::addFile))
                .waitForCommitLogs();

        // Then all files were committed to all tables
        // And the commit throughput meets the expected commits per second
        assertThat(sleeper.tableFiles().referencesByTable())
                .hasSize(10)
                .allSatisfy((table, files) -> assertThat(files).hasSize(1000));
        assertThat(sleeper.stateStore().commitsPerSecondByTable())
                .hasSize(10)
                .allSatisfy((table, commitsPerSecond) -> assertThat(commitsPerSecond)
                        .satisfies(expectedCommitsPerSecondForTransactionLogPerTable()));
    }

    @Test
    void shouldMeetExpectedThroughputWhenCommittingCompactionJobIdAssignment(SleeperDsl sleeper) throws Exception {

        // Given an offline table with a single root partition
        // And files exist in the state store without compaction job assignments
        sleeper.connectToInstanceAddOfflineTable(ECS_STATESTORE);
        PartitionTree partitions = new PartitionsBuilder(DEFAULT_SCHEMA).singlePartition("root").buildTree();
        sleeper.partitioning().setPartitions(partitions);
        FileReferenceFactory fileFactory = FileReferenceFactory.from(partitions);
        sleeper.stateStore().fakeCommits().setupStateStore(store -> {
            update(store).addFiles(
                    IntStream.rangeClosed(1, 1000)
                            .mapToObj(i -> fileFactory.rootFile(filename(i), i))
                            .collect(toUnmodifiableList()));
        });

        // When compaction job IDs are assigned to the files
        sleeper.stateStore().fakeCommits()
                .sendBatched(IntStream.rangeClosed(1, 1000)
                        .mapToObj(i -> factory -> factory.assignJobOnPartitionToFiles(jobId(i), "root", List.of(filename(i)))))
                .waitForCommitLogs();

        // Then all files are updated with the expected compaction job ID
        // And the commit throughput meets the expected commits per second
        assertThat(printFiles(partitions, sleeper.tableFiles().all()))
                .isEqualTo(printFiles(partitions, referencedFiles(
                        IntStream.rangeClosed(1, 1000)
                                .mapToObj(i -> withJobId(jobId(i), fileFactory.rootFile(filename(i), i)))
                                .collect(toUnmodifiableList()))));
        assertThat(sleeper.stateStore().commitsPerSecondForTable())
                .satisfies(expectedCommitsPerSecondForTransactionLogAndTracker());
    }

    @Test
    void shouldMeetExpectedThroughputWhenCommittingCompaction(SleeperDsl sleeper) throws Exception {

        // Given an offline table with a single root partition
        // And files exist in the state store with compaction job assignments
        sleeper.connectToInstanceAddOfflineTable(ECS_STATESTORE);
        PartitionTree partitions = new PartitionsBuilder(DEFAULT_SCHEMA).singlePartition("root").buildTree();
        sleeper.partitioning().setPartitions(partitions);
        FileReferenceFactory fileFactory = FileReferenceFactory.from(partitions);
        sleeper.stateStore().fakeCommits().setupStateStore(store -> {
            update(store).addFiles(IntStream.rangeClosed(1, 1000).mapToObj(i -> i)
                    .flatMap(i -> Stream.of(
                            fileFactory.rootFile(filename(i), i),
                            fileFactory.rootFile(filename(i + 1000), i)))
                    .collect(toUnmodifiableList()));
            update(store).assignJobIds(IntStream.rangeClosed(1, 1000)
                    .mapToObj(i -> assignJobOnPartitionToFiles(
                            jobId(i), "root", List.of(filename(i), filename(i + 1000))))
                    .collect(toUnmodifiableList()));
        });

        // When committing files that will trigger compaction job tracker updates
        sleeper.stateStore().fakeCommits()
                .sendBatched(IntStream.rangeClosed(1, 1000)
                        .mapToObj(i -> factory -> factory.commitCompactionForPartitionOnTaskInRun(
                                jobId(i), "root", List.of(filename(i), filename(i + 1000)),
                                "test-task", jobRunId(i), summary(startTime(i), Duration.ofMinutes(1), i * 2, i * 2))))
                .waitForCommitLogs();

        // Then the state store was updated
        // And the job tracker being updated doesn't impact the throughput of the committer
        assertThat(printFiles(partitions, sleeper.tableFiles().all()))
                .isEqualTo(printFiles(partitions, referencedAndUnreferencedFiles(
                        IntStream.rangeClosed(1, 1000)
                                .mapToObj(i -> fileFactory.rootFile(filename(i), i * 2))
                                .collect(toUnmodifiableList()),
                        IntStream.rangeClosed(1, 1000).mapToObj(i -> i)
                                .flatMap(i -> Stream.of(filename(i), filename(i + 1000)))
                                .collect(toUnmodifiableList()))));
        assertThat(sleeper.stateStore().commitsPerSecondForTable())
                .satisfies(expectedCommitsPerSecondForTransactionLogAndTracker());
    }

    @Test
    void shouldMeetExpectedThroughputWhenCommittingDeletedFiles(SleeperDsl sleeper) throws Exception {

        // Given an offline table with a single root partition
        // And compacted files have been replaced by new files
        sleeper.connectToInstanceAddOfflineTable(ECS_STATESTORE);
        PartitionTree partitions = new PartitionsBuilder(DEFAULT_SCHEMA).singlePartition("root").buildTree();
        sleeper.partitioning().setPartitions(partitions);
        FileReferenceFactory fileFactory = FileReferenceFactory.from(partitions);
        sleeper.stateStore().fakeCommits().setupStateStore(store -> {
            update(store).addFiles(IntStream.rangeClosed(1, 1000).mapToObj(i -> i)
                    .flatMap(i -> Stream.of(
                            fileFactory.rootFile(filename(i), i),
                            fileFactory.rootFile(filename(i + 1000), i)))
                    .collect(toUnmodifiableList()));
            update(store).assignJobIds(IntStream.rangeClosed(1, 1000)
                    .mapToObj(i -> assignJobOnPartitionToFiles(
                            jobId(i), "root", List.of(filename(i), filename(i + 1000))))
                    .collect(toUnmodifiableList()));
            update(store).atomicallyReplaceFileReferencesWithNewOnes(IntStream.rangeClosed(1, 1000)
                    .mapToObj(i -> replaceJobFileReferences(
                            jobId(i), List.of(filename(i), filename(i + 1000)), fileFactory.rootFile(filename(i + 2000), i * 2)))
                    .collect(toUnmodifiableList()));
        });

        // When the original files are marked as deleted
        sleeper.stateStore().fakeCommits()
                .sendBatched(IntStream.rangeClosed(1, 1000)
                        .mapToObj(i -> factory -> factory.filesDeleted(List.of(filename(i), filename(i + 1000)))))
                .waitForCommitLogs();

        // Then only the replacement files remain
        // And the commit throughput meets the expected commits per second
        assertThat(printFiles(partitions, sleeper.tableFiles().all()))
                .isEqualTo(printFiles(partitions, referencedFiles(
                        IntStream.rangeClosed(1, 1000)
                                .mapToObj(i -> fileFactory.rootFile(filename(i + 2000), i * 2))
                                .collect(toUnmodifiableList()))));
        assertThat(sleeper.stateStore().commitsPerSecondForTable())
                .satisfies(expectedCommitsPerSecondForTransactionLogOnly());
    }

    @Test
    void shouldMeetExpectedThroughputWhenPerformingManyOperationsOnMultipleTables(SleeperDsl sleeper) throws Exception {

        // Given multiple tables with a single root partition
        sleeper.connectToInstanceNoTables(ECS_STATESTORE);
        sleeper.tables().createMany(10, DEFAULT_SCHEMA);
        PartitionTree partitions = new PartitionsBuilder(DEFAULT_SCHEMA).singlePartition("root").buildTree();
        sleeper.tables().forEach(() -> sleeper.partitioning().setPartitions(partitions));

        // When files are added, compacted and deleted on each table
        FileReferenceFactory fileFactory = FileReferenceFactory.from(partitions);
        sleeper.stateStore().fakeCommits()
                .sendBatchedInOrderForEachTable(IntStream.rangeClosed(1, 1000).mapToObj(i -> i)
                        .flatMap(i -> Stream.of(
                                factory -> factory.addFilesWithJob(List.of(
                                        fileFactory.rootFile(filename(i), i),
                                        fileFactory.rootFile(filename(i + 1000), i))),
                                factory -> factory.assignJobOnPartitionToFiles(jobId(i), "root",
                                        List.of(filename(i), filename(i + 1000))),
                                factory -> factory.commitCompactionForPartitionOnTaskInRun(
                                        jobId(i), "root", List.of(filename(i), filename(i + 1000)),
                                        "test-task", jobRunId(i), summary(startTime(i), Duration.ofMinutes(1), i * 2, i * 2)),
                                factory -> factory.filesDeleted(List.of(filename(i), filename(i + 1000))))))
                .waitForCommitLogs();

        // Then each table contains the expected files
        // And the commit throughput meets the expected commits per second across all tables
        assertThat(sleeper.tableFiles().referencesByTable())
                .hasSize(10)
                .allSatisfy((table, files) -> assertThat(files).hasSize(1000));
        assertThat(sleeper.stateStore().commitsPerSecondByTable())
                .hasSize(10)
                .allSatisfy((table, commitsPerSecond) -> assertThat(commitsPerSecond)
                        .satisfies(expectedCommitsPerSecondForTransactionLogPerTable()));
    }

    private String filename(int i) {
        return "file-" + i + ".parquet";
    }

    private String jobId(int i) {
        return "job-" + i;
    }

    private String jobRunId(int i) {
        return "job-run-" + i;
    }

    private Instant startTime(int i) {
        return Instant.parse("2024-09-11T13:56:00Z").plus(Duration.ofSeconds(i));
    }

    // These thresholds allow for a slow state in SQS where receiving messages takes much longer.
    // See https://github.com/gchq/sleeper/issues/7601
    private static Consumer<Double> expectedCommitsPerSecondForTransactionLogOnly() {
        return commitsPerSecond -> assertThat(commitsPerSecond)
                .isGreaterThan(10.0);
    }

    private static Consumer<Double> expectedCommitsPerSecondForTransactionLogAndTracker() {
        return commitsPerSecond -> assertThat(commitsPerSecond)
                .isGreaterThan(5.0);
    }

    private static Consumer<Double> expectedCommitsPerSecondForTransactionLogPerTable() {
        return commitsPerSecond -> assertThat(commitsPerSecond)
                .isGreaterThan(5.0);
    }

    private static Consumer<Double> expectedCommitsPerSecondForTransactionLogWith10kFilesPerCommit() {
        return commitsPerSecond -> {
            double filesPerSecond = commitsPerSecond * 10_000;
            assertThat(filesPerSecond)
                    .isGreaterThan(7_000);
        };
    }

}
