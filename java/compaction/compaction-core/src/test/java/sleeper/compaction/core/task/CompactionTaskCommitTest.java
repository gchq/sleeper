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
package sleeper.compaction.core.task;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.compaction.core.job.CompactionJob;
import sleeper.compaction.core.job.commit.CompactionCommitMessage;
import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.statestore.FileReference;
import sleeper.core.statestore.FileReferenceFactory;
import sleeper.core.statestore.ReplaceFileReferencesRequest;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.transactionlog.transaction.impl.ReplaceFileReferencesTransaction;
import sleeper.core.testutils.TestInstantSupplier;
import sleeper.core.tracker.compaction.task.CompactionTaskFinishedStatus;
import sleeper.core.tracker.compaction.task.CompactionTaskStatus;
import sleeper.core.tracker.job.run.JobRunSummary;
import sleeper.core.tracker.job.run.JobRunTime;
import sleeper.core.tracker.job.run.RowsProcessed;

import java.time.Instant;
import java.util.LinkedList;
import java.util.List;
import java.util.Queue;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.compaction.core.job.CompactionJobStatusFromJobTestData.compactionJobCreated;
import static sleeper.core.properties.instance.CompactionProperty.COMPACTION_TASK_MAX_CONSECUTIVE_FAILURES;
import static sleeper.core.properties.instance.CompactionProperty.COMPACTION_TASK_WAIT_FOR_INPUT_FILE_ASSIGNMENT;
import static sleeper.core.properties.table.TableProperty.COMPACTION_JOB_COMMIT_ASYNC;
import static sleeper.core.properties.table.TableProperty.TABLE_ID;
import static sleeper.core.statestore.AssignJobIdRequest.assignJobOnPartitionToFiles;
import static sleeper.core.statestore.ReplaceFileReferencesRequest.replaceJobFileReferences;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;
import static sleeper.core.testutils.SupplierTestHelper.supplyTimes;
import static sleeper.core.tracker.compaction.job.CompactionJobStatusTestData.compactionCommittedStatus;
import static sleeper.core.tracker.compaction.job.CompactionJobStatusTestData.compactionFailedStatus;
import static sleeper.core.tracker.compaction.job.CompactionJobStatusTestData.compactionFinishedStatus;
import static sleeper.core.tracker.compaction.job.CompactionJobStatusTestData.compactionStartedStatus;
import static sleeper.core.tracker.compaction.job.CompactionJobStatusTestData.failedCompactionRun;
import static sleeper.core.tracker.compaction.job.CompactionJobStatusTestData.finishedCompactionRun;
import static sleeper.core.tracker.job.run.JobRunSummaryTestHelper.summary;
import static sleeper.core.tracker.job.run.JobRunTestData.jobRunOnTask;

public class CompactionTaskCommitTest extends CompactionTaskTestBase {
    private final TableProperties table1 = createTable("test-table-1-id", "test-table-1");
    private final TableProperties table2 = createTable("test-table-2-id", "test-table-2");
    private final StateStore store1 = stateStore(table1);
    private final StateStore store2 = stateStore(table2);

    @Nested
    @DisplayName("Send asynchronous commits to state store commit queue")
    class AsynchronousByDirectCommitQueue {

        @Test
        void shouldSendJobCommitRequestToQueue() throws Exception {
            // Given
            setAsyncCommitNoBatching(tableProperties);
            Instant startTime = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime = Instant.parse("2024-02-22T13:50:02Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Task start
                    Instant.parse("2024-02-22T13:50:01Z"), // Max alive time check
                    startTime, finishTime,
                    Instant.parse("2024-02-22T13:50:05Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:05Z")); // Task finished
            CompactionJob job1 = createJobOnQueue("job1");
            RowsProcessed job1Summary = new RowsProcessed(10L, 5L);

            // When
            runTask(processJobs(jobSucceeds(job1Summary)), supplier);

            // Then
            assertThat(consumedJobs).containsExactly(job1);
            assertThat(jobsReturnedToQueue).isEmpty();
            assertThat(jobsOnQueue).isEmpty();
            assertThat(stateStoreCommitQueue).containsExactly(
                    commitRequestFor(job1,
                            new JobRunSummary(job1Summary,
                                    Instant.parse("2024-02-22T13:50:01Z"),
                                    Instant.parse("2024-02-22T13:50:02Z"))));
            assertThat(jobTracker.streamAllJobs(DEFAULT_TABLE_ID)).containsExactly(
                    compactionJobCreated(job1, DEFAULT_CREATED_TIME,
                            jobRunOnTask(DEFAULT_TASK_ID,
                                    compactionStartedStatus(startTime),
                                    compactionFinishedStatus(summary(startTime, finishTime, 10, 5)))));
        }

        @Test
        void shouldSendJobCommitRequestsForDifferentTablesToQueue() throws Exception {
            // Given
            setAsyncCommitNoBatching(table1, table2);
            Instant startTime1 = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime1 = Instant.parse("2024-02-22T13:50:02Z");
            Instant startTime2 = Instant.parse("2024-02-22T13:50:03Z");
            Instant finishTime2 = Instant.parse("2024-02-22T13:50:04Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"),   // Task start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime1, finishTime1,
                    Instant.parse("2024-02-22T13:50:03Z"), // Max alive time check
                    startTime2, finishTime2,
                    Instant.parse("2024-02-22T13:50:07Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:07Z")); // Task finish
            CompactionJob job1 = createJobOnQueue("job1", table1, store1);
            RowsProcessed job1Rows = new RowsProcessed(10L, 10L);
            CompactionJob job2 = createJobOnQueue("job2", table2, store2);
            RowsProcessed job2Rows = new RowsProcessed(20L, 20L);

            // When
            runTask(processJobs(
                    jobSucceeds(job1Rows),
                    jobSucceeds(job2Rows)),
                    supplier);

            // Then
            assertThat(consumedJobs).containsExactly(job1, job2);
            assertThat(jobsReturnedToQueue).isEmpty();
            assertThat(jobsOnQueue).isEmpty();
            assertThat(stateStoreCommitQueue).containsExactly(
                    commitRequestFor(job1, "test-job-run-1",
                            new JobRunSummary(job1Rows, startTime1, finishTime1)),
                    commitRequestFor(job2, "test-job-run-2",
                            new JobRunSummary(job2Rows, startTime2, finishTime2)));
            assertThat(jobTracker.streamAllJobs(table1.get(TABLE_ID))).containsExactly(
                    compactionJobCreated(job1, DEFAULT_CREATED_TIME,
                            jobRunOnTask(DEFAULT_TASK_ID,
                                    compactionStartedStatus(startTime1),
                                    compactionFinishedStatus(new JobRunSummary(job1Rows, startTime1, finishTime1)))));
            assertThat(jobTracker.streamAllJobs(table2.get(TABLE_ID))).containsExactly(
                    compactionJobCreated(job2, DEFAULT_CREATED_TIME,
                            jobRunOnTask(DEFAULT_TASK_ID,
                                    compactionStartedStatus(startTime2),
                                    compactionFinishedStatus(new JobRunSummary(job2Rows, startTime2, finishTime2)))));
        }

        @Test
        void shouldOnlySendJobCommitRequestsForTablesConfiguredForAsyncCommit() throws Exception {
            // Given
            setAsyncCommitNoBatching(table1);
            setSyncCommit(table2);
            Instant startTime1 = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime1 = Instant.parse("2024-02-22T13:50:02Z");
            Instant startTime2 = Instant.parse("2024-02-22T13:50:03Z");
            Instant finishTime2 = Instant.parse("2024-02-22T13:50:04Z");
            Instant commitTime2 = Instant.parse("2024-02-22T13:50:05Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"),   // Task start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime1, finishTime1,
                    Instant.parse("2024-02-22T13:50:03Z"), // Max alive time check
                    startTime2, finishTime2, commitTime2,
                    Instant.parse("2024-02-22T13:50:07Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:07Z")); // Task finish
            CompactionJob job1 = createJobOnQueue("job1", table1, store1);
            RowsProcessed job1Rows = new RowsProcessed(10L, 10L);
            CompactionJob job2 = createJobOnQueue("job2", table2, store2);
            RowsProcessed job2Rows = new RowsProcessed(20L, 20L);

            // When
            runTask(processJobs(
                    jobSucceeds(job1Rows),
                    jobSucceeds(job2Rows)),
                    supplier);

            // Then
            assertThat(consumedJobs).containsExactly(job1, job2);
            assertThat(jobsReturnedToQueue).isEmpty();
            assertThat(jobsOnQueue).isEmpty();
            assertThat(stateStoreCommitQueue).containsExactly(
                    commitRequestFor(job1, new JobRunSummary(job1Rows, startTime1, finishTime1)));
            assertThat(jobTracker.streamAllJobs(table1.get(TABLE_ID))).containsExactly(
                    compactionJobCreated(job1, DEFAULT_CREATED_TIME,
                            jobRunOnTask(DEFAULT_TASK_ID,
                                    compactionStartedStatus(startTime1),
                                    compactionFinishedStatus(new JobRunSummary(job1Rows, startTime1, finishTime1)))));
            assertThat(jobTracker.streamAllJobs(table2.get(TABLE_ID))).containsExactly(
                    compactionJobCreated(job2, DEFAULT_CREATED_TIME,
                            jobRunOnTask(DEFAULT_TASK_ID,
                                    compactionStartedStatus(startTime2),
                                    compactionFinishedStatus(new JobRunSummary(job2Rows, startTime2, finishTime2)),
                                    compactionCommittedStatus(commitTime2))));
        }

        @Test
        void shouldCorrelateAsynchronousCommitsAfterTwoRunsFinished() throws Exception {
            // Given
            setAsyncCommitNoBatching(tableProperties);
            Instant startTime1 = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime1 = Instant.parse("2024-02-22T13:50:02Z");
            Instant startTime2 = Instant.parse("2024-02-22T13:50:03Z");
            Instant finishTime2 = Instant.parse("2024-02-22T13:50:04Z");
            Instant commitTime = Instant.parse("2024-02-22T13:50:10Z");
            Instant commitFailTime = Instant.parse("2024-02-22T13:50:10Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime1, finishTime1,
                    Instant.parse("2024-02-22T13:50:03Z"), // Max alive time check
                    startTime2, finishTime2,
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:07Z")); // Finish
            Queue<String> jobRunIds = new LinkedList<>(List.of(
                    "test-job-run-1", "test-job-run-2"));
            CompactionJob job = createJob("test-job");
            send(job);
            send(job);

            // When a task runs
            RowsProcessed rowsProcessed = new RowsProcessed(10L, 10L);
            runTask("test-task", processJobs(
                    jobSucceeds(rowsProcessed),
                    jobSucceeds(rowsProcessed)),
                    jobRunIds::poll, supplier);
            // And the commits are saved to the job tracker
            jobTracker.jobCommitted(job.committedEventBuilder(commitTime)
                    .taskId("test-task").jobRunId("test-job-run-1").build());
            jobTracker.jobFailed(job.failedEventBuilder(commitFailTime)
                    .failureReasons(List.of("Could not commit same job twice"))
                    .taskId("test-task").jobRunId("test-job-run-2").build());

            // Then
            assertThat(jobTracker.streamAllJobs(DEFAULT_TABLE_ID)).containsExactly(
                    compactionJobCreated(job, DEFAULT_CREATED_TIME,
                            jobRunOnTask("test-task",
                                    compactionStartedStatus(startTime2),
                                    compactionFinishedStatus(new JobRunSummary(rowsProcessed, startTime2, finishTime2)),
                                    compactionFailedStatus(commitFailTime, List.of("Could not commit same job twice"))),
                            jobRunOnTask("test-task",
                                    compactionStartedStatus(startTime1),
                                    compactionFinishedStatus(new JobRunSummary(rowsProcessed, startTime1, finishTime1)),
                                    compactionCommittedStatus(commitTime))));
        }
    }

    @Nested
    @DisplayName("Send commits to the commit batcher queue")
    class AsynchronousByBatcherQueue {

        @Test
        void shouldSendJobCommitRequestToBatcher() throws Exception {
            // Given
            setAsyncCommitWithBatching(tableProperties);

            Instant startTime = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime = Instant.parse("2024-02-22T13:50:02Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"),   // Task start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime, finishTime,
                    Instant.parse("2024-02-22T13:50:05Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:05Z")); // Task finish
            CompactionJob job1 = createJobOnQueue("job1");
            RowsProcessed job1Summary = new RowsProcessed(10L, 5L);

            // When
            runTask(processJobs(jobSucceeds(job1Summary)), supplier);

            // Then
            assertThat(consumedJobs).containsExactly(job1);
            assertThat(batcherCommitQueue).containsExactly(new CompactionCommitMessage(DEFAULT_TABLE_ID,
                    ReplaceFileReferencesRequest.builder()
                            .jobId("job1")
                            .taskId(DEFAULT_TASK_ID)
                            .jobRunId("test-job-run-1")
                            .inputFiles(job1.getInputFiles())
                            .newReference(FileReference.builder()
                                    .filename(job1.getOutputFile())
                                    .partitionId("root")
                                    .numberOfRows(5L)
                                    .countApproximate(false)
                                    .onlyContainsDataForThisPartition(true)
                                    .build())
                            .build()));
            assertThat(jobTracker.streamAllJobs(DEFAULT_TABLE_ID)).containsExactly(
                    compactionJobCreated(job1, DEFAULT_CREATED_TIME,
                            jobRunOnTask(DEFAULT_TASK_ID,
                                    compactionStartedStatus(startTime),
                                    compactionFinishedStatus(summary(startTime, finishTime, 10, 5)))));
        }
    }

    @Nested
    @DisplayName("Update state store")
    class SynchronousStateStoreUpdate {
        @BeforeEach
        void setup() {
            tableProperties.set(COMPACTION_JOB_COMMIT_ASYNC, "false");
            table1.set(COMPACTION_JOB_COMMIT_ASYNC, "false");
            table2.set(COMPACTION_JOB_COMMIT_ASYNC, "false");
        }

        @Test
        void shouldCommitCompactionJobsOnDifferentTables() throws Exception {
            // Given
            Instant startTime1 = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime1 = Instant.parse("2024-02-22T13:50:02Z");
            Instant commitTime1 = Instant.parse("2024-02-22T13:50:03Z");
            Instant startTime2 = Instant.parse("2024-02-22T13:50:04Z");
            Instant finishTime2 = Instant.parse("2024-02-22T13:50:05Z");
            Instant commitTime2 = Instant.parse("2024-02-22T13:50:06Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime1, finishTime1, commitTime1,
                    Instant.parse("2024-02-22T13:50:04Z"), // Max alive time check
                    startTime2, finishTime2, commitTime2,
                    Instant.parse("2024-02-22T13:50:07Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:07Z")); // Finish
            CompactionJob job1 = createJobOnQueue("job1", table1, store1);
            CompactionJob job2 = createJobOnQueue("job2", table2, store2);
            store1.fixFileUpdateTime(finishTime1);
            store2.fixFileUpdateTime(finishTime2);

            // When
            RowsProcessed rowsProcessed = new RowsProcessed(10L, 10L);
            runTask("test-task", processJobs(
                    jobSucceeds(rowsProcessed),
                    jobSucceeds(rowsProcessed)),
                    supplier);

            // Then
            assertThat(jobTracker.streamAllJobs(table1.get(TABLE_ID))).containsExactly(
                    compactionJobCreated(job1, DEFAULT_CREATED_TIME,
                            jobRunOnTask("test-task",
                                    compactionStartedStatus(startTime1),
                                    compactionFinishedStatus(new JobRunSummary(rowsProcessed, startTime1, finishTime1)),
                                    compactionCommittedStatus(commitTime1))));
            assertThat(jobTracker.streamAllJobs(table2.get(TABLE_ID))).containsExactly(
                    compactionJobCreated(job2, DEFAULT_CREATED_TIME,
                            jobRunOnTask("test-task",
                                    compactionStartedStatus(startTime2),
                                    compactionFinishedStatus(new JobRunSummary(rowsProcessed, startTime2, finishTime2)),
                                    compactionCommittedStatus(commitTime2))));
            assertThat(store1.getFileReferences()).containsExactly(
                    FileReferenceFactory.fromUpdatedAt(store1, finishTime1)
                            .rootFile(job1.getOutputFile(), 10));
            assertThat(store2.getFileReferences()).containsExactly(
                    FileReferenceFactory.fromUpdatedAt(store2, finishTime2)
                            .rootFile(job2.getOutputFile(), 10));
        }

        @Test
        void shouldCommitCompactionJobOnPartitionThatIsNotALeaf() throws Exception {
            // Given the root partition has been split, so it is not a leaf
            PartitionsBuilder partitions = new PartitionsBuilder(schema)
                    .rootFirst("root")
                    .splitToNewChildren("root", "L", "R", 50L);
            partitions.applySplit(stateStore, "root");
            // And a job is on the root partition
            Instant startTime = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime = Instant.parse("2024-02-22T13:50:02Z");
            Instant commitTime = Instant.parse("2024-02-22T13:50:03Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime, finishTime, commitTime,
                    Instant.parse("2024-02-22T13:50:04Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:04Z")); // Finish
            CompactionJob job = createJobOnQueue("job1");
            stateStore.fixFileUpdateTime(finishTime);

            // When
            RowsProcessed rowsProcessed = new RowsProcessed(10L, 10L);
            runTask("test-task", processJobs(jobSucceeds(rowsProcessed)), supplier);

            // Then the output file is committed on the root partition
            assertThat(stateStore.getPartition("root").isLeafPartition()).isFalse();
            assertThat(jobTracker.streamAllJobs(tableProperties.get(TABLE_ID))).containsExactly(
                    compactionJobCreated(job, DEFAULT_CREATED_TIME,
                            jobRunOnTask("test-task",
                                    compactionStartedStatus(startTime),
                                    compactionFinishedStatus(new JobRunSummary(rowsProcessed, startTime, finishTime)),
                                    compactionCommittedStatus(commitTime))));
            assertThat(stateStore.getFileReferences()).containsExactly(
                    FileReferenceFactory.fromUpdatedAt(stateStore, finishTime)
                            .rootFile(job.getOutputFile(), 10));
        }

        @Test
        void shouldFailWhenFileDeletedDuringJob() throws Exception {
            // Given
            Instant startTime = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime = Instant.parse("2024-02-22T13:50:02Z");
            Instant failTime = Instant.parse("2024-02-22T13:50:03Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime, finishTime, failTime,
                    Instant.parse("2024-02-22T13:50:04Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:04Z")); // Finish
            CompactionJob job = createJob("test-job");
            send(job);

            // When
            runTask("test-task", processJobs(jobSucceeds().withAction(() -> {
                update(stateStore).clearFileData();
            })), supplier);

            // Then
            assertThat(stateStore.getFileReferences()).isEmpty();
            assertThat(consumedJobs).containsExactly(job);
            assertThat(jobsReturnedToQueue).isEmpty();
            assertThat(jobTracker.streamAllJobs(tableProperties.get(TABLE_ID))).containsExactly(
                    compactionJobCreated(job, DEFAULT_CREATED_TIME,
                            failedCompactionRun("test-task", startTime, finishTime, failTime, List.of(
                                    "1 replace file reference requests failed to update the state store",
                                    "File not found: " + job.getInputFiles().get(0)))));
        }

        @Test
        void shouldFailWhenFileAssignedToAnotherJob() throws Exception {
            // Given
            instanceProperties.set(COMPACTION_TASK_WAIT_FOR_INPUT_FILE_ASSIGNMENT, "false");
            Instant startTime = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime = Instant.parse("2024-02-22T13:50:02Z");
            Instant failTime = Instant.parse("2024-02-22T13:50:03Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime, finishTime, failTime,
                    Instant.parse("2024-02-22T13:50:04Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:04Z")); // Finish
            CompactionJob job = createJobOnQueueNotAssignedToFiles("test-job");
            update(stateStore).assignJobIds(List.of(assignJobOnPartitionToFiles("other-job", job.getPartitionId(), job.getInputFiles())));

            // When
            runTask("test-task", processJobs(jobSucceeds()), supplier);

            // Then
            assertThat(consumedJobs).containsExactly(job);
            assertThat(jobsReturnedToQueue).isEmpty();
            assertThat(jobTracker.streamAllJobs(tableProperties.get(TABLE_ID))).containsExactly(
                    compactionJobCreated(job, DEFAULT_CREATED_TIME,
                            failedCompactionRun("test-task", startTime, finishTime, failTime, List.of(
                                    "1 replace file reference requests failed to update the state store",
                                    "Reference to file is not assigned to job test-job, in partition root, filename " + job.getInputFiles().get(0)))));
        }

        @Test
        void shouldDiscardJobWithoutCountingFailureWhenAlreadyCommitted() throws Exception {
            // Given
            instanceProperties.setNumber(COMPACTION_TASK_MAX_CONSECUTIVE_FAILURES, 1);
            Instant startTime1 = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime1 = Instant.parse("2024-02-22T13:50:02Z");
            Instant commitTime1 = Instant.parse("2024-02-22T13:50:03Z");
            Instant startTime2 = Instant.parse("2024-02-22T13:50:04Z");
            Instant finishTime2 = Instant.parse("2024-02-22T13:50:05Z");
            Instant failTime2 = Instant.parse("2024-02-22T13:50:06Z");
            Instant startTime3 = Instant.parse("2024-02-22T13:50:07Z");
            Instant finishTime3 = Instant.parse("2024-02-22T13:50:08Z");
            Instant commitTime3 = Instant.parse("2024-02-22T13:50:09Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime1, finishTime1, commitTime1,
                    Instant.parse("2024-02-22T13:50:04Z"), // Max alive time check
                    startTime2, finishTime2, failTime2,
                    Instant.parse("2024-02-22T13:50:07Z"), // Max alive time check
                    startTime3, finishTime3, commitTime3,
                    Instant.parse("2024-02-22T13:50:10Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:10Z")); // Finish
            CompactionJob job = createJob("test-job");
            send(job);
            send(job);
            CompactionJob otherJob = createJobOnQueue("other-job");

            // When
            RowsProcessed rowsProcessed = new RowsProcessed(10L, 10L);
            runTask("test-task", processJobs(
                    jobSucceeds(rowsProcessed),
                    jobSucceeds(rowsProcessed),
                    jobSucceeds(rowsProcessed)),
                    supplier);

            // Then the duplicate is deleted from the queue, and the task continues without counting it as a failure
            assertThat(consumedJobs).containsExactly(job, job, otherJob);
            assertThat(jobsReturnedToQueue).isEmpty();
            assertThat(jobsOnQueue).isEmpty();
            assertThat(jobTracker.getJob("test-job")).contains(
                    compactionJobCreated(job, DEFAULT_CREATED_TIME,
                            failedCompactionRun("test-task", startTime2, finishTime2, failTime2, List.of(
                                    "1 replace file reference requests failed to update the state store",
                                    "File reference not found in partition root, filename " + job.getInputFiles().get(0))),
                            jobRunOnTask("test-task",
                                    compactionStartedStatus(startTime1),
                                    compactionFinishedStatus(new JobRunSummary(rowsProcessed, startTime1, finishTime1)),
                                    compactionCommittedStatus(commitTime1))));
        }

        @Test
        void shouldDiscardJobWhenOutputFileAlreadyExists() throws Exception {
            // Given
            Instant startTime = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime = Instant.parse("2024-02-22T13:50:02Z");
            Instant failTime = Instant.parse("2024-02-22T13:50:03Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime, finishTime, failTime,
                    Instant.parse("2024-02-22T13:50:04Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:04Z")); // Finish
            CompactionJob job = createJobOnQueue("test-job");
            update(stateStore).addFile(factory.rootFile(job.getOutputFile(), 10L));

            // When
            runTask("test-task", processJobs(jobSucceeds()), supplier);

            // Then
            assertThat(consumedJobs).containsExactly(job);
            assertThat(jobsReturnedToQueue).isEmpty();
            assertThat(jobTracker.streamAllJobs(tableProperties.get(TABLE_ID))).containsExactly(
                    compactionJobCreated(job, DEFAULT_CREATED_TIME,
                            failedCompactionRun("test-task", startTime, finishTime, failTime, List.of(
                                    "1 replace file reference requests failed to update the state store",
                                    "File already exists: " + job.getOutputFile()))));
        }

        @Test
        void shouldNotRecordJobTrackerUpdateDetailsInTransactionLogForSynchronousCommit() throws Exception {
            // Given
            Instant startTime = Instant.parse("2024-02-22T13:50:01Z");
            Instant finishTime = Instant.parse("2024-02-22T13:50:02Z");
            Instant failTime = Instant.parse("2024-02-22T13:50:03Z");
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    startTime, finishTime, failTime,
                    Instant.parse("2024-02-22T13:50:04Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:04Z")); // Finish
            CompactionJob job = createJob("test-job");
            send(job);

            // When
            RowsProcessed rowsProcessed = new RowsProcessed(10L, 10L);
            runTask("test-task", processJobs(
                    jobSucceeds(rowsProcessed)),
                    supplier);

            // Then
            assertThat(transactionLogs.getLastFilesTransaction(tableProperties))
                    .isEqualTo(new ReplaceFileReferencesTransaction(List.of(
                            replaceJobFileReferences("test-job", job.getInputFiles(), job.createOutputFileReference(10)))));
        }
    }

    @Nested
    @DisplayName("Update trackers")
    class UpdateTrackers {
        @BeforeEach
        void setup() {
            tableProperties.set(COMPACTION_JOB_COMMIT_ASYNC, "false");
        }

        @Test
        void shouldSaveTaskAndJobWhenOneJobSucceeds() throws Exception {
            // Given
            Instant taskStartTime = Instant.parse("2024-02-22T13:50:00Z");
            Instant jobStartTime = Instant.parse("2024-02-22T13:50:01Z");
            Instant jobFinishTime = Instant.parse("2024-02-22T13:50:02Z");
            Instant jobCommitTime = Instant.parse("2024-02-22T13:50:03Z");
            Instant taskFinishTime = Instant.parse("2024-02-22T13:50:05Z");
            TestInstantSupplier supplier = supplyTimes(
                    taskStartTime,
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    jobStartTime, jobFinishTime, jobCommitTime,
                    Instant.parse("2024-02-22T13:50:05Z"), // Max alive time check
                    taskFinishTime);
            CompactionJob job = createJobOnQueue("job1");

            // When
            RowsProcessed rowsProcessed = new RowsProcessed(10L, 10L);
            runTask("test-task-1", processJobs(
                    jobSucceeds(rowsProcessed)),
                    supplier);

            // Then
            JobRunSummary jobSummary = new JobRunSummary(rowsProcessed,
                    jobStartTime, jobFinishTime);
            assertThat(taskTracker.getAllTasks()).containsExactly(
                    finishedCompactionTask("test-task-1", taskStartTime, taskFinishTime, jobSummary));
            assertThat(jobTracker.streamAllJobs(DEFAULT_TABLE_ID)).containsExactly(
                    compactionJobCreated(job, DEFAULT_CREATED_TIME,
                            finishedCompactionRun("test-task-1", jobSummary, jobCommitTime)));
        }

        @Test
        void shouldSaveTaskAndJobsWhenMultipleJobsSucceed() throws Exception {
            // Given
            Instant taskStartTime = Instant.parse("2024-02-22T13:50:00Z");
            Instant job1StartTime = Instant.parse("2024-02-22T13:50:01Z");
            Instant job1FinishTime = Instant.parse("2024-02-22T13:50:02Z");
            Instant job1CommitTime = Instant.parse("2024-02-22T13:50:03Z");
            Instant job2StartTime = Instant.parse("2024-02-22T13:50:04Z");
            Instant job2FinishTime = Instant.parse("2024-02-22T13:50:05Z");
            Instant job2CommitTime = Instant.parse("2024-02-22T13:50:06Z");
            Instant taskFinishTime = Instant.parse("2024-02-22T13:50:07Z");
            TestInstantSupplier supplier = supplyTimes(
                    taskStartTime,
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    job1StartTime, job1FinishTime, job1CommitTime,
                    Instant.parse("2024-02-22T13:50:04Z"), // Max alive time check
                    job2StartTime, job2FinishTime, job2CommitTime,
                    Instant.parse("2024-02-22T13:50:07Z"), // Max alive time check
                    taskFinishTime);
            CompactionJob job1 = createJobOnQueue("job1");
            CompactionJob job2 = createJobOnQueue("job2");

            // When
            RowsProcessed job1RowsProcessed = new RowsProcessed(10L, 10L);
            RowsProcessed job2RowsProcessed = new RowsProcessed(5L, 5L);
            runTask("test-task-1", processJobs(
                    jobSucceeds(job1RowsProcessed),
                    jobSucceeds(job2RowsProcessed)),
                    supplier);

            // Then
            JobRunSummary job1Summary = new JobRunSummary(job1RowsProcessed,
                    job1StartTime, job1FinishTime);
            JobRunSummary job2Summary = new JobRunSummary(job2RowsProcessed,
                    job2StartTime, job2FinishTime);
            assertThat(taskTracker.getAllTasks()).containsExactly(
                    finishedCompactionTask("test-task-1", taskStartTime, taskFinishTime, job1Summary, job2Summary));
            assertThat(jobTracker.streamAllJobs(DEFAULT_TABLE_ID)).containsExactlyInAnyOrder(
                    compactionJobCreated(job1, DEFAULT_CREATED_TIME,
                            finishedCompactionRun("test-task-1", job1Summary, job1CommitTime)),
                    compactionJobCreated(job2, DEFAULT_CREATED_TIME,
                            finishedCompactionRun("test-task-1", job2Summary, job2CommitTime)));
        }

        @Test
        void shouldSaveTaskAndJobWhenOneJobFails() throws Exception {
            // Given
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:01Z"), // Job start
                    Instant.parse("2024-02-22T13:50:05Z"), // Job failed
                    Instant.parse("2024-02-22T13:50:06Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:06Z")); // Task finish
            CompactionJob job = createJobOnQueue("job1");
            RuntimeException root = new RuntimeException("Root failure");
            RuntimeException cause = new RuntimeException("Details of cause", root);
            RuntimeException failure = new RuntimeException("Something went wrong", cause);

            // When
            runTask("test-task-1", processJobs(jobFails(failure)), supplier);

            // Then
            assertThat(taskTracker.getAllTasks()).containsExactly(
                    finishedCompactionTask("test-task-1",
                            Instant.parse("2024-02-22T13:50:00Z"),
                            Instant.parse("2024-02-22T13:50:06Z")));
            assertThat(jobTracker.streamAllJobs(DEFAULT_TABLE_ID)).containsExactly(
                    compactionJobCreated(job, DEFAULT_CREATED_TIME,
                            failedCompactionRun("test-task-1",
                                    new JobRunTime(
                                            Instant.parse("2024-02-22T13:50:01Z"),
                                            Instant.parse("2024-02-22T13:50:05Z")),
                                    List.of("Something went wrong", "Details of cause", "Root failure"))));
        }

        @Test
        void shouldSaveTaskWhenNoJobsFound() throws Exception {
            // Given
            TestInstantSupplier supplier = supplyTimes(
                    Instant.parse("2024-02-22T13:50:00Z"), // Start
                    Instant.parse("2024-02-22T13:50:00Z"), // Max alive time check
                    Instant.parse("2024-02-22T13:50:05Z")); // Finish

            // When
            runTask("test-task-1", processNoJobs(), supplier);

            // Then
            assertThat(taskTracker.getAllTasks()).containsExactly(
                    finishedCompactionTask("test-task-1",
                            Instant.parse("2024-02-22T13:50:00Z"),
                            Instant.parse("2024-02-22T13:50:05Z")));
            assertThat(jobTracker.streamAllJobs(DEFAULT_TABLE_ID)).isEmpty();
        }

        private CompactionTaskFinishedStatus.Builder withJobSummaries(JobRunSummary... summaries) {
            CompactionTaskFinishedStatus.Builder taskFinishedBuilder = CompactionTaskFinishedStatus.builder();
            Stream.of(summaries).forEach(taskFinishedBuilder::addJobSummary);
            return taskFinishedBuilder;
        }

        private CompactionTaskStatus finishedCompactionTask(String taskId, Instant startTime, Instant finishTime, JobRunSummary... summaries) {
            return CompactionTaskStatus.builder()
                    .startTime(startTime)
                    .taskId(taskId)
                    .finished(finishTime, withJobSummaries(summaries))
                    .build();
        }
    }
}
