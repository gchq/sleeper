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

package sleeper.systemtest.dsl.compaction;

import io.qameta.allure.Step;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.compaction.core.job.CompactionJob;
import sleeper.compaction.core.job.CompactionJobFactory;
import sleeper.compaction.core.job.dispatch.CompactionJobDispatchRequest;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.statestore.FileReference;
import sleeper.core.util.PollWithRetries;
import sleeper.systemtest.dsl.CompositeStep;
import sleeper.systemtest.dsl.SystemTestContext;
import sleeper.systemtest.dsl.SystemTestDrivers;
import sleeper.systemtest.dsl.instance.SystemTestInstanceContext;
import sleeper.systemtest.dsl.sourcedata.IngestSourceFilesContext;
import sleeper.systemtest.dsl.util.DataFileDuplications;
import sleeper.systemtest.dsl.util.PollWithRetriesDriver;
import sleeper.systemtest.dsl.util.StreamUtils;
import sleeper.systemtest.dsl.util.WaitForJobs;
import sleeper.systemtest.dsl.util.WaitForJobsStatus;
import sleeper.systemtest.dsl.util.WaitForTasks;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static sleeper.core.properties.table.TableProperty.TABLE_ID;
import static sleeper.core.properties.table.TableProperty.TABLE_ONLINE;

public class CompactionDsl {
    public static final Logger LOGGER = LoggerFactory.getLogger(CompactionDsl.class);

    private final SystemTestInstanceContext instance;
    private final IngestSourceFilesContext sourceFiles;
    private final CompactionDriver driver;
    private final CompactionDriver baseDriver;
    private final PollWithRetriesDriver pollDriver;
    private final WaitForCompactionJobCreation waitForJobCreation;
    private final WaitForJobs waitForJobs;
    private List<String> lastJobIds;
    private List<String> lastBatchKeys;

    public CompactionDsl(SystemTestContext context, SystemTestDrivers baseDrivers) {
        this.instance = context.instance();
        this.sourceFiles = context.sourceFiles();
        SystemTestDrivers drivers = instance.adminRoleDrivers();
        driver = drivers.compaction(context);
        pollDriver = drivers.pollWithRetries();
        waitForJobCreation = new WaitForCompactionJobCreation(instance, driver);
        waitForJobs = drivers.waitForCompaction(context);
        // Use base driver to drain compaction queue as admin role does not have permission to do this
        baseDriver = baseDrivers.compaction(context);
    }

    public CompactionDsl createJobs(int expectedJobs) {
        return createJobs(expectedJobs,
                PollWithRetries.intervalAndPollingTimeout(Duration.ofSeconds(1), Duration.ofMinutes(1)));
    }

    @Step("Create {expectedJobs} compaction job(s)")
    public CompactionDsl createJobs(int expectedJobs, PollWithRetries poll) {
        lastJobIds = waitForJobCreation.createJobsGetIds(expectedJobs, pollDriver.poll(poll),
                () -> driver.triggerCreateJobs(instance.streamTableProperties().map(TableProperties::getStatus)));
        return this;
    }

    @Step("Create {expectedJobs} compaction job(s) for the given tables")
    public CompactionDsl createJobsForTablesByDescriptor(int expectedJobs, Stream<String> tableDescriptors) {
        PollWithRetries poll = PollWithRetries.intervalAndPollingTimeout(Duration.ofSeconds(1), Duration.ofMinutes(1));
        lastJobIds = waitForJobCreation.createJobsGetIds(expectedJobs, pollDriver.poll(poll),
                () -> driver.triggerCreateJobs(instance.streamTableStatusByDescriptors(tableDescriptors)));
        return this;
    }

    @CompositeStep
    @Step("Put tables online until {expectedJobs} compaction job(s) are created, then take them offline")
    public CompactionDsl putCurrentTablesOnlineUntilJobsAreCreated(int expectedJobs) {
        putCurrentTablesOnlineWaitForJobCreation(expectedJobs);
        takeTableOffline();
        return this;
    }

    public CompactionDsl putCurrentTablesOnlineWaitForJobCreation(int expectedJobs) {
        return putCurrentTablesOnlineWaitForJobCreation(expectedJobs,
                PollWithRetries.intervalAndPollingTimeout(Duration.ofSeconds(15), Duration.ofMinutes(2)));
    }

    @Step("Put tables online and wait for {expectedJobs} compaction job(s) to be created")
    public CompactionDsl putCurrentTablesOnlineWaitForJobCreation(int expectedJobs, PollWithRetries poll) {
        lastJobIds = waitForJobCreation.createJobsGetIds(expectedJobs, pollDriver.poll(poll),
                () -> instance.updateTableProperties(Map.of(TABLE_ONLINE, "true")));
        return this;
    }

    @Step("Put tables online and wait for at least {expectedJobs} compaction job(s) to be created")
    public CompactionDsl putCurrentTablesOnlineWaitForMinJobCreation(int expectedJobs, PollWithRetries poll) {
        lastJobIds = waitForJobCreation.createMinJobsGetIds(expectedJobs, pollDriver.poll(poll),
                () -> instance.updateTableProperties(Map.of(TABLE_ONLINE, "true")));
        return this;
    }

    @Step("Force creation of {expectedJobs} compaction job(s)")
    public CompactionDsl forceCreateJobs(int expectedJobs) {
        lastJobIds = waitForJobCreation.createJobsGetIds(expectedJobs,
                pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(1), Duration.ofMinutes(1)),
                driver::forceCreateJobs);
        return this;
    }

    @CompositeStep
    @Step("Split files into child partitions with {expectedJobs} compaction job(s)")
    public CompactionDsl splitFilesAndRunJobs(int expectedJobs) {
        forceCreateJobs(expectedJobs).waitForTasks(1).waitForJobsToFinishThenCommit(
                pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(5), Duration.ofMinutes(30)),
                pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(5), Duration.ofMinutes(5)));
        return this;
    }

    @Step("Create separate compaction jobs for original and duplicate files")
    public CompactionDsl createSeparateCompactionsForOriginalAndDuplicates(DataFileDuplications duplications) {
        CompactionJobFactory factory = new CompactionJobFactory(instance.getInstanceProperties(), instance.getTableProperties());
        List<CompactionJob> jobs = duplications.createSeparateCompactionsForOriginalAndDuplicates(factory);
        lastJobIds = waitForJobCreation.createJobsGetIds(jobs.size(),
                pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(1), Duration.ofMinutes(1)),
                () -> driver.createJobBatches(jobs));
        return this;
    }

    public CompactionDsl waitForTasks(int expectedTasks) {
        return waitForTasks(expectedTasks, pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(10), Duration.ofMinutes(6)));
    }

    @Step("Wait for {expectedTasks} compaction task(s) to start")
    public CompactionDsl waitForTasks(int expectedTasks, PollWithRetries poll) {
        new WaitForTasks(driver.getJobTracker())
                .waitUntilNumTasksStartedAJob(expectedTasks, lastJobIds, pollDriver.poll(poll));
        return this;
    }

    @Step("Wait for compaction jobs to finish")
    public CompactionDsl waitForJobs() {
        waitForJobs.waitForJobs(lastJobIds);
        return this;
    }

    @Step("Get status of all compaction jobs")
    public WaitForJobsStatus getAllJobsStatus() {
        return waitForJobs.getAllJobsStatus();
    }

    @Step("Wait for compaction jobs to finish, with custom polling")
    public CompactionDsl waitForJobs(PollWithRetries poll) {
        waitForJobs.waitForJobs(lastJobIds, poll);
        return this;
    }

    @Step("Wait for compaction jobs to finish, then commit")
    public CompactionDsl waitForJobsToFinishThenCommit(
            PollWithRetries pollUntilFinished, PollWithRetries pollUntilCommitted) {
        waitForJobs.waitForJobsAllowingRetries(lastJobIds, pollUntilFinished, pollUntilCommitted);
        return this;
    }

    @Step("Wait for compaction jobs to commit")
    public CompactionDsl waitForJobsToCommit() {
        waitForJobs.waitForJobsToCommit(lastJobIds);
        return this;
    }

    @Step("Wait for compaction jobs to commit, with custom polling")
    public CompactionDsl waitForJobsToCommit(PollWithRetries poll) {
        waitForJobs.waitForJobsToCommit(lastJobIds, poll);
        return this;
    }

    @Step("Wait for all compaction jobs to commit")
    public CompactionDsl waitForAllJobsToCommit(PollWithRetries poll) {
        waitForJobs.waitForAllJobsToCommit(poll);
        return this;
    }

    @Step("Drain {expectedJobs} compaction job(s) from the queue")
    public FoundCompactionJobs drainJobsQueueForWholeInstance(int expectedJobs) {
        return FoundCompactionJobs.from(sourceFiles, baseDriver.drainJobsQueueForWholeInstance(expectedJobs));
    }

    @Step("Scale compaction to zero")
    public void scaleToZero() {
        driver.scaleToZero();
    }

    @Step("Send fake compaction commits")
    public CompactionDsl sendFakeCommits(StreamFakeCompactions compactions) {
        baseDriver.sendCompactionCommits(
                compactions.streamCommitMessages(instance.getTableProperties().get(TABLE_ID))
                        .map(CompactionCommitMessageWrapper::from));
        lastJobIds = compactions.listJobIds();
        return this;
    }

    @Step("Send fake compaction commits interleaved with invalid messages")
    public CompactionDsl sendFakeCommitsInterleavedWithInvalid(StreamFakeCompactions compactions, List<String> invalidMessages) {
        baseDriver.sendCompactionCommits(StreamUtils.interleave(
                compactions.streamCommitMessages(instance.getTableProperties().get(TABLE_ID))
                        .map(CompactionCommitMessageWrapper::from),
                invalidMessages.stream().map(CompactionCommitMessageWrapper::fake)));
        lastJobIds = compactions.listJobIds();
        return this;
    }

    @Step("Send a compaction batch with job {jobId}")
    public CompactionDsl sendSingleCompactionBatch(String jobId, List<FileReference> inputFiles) {
        CompactionJobFactory jobFactory = new CompactionJobFactory(instance.getInstanceProperties(), instance.getTableProperties());
        CompactionJob job = jobFactory.createCompactionJob(jobId, inputFiles, inputFiles.get(0).getPartitionId());
        lastBatchKeys = List.of(baseDriver.sendCompactionBatchGetKey(List.of(job)));
        return this;
    }

    @Step("Wait for the compaction batch to reach the dead letter queue")
    public CompactionDsl waitForCompactionBatchOnDeadLetterQueue() throws Exception {
        Set<String> remainingBatchKeys = new HashSet<>(lastBatchKeys);
        pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(1), Duration.ofSeconds(30))
                .pollUntil("batches are found on the dead letter queue", () -> {
                    List<CompactionJobDispatchRequest> batches = baseDriver.drainPendingDeadLetterQueueForWholeInstance();
                    LOGGER.info("Found compaction batches on dead letter queue: {}", batches);
                    batches.stream().map(CompactionJobDispatchRequest::getBatchKey).forEach(remainingBatchKeys::remove);
                    return remainingBatchKeys.isEmpty();
                });
        return this;
    }

    @Step("Wait for {expectedFileReferences} file reference(s) after compaction")
    public CompactionDsl waitForTotalFileReferences(int expectedFileReferences, PollWithRetries poll) {
        try {
            poll.pollUntil("file references are compacted", () -> {
                List<FileReference> fileReferences = loadFileReferences();
                LOGGER.info("Found {} file references, waiting for expected {}", fileReferences.size(), expectedFileReferences);
                if (fileReferences.size() < expectedFileReferences) {
                    throw new RuntimeException("Was waiting for " + expectedFileReferences + " file references, undershot and found " + fileReferences.size());
                }
                return fileReferences.size() == expectedFileReferences;
            });
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        return this;
    }

    private List<FileReference> loadFileReferences() {
        return instance.getStateStore().getFileReferences();
    }

    @Step("Take table offline")
    private void takeTableOffline() {
        instance.updateTableProperties(Map.of(TABLE_ONLINE, "false"));
    }
}
