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

package sleeper.systemtest.dsl.ingest;

import io.qameta.allure.Step;

import sleeper.core.util.PollWithRetries;
import sleeper.ingest.batcher.core.IngestBatcherTrackedFile;
import sleeper.systemtest.dsl.SystemTestContext;
import sleeper.systemtest.dsl.SystemTestDrivers;
import sleeper.systemtest.dsl.instance.SystemTestInstanceContext;
import sleeper.systemtest.dsl.sourcedata.IngestSourceFilesContext;
import sleeper.systemtest.dsl.util.PollWithRetriesDriver;
import sleeper.systemtest.dsl.util.WaitForJobs;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static java.util.function.Predicate.not;
import static java.util.stream.Collectors.toUnmodifiableSet;
import static sleeper.core.properties.table.TableProperty.TABLE_ID;

public class IngestBatcherDsl {
    private final SentIngestJobsContext sentJobs;
    private final SystemTestInstanceContext instance;
    private final IngestSourceFilesContext sourceFiles;
    private final IngestBatcherDriver driver;
    private final IngestTasksDriver tasksDriver;
    private final WaitForJobs waitForIngest;
    private final WaitForJobs waitForBulkImport;
    private final PollWithRetriesDriver pollDriver;

    public IngestBatcherDsl(SystemTestContext context, SystemTestDrivers drivers) {
        sentJobs = context.sentIngestJobs();
        instance = context.instance();
        sourceFiles = context.sourceFiles();
        driver = drivers.ingestBatcher(context);
        tasksDriver = drivers.ingestTasks(context);
        waitForIngest = drivers.waitForIngest(context);
        waitForBulkImport = drivers.waitForBulkImport(context);
        pollDriver = drivers.pollWithRetries();
    }

    @Step("Send files to the ingest batcher, expecting {expectedJobs} job(s): {filenames}")
    public IngestBatcherDsl sendSourceFilesExpectingJobs(int expectedJobs, String... filenames) {
        Set<String> jobIdsBefore = jobIdsInStore().collect(toUnmodifiableSet());
        driver.sendFiles(sourceFiles.lastFolderWrittenTo().getIngestJobFilesInBucket(Stream.of(filenames)));
        try {
            List<String> newJobIds = pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(5), Duration.ofMinutes(2))
                    .queryUntil("expected jobs are found",
                            () -> jobIdsInStore().filter(not(jobIdsBefore::contains)).toList(),
                            ids -> ids.size() >= expectedJobs);
            if (newJobIds.size() > expectedJobs) {
                throw new IllegalStateException("More jobs were created than expected, found " + newJobIds.size() + ", expected " + expectedJobs);
            }
            sentJobs.addSentJobs(newJobIds);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        return this;
    }

    @Step("Wait for an ingest task to start one of the jobs from the ingest batcher")
    public IngestBatcherDsl waitForStandardIngestTask() {
        tasksDriver.waitForTasksForCurrentInstance().waitUntilOneTaskStartedAJob(sentJobs.getJobIds(), pollDriver);
        return this;
    }

    @Step("Wait for ingest jobs from the ingest batcher to finish")
    public IngestBatcherDsl waitForIngestJobs() {
        waitForIngest.waitForJobs(sentJobs.getJobIds());
        return this;
    }

    @Step("Wait for bulk import jobs from the ingest batcher to finish")
    public IngestBatcherDsl waitForBulkImportJobs(PollWithRetries pollWithRetries) {
        waitForBulkImport.waitForJobs(sentJobs.getJobIds(), pollWithRetries);
        return this;
    }

    private Stream<String> jobIdsInStore() {
        Set<String> tableIds = instance.streamTableProperties().map(table -> table.get(TABLE_ID)).collect(toUnmodifiableSet());
        return driver.batcherStore().getAllFilesNewestFirst().stream()
                .filter(request -> tableIds.contains(request.getTableId()))
                .filter(request -> request.getJobId() != null)
                .map(IngestBatcherTrackedFile::getJobId)
                .distinct();
    }
}
