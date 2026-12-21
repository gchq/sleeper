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

package sleeper.systemtest.dsl.sourcedata;

import io.qameta.allure.Step;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.core.properties.instance.CdkDefinedInstanceProperty;
import sleeper.core.statestore.FileReference;
import sleeper.core.util.PollWithRetries;
import sleeper.systemtest.configuration.SystemTestDataGenerationJob;
import sleeper.systemtest.dsl.SystemTestContext;
import sleeper.systemtest.dsl.SystemTestDrivers;
import sleeper.systemtest.dsl.ingest.IngestByQueue;
import sleeper.systemtest.dsl.ingest.IngestTasksDriver;
import sleeper.systemtest.dsl.ingest.SentIngestJobsContext;
import sleeper.systemtest.dsl.instance.DeployedSystemTestResources;
import sleeper.systemtest.dsl.instance.SystemTestInstanceContext;
import sleeper.systemtest.dsl.util.PollWithRetriesDriver;
import sleeper.systemtest.dsl.util.WaitForJobs;

import java.time.Duration;
import java.util.List;
import java.util.function.Consumer;

import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.CONFIG_BUCKET;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.INGEST_BY_QUEUE_ROLE_ARN;

public class DataGenerationClusterDsl {
    public static final Logger LOGGER = LoggerFactory.getLogger(DataGenerationClusterDsl.class);

    private final DeployedSystemTestResources context;
    private final SystemTestInstanceContext instance;
    private final DataGenerationTasksDriver driver;
    private final IngestByQueue ingestByQueue;
    private final GeneratedIngestSourceFilesDriver sourceFiles;
    private final IngestTasksDriver tasksDriver;
    private final WaitForJobs waitForIngestJobs;
    private final WaitForJobs waitForBulkImportJobs;
    private final SentIngestJobsContext sentJobs;
    private final PollWithRetriesDriver pollDriver;
    private GeneratedIngestSourceFiles lastGeneratedFiles = null;

    public DataGenerationClusterDsl(
            SystemTestContext context, SystemTestDrivers baseDrivers) {
        this.context = context.systemTest();
        this.sentJobs = context.sentIngestJobs();
        instance = context.instance();
        SystemTestDrivers instanceAdminDrivers = instance.adminRoleDrivers();
        driver = baseDrivers.dataGenerationTasks(context);
        ingestByQueue = instanceAdminDrivers.ingestByQueue(context);
        sourceFiles = baseDrivers.generatedSourceFiles(context.parameters(), context.systemTest());
        tasksDriver = instanceAdminDrivers.ingestTasks(context);
        waitForIngestJobs = instanceAdminDrivers.waitForIngest(context);
        waitForBulkImportJobs = instanceAdminDrivers.waitForBulkImport(context);
        pollDriver = instanceAdminDrivers.pollWithRetries();
    }

    public DataGenerationClusterDsl runDataGenerationJobs(int numberOfJobs, Consumer<SystemTestDataGenerationJob.Builder> config) {
        return runDataGenerationJobs(numberOfJobs, config,
                pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(10), Duration.ofMinutes(2)));
    }

    @Step("Run {numberOfJobs} data generation job(s)")
    public DataGenerationClusterDsl runDataGenerationJobs(int numberOfJobs, Consumer<SystemTestDataGenerationJob.Builder> config, PollWithRetries poll) {
        SystemTestDataGenerationJob jobSpec = SystemTestDataGenerationJob.builder()
                .applyMutation(config)
                .configBucket(instance.getInstanceProperties().get(CONFIG_BUCKET))
                .roleArnToLoadConfig(instance.getInstanceProperties().get(INGEST_BY_QUEUE_ROLE_ARN))
                .tableName(instance.getTableName())
                .build();

        driver.runDataGenerationJobs(numberOfJobs, jobSpec, poll);
        lastGeneratedFiles = sourceFiles.findGeneratedFiles();
        return this;
    }

    @Step("Send all generated files as one job to the queue in {queueUrlProperty}")
    public DataGenerationClusterDsl sendAllGeneratedFilesAsOneJob(CdkDefinedInstanceProperty queueUrlProperty) {
        sentJobs.addSentJob(ingestByQueue.sendJobGetId(queueUrlProperty, lastGeneratedFiles.getIngestJobFilesCombiningAll()));
        return this;
    }

    @Step("Wait for an ingest task to start one of the generated jobs")
    public DataGenerationClusterDsl waitForStandardIngestTask() {
        tasksDriver.waitForTasksForCurrentInstance().waitUntilOneTaskStartedAJob(jobIds(), pollDriver);
        return this;
    }

    @Step("Wait for {expectedTasks} ingest task(s) to start the generated jobs")
    public DataGenerationClusterDsl waitForStandardIngestTasks(int expectedTasks, PollWithRetries poll) {
        tasksDriver.waitForTasksForCurrentInstance().waitUntilNumTasksStartedAJob(expectedTasks, jobIds(), poll);
        return this;
    }

    @Step("Wait for generated ingest jobs to finish")
    public void waitForIngestJobs() {
        waitForIngestJobs.waitForJobs(jobIds());
    }

    @Step("Wait for generated ingest jobs to finish, with custom polling")
    public void waitForIngestJobs(PollWithRetries poll) {
        waitForIngestJobs.waitForJobs(jobIds(), poll);
    }

    @Step("Wait for generated bulk import jobs to finish")
    public void waitForBulkImportJobs(PollWithRetries poll) {
        waitForBulkImportJobs.waitForJobs(jobIds(), poll);
    }

    private List<String> jobIds() {
        if (sentJobs.getJobIds().isEmpty()) {
            sentJobs.addSentJobs(lastGeneratedFiles.getJobIdsFromIndividualFiles());
        }
        return sentJobs.getJobIds();
    }

    public void waitForTotalFileReferences(int expectedFileReferences) {
        waitForTotalFileReferences(expectedFileReferences,
                pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(5), Duration.ofMinutes(1)));
    }

    @Step("Wait for {expectedFileReferences} file reference(s) to be added by data generation")
    public void waitForTotalFileReferences(int expectedFileReferences, PollWithRetries poll) {
        try {
            poll.pollUntil("file references are added", () -> {
                List<FileReference> fileReferences = loadFileReferences();
                LOGGER.info("Found {} file references, waiting for expected {}", fileReferences.size(), expectedFileReferences);
                if (fileReferences.size() > expectedFileReferences) {
                    throw new RuntimeException("Was waiting for " + expectedFileReferences + " file references, overshot and found " + fileReferences.size());
                }
                return fileReferences.size() == expectedFileReferences;
            });
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private List<FileReference> loadFileReferences() {
        return instance.getStateStore().getFileReferences();
    }

    @Step("Find ingest job IDs in the source bucket")
    public List<String> findIngestJobIdsInSourceBucket() {
        return sourceFiles.findGeneratedFiles().getJobIdsFromIndividualFiles();
    }

    @Step("Check whether the data generation cluster is disabled")
    public boolean isDisabled() {
        return !context.isSystemTestClusterEnabled();
    }
}
