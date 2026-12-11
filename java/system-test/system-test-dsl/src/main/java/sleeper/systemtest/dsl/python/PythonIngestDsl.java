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

package sleeper.systemtest.dsl.python;

import io.qameta.allure.Step;

import sleeper.systemtest.dsl.SystemTestContext;
import sleeper.systemtest.dsl.SystemTestDrivers;
import sleeper.systemtest.dsl.ingest.IngestByAnyQueueDriver;
import sleeper.systemtest.dsl.ingest.IngestLocalFileByAnyQueueDriver;
import sleeper.systemtest.dsl.ingest.IngestTasksDriver;
import sleeper.systemtest.dsl.ingest.SentIngestJobsContext;
import sleeper.systemtest.dsl.util.PollWithRetriesDriver;
import sleeper.systemtest.dsl.util.WaitForJobs;

import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;

public class PythonIngestDsl {
    private final SentIngestJobsContext sentJobs;
    private final IngestByAnyQueueDriver fromS3Driver;
    private final IngestLocalFileByAnyQueueDriver localFileDriver;
    private final IngestTasksDriver tasksDriver;
    private final WaitForJobs waitForJobs;
    private final PollWithRetriesDriver pollDriver;

    public PythonIngestDsl(SystemTestContext context) {
        sentJobs = context.sentIngestJobs();
        SystemTestDrivers drivers = context.instance().adminRoleDrivers();
        fromS3Driver = drivers.pythonIngest(context);
        localFileDriver = drivers.pythonIngestLocalFile(context);
        tasksDriver = drivers.ingestTasks(context);
        waitForJobs = drivers.waitForIngest(context);
        pollDriver = drivers.pollWithRetries();
    }

    @Step("Upload a local file and send an ingest job for it via Python: {file}")
    public PythonIngestDsl uploadingLocalFile(Path tempDir, String file) {
        String jobId = UUID.randomUUID().toString();
        localFileDriver.uploadLocalFileAndSendJob(tempDir, jobId, file);
        sentJobs.addSentJob(jobId);
        return this;
    }

    @Step("Send an ingest job via Python for files: {files}")
    public PythonIngestDsl fromS3(String... files) {
        String jobId = UUID.randomUUID().toString();
        fromS3Driver.sendJobWithFiles(jobId, files);
        sentJobs.addSentJob(jobId);
        return this;
    }

    @Step("Wait for an ingest task to start one of the jobs sent via Python")
    public PythonIngestDsl waitForTask() {
        tasksDriver.waitForTasksForCurrentInstance().waitUntilOneTaskStartedAJob(sentJobs.getJobIds(), pollDriver);
        return this;
    }

    @Step("Wait for ingest jobs sent via Python to finish")
    public void waitForJobs() {
        waitForJobs.waitForJobs(sentJobs.getJobIds(),
                pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(10), Duration.ofMinutes(10)));
    }
}
