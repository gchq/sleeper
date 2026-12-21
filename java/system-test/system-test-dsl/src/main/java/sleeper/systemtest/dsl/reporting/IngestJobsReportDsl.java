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

package sleeper.systemtest.dsl.reporting;

import io.qameta.allure.Step;

import sleeper.core.tracker.ingest.job.query.IngestJobStatus;
import sleeper.core.tracker.job.run.JobRunReport;

import java.util.List;
import java.util.stream.Collectors;

public class IngestJobsReportDsl {

    private final List<IngestJobStatus> jobs;

    public IngestJobsReportDsl(List<IngestJobStatus> jobs) {
        this.jobs = jobs;
    }

    @Step("Calculate statistics of finished ingest jobs")
    public JobsFinishedStatistics finishedStatistics() {
        return JobsFinishedStatistics.fromIngestJobs(jobs);
    }

    @Step("List ingest job IDs")
    public List<String> jobIds() {
        return jobs.stream()
                .map(IngestJobStatus::getJobId)
                .collect(Collectors.toUnmodifiableList());
    }

    @Step("List finished ingest job runs")
    public List<JobRunReport> finishedRuns() {
        return jobs.stream()
                .<JobRunReport>flatMap(job -> job.getRunsLatestFirst().stream())
                .filter(JobRunReport::isFinished)
                .collect(Collectors.toUnmodifiableList());
    }
}
