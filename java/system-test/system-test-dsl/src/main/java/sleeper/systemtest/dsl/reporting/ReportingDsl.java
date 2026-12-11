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

import sleeper.core.tracker.compaction.task.CompactionTaskStatus;
import sleeper.systemtest.dsl.SystemTestContext;
import sleeper.systemtest.dsl.SystemTestDrivers;

import java.util.List;

public class ReportingDsl {

    private final SystemTestContext context;

    public ReportingDsl(SystemTestContext context) {
        this.context = context;
    }

    @Step("Load ingest job reports")
    public IngestJobsReportDsl ingestJobs() {
        return new IngestJobsReportDsl(ingestDriver().jobs(context.reporting()));
    }

    @Step("Load compaction job reports")
    public CompactionJobsReportDsl compactionJobs() {
        return new CompactionJobsReportDsl(compactionDriver().jobs(context.reporting()));
    }

    @Step("Load finished compaction tasks")
    public List<CompactionTaskStatus> finishedCompactionTasks() {
        return compactionDriver().tasks(context.reporting());
    }

    private IngestReportsDriver ingestDriver() {
        return adminDrivers().ingestReports(context);
    }

    private CompactionReportsDriver compactionDriver() {
        return adminDrivers().compactionReports(context);
    }

    private SystemTestDrivers adminDrivers() {
        return context.instance().adminRoleDrivers();
    }
}
