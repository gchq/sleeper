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

package sleeper.clients.report.compaction.job;

import org.junit.jupiter.api.Test;

import sleeper.clients.report.job.query.JobQueryType;
import sleeper.clients.testutil.ToStringConsoleOutput;
import sleeper.core.tracker.compaction.job.query.CompactionJobCreatedStatus;
import sleeper.core.tracker.compaction.job.query.CompactionJobStatus;
import sleeper.core.tracker.job.run.JobRuns;

import java.io.PrintStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.clients.testutil.ClientTestUtils.example;

public class CompactionJobStatusReporterFixedWidthTest extends CompactionJobStatusReporterTestBase {

    @Test
    void shouldReportAllQueryWithFixedWidths() throws Exception {
        // Given
        List<CompactionJobStatus> statusList = mixedJobStatuses();

        // When / Then
        assertThat(verboseReportString(this::fixedWidthReporter, statusList, JobQueryType.ALL))
                .isEqualTo(example("reports/compaction/job/standard/fixed/allMixedJobs.txt"));
    }

    @Test
    void shouldReportUnfinishedQueryWithFixedWidths() throws Exception {
        // Given
        List<CompactionJobStatus> statusList = mixedUnfinishedJobStatuses();

        // When / Then
        assertThat(verboseReportString(this::fixedWidthReporter, statusList, JobQueryType.UNFINISHED))
                .isEqualTo(example("reports/compaction/job/standard/fixed/unfinishedMixedJobs.txt"));
    }

    @Test
    void shouldReportNoJobsWithFixedWidths() throws Exception {
        // When / Then
        assertThat(verboseReportString(this::fixedWidthReporter, List.of(), JobQueryType.ALL))
                .isEqualTo(example("reports/compaction/job/standard/fixed/noJobs.txt"));
    }

    @Test
    void shouldWriteValueLongerThanFieldInFull() throws Exception {
        // Given
        List<CompactionJobStatus> statusList = List.of(CompactionJobStatus.builder().jobId("test-job")
                .createdStatus(CompactionJobCreatedStatus.builder()
                        .inputFilesCount(1)
                        .updateTime(Instant.parse("2022-10-13T12:00:00.001Z"))
                        .partitionId("a-partition-id-longer-than-the-field-width")
                        .build())
                .jobRuns(JobRuns.latestFirst(List.of()))
                .build());

        // When / Then
        assertThat(verboseReportString(this::fixedWidthReporter, statusList, JobQueryType.ALL))
                .isEqualTo(example("reports/compaction/job/standard/fixed/valueLongerThanField.txt"));
    }

    @Test
    void shouldWriteEachJobBeforeReadingTheNextJob() {
        // Given
        List<CompactionJobStatus> jobs = mixedJobStatuses();
        ToStringConsoleOutput out = new ToStringConsoleOutput();
        List<String> outputBeforeEachJob = new ArrayList<>();

        // When
        fixedWidthReporter(out.getPrintStream())
                .report(jobs.stream().peek(job -> outputBeforeEachJob.add(out.toString())), JobQueryType.ALL);

        // Then
        assertThat(outputBeforeEachJob).hasSameSizeAs(jobs);
        for (int i = 1; i < jobs.size(); i++) {
            assertThat(outputBeforeEachJob.get(i))
                    .contains(jobs.get(i - 1).getJobId())
                    .doesNotContain(jobs.get(i).getJobId());
        }
    }

    private CompactionJobStatusReporter fixedWidthReporter(PrintStream out) {
        return new StandardCompactionJobStatusReporter(out, TableWidthMode.FIXED);
    }
}
