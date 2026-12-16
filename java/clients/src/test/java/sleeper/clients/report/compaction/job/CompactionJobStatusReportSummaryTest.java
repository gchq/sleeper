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

import org.assertj.core.util.DoubleComparator;
import org.junit.jupiter.api.Test;

import sleeper.core.tracker.compaction.job.query.CompactionJobStatus;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class CompactionJobStatusReportSummaryTest extends CompactionJobStatusReporterTestBase {

    @Test
    void shouldSummariseMixedJobs() {
        // When
        CompactionJobStatusReportSummary summary = summarise(mixedJobStatuses());

        // Then
        assertThat(summary.getTotalJobs()).isEqualTo(6);
        assertThat(summary.getJobsNotStarted()).isEqualTo(1);
        assertThat(summary.getJobsInUnfinishedRun()).isEqualTo(2);
        assertThat(summary.getJobsInUnfinishedRunAfterFailedRun()).isZero();
        assertThat(summary.getJobsAwaitingRetry()).isEqualTo(1);
        assertThat(summary.getRunsInProgress()).isEqualTo(1);
        assertThat(summary.getRunsAwaitingCommit()).isEqualTo(1);
        assertThat(summary.getJobsFinishedSuccessfully()).isEqualTo(2);
        assertThat(summary.getJobsFinishedSuccessfullyWithMultipleRuns()).isZero();
        assertThat(summary.getRowRate().getRunCount()).isEqualTo(2);
        assertThat(summary.getDelayBetweenFinishAndCommit()).get()
                .hasToString("avg: 1m 0s, min: 1m 0s, 99%: 1m 0s, 99.9%: 1m 0s, max: 1m 0s, std dev: 0s");
    }

    @Test
    void shouldSumRunsRatherThanCountJobsWhenJobHasMultipleUnfinishedRuns() {
        // When
        CompactionJobStatusReportSummary summary = summarise(jobsWithMultipleUnfinishedRuns());

        // Then
        assertThat(summary.getJobsInUnfinishedRun()).isEqualTo(3);
        assertThat(summary.getRunsInProgress()).isEqualTo(3);
        assertThat(summary.getRunsAwaitingCommit()).isEqualTo(2);
    }

    @Test
    void shouldSummariseJobsWithMultipleRuns() {
        // When
        CompactionJobStatusReportSummary summary = summarise(jobsWithMultipleRuns());

        // Then
        assertThat(summary.getTotalJobs()).isEqualTo(3);
        assertThat(summary.getJobsNotStarted()).isZero();
        assertThat(summary.getJobsInUnfinishedRun()).isEqualTo(2);
        assertThat(summary.getJobsInUnfinishedRunAfterFailedRun()).isEqualTo(1);
        assertThat(summary.getJobsAwaitingRetry()).isZero();
        assertThat(summary.getRunsInProgress()).isEqualTo(2);
        assertThat(summary.getRunsAwaitingCommit()).isZero();
        assertThat(summary.getJobsFinishedSuccessfully()).isEqualTo(2);
        assertThat(summary.getJobsFinishedSuccessfullyWithMultipleRuns()).isEqualTo(2);
        assertThat(summary.getDelayBetweenFinishAndCommit()).get()
                .hasToString("avg: 13.333s, min: 10s, 99%: 15s, 99.9%: 15s, max: 15s, std dev: 2.357s");
    }

    @Test
    void shouldSummariseNoJobs() {
        // When
        CompactionJobStatusReportSummary summary = summarise(Collections.emptyList());

        // Then
        assertThat(summary.getTotalJobs()).isZero();
        assertThat(summary.getJobsNotStarted()).isZero();
        assertThat(summary.getJobsInUnfinishedRun()).isZero();
        assertThat(summary.getJobsInUnfinishedRunAfterFailedRun()).isZero();
        assertThat(summary.getJobsAwaitingRetry()).isZero();
        assertThat(summary.getRunsInProgress()).isZero();
        assertThat(summary.getRunsAwaitingCommit()).isZero();
        assertThat(summary.getJobsFinishedSuccessfully()).isZero();
        assertThat(summary.getJobsFinishedSuccessfullyWithMultipleRuns()).isZero();
        assertThat(summary.getRowRate().getRunCount()).isZero();
        assertThat(summary.getDelayBetweenFinishAndCommit()).isEmpty();
    }

    @Test
    void shouldProduceSameSummaryRegardlessOfJobOrder() {
        // Given
        List<CompactionJobStatus> jobs = new ArrayList<>(mixedJobStatuses());
        jobs.addAll(jobsWithMultipleRuns());
        List<CompactionJobStatus> reversed = new ArrayList<>(jobs);
        Collections.reverse(reversed);

        // When
        CompactionJobStatusReportSummary inOrder = summarise(jobs);
        CompactionJobStatusReportSummary inReverse = summarise(reversed);

        // Then floating point values are compared with a tolerance, as summing rates can differ slightly by order
        assertThat(inReverse).usingRecursiveComparison()
                .withComparatorForType(new DoubleComparator(1e-9), Double.class)
                .isEqualTo(inOrder);
    }

    private static CompactionJobStatusReportSummary summarise(List<CompactionJobStatus> jobs) {
        CompactionJobStatusReportSummary.Builder builder = CompactionJobStatusReportSummary.builder();
        jobs.forEach(builder::addJob);
        return builder.build();
    }
}
