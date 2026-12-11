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

import sleeper.core.tracker.compaction.job.query.CompactionJobStatus;
import sleeper.core.tracker.job.run.AverageRowRate;
import sleeper.core.util.DurationStatistics;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * A summary of compaction jobs for the compaction job status report. Built by adding one job at a time, so that the
 * jobs do not need to be held in memory together.
 */
public class CompactionJobStatusReportSummary {

    private final int totalJobs;
    private final int jobsNotStarted;
    private final int jobsInUnfinishedRun;
    private final int jobsInUnfinishedRunAfterFailedRun;
    private final int jobsAwaitingRetry;
    private final int runsInProgress;
    private final int runsAwaitingCommit;
    private final int jobsFinishedSuccessfully;
    private final int jobsFinishedSuccessfullyWithMultipleRuns;
    private final AverageRowRate rowRate;
    private final DurationStatistics delayBetweenFinishAndCommit;

    private CompactionJobStatusReportSummary(Builder builder) {
        totalJobs = builder.totalJobs;
        jobsNotStarted = builder.jobsNotStarted;
        jobsInUnfinishedRun = builder.jobsInUnfinishedRun;
        jobsInUnfinishedRunAfterFailedRun = builder.jobsInUnfinishedRunAfterFailedRun;
        jobsAwaitingRetry = builder.jobsAwaitingRetry;
        runsInProgress = builder.runsInProgress;
        runsAwaitingCommit = builder.runsAwaitingCommit;
        jobsFinishedSuccessfully = builder.jobsFinishedSuccessfully;
        jobsFinishedSuccessfullyWithMultipleRuns = builder.jobsFinishedSuccessfullyWithMultipleRuns;
        rowRate = builder.rowRate.build();
        delayBetweenFinishAndCommit = DurationStatistics.fromIfAny(builder.delaysBetweenFinishAndCommit.stream()).orElse(null);
    }

    /**
     * Creates a builder to summarise compaction jobs one at a time.
     *
     * @return the builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Creates a summary of the given compaction jobs.
     *
     * @param  jobs the compaction jobs
     * @return      the summary
     */
    public static CompactionJobStatusReportSummary from(List<CompactionJobStatus> jobs) {
        Builder builder = builder();
        jobs.forEach(builder::addJob);
        return builder.build();
    }

    public int getTotalJobs() {
        return totalJobs;
    }

    public int getJobsNotStarted() {
        return jobsNotStarted;
    }

    public int getJobsInUnfinishedRun() {
        return jobsInUnfinishedRun;
    }

    public int getJobsInUnfinishedRunAfterFailedRun() {
        return jobsInUnfinishedRunAfterFailedRun;
    }

    public int getJobsAwaitingRetry() {
        return jobsAwaitingRetry;
    }

    public int getRunsInProgress() {
        return runsInProgress;
    }

    public int getRunsAwaitingCommit() {
        return runsAwaitingCommit;
    }

    public int getJobsFinishedSuccessfully() {
        return jobsFinishedSuccessfully;
    }

    public int getJobsFinishedSuccessfullyWithMultipleRuns() {
        return jobsFinishedSuccessfullyWithMultipleRuns;
    }

    public AverageRowRate getRowRate() {
        return rowRate;
    }

    /**
     * Retrieves statistics of the delay between finish and commit time, across all committed runs.
     *
     * @return the statistics, or an empty optional if no runs were committed
     */
    public Optional<DurationStatistics> getDelayBetweenFinishAndCommit() {
        return Optional.ofNullable(delayBetweenFinishAndCommit);
    }

    /**
     * Builds a summary of compaction jobs, updated one job at a time.
     */
    public static class Builder {
        private int totalJobs;
        private int jobsNotStarted;
        private int jobsInUnfinishedRun;
        private int jobsInUnfinishedRunAfterFailedRun;
        private int jobsAwaitingRetry;
        private int runsInProgress;
        private int runsAwaitingCommit;
        private int jobsFinishedSuccessfully;
        private int jobsFinishedSuccessfullyWithMultipleRuns;
        private final AverageRowRate.Builder rowRate = AverageRowRate.builder();
        private final List<Duration> delaysBetweenFinishAndCommit = new ArrayList<>();

        private Builder() {
        }

        /**
         * Adds a compaction job to the summary.
         *
         * @param  job the compaction job status
         * @return     this builder
         */
        public Builder addJob(CompactionJobStatus job) {
            totalJobs++;
            if (!job.isStarted()) {
                jobsNotStarted++;
            }
            if (job.isAnyRunUnfinished()) {
                jobsInUnfinishedRun++;
            }
            if (job.isAnyRunUnfinishedAndARunFailed()) {
                jobsInUnfinishedRunAfterFailedRun++;
            }
            if (job.isAwaitingRetry()) {
                jobsAwaitingRetry++;
            }
            runsInProgress += job.getRunsInProgress();
            runsAwaitingCommit += job.getRunsAwaitingCommit();
            if (job.isAnyRunSuccessful()) {
                jobsFinishedSuccessfully++;
            }
            if (job.isMultipleRunsAndAnySuccessful()) {
                jobsFinishedSuccessfullyWithMultipleRuns++;
            }
            job.getRunsLatestFirst().forEach(rowRate::run);
            job.runDelaysBetweenFinishAndCommit().forEach(delaysBetweenFinishAndCommit::add);
            return this;
        }

        public CompactionJobStatusReportSummary build() {
            return new CompactionJobStatusReportSummary(this);
        }
    }
}
