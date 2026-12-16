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

import sleeper.clients.report.job.AverageRowRateReport;
import sleeper.clients.report.job.StandardJobRunReporter;
import sleeper.clients.report.job.query.JobQueryType;
import sleeper.clients.util.tablewriter.AutoSizeTableWriter;
import sleeper.clients.util.tablewriter.TableField;
import sleeper.clients.util.tablewriter.TableFieldDefinition;
import sleeper.clients.util.tablewriter.TableRow;
import sleeper.clients.util.tablewriter.TableWriterFactory;
import sleeper.core.tracker.compaction.job.query.CompactionJobCommittedStatus;
import sleeper.core.tracker.compaction.job.query.CompactionJobRun;
import sleeper.core.tracker.compaction.job.query.CompactionJobStatus;
import sleeper.core.tracker.compaction.job.query.CompactionJobStatusType;
import sleeper.core.tracker.job.run.JobRunReport;
import sleeper.core.util.DurationStatistics;

import java.io.PrintStream;
import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static sleeper.clients.report.job.StandardJobRunReporter.formatDurationString;
import static sleeper.clients.report.job.StandardJobRunReporter.printUpdateType;

/**
 * Creates reports in human-readable string format on the status of compaction jobs. Depending on the report query type,
 * this produces either a table, or a detailed report for each job run.
 */
public class StandardCompactionJobStatusReporter implements CompactionJobStatusReporter {

    private final TableField stateField;
    private final TableField createTimeField;
    private final TableField jobIdField;
    private final TableField partitionIdField;
    private final TableField inputFilesCount;
    private final StandardJobRunReporter runReporter;
    private final TableField commitTimeField;
    private final List<TableFieldDefinition> finishedFields;
    private final TableWriterFactory tableFactory;
    private final PrintStream out;

    public StandardCompactionJobStatusReporter() {
        this(System.out);
    }

    public StandardCompactionJobStatusReporter(PrintStream out) {
        this.out = out;
        TableFieldDefinition commitTimeFieldDef = TableFieldDefinition.field("COMMIT_TIME");
        TableWriterFactory.Builder tableFactoryBuilder = TableWriterFactory.builder();
        stateField = tableFactoryBuilder.addField("STATE");
        createTimeField = tableFactoryBuilder.addField("CREATE_TIME");
        jobIdField = tableFactoryBuilder.addField("JOB_ID");
        inputFilesCount = tableFactoryBuilder.addNumericField("INPUT_FILES");
        partitionIdField = tableFactoryBuilder.addField("PARTITION_ID");
        StandardJobRunReporter.Builder runReporterBuilder = StandardJobRunReporter.withTable(tableFactoryBuilder)
                .addProgressFields();
        commitTimeField = tableFactoryBuilder.addField(commitTimeFieldDef);
        runReporter = runReporterBuilder.addResultsFields().build(out);
        finishedFields = Stream.concat(runReporter.getFinishedFields().stream(), Stream.of(commitTimeFieldDef))
                .collect(Collectors.toList());
        tableFactory = tableFactoryBuilder.build();
    }

    @Override
    public void report(Stream<CompactionJobStatus> jobStatuses, JobQueryType queryType) {
        List<CompactionJobStatus> jobStatusList = jobStatuses.toList();
        out.println();
        out.println("Compaction Job Status Report");
        out.println("----------------------------");
        if (queryType == JobQueryType.DETAILED) {
            printDetailedSummary(jobStatusList);
            return;
        }
        out.println();
        CompactionJobStatusReportSummary.Builder summaryBuilder = CompactionJobStatusReportSummary.builder();
        tableFactory.autoSizeTableBuilder()
                .showFields(queryType != JobQueryType.UNFINISHED, finishedFields)
                .itemsAndSplittingWriter(jobStatusList, (job, table) -> {
                    summaryBuilder.addJob(job);
                    writeJob(job, table);
                })
                .build().write(out);
        CompactionJobStatusReportSummary summary = summaryBuilder.build();
        out.println();
        printSummary(summary, queryType);

        if (summary.getTotalJobs() > 0) {
            out.println();
            out.println("For more information concerning any failure reasons, please use the detailed query type.");
            out.println("To see compaction jobs assigned to files in the state store, please use the file status report.");
        }
    }

    private void printSummary(CompactionJobStatusReportSummary summary, JobQueryType queryType) {
        if (queryType == JobQueryType.RANGE) {
            printRangeSummary(summary);
        } else if (queryType == JobQueryType.UNFINISHED) {
            printUnfinishedSummary(summary);
        } else if (queryType == JobQueryType.ALL) {
            printAllSummary(summary);
        }
    }

    private void printRangeSummary(CompactionJobStatusReportSummary summary) {
        out.printf("Total jobs in defined range: %d%n", summary.getTotalJobs());
        printStatusCounts(summary);
        printRateAndDelayStatistics(summary);
    }

    private void printDetailedSummary(List<CompactionJobStatus> jobStatusList) {
        if (jobStatusList.isEmpty()) {
            out.printf("No job found with provided jobId%n");
            out.printf("--------------------------%n");
        } else {
            jobStatusList.forEach(this::printSingleJobSummary);
        }
    }

    private void printSingleJobSummary(CompactionJobStatus jobStatus) {
        out.printf("Details for job %s:%n", jobStatus.getJobId());
        out.printf("State: %s%n", jobStatus.getFurthestStatusType());
        out.printf("Creation time: %s%n", jobStatus.getCreateUpdateTime());
        out.printf("Partition ID: %s%n", jobStatus.getPartitionId());
        jobStatus.getRunsLatestFirst().forEach(this::printJobRun);
        out.println("--------------------------");
    }

    private void printJobRun(CompactionJobRun run) {
        runReporter.printProcessJobRunWithUpdatePrinter(run,
                printUpdateType(CompactionJobCommittedStatus.class, committedStatus -> printCommitStatus(run, committedStatus)));
        if (run.getStatusType() == CompactionJobStatusType.IN_PROGRESS) {
            out.println("Not finished");
        } else if (run.getStatusType() == CompactionJobStatusType.UNCOMMITTED) {
            out.println("Not committed");
        }
    }

    private void printCommitStatus(JobRunReport run, CompactionJobCommittedStatus committedStatus) {
        out.printf("State store commit time: %s%n", committedStatus.getCommitTime());
        if (run.isFinished()) {
            Duration delay = Duration.between(run.getFinishTime(), committedStatus.getCommitTime());
            out.printf("Delay between finish and commit: %s%n", formatDurationString(delay));
        }
    }

    private void printUnfinishedSummary(CompactionJobStatusReportSummary summary) {
        out.printf("Total unfinished jobs: %d%n", summary.getTotalJobs());
        printUnfinishedStatusCounts(summary);
    }

    private void printAllSummary(CompactionJobStatusReportSummary summary) {
        out.printf("Total jobs: %d%n", summary.getTotalJobs());
        printStatusCounts(summary);
        printRateAndDelayStatistics(summary);
    }

    private void printStatusCounts(CompactionJobStatusReportSummary summary) {
        printUnfinishedStatusCounts(summary);
        out.printf("Jobs finished successfully: %d%n", summary.getJobsFinishedSuccessfully());
        out.printf("Jobs finished successfully with more than one run: %d%n", summary.getJobsFinishedSuccessfullyWithMultipleRuns());
    }

    private void printUnfinishedStatusCounts(CompactionJobStatusReportSummary summary) {
        out.printf("Jobs not yet started: %d%n", summary.getJobsNotStarted());
        out.printf("Jobs in an unfinished run: %d%n", summary.getJobsInUnfinishedRun());
        out.printf("Jobs in an unfinished run after a failed run: %d%n", summary.getJobsInUnfinishedRunAfterFailedRun());
        out.printf("Failed jobs (may be retried): %d%n", summary.getJobsAwaitingRetry());
        out.printf("Runs in progress: %d%n", summary.getRunsInProgress());
        out.printf("Runs awaiting commit: %d%n", summary.getRunsAwaitingCommit());
    }

    private void printRateAndDelayStatistics(CompactionJobStatusReportSummary summary) {
        AverageRowRateReport.printf("Average compaction rate: %s%n", summary.getRowRate(), out);
        out.println("Statistics for delay between finish and commit time:");
        out.println("  " + summary.getDelayBetweenFinishAndCommit()
                .map(DurationStatistics::toString)
                .orElse("no jobs committed"));
    }

    private void writeJob(CompactionJobStatus job, AutoSizeTableWriter.Builder table) {
        if (job.getRunsLatestFirst().isEmpty()) {
            table.row(row -> {
                row.value(stateField, job.getFurthestStatusType());
                writeJobFields(job, row);
            });
        } else {
            job.getRunsLatestFirst().forEach(run -> table.row(row -> {
                writeJobFields(job, row);
                row.value(stateField, run.getStatusType());
                row.value(commitTimeField, run.getCommittedStatus()
                        .map(CompactionJobCommittedStatus::getCommitTime)
                        .orElse(null));
                runReporter.writeRunFields(run, row);
                row.value(StandardJobRunReporter.FAILURE_REASONS, run.getFailureReasonsDisplay(30));
            }));
        }
    }

    private void writeJobFields(CompactionJobStatus job, TableRow.Builder builder) {
        builder.value(createTimeField, job.getCreateUpdateTime())
                .value(jobIdField, job.getJobId())
                .value(inputFilesCount, job.getInputFilesCount())
                .value(partitionIdField, job.getPartitionId());
    }
}
