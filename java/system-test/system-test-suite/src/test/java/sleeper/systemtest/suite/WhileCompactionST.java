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

package sleeper.systemtest.suite;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.compaction.core.job.creation.strategy.impl.BasicCompactionStrategy;
import sleeper.core.statestore.AllReferencesToAllFiles;
import sleeper.core.tracker.job.run.JobRunReport;
import sleeper.core.util.PollWithRetries;
import sleeper.systemtest.dsl.SleeperDsl;
import sleeper.systemtest.dsl.compaction.CompactionDsl;
import sleeper.systemtest.dsl.extension.AfterTestReports;
import sleeper.systemtest.dsl.ingest.IngestByQueueDsl;
import sleeper.systemtest.dsl.query.QueryDsl.BackgroundQueriesDsl;
import sleeper.systemtest.dsl.reporting.JobsFinishedStatistics;
import sleeper.systemtest.dsl.reporting.SystemTestReports;
import sleeper.systemtest.suite.testutil.SystemTest;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static sleeper.core.properties.model.IngestFileWritingStrategy.ONE_FILE_PER_LEAF;
import static sleeper.core.properties.table.TableProperty.COMPACTION_FILES_BATCH_SIZE;
import static sleeper.core.properties.table.TableProperty.COMPACTION_STRATEGY_CLASS;
import static sleeper.core.properties.table.TableProperty.INGEST_FILE_WRITING_STRATEGY;
import static sleeper.core.properties.table.TableProperty.TABLE_ONLINE;
import static sleeper.core.statestore.AllReferencesToAFileTestHelper.sumFileReferenceRowCounts;
import static sleeper.systemtest.dsl.util.SystemTestSchema.DEFAULT_SCHEMA;
import static sleeper.systemtest.suite.fixtures.SystemTestInstance.MAIN;

@SystemTest
public class WhileCompactionST {
    private static final Logger LOGGER = LoggerFactory.getLogger(WhileCompactionST.class);

    // Sizes for the ingest-during-compaction test. Compactions need to keep running for longer than an ingest task
    // takes to start (about a minute when we measured it), so the files to compact are large. Tune these if the
    // overlap check reports no overlap.
    private static final int FILES_TO_COMPACT = 20;
    private static final long ROWS_PER_FILE_TO_COMPACT = 500_000;
    private static final int INGEST_JOBS = 5;
    private static final long ROWS_PER_INGEST_JOB = 100;

    @TempDir
    private Path tempDir;

    @BeforeEach
    void setUp(SleeperDsl sleeper, AfterTestReports reporting) {
        sleeper.connectToInstanceNoTables(MAIN);
        sleeper.tables().createWithProperties("compaction", DEFAULT_SCHEMA, Map.of(
                TABLE_ONLINE, "false",
                COMPACTION_STRATEGY_CLASS, BasicCompactionStrategy.class.getName(),
                COMPACTION_FILES_BATCH_SIZE, "1"));
        reporting.reportAlways(SystemTestReports.SystemTestBuilder::compactionTasksAndJobs);
        sleeper.updateTableProperties(Map.of(
                INGEST_FILE_WRITING_STRATEGY, ONE_FILE_PER_LEAF.toString()));
    }

    @Test
    void shouldAllowQueriesWhileCompactionsAreRunning(SleeperDsl sleeper) throws Exception {

        // Given many files requiring compaction
        for (int i = 0; i < 20; i++) {
            sleeper.ingest().direct(tempDir)
                    .numberedRows(LongStream.range(0, 100));
        }

        // When queries are executed and queries are running concurrently
        BackgroundQueriesDsl queries = sleeper.directQuery()
                .startContinuousQueries();

        try {
            CompactionDsl compaction = sleeper.compaction();
            compaction.createJobs(20)
                    .waitForTasks(1)
                    .waitForJobs();
        } finally {
            queries.stopAndWait();
        }

        // Then queries succeed
        assertThat(queries.getFailures()).isEmpty();
        assertThat(queries.getQueriesCompleted()).isGreaterThan(0);

        // And all data is preserved after compaction
        assertThat(sleeper.directQuery().allRowsInTable())
                .hasSize(2_000);

    }

    @Test
    void shouldAllowIngestsWhileCompactionsAreRunning(SleeperDsl sleeper, AfterTestReports reporting) throws Exception {
        reporting.reportAlways(reports -> {
            reports.compactionTasksAndJobs();
            reports.ingestTasksAndJobs();
        });
        long compactedRows = FILES_TO_COMPACT * ROWS_PER_FILE_TO_COMPACT;
        long ingestedRows = INGEST_JOBS * ROWS_PER_INGEST_JOB;

        Instant start = Instant.now();

        // Given many files requiring compaction
        for (int i = 0; i < FILES_TO_COMPACT; i++) {
            sleeper.ingest().direct(tempDir)
                    .numberedRows(LongStream.range(0, ROWS_PER_FILE_TO_COMPACT));
        }
        logTableState(sleeper, start, "After direct ingest of files to compact");
        // And source files ready to be ingested
        for (int i = 0; i < INGEST_JOBS; i++) {
            long firstRow = ROWS_PER_FILE_TO_COMPACT + i * ROWS_PER_INGEST_JOB;
            sleeper.sourceFiles().createWithNumberedRows(ingestFilename(i),
                    LongStream.range(firstRow, firstRow + ROWS_PER_INGEST_JOB));
        }
        LOGGER.info("[{}] Created {} ingest source files with {} rows each",
                elapsed(start), INGEST_JOBS, ROWS_PER_INGEST_JOB);

        // When compaction jobs are created
        CompactionDsl compaction = sleeper.compaction().createJobs(FILES_TO_COMPACT);
        logTableState(sleeper, start, "After creating compaction jobs");
        // And ingest jobs are sent while compactions are running
        IngestByQueueDsl ingest = sleeper.ingest().byQueue();
        for (int i = 0; i < INGEST_JOBS; i++) {
            ingest.sendSourceFiles(ingestFilename(i));
        }
        LOGGER.info("[{}] Sent {} ingest jobs to the queue", elapsed(start), INGEST_JOBS);
        compaction.waitForTasks(1);
        logTableState(sleeper, start, "Compaction task started");
        ingest.waitForTask();
        logTableState(sleeper, start, "Ingest task started");
        compaction.waitForJobs(PollWithRetries.intervalAndPollingTimeout(Duration.ofSeconds(10), Duration.ofMinutes(15)));
        logTableState(sleeper, start, "Compaction jobs finished");
        ingest.waitForJobs();
        logTableState(sleeper, start, "Ingest jobs finished");

        JobsFinishedStatistics compactionStats = sleeper.reporting().compactionJobs().finishedStatistics();
        JobsFinishedStatistics ingestStats = sleeper.reporting().ingestJobs().finishedStatistics();
        LOGGER.info("[{}] Compaction job statistics: {}", elapsed(start), compactionStats);
        LOGGER.info("[{}] Ingest job statistics: {}", elapsed(start), ingestStats);
        long overlappingIngestRuns = countIngestRunsOverlappingCompactions(sleeper);

        // Then all data is preserved, from both the compacted files and the ingest jobs
        assertThat(sumFileReferenceRowCounts(sleeper.tableFiles().all()))
                .isEqualTo(compactedRows + ingestedRows);
        assertThat(compactionStats)
                .matches(stats -> stats.isAllFinishedOneRunEach(FILES_TO_COMPACT),
                        "compactions finished with one run each")
                .matches(stats -> stats.isRowsReadAndWritten(compactedRows),
                        "compactions read and wrote every row");
        assertThat(ingestStats)
                .matches(stats -> stats.isAllFinishedOneRunEach(INGEST_JOBS),
                        "ingests finished with one run each")
                .matches(stats -> stats.isRowsReadAndWritten(ingestedRows),
                        "ingests read and wrote every row");

        // And at least one ingest ran while compactions were in progress. If not, the test is reported as skipped
        // rather than failed, because the data was still correct but this run didn't test the concurrent case.
        assumeThat(overlappingIngestRuns)
                .as("ingest runs overlapping the compaction window")
                .isPositive();
    }

    private static long countIngestRunsOverlappingCompactions(SleeperDsl sleeper) {
        List<JobRunReport> compactionRuns = sleeper.reporting().compactionJobs().finishedRuns();
        List<JobRunReport> ingestRuns = sleeper.reporting().ingestJobs().finishedRuns();
        if (compactionRuns.isEmpty() || ingestRuns.isEmpty()) {
            LOGGER.warn("Cannot check overlap: found {} finished compaction runs and {} finished ingest runs",
                    compactionRuns.size(), ingestRuns.size());
            return 0;
        }
        Instant compactionsStart = compactionRuns.stream()
                .map(JobRunReport::getStartOrFirstUpdateTime)
                .min(Instant::compareTo).orElseThrow();
        Instant compactionsFinish = compactionRuns.stream()
                .map(JobRunReport::getFinishTime)
                .max(Instant::compareTo).orElseThrow();
        LOGGER.info("Compaction window: {} to {} ({})",
                compactionsStart, compactionsFinish, Duration.between(compactionsStart, compactionsFinish));
        long overlapping = 0;
        for (JobRunReport run : ingestRuns) {
            Instant runStart = run.getStartOrFirstUpdateTime();
            Instant runFinish = run.getFinishTime();
            boolean overlaps = runStart.isBefore(compactionsFinish) && runFinish.isAfter(compactionsStart);
            if (overlaps) {
                overlapping++;
            }
            LOGGER.info("Ingest run {} to {}: {}", runStart, runFinish,
                    overlaps ? "overlaps compactions" : "outside compaction window");
        }
        if (overlapping > 0) {
            LOGGER.info("{} of {} ingest runs overlapped compactions", overlapping, ingestRuns.size());
        } else {
            LOGGER.warn("No ingest runs overlapped compactions, so this run did not test ingest during compaction");
        }
        return overlapping;
    }

    private static void logTableState(SleeperDsl sleeper, Instant start, String stage) {
        AllReferencesToAllFiles files = sleeper.tableFiles().all();
        LOGGER.info("[{}] {}: {} file references, {} referenced files, {} unreferenced files, {} rows referenced",
                elapsed(start), stage,
                files.countFileReferences(),
                files.getFilesWithReferences().size(),
                files.getFilesWithNoReferences().size(),
                sumFileReferenceRowCounts(files));
    }

    private static String ingestFilename(int index) {
        return "ingest-" + index + ".parquet";
    }

    private static Duration elapsed(Instant start) {
        return Duration.between(start, Instant.now());
    }
}
