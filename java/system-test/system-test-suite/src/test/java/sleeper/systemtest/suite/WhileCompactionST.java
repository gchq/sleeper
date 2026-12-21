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
import sleeper.core.statestore.FileReference;
import sleeper.systemtest.dsl.SleeperDsl;
import sleeper.systemtest.dsl.compaction.CompactionDsl;
import sleeper.systemtest.dsl.extension.AfterTestReports;
import sleeper.systemtest.dsl.ingest.IngestByQueueDsl;
import sleeper.systemtest.dsl.query.QueryDsl.BackgroundQueriesDsl;
import sleeper.systemtest.dsl.reporting.SystemTestReports;
import sleeper.systemtest.suite.testutil.SystemTest;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.model.IngestFileWritingStrategy.ONE_FILE_PER_LEAF;
import static sleeper.core.properties.table.TableProperty.COMPACTION_FILES_BATCH_SIZE;
import static sleeper.core.properties.table.TableProperty.COMPACTION_STRATEGY_CLASS;
import static sleeper.core.properties.table.TableProperty.INGEST_FILE_WRITING_STRATEGY;
import static sleeper.core.properties.table.TableProperty.TABLE_ONLINE;
import static sleeper.systemtest.dsl.util.SystemTestSchema.DEFAULT_SCHEMA;
import static sleeper.systemtest.suite.fixtures.SystemTestInstance.MAIN;

@SystemTest
public class WhileCompactionST {
    private static final Logger LOGGER = LoggerFactory.getLogger(WhileCompactionST.class);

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

        Instant start = Instant.now();

        // Given many files requiring compaction
        for (int i = 0; i < 20; i++) {
            sleeper.ingest().direct(tempDir)
                    .numberedRows(LongStream.range(0, 100));
        }
        logTableState(sleeper, start, "After direct ingest of files to compact");
        // And source files ready to be ingested
        sleeper.sourceFiles()
                .createWithNumberedRows("file1.parquet", LongStream.range(100, 200))
                .createWithNumberedRows("file2.parquet", LongStream.range(200, 300))
                .createWithNumberedRows("file3.parquet", LongStream.range(300, 400))
                .createWithNumberedRows("file4.parquet", LongStream.range(400, 500))
                .createWithNumberedRows("file5.parquet", LongStream.range(500, 600));
        LOGGER.info("[{}] Created 5 ingest source files with 100 rows each", elapsed(start));

        // When compaction jobs are created
        CompactionDsl compaction = sleeper.compaction().createJobs(20);
        logTableState(sleeper, start, "After creating 20 compaction jobs");
        // And ingest jobs are sent while compactions are running
        IngestByQueueDsl ingest = sleeper.ingest().byQueue()
                .sendSourceFiles("file1.parquet")
                .sendSourceFiles("file2.parquet")
                .sendSourceFiles("file3.parquet")
                .sendSourceFiles("file4.parquet")
                .sendSourceFiles("file5.parquet");
        LOGGER.info("[{}] Sent 5 ingest jobs to the queue", elapsed(start));
        compaction.waitForTasks(1);
        logTableState(sleeper, start, "Compaction task started");
        ingest.waitForTask();
        logTableState(sleeper, start, "Ingest task started");
        compaction.waitForJobs();
        logTableState(sleeper, start, "Compaction jobs finished");
        ingest.waitForJobs();
        logTableState(sleeper, start, "Ingest jobs finished");
        LOGGER.info("[{}] Compaction job statistics: {}", elapsed(start),
                sleeper.reporting().compactionJobs().finishedStatistics());
        LOGGER.info("[{}] Ingest job statistics: {}", elapsed(start),
                sleeper.reporting().ingestJobs().finishedStatistics());

        // Then all data is preserved, from both the compacted files and the ingest jobs
        assertThat(sleeper.directQuery().allRowsInTable())
                .hasSize(2_500);
    }

    private static void logTableState(SleeperDsl sleeper, Instant start, String stage) {
        AllReferencesToAllFiles files = sleeper.tableFiles().all();
        long rows = files.streamFileReferences()
                .mapToLong(FileReference::getNumberOfRows)
                .sum();
        LOGGER.info("[{}] {}: {} file references, {} referenced files, {} unreferenced files, {} rows referenced",
                elapsed(start), stage,
                files.countFileReferences(),
                files.getFilesWithReferences().size(),
                files.getFilesWithNoReferences().size(),
                rows);
    }

    private static Duration elapsed(Instant start) {
        return Duration.between(start, Instant.now());
    }
}
