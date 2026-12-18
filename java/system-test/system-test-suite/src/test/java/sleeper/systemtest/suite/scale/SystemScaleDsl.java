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
package sleeper.systemtest.suite.scale;

import io.qameta.allure.Step;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.core.partition.PartitionTree;
import sleeper.systemtest.dsl.CompositeStep;
import sleeper.systemtest.dsl.SleeperDsl;

import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.LongStream;

import static sleeper.core.partition.PartitionTreeTestHelper.createPartitionTreeWithRowsPerPartitionAndTotal;
import static sleeper.core.properties.model.IngestFileWritingStrategy.ONE_REFERENCE_PER_LEAF;
import static sleeper.core.properties.table.TableProperty.INGEST_FILE_WRITING_STRATEGY;
import static sleeper.core.properties.table.TableProperty.TABLE_ONLINE;
import static sleeper.systemtest.dsl.util.SystemTestSchema.DEFAULT_SCHEMA;

/**
 * Provides operations for running configurable multi-table scale tests
 * against a Sleeper instance.
 *
 * upports table and partition creation, optional initial data seeding,
 * random ingestion workloads, throughput monitoring, and checking whether
 * the system settles after the workload completes.
 */
public class SystemScaleDsl {

    private static final Logger LOGGER = LoggerFactory.getLogger(SystemScaleDsl.class);

    private final SleeperDsl sleeper;

    public SystemScaleDsl(SleeperDsl sleeper) {
        this.sleeper = sleeper;
    }

    /**
     * Creates tables for a multi-table scale test, configured to support
     * ingestion and state store commit activity.
     *
     * @param tableCount the number of tables to create
     */
    @CompositeStep
    @Step("Create {tableCount} tables for system scale test")
    public void createTables(int tableCount) {
        for (int i = 1; i <= tableCount; i++) {
            sleeper.tables().createWithProperties(
                    "table-" + i,
                    DEFAULT_SCHEMA,
                    Map.of(
                            INGEST_FILE_WRITING_STRATEGY,
                            ONE_REFERENCE_PER_LEAF.toString(),
                            TABLE_ONLINE, "true"));
        }
    }

    /**
     * Creates and assigns a partition tree for each table in the scale test.
     * Each tree contains the requested number of leaf partitions.
     *
     * @param tableCount     the number of tables to configure
     * @param leafPartitions the number of leaf partitions per table
     */
    @CompositeStep
    @Step("Create {leafPartitions} leaf partitions across {tableCount} tables")
    public void createPartitions(int tableCount, int leafPartitions) {
        for (int table = 1; table <= tableCount; table++) {
            String tableName = "table-" + table;

            PartitionTree tree = createPartitionTree(
                    sleeper.table(tableName),
                    leafPartitions);

            sleeper.table(tableName)
                    .partitioning()
                    .setPartitions(tree);
        }
    }

    private PartitionTree createPartitionTree(
            SleeperDsl sleeper,
            int leafPartitions) {

        validateLeafPartitionCount(leafPartitions);

        int rowsPerPartition = 100;
        long totalRows = (long) leafPartitions * rowsPerPartition;

        return createPartitionTreeWithRowsPerPartitionAndTotal(
                rowsPerPartition,
                totalRows,
                sleeper.generateNumberedRows()::row,
                DEFAULT_SCHEMA);
    }

    private void validateLeafPartitionCount(int leafPartitions) {
        if (!Set.of(2, 16, 128, 1024, 8192, 65536)
                .contains(leafPartitions)) {
            throw new IllegalArgumentException(
                    "Options are 2, 16, 128, 1024, 8192 or 65536");
        }
    }

    /**
     * Optionally seeds tables with initial data before the scale test workload.
     * No data is seeded when the requested number of rows is zero or negative.
     *
     * @param tableCount             the number of tables to seed
     * @param leafPartitionsPerTable the number of leaf partitions per table
     * @param initialRowsPerLeaf     the number of initial rows per leaf partition
     */
    @CompositeStep
    @Step("Seed {initialRowsPerLeaf} initial rows per leaf partition across {tableCount} tables")
    public void seedFiles(int tableCount, int leafPartitionsPerTable, int initialRowsPerLeaf) {

        if (initialRowsPerLeaf <= 0) {
            return;
        }

        long totalRows = (long) leafPartitionsPerTable * initialRowsPerLeaf;

        for (int tableNumber = 1; tableNumber <= tableCount; tableNumber++) {

            String tableName = "table-" + tableNumber;
            sleeper.table(tableName);

            String filename = tableName + "-initial.parquet";

            sleeper.sourceFiles().inDataBucket().writeSketches()
                    .createWithNumberedRows(
                            filename,
                            LongStream.range(0, totalRows));

            sleeper.ingest().toStateStore()
                    .addFileOnEveryPartition(filename, totalRows);
        }
    }

    /**
     * Submits an ingestion job containing data for a randomly selected
     * leaf partition in the specified table.
     *
     * @param tableName              the name of the table to ingest into
     * @param leafPartitionsPerTable the number of leaf partitions in the table
     */
    @CompositeStep
    @Step("Submit random ingest for {tableName} across {leafPartitionsPerTable} leaf partitions")
    public void runRandomIngest(String tableName, int leafPartitionsPerTable) {

        sleeper.table(tableName);

        int rowsPerIngest = 10;
        int rowsPerPartition = 100;

        int randomPartition = ThreadLocalRandom.current()
                .nextInt(leafPartitionsPerTable);

        long startRow = (long) randomPartition * rowsPerPartition;
        long endRow = startRow + rowsPerIngest;

        String filename = tableName + "-"
                + UUID.randomUUID() + ".parquet";

        sleeper.sourceFiles()
                .createWithNumberedRows(
                        DEFAULT_SCHEMA,
                        filename,
                        LongStream.range(startRow, endRow));

        sleeper.ingest().byQueue()
                .sendSourceFiles(filename);
    }

    /**
     * Records state store commit throughput for each table at regular
     * intervals during the ingestion workload.
     *
     * @param cycle the current ingestion workload cycle
     */
    @CompositeStep
    @Step("Record state store commit throughput at cycle {cycle}")
    public void runPeriodicActions(int cycle) {

        if (cycle % 5 == 0) {

            Map<String, Double> commitsPerSecond = sleeper.stateStore()
                    .commitsPerSecondByTable();

            LOGGER.info("Cycle {} | Commits per second by table: {}",
                    cycle, commitsPerSecond);
        }
    }

    /**
     * Runs a multi-table ingestion workload by submitting an ingestion job
     * for each table during each cycle, with cycles scheduled one minute apart.
     *
     * @param  tableCount             the number of tables to ingest into
     * @param  leafPartitionsPerTable the number of leaf partitions per table
     * @param  importCycles           the number of ingestion cycles to run
     * @throws InterruptedException   if interrupted while waiting between cycles
     */
    @CompositeStep
    @Step("Run system scale ingest workload across {tableCount} tables for {importCycles} cycles")
    public void runIngestWorkload(
            int tableCount,
            int leafPartitionsPerTable,
            int importCycles) throws InterruptedException {

        long intervalMillis = 60_000;

        LOGGER.info("Starting ECS State Store scale workload: {} tables, {} partitions per table, {} cycles",
                tableCount, leafPartitionsPerTable, importCycles);

        for (int cycle = 1; cycle <= importCycles; cycle++) {

            long cycleStart = System.nanoTime();

            for (int tableNumber = 1; tableNumber <= tableCount; tableNumber++) {

                String tableName = "table-" + tableNumber;

                runRandomIngest(tableName, leafPartitionsPerTable);
            }

            runPeriodicActions(cycle);

            long elapsedMillis = (System.nanoTime() - cycleStart) / 1_000_000;

            if (cycle % 15 == 0) {
                LOGGER.info("Cycle {} of {} completed. Total ingests submitted: {}. Cycle duration: {} ms",
                        cycle, importCycles, (long) cycle * tableCount, elapsedMillis);
            }

            if (elapsedMillis > intervalMillis) {
                LOGGER.warn("Cycle {} exceeded 60 seconds, taking {} ms",
                        cycle, elapsedMillis);
            }

            if (cycle < importCycles) {
                long remainingMillis = intervalMillis - elapsedMillis;

                if (remainingMillis > 0) {
                    Thread.sleep(remainingMillis);
                }
            }
        }

        LOGGER.info("Finished submitting {} ingest jobs", (long) importCycles * tableCount);
    }

    private boolean isSystemSettled() {

        Map<String, Integer> queueCounts = sleeper.stateStore()
                .committerQueueMessageCount();

        boolean ingestionFinished = sleeper.ingest().byQueue()
                .getAllJobsStatus().areAllJobsFinished();

        boolean compactionFinished = sleeper.compaction()
                .getAllJobsStatus().areAllJobsFinished();

        return queueCounts.get("visible") == 0
                && queueCounts.get("inFlight") == 0
                && ingestionFinished
                && compactionFinished;
    }

    private boolean hasFailedJobs() {
        boolean ingestionFailed = sleeper.ingest().byQueue()
                .getAllJobsStatus().areAnyInFailedStatus();

        boolean compactionFailed = sleeper.compaction()
                .getAllJobsStatus().areAnyInFailedStatus();

        return ingestionFailed || compactionFailed;
    }

    /**
     * Waits for the system to settle after completing the ingestion workload.
     * Checks that the State Store Committer queue is empty and all ingestion
     * and compaction jobs have finished. Requires three consecutive successful
     * checks before considering the system settled.
     *
     * @return                      true if the system settles within 30 minutes, false otherwise
     * @throws InterruptedException if interrupted while waiting for the system to settle
     */
    @CompositeStep
    @Step("Wait up to 30 minutes for the system scale workload to settle")
    public boolean waitForSystemToSettle() throws InterruptedException {

        LOGGER.info("Starting 30-minute settling period");

        Map<String, Integer> queueCounts = sleeper.stateStore()
                .committerQueueMessageCount();

        LOGGER.info("State Store Committer queue at start of settling: visible={}, inFlight={}",
                queueCounts.get("visible"),
                queueCounts.get("inFlight"));

        long settlingStart = System.nanoTime();

        int settlingMinutes = 30;
        int reportingIntervalMinutes = 1;
        int consecutiveEmptyChecks = 0;
        int requiredEmptyChecks = 3;

        for (int minute = reportingIntervalMinutes;
             minute <= settlingMinutes;
             minute += reportingIntervalMinutes) {

            Thread.sleep(reportingIntervalMinutes * 60_000L);

            Map<String, Double> commitsPerSecond = sleeper.stateStore()
                    .commitsPerSecondByTable();

            Map<String, Integer> currentQueueCounts = sleeper.stateStore()
                    .committerQueueMessageCount();

            LOGGER.info(
                    "Settling period: {} minutes | Queue visible={}, inFlight={}",
                    minute,
                    currentQueueCounts.get("visible"),
                    currentQueueCounts.get("inFlight"));

            boolean failedJobs = hasFailedJobs();
            boolean settled = isSystemSettled();

            LOGGER.info(
                    "Settling period: {} minutes | System settled={}, Failed jobs={}",
                    minute, settled, failedJobs);

            if (failedJobs) {
                throw new AssertionError(
                        "Ingestion or compaction jobs failed during settling period");
            }

            if (settled) {
                consecutiveEmptyChecks++;
            } else {
                consecutiveEmptyChecks = 0;
            }

            LOGGER.info(
                    "Consecutive empty queue checks: {} of {}",
                    consecutiveEmptyChecks,
                    requiredEmptyChecks);

            LOGGER.info(
                    "Settling period: {} of {} minutes | Commits per second by table: {}",
                    minute,
                    settlingMinutes,
                    commitsPerSecond);

            if (consecutiveEmptyChecks >= requiredEmptyChecks) {
                LOGGER.info(
                        "State Store Committer queue appears drained after {} minutes",
                        minute);
                break;
            }
        }

        long settlingSeconds = (System.nanoTime() - settlingStart) / 1_000_000_000;

        LOGGER.info(
                "Settling period ended after {} seconds ({} minutes)",
                settlingSeconds,
                settlingSeconds / 60.0);

        return consecutiveEmptyChecks >= requiredEmptyChecks;
    }

}
