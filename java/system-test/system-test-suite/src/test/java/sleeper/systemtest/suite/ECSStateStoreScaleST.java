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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.core.partition.PartitionTree;
import sleeper.core.statestore.FileReference;
import sleeper.core.util.PollWithRetries;
import sleeper.systemtest.dsl.SleeperDsl;
import sleeper.systemtest.suite.testutil.SystemTest;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.partition.PartitionTreeTestHelper.createPartitionTreeWithRowsPerPartitionAndTotal;
import static sleeper.core.properties.model.IngestFileWritingStrategy.ONE_REFERENCE_PER_LEAF;
import static sleeper.core.properties.table.TableProperty.INGEST_FILE_WRITING_STRATEGY;
import static sleeper.systemtest.dsl.util.SystemTestSchema.DEFAULT_SCHEMA;
import static sleeper.systemtest.suite.fixtures.SystemTestInstance.ECS_STATESTORE;

@SystemTest
public class ECSStateStoreScaleST {

    private static final Logger LOGGER = LoggerFactory.getLogger(ECSStateStoreScaleST.class);

    @BeforeEach
    void setUp(SleeperDsl sleeper) {
        sleeper.connectToInstanceAddOfflineTable(ECS_STATESTORE);
    }

    //@Disabled("Full scale scenario not ready yet")
    @Test
    void shouldRunScaleScenario(SleeperDsl sleeper) throws Exception {

        // =====================================
        // USER CONFIGURATION
        // =====================================

        int tableCount = 10;
        int fileReferencesPerPartition = 10;
        int leafPartitionsPerTable = 128;
        int durationHours = 1;

        // =====================================
        // DERIVED VALUES
        // =====================================

        int importCycles = durationHours * 60;

        // =====================================
        // CREATE TABLES
        // =====================================

        createTables(
                sleeper,
                tableCount);

        // =====================================
        // CREATE PARTITIONS
        // =====================================

        createPartitions(
                sleeper,
                tableCount,
                leafPartitionsPerTable);

        // =====================================
        // SEED FILE REFERENCES
        // =====================================

        seedFiles(
                sleeper,
                tableCount,
                leafPartitionsPerTable,
                fileReferencesPerPartition);

        // =====================================
        // RUN INGEST WORKLOAD
        // =====================================

        runIngestWorkload(
                sleeper,
                tableCount,
                leafPartitionsPerTable,
                importCycles);

        // =====================================
        // VERIFY RESULTS
        // =====================================

        verifyResults(
                sleeper,
                tableCount,
                leafPartitionsPerTable,
                importCycles);
    }

    private void createTables(
            SleeperDsl sleeper,
            int tableCount) {

        for (int i = 1; i <= tableCount; i++) {
            sleeper.tables().createWithProperties(
                    "table-" + i,
                    DEFAULT_SCHEMA,
                    Map.of(
                            INGEST_FILE_WRITING_STRATEGY,
                            ONE_REFERENCE_PER_LEAF.toString()));
        }
    }

    private void createPartitions(
            SleeperDsl sleeper,
            int tableCount,
            int leafPartitions) {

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

    private void validateLeafPartitionCount(
            int leafPartitions) {

        if (!Set.of(
                2,
                16,
                128,
                1024,
                8192,
                65536).contains(leafPartitions)) {

            throw new IllegalArgumentException(
                    "Options are 2, 16, 128, 1024, 8192 or 65536");
        }
    }

    private void seedFiles(
            SleeperDsl sleeper,
            int tableCount,
            int leafPartitionsPerTable,
            int fileReferencesPerPartition) {

        long totalRows = (long) leafPartitionsPerTable * 100;

        for (int tableNumber = 1; tableNumber <= tableCount; tableNumber++) {

            String tableName = "table-" + tableNumber;
            sleeper.table(tableName);

            for (int fileNumber = 1; fileNumber <= fileReferencesPerPartition; fileNumber++) {

                String filename = tableName + "-file" + fileNumber + ".parquet";

                sleeper.sourceFiles().inDataBucket().writeSketches()
                        .createWithNumberedRows(filename, LongStream.range(0, totalRows));

                sleeper.ingest().toStateStore()
                        .addFileOnEveryPartition(filename, totalRows);
            }
        }
    }

    private void runIngestWorkload(
            SleeperDsl sleeper,
            int tableCount,
            int leafPartitionsPerTable,
            int importCycles) throws Exception {

        long intervalMillis = 60_000;

        LOGGER.info("Starting ECS State Store scale workload: {} tables, {} partitions per table, {} cycles",
                tableCount, leafPartitionsPerTable, importCycles);

        for (int cycle = 1; cycle <= importCycles; cycle++) {

            long cycleStart = System.nanoTime();

            for (int tableNumber = 1; tableNumber <= tableCount; tableNumber++) {

                String tableName = "table-" + tableNumber;

                runRandomIngest(
                        sleeper,
                        tableName,
                        leafPartitionsPerTable);
            }

            runPeriodicActions(sleeper, cycle);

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

    private void runRandomIngest(
            SleeperDsl sleeper,
            String tableName,
            int leafPartitionsPerTable) {

        sleeper.table(tableName);

        int rowsPerIngest = 10;
        long totalRows = (long) leafPartitionsPerTable * 100;

        String filename = tableName + "-" + UUID.randomUUID() + ".parquet";

        LongStream randomNumbers = LongStream.range(0, rowsPerIngest)
                .map(i -> ThreadLocalRandom.current().nextLong(totalRows));

        sleeper.sourceFiles()
                .createWithNumberedRows(filename, randomNumbers);

        sleeper.ingest().byQueue()
                .sendSourceFiles(filename);
    }

    private void runPeriodicActions(
            SleeperDsl sleeper,
            int cycle) {

        if (cycle % 5 == 0) {

            sleeper.tableMetrics().generate();

            Map<String, Double> commitsPerSecond = sleeper.stateStore()
                    .commitsPerSecondByTable();

            LOGGER.info("Cycle {} | Commits per second by table: {}",
                    cycle, commitsPerSecond);
        }
    }

    private void verifyResults(
            SleeperDsl sleeper,
            int tableCount,
            int leafPartitionsPerTable,
            int importCycles) throws Exception {

        LOGGER.info("Starting 30-minute settling period");

        long settlingStart = System.nanoTime();

        try {
            sleeper.ingest().byQueue()
                    .waitForJobs(PollWithRetries.intervalAndPollingTimeout(
                            Duration.ofSeconds(30),
                            Duration.ofMinutes(30)));

            LOGGER.info("All submitted ingest jobs completed successfully");

        } finally {
            long settlingSeconds = (System.nanoTime() - settlingStart) / 1_000_000_000;

            LOGGER.info("Settling period ended after {} seconds ({} minutes)",
                    settlingSeconds, settlingSeconds / 60.0);
        }
    }

    @Test
    void shouldCreate128LeafPartitions(SleeperDsl sleeper) {

        sleeper.tables().create("A", DEFAULT_SCHEMA);

        PartitionTree tree = createPartitionTree(sleeper.table("A"), 128);

        assertThat(tree.getLeafPartitions())
                .hasSize(128);
    }

    @Test
    void shouldSeedTenFileReferencesPerPartition(SleeperDsl sleeper) {

        createTables(sleeper, 1);
        createPartitions(sleeper, 1, 2);
        seedFiles(sleeper, 1, 2, 10);

        Map<String, Long> referencesPerPartition = sleeper.table("table-1")
                .tableFiles()
                .references()
                .stream()
                .collect(Collectors.groupingBy(
                        FileReference::getPartitionId,
                        Collectors.counting()));

        assertThat(referencesPerPartition)
                .hasSize(2)
                .allSatisfy((partitionId, count) -> assertThat(count).isEqualTo(10));
    }

    @Test
    void shouldSubmitRandomIngest(SleeperDsl sleeper) {

        createTables(sleeper, 1);
        createPartitions(sleeper, 1, 2);

        runRandomIngest(sleeper, "table-1", 2);

        sleeper.ingest().byQueue()
                .waitForTask()
                .waitForJobs();

        assertThat(sleeper.table("table-1")
                .tableFiles()
                .references())
                .isNotEmpty();
    }
}
