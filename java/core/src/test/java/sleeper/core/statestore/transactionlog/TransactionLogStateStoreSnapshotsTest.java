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
package sleeper.core.statestore.transactionlog;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.core.partition.Partition;
import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.StringType;
import sleeper.core.statestore.FileReference;
import sleeper.core.statestore.FileReferenceFactory;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogSnapshotSetup;
import sleeper.core.statestore.testutils.InMemoryTransactionLogSnapshotSetup.SetupStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogSnapshots;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStoreTestBase;
import sleeper.core.statestore.transactionlog.snapshot.TransactionLogSnapshot;
import sleeper.core.statestore.transactionlog.state.StateStoreFiles;

import java.time.Instant;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.table.TableProperty.MIN_TRANSACTIONS_AHEAD_TO_LOAD_SNAPSHOT;
import static sleeper.core.properties.table.TableProperty.TIME_BETWEEN_SNAPSHOT_CHECKS_SECS;
import static sleeper.core.properties.table.TableProperty.TIME_BETWEEN_TRANSACTION_CHECKS_MS;
import static sleeper.core.schema.SchemaTestHelper.createSchemaWithKey;
import static sleeper.core.statestore.FileReferenceTestData.DEFAULT_UPDATE_TIME;
import static sleeper.core.statestore.testutils.InMemoryTransactionLogSnapshotSetup.setupSnapshotWithFreshState;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;
import static sleeper.core.testutils.SupplierTestHelper.supplyTimes;

public class TransactionLogStateStoreSnapshotsTest extends InMemoryTransactionLogStateStoreTestBase {

    private final Schema schema = createSchemaWithKey("key", new StringType());
    private final PartitionsBuilder partitions = new PartitionsBuilder(schema).singlePartition("root");
    private final InMemoryTransactionLogSnapshots fileSnapshots = transactionLogs.getFilesSnapshots();
    private final InMemoryTransactionLogSnapshots partitionSnapshots = transactionLogs.getPartitionsSnapshots();

    @BeforeEach
    void setUp() {
        tableProperties.setNumber(MIN_TRANSACTIONS_AHEAD_TO_LOAD_SNAPSHOT, 1);
    }

    @Nested
    @DisplayName("Get snapshot on first load")
    class FirstLoad {

        @Test
        void shouldLoadSnapshotOnFirstQueryForFiles() throws Exception {
            // Given
            FileReference file = fileFactory().rootFile(123);

            // When
            createSnapshotWithFreshStateAtTransactionNumber(1, stateStore -> {
                update(stateStore).addFile(file);
            });

            // Then
            assertThat(stateStore().getFileReferences()).containsExactly(file);
        }

        @Test
        void shouldLoadSnapshotOnFirstQueryForPartitions() throws Exception {
            // Given
            partitions.splitToNewChildren("root", "L", "R", "abc");

            // When
            createSnapshotWithFreshStateAtTransactionNumber(1, stateStore -> {
                update(stateStore).initialise(partitions.buildList());
            });

            // Then
            assertThat(stateStore().getAllPartitions())
                    .containsExactlyInAnyOrderElementsOf(partitions.buildList());
        }
    }

    @Nested
    @DisplayName("Only load snapshot when it's a configured number of transactions ahead")
    class RestrictTransactionsAhead {

        @Test
        void shouldNotLoadFilesSnapshotWhenOnlyOneTransactionAheadAfterLoadingLog() throws Exception {
            // Given
            tableProperties.setNumber(MIN_TRANSACTIONS_AHEAD_TO_LOAD_SNAPSHOT, 2);
            tableProperties.setNumber(TIME_BETWEEN_SNAPSHOT_CHECKS_SECS, 0);
            StateStore stateStore = stateStore();
            FileReference logFile = fileFactory().rootFile("log-file.parquet", 123);
            FileReference snapshotFile = fileFactory().rootFile("snapshot-file.parquet", 123);
            update(stateStore).addFile(logFile);

            // When
            createSnapshotWithFreshStateAtTransactionNumber(2, snapshotStateStore -> {
                update(snapshotStateStore).addFile(snapshotFile);
            });

            // Then
            assertThat(stateStore.getFileReferences()).containsExactly(logFile);
        }

        @Test
        void shouldLoadFilesSnapshotWhenMoreThanConfiguredTransactionsAheadAfterLoadingLog() throws Exception {
            // Given
            tableProperties.setNumber(MIN_TRANSACTIONS_AHEAD_TO_LOAD_SNAPSHOT, 2);
            tableProperties.setNumber(TIME_BETWEEN_SNAPSHOT_CHECKS_SECS, 0);
            StateStore stateStore = stateStore();
            FileReference logFile = fileFactory().rootFile("log-file.parquet", 123);
            FileReference snapshotFile = fileFactory().rootFile("snapshot-file.parquet", 123);
            update(stateStore).addFile(logFile);

            // When
            createSnapshotWithFreshStateAtTransactionNumber(3, snapshotStateStore -> {
                update(snapshotStateStore).addFile(snapshotFile);
            });

            // Then
            assertThat(stateStore.getFileReferences()).containsExactly(snapshotFile);
        }

        @Test
        void shouldNotLoadPartitionsSnapshotWhenOnlyOneTransactionAheadAfterLoadingLog() throws Exception {
            // Given
            tableProperties.setNumber(MIN_TRANSACTIONS_AHEAD_TO_LOAD_SNAPSHOT, 2);
            tableProperties.setNumber(TIME_BETWEEN_SNAPSHOT_CHECKS_SECS, 0);
            StateStore stateStore = stateStore();
            List<Partition> logPartitions = new PartitionsBuilder(schema).rootFirst("A").buildList();
            List<Partition> snapshotPartitions = new PartitionsBuilder(schema).rootFirst("B").buildList();
            update(stateStore).initialise(logPartitions);

            // When
            createSnapshotWithFreshStateAtTransactionNumber(2, snapshotStateStore -> {
                update(snapshotStateStore).initialise(snapshotPartitions);
            });

            // Then
            assertThat(stateStore.getAllPartitions()).containsExactlyElementsOf(logPartitions);
        }

        @Test
        void shouldLoadPartitionsSnapshotWhenMoreThanConfiguredTransactionsAheadAfterLoadingLog() throws Exception {
            // Given
            tableProperties.setNumber(MIN_TRANSACTIONS_AHEAD_TO_LOAD_SNAPSHOT, 2);
            tableProperties.setNumber(TIME_BETWEEN_SNAPSHOT_CHECKS_SECS, 0);
            StateStore stateStore = stateStore();
            List<Partition> logPartitions = new PartitionsBuilder(schema).rootFirst("A").buildList();
            List<Partition> snapshotPartitions = new PartitionsBuilder(schema).rootFirst("B").buildList();
            update(stateStore).initialise(logPartitions);

            // When
            createSnapshotWithFreshStateAtTransactionNumber(3, snapshotStateStore -> {
                update(snapshotStateStore).initialise(snapshotPartitions);
            });

            // Then
            assertThat(stateStore.getAllPartitions()).containsExactlyElementsOf(snapshotPartitions);
        }

        @Test
        void shouldIgnoreMinTransactionsAheadOnFirstQuery() throws Exception {
            // Given
            tableProperties.setNumber(MIN_TRANSACTIONS_AHEAD_TO_LOAD_SNAPSHOT, 5);
            FileReference file = fileFactory().rootFile(123);
            StateStore stateStore = stateStore();

            // When
            createSnapshotWithFreshStateAtTransactionNumber(1, store -> {
                update(store).addFile(file);
            });

            // Then
            assertThat(stateStore.getFileReferences()).containsExactly(file);
        }
    }

    @Nested
    @DisplayName("Only check for new transactions after a configured amount of time")
    class RestrictTransactionCheckFrequency {

        @Test
        void shouldNotCheckForFilesTransactionWhenLessThanConfiguredTimeHasPassed() throws Exception {
            // Given
            tableProperties.setNumber(TIME_BETWEEN_TRANSACTION_CHECKS_MS, 60000);
            StateStore stateStore = stateStore(builder -> builder
                    .filesStateUpdateClock(List.of(
                            Instant.parse("2024-05-17T15:15:00Z"), // Check time adding first file
                            Instant.parse("2024-05-17T15:15:01Z"), // Start reading transactions adding first file
                            Instant.parse("2024-05-17T15:15:02Z"), // Finish reading transactions adding first file
                            Instant.parse("2024-05-17T15:15:55Z")) // Check time querying files
                            .iterator()::next));
            FileReference file1 = fileFactory().rootFile("file-1.parquet", 123);
            FileReference file2 = fileFactory().rootFile("file-2.parquet", 456);
            update(stateStore).addFile(file1);

            // When
            update(otherProcess()).addFile(file2);

            // Then
            assertThat(stateStore.getFileReferences()).containsExactly(file1);
        }

        @Test
        void shouldCheckForFilesTransactionWhenConfiguredTimeHasPassed() throws Exception {
            // Given
            tableProperties.setNumber(TIME_BETWEEN_TRANSACTION_CHECKS_MS, 60000);
            StateStore stateStore = stateStore(builder -> builder
                    .filesStateUpdateClock(List.of(
                            Instant.parse("2024-05-17T15:15:00Z"), // Check time adding first file
                            Instant.parse("2024-05-17T15:15:01Z"), // Start reading transactions adding first file
                            Instant.parse("2024-05-17T15:15:02Z"), // Finish reading transactions adding first file
                            Instant.parse("2024-05-17T15:16:05Z"), // Check time querying files
                            Instant.parse("2024-05-17T15:16:06Z"), // Start reading transactions in query
                            Instant.parse("2024-05-17T15:16:07Z")) // Finish reading transactions in query
                            .iterator()::next));
            FileReference file1 = fileFactory().rootFile("file-1.parquet", 123);
            FileReference file2 = fileFactory().rootFile("file-2.parquet", 456);
            update(stateStore).addFile(file1);

            // When
            update(otherProcess()).addFile(file2);

            // Then
            assertThat(stateStore.getFileReferences()).containsExactly(file1, file2);
        }

        @Test
        void shouldCheckForFilesTransactionWhenAnotherUpdateIsMadeBeforeConfiguredTimeHasPassed() throws Exception {
            // Given
            tableProperties.setNumber(TIME_BETWEEN_TRANSACTION_CHECKS_MS, 60000);
            StateStore stateStore = stateStore(builder -> builder
                    .filesStateUpdateClock(List.of(
                            Instant.parse("2024-05-17T15:15:00Z"), // Check time adding file 1
                            Instant.parse("2024-05-17T15:15:01Z"), // Start reading transactions adding file 1
                            Instant.parse("2024-05-17T15:15:02Z"), // Finish reading transactions adding file 1
                            Instant.parse("2024-05-17T15:15:03Z"), // Check time adding file 3
                            Instant.parse("2024-05-17T15:15:04Z"), // Start reading transactions adding file 3
                            Instant.parse("2024-05-17T15:15:05Z"), // Finish reading transactions adding file 3
                            Instant.parse("2024-05-17T15:15:06Z"), // Check time querying files
                            Instant.parse("2024-05-17T15:15:07Z"), // Start reading transactions in query
                            Instant.parse("2024-05-17T15:15:08Z")) // Finish reading transactions in query
                            .iterator()::next));
            FileReference file1 = fileFactory().rootFile("file-1.parquet", 123);
            FileReference file2 = fileFactory().rootFile("file-2.parquet", 456);
            FileReference file3 = fileFactory().rootFile("file-3.parquet", 456);
            update(stateStore).addFile(file1);

            // When
            update(otherProcess()).addFile(file2);
            update(stateStore).addFile(file3);

            // Then
            assertThat(stateStore.getFileReferences()).containsExactly(file1, file2, file3);
        }
    }

    @Nested
    @DisplayName("Only check for new snapshots after a configured amount of time")
    class RestrictSnapshotCheckFrequency {

        @Test
        void shouldNotCheckForFilesSnapshotWhenLessThanConfiguredTimeHasPassed() throws Exception {
            // Given
            tableProperties.setNumber(MIN_TRANSACTIONS_AHEAD_TO_LOAD_SNAPSHOT, 2);
            tableProperties.setNumber(TIME_BETWEEN_SNAPSHOT_CHECKS_SECS, 60);
            StateStore stateStore = stateStore(builder -> builder
                    .filesStateUpdateClock(List.of(
                            Instant.parse("2024-05-17T15:15:00Z"), // Check time adding first file
                            Instant.parse("2024-05-17T15:15:01Z"), // Start reading transactions adding first file
                            Instant.parse("2024-05-17T15:15:02Z"), // Finish reading transactions adding first file
                            Instant.parse("2024-05-17T15:15:55Z"), // Check time querying files
                            Instant.parse("2024-05-17T15:15:56Z"), // Start reading transactions querying files
                            Instant.parse("2024-05-17T15:15:57Z")) // Finish reading transactions querying files
                            .iterator()::next));
            FileReference logFile = fileFactory().rootFile("log-file.parquet", 123);
            FileReference snapshotFile = fileFactory().rootFile("snapshot-file.parquet", 456);
            update(stateStore).addFile(logFile);

            // When
            createSnapshotWithFreshStateAtTransactionNumber(3, snapshotStateStore -> {
                update(snapshotStateStore).addFile(snapshotFile);
            });

            // Then
            assertThat(stateStore.getFileReferences()).containsExactly(logFile);
        }

        @Test
        void shouldCheckForFilesSnapshotWhenConfiguredTimeHasPassed() throws Exception {
            // Given
            tableProperties.setNumber(MIN_TRANSACTIONS_AHEAD_TO_LOAD_SNAPSHOT, 2);
            tableProperties.setNumber(TIME_BETWEEN_SNAPSHOT_CHECKS_SECS, 60);
            StateStore stateStore = stateStore(builder -> builder
                    .filesStateUpdateClock(List.of(
                            Instant.parse("2024-05-17T15:15:00Z"), // Check time adding first file
                            Instant.parse("2024-05-17T15:15:01Z"), // Start reading transactions adding first file
                            Instant.parse("2024-05-17T15:15:02Z"), // Finish reading transactions adding first file
                            Instant.parse("2024-05-17T15:16:05Z"), // Check time querying files
                            Instant.parse("2024-05-17T15:16:06Z"), // Start reading transactions querying files
                            Instant.parse("2024-05-17T15:16:07Z")) // Finish reading transactions querying files
                            .iterator()::next));
            FileReference logFile = fileFactory().rootFile("log-file.parquet", 123);
            FileReference snapshotFile = fileFactory().rootFile("snapshot-file.parquet", 456);
            update(stateStore).addFile(logFile);

            // When
            createSnapshotWithFreshStateAtTransactionNumber(3, snapshotStateStore -> {
                update(snapshotStateStore).addFile(snapshotFile);
            });

            // Then
            assertThat(stateStore.getFileReferences()).containsExactly(snapshotFile);
        }
    }

    @Nested
    @DisplayName("Stop reading transactions at a deadline when creating a snapshot")
    class StopAtDeadline {

        @Test
        void shouldStopAfterFirstTransactionWhenDeadlineHasPassed() throws Exception {
            // Given
            FileReference file1 = fileFactory().rootFile("file-1.parquet", 100);
            FileReference file2 = fileFactory().rootFile("file-2.parquet", 200);
            FileReference file3 = fileFactory().rootFile("file-3.parquet", 300);
            InMemoryTransactionLogSnapshotSetup snapshotSetup = setupSnapshotWithFreshState(tableProperties, stateStore -> {
                update(stateStore).addFile(file1);
                update(stateStore).addFile(file2);
                update(stateStore).addFile(file3);
            });

            // When
            TransactionLogSnapshot snapshot = snapshotSetup.createFilesSnapshotUntil(
                    TransactionLogSnapshot.filesInitialState(), Instant.MIN, Instant::now);

            // Then
            StateStoreFiles files = snapshot.getState();
            assertThat(snapshot.getTransactionNumber()).isEqualTo(1);
            assertThat(files.references()).containsExactly(file1);
        }

        @Test
        void shouldReadAllTransactionsWhenDeadlineHasNotPassed() throws Exception {
            // Given
            FileReference file1 = fileFactory().rootFile("file-1.parquet", 100);
            FileReference file2 = fileFactory().rootFile("file-2.parquet", 200);
            FileReference file3 = fileFactory().rootFile("file-3.parquet", 300);
            InMemoryTransactionLogSnapshotSetup snapshotSetup = setupSnapshotWithFreshState(tableProperties, stateStore -> {
                update(stateStore).addFile(file1);
                update(stateStore).addFile(file2);
                update(stateStore).addFile(file3);
            });

            // When
            TransactionLogSnapshot snapshot = snapshotSetup.createFilesSnapshotUntil(
                    TransactionLogSnapshot.filesInitialState(), Instant.MAX, Instant::now);

            // Then
            StateStoreFiles files = snapshot.getState();
            assertThat(snapshot.getTransactionNumber()).isEqualTo(3);
            assertThat(files.references()).containsExactlyInAnyOrder(file1, file2, file3);
        }

        @Test
        void shouldStopWhenTimeReachesDeadline() throws Exception {
            // Given
            FileReference file1 = fileFactory().rootFile("file-1.parquet", 100);
            FileReference file2 = fileFactory().rootFile("file-2.parquet", 200);
            FileReference file3 = fileFactory().rootFile("file-3.parquet", 300);
            InMemoryTransactionLogSnapshotSetup snapshotSetup = setupSnapshotWithFreshState(tableProperties, stateStore -> {
                update(stateStore).addFile(file1);
                update(stateStore).addFile(file2);
                update(stateStore).addFile(file3);
            });
            Instant deadline = Instant.parse("2026-12-11T10:00:02Z");
            Supplier<Instant> timeSupplier = supplyTimes(
                    Instant.parse("2026-12-11T10:00:00Z"), // Start reading
                    Instant.parse("2026-12-11T10:00:00Z"), // Finish checking for a snapshot to load
                    Instant.parse("2026-12-11T10:00:01Z"), // After first transaction, before deadline
                    Instant.parse("2026-12-11T10:00:02Z"), // After second transaction, at deadline
                    Instant.parse("2026-12-11T10:00:02Z")); // Finish reading

            // When
            TransactionLogSnapshot snapshot = snapshotSetup.createFilesSnapshotUntil(
                    TransactionLogSnapshot.filesInitialState(), deadline, timeSupplier);

            // Then
            StateStoreFiles files = snapshot.getState();
            assertThat(snapshot.getTransactionNumber()).isEqualTo(2);
            assertThat(files.references()).containsExactlyInAnyOrder(file1, file2);
        }

        @Test
        void shouldNotStopWhenTimeIsJustBeforeDeadline() throws Exception {
            // Given
            FileReference file1 = fileFactory().rootFile("file-1.parquet", 100);
            FileReference file2 = fileFactory().rootFile("file-2.parquet", 200);
            FileReference file3 = fileFactory().rootFile("file-3.parquet", 300);
            InMemoryTransactionLogSnapshotSetup snapshotSetup = setupSnapshotWithFreshState(tableProperties, stateStore -> {
                update(stateStore).addFile(file1);
                update(stateStore).addFile(file2);
                update(stateStore).addFile(file3);
            });
            Instant deadline = Instant.parse("2026-12-11T10:00:02Z");
            Supplier<Instant> timeSupplier = supplyTimes(
                    Instant.parse("2026-12-11T10:00:00Z"), // Start reading
                    Instant.parse("2026-12-11T10:00:00Z"), // Finish checking for a snapshot to load
                    Instant.parse("2026-12-11T10:00:01Z"), // After first transaction, before deadline
                    Instant.parse("2026-12-11T10:00:01.999999999Z"), // After second transaction, just before deadline
                    Instant.parse("2026-12-11T10:00:03Z"), // After third transaction, after deadline
                    Instant.parse("2026-12-11T10:00:03Z")); // Finish reading

            // When
            TransactionLogSnapshot snapshot = snapshotSetup.createFilesSnapshotUntil(
                    TransactionLogSnapshot.filesInitialState(), deadline, timeSupplier);

            // Then
            StateStoreFiles files = snapshot.getState();
            assertThat(snapshot.getTransactionNumber()).isEqualTo(3);
            assertThat(files.references()).containsExactlyInAnyOrder(file1, file2, file3);
        }

        @Test
        void shouldContinueFromSnapshotThatStoppedAtDeadline() throws Exception {
            // Given
            FileReference file1 = fileFactory().rootFile("file-1.parquet", 100);
            FileReference file2 = fileFactory().rootFile("file-2.parquet", 200);
            FileReference file3 = fileFactory().rootFile("file-3.parquet", 300);
            InMemoryTransactionLogSnapshotSetup snapshotSetup = setupSnapshotWithFreshState(tableProperties, stateStore -> {
                update(stateStore).addFile(file1);
                update(stateStore).addFile(file2);
                update(stateStore).addFile(file3);
            });
            TransactionLogSnapshot firstSnapshot = snapshotSetup.createFilesSnapshotUntil(
                    TransactionLogSnapshot.filesInitialState(), Instant.MIN, Instant::now);

            // When
            TransactionLogSnapshot nextSnapshot = snapshotSetup.createFilesSnapshotUntil(
                    firstSnapshot, Instant.MIN, Instant::now);

            // Then
            StateStoreFiles files = nextSnapshot.getState();
            assertThat(nextSnapshot.getTransactionNumber()).isEqualTo(2);
            assertThat(files.references()).containsExactlyInAnyOrder(file1, file2);
        }
    }

    private StateStore otherProcess() {
        return stateStore();
    }

    private StateStore stateStore() {
        return stateStore(builder -> {
        });
    }

    private StateStore stateStore(Consumer<TransactionLogStateStore.Builder> config) {
        TransactionLogStateStore.Builder builder = stateStoreBuilder(schema);
        config.accept(builder);
        return stateStore(builder);
    }

    private FileReferenceFactory fileFactory() {
        return FileReferenceFactory.fromUpdatedAt(partitions.buildTree(), DEFAULT_UPDATE_TIME);
    }

    protected void createSnapshotWithFreshStateAtTransactionNumber(
            long transactionNumber, SetupStateStore setupState) throws Exception {
        InMemoryTransactionLogSnapshotSetup snapshotSetup = setupSnapshotWithFreshState(tableProperties, setupState);
        fileSnapshots.setLatestSnapshot(snapshotSetup.createFilesSnapshot(transactionNumber));
        partitionSnapshots.setLatestSnapshot(snapshotSetup.createPartitionsSnapshot(transactionNumber));
    }

}
