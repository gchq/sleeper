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
package sleeper.statestore.transactionlog.snapshots;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.transfer.s3.S3TransferManager;

import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.statestore.transactionlog.log.TransactionBodyStore;
import sleeper.core.statestore.transactionlog.log.TransactionLogStore;
import sleeper.core.statestore.transactionlog.snapshot.TransactionLogSnapshot;
import sleeper.core.statestore.transactionlog.snapshot.TransactionLogSnapshotCreator;
import sleeper.core.statestore.transactionlog.transaction.FileReferenceTransaction;
import sleeper.core.statestore.transactionlog.transaction.PartitionTransaction;
import sleeper.core.statestore.transactionlog.transaction.TransactionSerDeProvider;
import sleeper.core.util.LoggedDuration;
import sleeper.statestore.StateStoreArrowFileReadStore;
import sleeper.statestore.transactionlog.DuplicateSnapshotException;
import sleeper.statestore.transactionlog.DynamoDBTransactionLogStore;
import sleeper.statestore.transactionlog.S3TransactionBodyStore;
import sleeper.statestore.transactionlog.snapshots.DynamoDBTransactionLogSnapshotSaver.SnapshotMetadataSaver;

import java.io.IOException;
import java.time.Instant;
import java.util.Optional;
import java.util.function.Supplier;

import static sleeper.core.properties.table.TableProperty.SNAPSHOT_CREATION_MAX_READ_SECS;

/**
 * Creates a snapshot of the current state of a state store if it has changed since the previous snapshot.
 */
public class DynamoDBTransactionLogSnapshotCreator {
    public static final Logger LOGGER = LoggerFactory.getLogger(DynamoDBTransactionLogSnapshotCreator.class);
    private final TableProperties tableProperties;
    private final TransactionLogStore filesLogStore;
    private final TransactionLogStore partitionsLogStore;
    private final TransactionBodyStore transactionBodyStore;
    private final LatestSnapshotsMetadataLoader latestMetadataLoader;
    private final DynamoDBTransactionLogSnapshotSaver snapshotSaver;
    private final StateStoreArrowFileReadStore fileStore;
    private final Supplier<Instant> timeSupplier;

    /**
     * Builds a snapshot creator for a given Sleeper table.
     *
     * @param  instanceProperties the Sleeper instance properties
     * @param  tableProperties    the Sleeper table properties
     * @param  s3Client           the client for interacting with S3
     * @param  s3TransferManager  the transfer manager for uploading snapshots to S3
     * @param  dynamoDBClient     the client for interacting with DynamoDB
     * @return                    the snapshot creator
     */
    public static DynamoDBTransactionLogSnapshotCreator from(
            InstanceProperties instanceProperties, TableProperties tableProperties,
            S3Client s3Client, S3TransferManager s3TransferManager, DynamoDbClient dynamoDBClient) {
        TransactionLogStore fileTransactionStore = DynamoDBTransactionLogStore.forFiles(
                instanceProperties, tableProperties, dynamoDBClient, s3Client);
        TransactionLogStore partitionTransactionStore = DynamoDBTransactionLogStore.forPartitions(
                instanceProperties, tableProperties, dynamoDBClient, s3Client);
        TransactionBodyStore transactionBodyStore = new S3TransactionBodyStore(instanceProperties, s3Client, TransactionSerDeProvider.forOneTable(tableProperties));
        DynamoDBTransactionLogSnapshotMetadataStore snapshotStore = new DynamoDBTransactionLogSnapshotMetadataStore(
                instanceProperties, tableProperties, dynamoDBClient);
        return new DynamoDBTransactionLogSnapshotCreator(instanceProperties, tableProperties,
                fileTransactionStore, partitionTransactionStore, transactionBodyStore, s3Client, s3TransferManager,
                snapshotStore::getLatestSnapshots, snapshotStore::saveSnapshot, Instant::now);
    }

    public DynamoDBTransactionLogSnapshotCreator(
            InstanceProperties instanceProperties, TableProperties tableProperties,
            TransactionLogStore filesLogStore, TransactionLogStore partitionsLogStore, TransactionBodyStore transactionBodyStore,
            S3Client s3Client, S3TransferManager s3TransferManager,
            LatestSnapshotsMetadataLoader latestMetadataLoader, SnapshotMetadataSaver metadataSaver,
            Supplier<Instant> timeSupplier) {
        this.tableProperties = tableProperties;
        this.filesLogStore = filesLogStore;
        this.partitionsLogStore = partitionsLogStore;
        this.transactionBodyStore = transactionBodyStore;
        this.latestMetadataLoader = latestMetadataLoader;
        this.snapshotSaver = new DynamoDBTransactionLogSnapshotSaver(
                latestMetadataLoader, metadataSaver, instanceProperties, tableProperties, s3Client, s3TransferManager);
        this.fileStore = new StateStoreArrowFileReadStore(instanceProperties, s3Client);
        this.timeSupplier = timeSupplier;
    }

    /**
     * Creates a snapshot by reading the latest snapshot for the table and writing a new one if necessary.
     */
    public void createSnapshot() {
        LOGGER.info("Creating snapshot for table {}", tableProperties.getStatus());
        Instant deadline = timeSupplier.get().plusSeconds(tableProperties.getLong(SNAPSHOT_CREATION_MAX_READ_SECS));
        LatestSnapshots latestSnapshots = latestMetadataLoader.load();
        LOGGER.info("Found latest snapshots: {}", latestSnapshots);
        updateFilesSnapshot(latestSnapshots, deadline);
        updatePartitionsSnapshot(latestSnapshots, deadline);
    }

    private void updateFilesSnapshot(LatestSnapshots latestSnapshots, Instant deadline) {
        Instant loadStartTime = Instant.now();
        TransactionLogSnapshot oldSnapshot = latestSnapshots.getFilesSnapshot()
                .map(fileStore::loadSnapshot)
                .orElseGet(TransactionLogSnapshot::filesInitialState);
        LOGGER.info("Loaded files snapshot at transaction {} in {}",
                oldSnapshot.getTransactionNumber(), LoggedDuration.withShortOutput(loadStartTime, Instant.now()));
        try {
            Optional<TransactionLogSnapshot> newSnapshot = TransactionLogSnapshotCreator.createSnapshotIfChanged(
                    oldSnapshot, filesLogStore, transactionBodyStore, FileReferenceTransaction.class, tableProperties, deadline, timeSupplier);
            if (newSnapshot.isPresent()) {
                Instant saveStartTime = Instant.now();
                snapshotSaver.saveFilesSnapshot(newSnapshot.get());
                LOGGER.info("Saved new files snapshot in {}", LoggedDuration.withShortOutput(saveStartTime, Instant.now()));
            }
        } catch (DuplicateSnapshotException | IOException e) {
            LOGGER.error("Failed to create files snapshot for table {}", tableProperties.getStatus());
            throw new RuntimeException(e);
        }
    }

    private void updatePartitionsSnapshot(LatestSnapshots latestSnapshots, Instant deadline) {
        Instant loadStartTime = Instant.now();
        TransactionLogSnapshot oldSnapshot = latestSnapshots.getPartitionsSnapshot()
                .map(fileStore::loadSnapshot)
                .orElseGet(TransactionLogSnapshot::partitionsInitialState);
        LOGGER.info("Loaded partitions snapshot at transaction {} in {}",
                oldSnapshot.getTransactionNumber(), LoggedDuration.withShortOutput(loadStartTime, Instant.now()));
        try {
            Optional<TransactionLogSnapshot> newSnapshot = TransactionLogSnapshotCreator.createSnapshotIfChanged(
                    oldSnapshot, partitionsLogStore, transactionBodyStore, PartitionTransaction.class, tableProperties, deadline, timeSupplier);
            if (newSnapshot.isPresent()) {
                Instant saveStartTime = Instant.now();
                snapshotSaver.savePartitionsSnapshot(newSnapshot.get());
                LOGGER.info("Saved new partitions snapshot in {}", LoggedDuration.withShortOutput(saveStartTime, Instant.now()));
            }
        } catch (DuplicateSnapshotException | IOException e) {
            LOGGER.error("Failed to create partitions snapshot for table {}", tableProperties.getStatus());
            throw new RuntimeException(e);
        }
    }

    /**
     * Loads the metadata of the latest snapshots from the index.
     */
    public interface LatestSnapshotsMetadataLoader {

        /**
         * Loads the latest snapshots metadata.
         *
         * @return the metadata
         */
        LatestSnapshots load();
    }
}
