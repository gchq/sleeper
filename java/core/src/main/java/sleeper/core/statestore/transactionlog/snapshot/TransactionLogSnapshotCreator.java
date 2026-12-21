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
package sleeper.core.statestore.transactionlog.snapshot;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.core.properties.table.TableProperties;
import sleeper.core.statestore.transactionlog.TransactionLogHead;
import sleeper.core.statestore.transactionlog.log.TransactionBodyStore;
import sleeper.core.statestore.transactionlog.log.TransactionLogStore;
import sleeper.core.statestore.transactionlog.transaction.StateStoreTransaction;

import java.time.Instant;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Creates snapshots of the state derived from a transaction log.
 */
public class TransactionLogSnapshotCreator {
    public static final Logger LOGGER = LoggerFactory.getLogger(TransactionLogSnapshotCreator.class);

    private TransactionLogSnapshotCreator() {
    }

    /**
     * Creates a snapshot if there are new transactions in the log since the last snapshot. Seeks through the log
     * starting at the transaction the last snapshot was made against, and applies each transaction to the state.
     * If the deadline passes, stops reading and creates a snapshot at the last transaction applied.
     * <p>
     * The state object held in the previous snapshot will be mutated and reused in the new snapshot object if one is
     * made.
     *
     * @param  <T>                  the type of the state derived from the log
     * @param  lastSnapshot         the last snapshot
     * @param  logStore             the transaction log to read from
     * @param  transactionBodyStore the store to read the body of large transactions
     * @param  transactionType      the type of transactions to read from the log
     * @param  tableProperties      the configuration of the Sleeper table the log is for
     * @param  deadline             the time after which to stop reading transactions
     * @param  timeSupplier         the supplier of the current time, to check against the deadline
     * @return                      the new snapshot, if there were updates since the last snapshot
     */
    public static <T> Optional<TransactionLogSnapshot> createSnapshotIfChanged(
            TransactionLogSnapshot lastSnapshot,
            TransactionLogStore logStore,
            TransactionBodyStore transactionBodyStore,
            Class<? extends StateStoreTransaction<T>> transactionType,
            TableProperties tableProperties,
            Instant deadline,
            Supplier<Instant> timeSupplier) {
        TransactionLogSnapshot newSnapshot = updateState(
                lastSnapshot, transactionType, logStore, transactionBodyStore, tableProperties, deadline, timeSupplier);
        if (lastSnapshot.getTransactionNumber() >= newSnapshot.getTransactionNumber()) {
            LOGGER.info("No new {}s found after transaction number {}, skipping snapshot creation.",
                    transactionType.getSimpleName(),
                    lastSnapshot.getTransactionNumber());
            return Optional.empty();
        } else {
            LOGGER.info("Transaction found with number {} is newer than latest {} number {}.",
                    newSnapshot.getTransactionNumber(), transactionType.getSimpleName(), lastSnapshot.getTransactionNumber());
            LOGGER.info("Creating a new snapshot from latest {}.", transactionType.getSimpleName());
            return Optional.of(newSnapshot);
        }
    }

    private static <T> TransactionLogSnapshot updateState(
            TransactionLogSnapshot lastSnapshot,
            Class<? extends StateStoreTransaction<T>> transactionType,
            TransactionLogStore logStore,
            TransactionBodyStore transactionBodyStore,
            TableProperties tableProperties,
            Instant deadline,
            Supplier<Instant> timeSupplier) {
        T state = lastSnapshot.getState();
        TransactionLogHead<T> head = TransactionLogHead.builder()
                .transactionType(transactionType)
                .logStore(logStore)
                .transactionBodyStore(transactionBodyStore)
                .lastTransactionNumber(lastSnapshot.getTransactionNumber())
                .state(state)
                .tableProperties(tableProperties)
                .stateUpdateClock(timeSupplier)
                .build();
        head.updateUntil(deadline);
        return new TransactionLogSnapshot(state, head.getLastTransactionNumber());
    }
}
