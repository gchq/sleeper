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
package sleeper.systemtest.dsl.statestore;

import io.qameta.allure.Step;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.core.partition.PartitionTree;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.statestore.AllReferencesToAllFiles;
import sleeper.core.statestore.transactionlog.log.TransactionLogEntry;
import sleeper.core.table.TableStatus;
import sleeper.core.util.PollWithRetries;
import sleeper.systemtest.dsl.SystemTestContext;
import sleeper.systemtest.dsl.SystemTestDrivers;
import sleeper.systemtest.dsl.instance.SystemTestInstanceContext;
import sleeper.systemtest.dsl.util.PollWithRetriesDriver;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static java.util.stream.Collectors.toMap;
import static java.util.stream.Collectors.toSet;
import static sleeper.core.properties.table.TableProperty.TABLE_ID;

public class StateStoreDsl {
    public static final Logger LOGGER = LoggerFactory.getLogger(StateStoreDsl.class);

    private final SystemTestContext context;
    private final StateStoreCommitterDriver driver;
    private final StateStoreCommitterLogsDriver logsDriver;
    private final StateStoreAdminDriver adminDriver;
    private final PollWithRetriesDriver pollDriver;

    public StateStoreDsl(SystemTestContext context) {
        this.context = context;
        SystemTestDrivers adminRoleDrivers = context.instance().adminRoleDrivers();
        driver = adminRoleDrivers.stateStoreCommitter(context);
        logsDriver = adminRoleDrivers.stateStoreCommitterLogs(context);
        adminDriver = adminRoleDrivers.stateStoreAdmin(context);
        pollDriver = adminRoleDrivers.pollWithRetries();
    }

    public StateStoreFakeCommitsDsl fakeCommits() {
        return new StateStoreFakeCommitsDsl(context, driver, logsDriver, pollDriver);
    }

    @Step("Get state store committer queue message counts")
    public Map<String, Integer> committerQueueMessageCount() {
        return driver.getQueueMessageCount();
    }

    @Step("Measure state store commits per second for the table")
    public double commitsPerSecondForTable() {
        TableStatus table = context.instance().getTableStatus();
        double commitsPerSecond = commitsPerSecondByTableId()
                .getOrDefault(table.getTableUniqueId(), 0.0);
        LOGGER.info("Found commits per second for table {}: {}", table, commitsPerSecond);
        return commitsPerSecond;
    }

    @Step("Measure state store commits per second for each table")
    public Map<String, Double> commitsPerSecondByTable() {
        Map<String, Double> byTableId = commitsPerSecondByTableId();
        SystemTestInstanceContext instance = context.instance();
        return instance.streamTableProperties()
                .collect(toMap(
                        table -> instance.getTableDescriptor(table),
                        table -> {
                            Double commitsPerSecond = byTableId.getOrDefault(table.get(TABLE_ID), 0.0);
                            LOGGER.info("Found commits per second for table {}: {}", table.getStatus(), commitsPerSecond);
                            return commitsPerSecond;
                        }));
    }

    private Map<String, Double> commitsPerSecondByTableId() {
        return logsDriver.getLogsInPeriod(context.reporting().getRecordingStartTime(), Instant.now())
                .computeOverallCommitsPerSecondByTableId(
                        context.instance().streamTableProperties()
                                .map(table -> table.get(TABLE_ID))
                                .collect(toSet()));
    }

    @Step("Trigger state store snapshot creation")
    public StateStoreDsl invokeSnapshotCreation() {
        adminDriver.triggerCreateSnapshots(
                context.instance().streamTableProperties().map(TableProperties::getStatus));
        return this;
    }

    @Step("Trigger state store snapshot creation for a set of tables")
    public StateStoreDsl invokeSnapshotCreationForTablesByDescriptor(Stream<String> descriptors) {
        adminDriver.triggerCreateSnapshots(context.instance().streamTableStatusByDescriptors(descriptors));
        return this;
    }

    @Step("Trigger state store snapshot deletion for a set of tables")
    public StateStoreDsl invokeSnapshotDeletionForTablesByDescriptor(Stream<String> descriptors) {
        adminDriver.triggerDeleteSnapshots(context.instance().streamTableStatusByDescriptors(descriptors));
        return this;
    }

    @Step("Trigger state store transaction deletion for a set of tables")
    public StateStoreDsl invokeTransactionDeletionForTablesByDescriptor(Stream<String> descriptors) {
        adminDriver.triggerDeleteTransactions(context.instance().streamTableStatusByDescriptors(descriptors));
        return this;
    }

    @Step("Wait for a files snapshot")
    public StateStoreDsl waitForFilesSnapshot(Predicate<AllReferencesToAllFiles> condition) {
        snapshotWaits().waitForFilesSnapshot(PollWithRetries.intervalAndPollingTimeout(Duration.ofSeconds(1), Duration.ofMinutes(2)), condition);
        return this;
    }

    @Step("Wait for a partitions snapshot")
    public StateStoreDsl waitForPartitionsSnapshot(Predicate<PartitionTree> condition) {
        snapshotWaits().waitForPartitionsSnapshot(PollWithRetries.intervalAndPollingTimeout(Duration.ofSeconds(1), Duration.ofMinutes(2)), condition);
        return this;
    }

    @Step("Wait for a files snapshot, with custom polling")
    public AllReferencesToAllFiles waitForFilesSnapshot(PollWithRetries intervalAndPollingTimeout, Predicate<AllReferencesToAllFiles> condition) {
        return snapshotWaits().waitForFilesSnapshot(intervalAndPollingTimeout, condition);
    }

    @Step("Wait for a partitions snapshot, with custom polling")
    public PartitionTree waitForPartitionsSnapshot(PollWithRetries intervalAndPollingTimeout, Predicate<PartitionTree> condition) {
        return snapshotWaits().waitForPartitionsSnapshot(intervalAndPollingTimeout, condition);
    }

    @Step("Wait for files snapshots to decrease to {number}")
    public StateStoreDsl waitForFilesSnapshotsToDecreaseTo(int number) {
        snapshotWaits().waitForFilesSnapshotCountDecrease(PollWithRetries.intervalAndPollingTimeout(Duration.ofSeconds(1), Duration.ofMinutes(2)), number);
        return this;
    }

    @Step("Wait for partitions snapshots to decrease to {number}")
    public StateStoreDsl waitForPartitionsSnapshotsToDecreaseTo(int number) {
        snapshotWaits().waitForPartitionsSnapshotCountDecrease(PollWithRetries.intervalAndPollingTimeout(Duration.ofSeconds(1), Duration.ofMinutes(2)), number);
        return this;
    }

    @Step("Wait for file transactions to be deleted")
    public StateStoreDsl waitForNoFileTransactions() {
        try {
            pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(1), Duration.ofMinutes(2))
                    .pollUntil("file transactions are deleted",
                            () -> fileTransactions().count() == 0);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        return this;
    }

    @Step("Wait for partition transactions to be deleted")
    public StateStoreDsl waitForNoPartitionTransactions() {
        try {
            pollDriver.pollWithIntervalAndTimeout(Duration.ofSeconds(1), Duration.ofMinutes(2))
                    .pollUntil("partition transactions are deleted",
                            () -> partitionTransactions().count() == 0);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        return this;
    }

    private WaitForSnapshot snapshotWaits() {
        return new WaitForSnapshot(context.instance(), adminDriver);
    }

    private Stream<TransactionLogEntry> fileTransactions() {
        return adminDriver.loadAllFileTransactions(
                context.instance().getInstanceProperties(), context.instance().getTableProperties());
    }

    private Stream<TransactionLogEntry> partitionTransactions() {
        return adminDriver.loadAllPartitionTransactions(
                context.instance().getInstanceProperties(), context.instance().getTableProperties());
    }

    @Step("Add an unreadable files snapshot")
    public void addUnreadableFilesSnapshot() {
        adminDriver.addUnreadableFilesSnapshot(
                context.instance().getInstanceProperties(), context.instance().getTableProperties());
    }

}
